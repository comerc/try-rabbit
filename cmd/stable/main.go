package main

import (
	"context"
	"fmt"
	"log"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"git.korputeam.ru/newbackend/adapters/queue"
	"git.korputeam.ru/newbackend/adapters/queue/encoders"
	"git.korputeam.ru/newbackend/adapters/queue/rabbitmq"
)

const (
	amqpURI    = "amqp://guest:guest@127.0.0.1:5672/"
	mainQueue  = "orders.main"
	retryQueue = "orders.retry"
	dlq        = "orders.dlq"
	maxRetries = 3
)

func main() {
	// sigCtx отменяется при SIGINT/SIGTERM — используется для connect-retry
	// и как родитель для app-контекста.
	sigCtx, sigCancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer sigCancel()

	dialer := rabbitmq.NewDialer(amqpURI, nil)

	if err := connectWithRetry(sigCtx, dialer); err != nil {
		log.Fatalf("connection aborted: %v", err)
	}
	defer dialer.Close()

	log.Println("--- setup ---")

	if err := setupTopology(dialer); err != nil {
		log.Fatalf("topology setup failed: %v", err)
	}
	log.Println("infrastructure ready. Durable: ON, Persistence: ON.")

	// ctx — дочерний от sigCtx: отменяется и по сигналу ОС, и из handler после DLQ.
	ctx, cancel := context.WithCancel(sigCtx)
	defer cancel()

	// callCount отслеживает сколько раз handler был вызван.
	// Subscriber вызывает handler при каждом получении сообщения, включая финальный вызов
	// после maxRetries, когда сообщение уходит в DLQ через Nack(requeue=false).
	var callCount atomic.Int32

	handler := func(_ context.Context, msg queue.Delivery) (bool, error) {
		count := callCount.Add(1)
		retryNum := count - 1

		if count > maxRetries {
			log.Printf("[CONSUMER] retry limit (%d) exceeded, sending to DLQ", maxRetries)
			// cancel() вызывается через defer: он сработает после возврата handler,
			// но до того как select-цикл subscriber проверит ctx.Done() —
			// это значит Nack(requeue=false) в subscriber выполнится штатно.
			defer cancel()
		} else {
			log.Printf("[CONSUMER] message received, retry attempt: %d, redirecting to .retry...", retryNum)
		}

		return false, fmt.Errorf("intentional failure")
	}

	sub := rabbitmq.NewSubscriber(dialer, mainQueue, rabbitmq.SubscriberOptions{
		RetryQueueName: retryQueue,
		MaxRetries:     maxRetries,
	})

	log.Println("--- processing ---")

	// wg гарантирует: main не завершится пока subscriber не обработает Nack
	// и не выполнит Graceful Shutdown (ch.Cancel → ch.Close).
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		sub.Listen(ctx, handler)
	}()

	// Программно ждём, пока broker зарегистрирует консьюмера.
	// QueueDeclarePassive возвращает amqp.Queue{Consumers: N} без сайд-эффектов:
	// очередь не пересоздаётся — broker только отвечает текущим состоянием.
	if err := waitForConsumer(ctx, dialer, mainQueue); err != nil {
		log.Fatalf("waiting for consumer aborted: %v", err)
	}

	pub := rabbitmq.NewPublisher(dialer, rabbitmq.PublisherConfig{
		RoutingKey:   mainQueue,
		Encoder:      encoders.Text{},
		DeliveryMode: rabbitmq.Persistent,
	})

	if err := pub.Publish(ctx, queue.Message{Body: "POISON_PAYLOAD"}); err != nil {
		log.Fatalf("[PRODUCER] publish error: %v", err)
	}
	log.Println("[PRODUCER] sent poison message (confirmed): POISON_PAYLOAD")

	// Ждём отмены контекста (после последнего вызова handler)
	// и полного завершения subscriber горутины.
	<-ctx.Done()
	wg.Wait()

	log.Println("[CONSUMER] message confirmed in DLQ, done")
}

// connectWithRetry бесконечно пробует подключиться, пока не успешно или ctx не отменён.
// Использует time.NewTimer вместо time.Sleep, чтобы немедленно реагировать на отмену контекста.
func connectWithRetry(ctx context.Context, dialer *rabbitmq.Dialer) error {
	for attempt := 1; ; attempt++ {
		if err := dialer.Connect(); err == nil {
			return nil
		} else {
			log.Printf("connection attempt #%d failed: %v", attempt, err)
		}
		t := time.NewTimer(2 * time.Second)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// waitForConsumer опрашивает broker в цикле до тех пор, пока на очереди не появится
// хотя бы один зарегистрированный консьюмер (Consumers > 0).
// QueueDeclarePassive не изменяет состояние очереди — это read-only проверка.
func waitForConsumer(ctx context.Context, dialer *rabbitmq.Dialer, queueName string) error {
	log.Printf("waiting for consumer on %q...", queueName)
	for {
		if ok, _ := hasConsumer(dialer, queueName); ok {
			log.Printf("consumer registered on %q", queueName)
			return nil
		}
		t := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// hasConsumer открывает временный канал и пассивно проверяет счётчик консьюмеров очереди.
// Канал закрывается сразу после проверки — никаких побочных эффектов на broker.
func hasConsumer(dialer *rabbitmq.Dialer, queueName string) (bool, error) {
	ch, err := dialer.Channel()
	if err != nil {
		return false, err
	}
	defer ch.Close()

	q, err := ch.QueueDeclarePassive(queueName, true, false, false, false, nil)
	if err != nil {
		return false, err
	}
	return q.Consumers > 0, nil
}

// setupTopology объявляет три durable-очереди через отдельный AMQP-канал.
// Топология соответствует логике Subscriber из адаптера:
//
//	orders.main  → при Nack(requeue=false) сообщение идёт в orders.dlq
//	orders.retry → TTL 5s, после истечения сообщение возвращается в orders.main
//	orders.dlq   → финальная точка, потребители отсутствуют
func setupTopology(dialer *rabbitmq.Dialer) error {
	ch, err := dialer.Channel()
	if err != nil {
		return fmt.Errorf("open topology channel: %w", err)
	}
	defer ch.Close()

	if _, err := ch.QueueDeclare(dlq, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare %s: %w", dlq, err)
	}

	if _, err := ch.QueueDeclare(retryQueue, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": mainQueue,
		"x-message-ttl":             int32(5000),
	}); err != nil {
		return fmt.Errorf("declare %s: %w", retryQueue, err)
	}

	// Subscriber делает Nack(requeue=false) после maxRetries →
	// сообщение уходит в DLQ через x-dead-letter-routing-key.
	if _, err := ch.QueueDeclare(mainQueue, true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": dlq,
	}); err != nil {
		return fmt.Errorf("declare %s: %w", mainQueue, err)
	}

	return nil
}
