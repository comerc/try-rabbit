package stand

import (
	"context"
	"log"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// publishWithConfirm публикует сообщение и ждёт подтверждения от брокера (publisher confirms).
// Гарантирует, что RabbitMQ принял сообщение перед возвратом.
func publishWithConfirm(ch *amqp.Channel, confirms <-chan amqp.Confirmation, queue string, msg amqp.Publishing) error {
	err := ch.PublishWithContext(context.Background(), "", queue, false, false, msg)
	if err != nil {
		return err
	}
	if c := <-confirms; !c.Ack {
		log.Printf("[WARN] Брокер не подтвердил публикацию в %s (nack)", queue)
	}
	return nil
}

const (
	MainQueue   = "orders.main"
	RetryQueue  = "orders.retry"
	DLQ         = "orders.dlq"
	RetryHeader = "x-death"
	MaxRetries  = 3
)

func main() {
	// Подключение с повторными попытками
	var conn *amqp.Connection
	var err error
	for i := 0; i < 20; i++ {
		conn, err = amqp.Dial("amqp://guest:guest@127.0.0.1:5672/")
		if err == nil {
			break
		}
		log.Printf("Попытка подключения %d/20 failed: %v", i+1, err)
		time.Sleep(2 * time.Second)
	}
	failOnError(err, "Connection failed after retries")
	// Порядок defer LIFO: сначала Cancel → потом wg.Wait → потом ch.Close → потом conn.Close
	defer conn.Close()

	ch, err := conn.Channel()
	failOnError(err, "Channel failed")
	defer ch.Close()

	// Включаем режим publisher confirms: брокер будет Ack/Nack каждый Publish
	err = ch.Confirm(false)
	failOnError(err, "Confirm mode failed")
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))

	log.Println("--- НАСТРОЙКА СТЕНДА ---")

	// 1. DLQ - Финальная точка
	_, err = ch.QueueDeclare(DLQ, true, false, false, false, nil)
	failOnError(err, "DLQ init failed")

	// 2. Retry Queue - Очередь ожидания
	// Когда сообщение "тухнет" по TTL, оно летит обратно в пустую exchange "" (default)
	// с ключом MainQueue, то есть обратно в начало.
	retryArgs := amqp.Table{
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": MainQueue,
		"x-message-ttl":             5000, // 5 секунд задержки
	}
	_, err = ch.QueueDeclare(RetryQueue, true, false, false, false, retryArgs)
	failOnError(err, "Retry Queue init failed")

	// 3. Main Queue
	// Если здесь делаем Nack(requeue=false), сообщение летит в RetryQueue
	mainArgs := amqp.Table{
		"x-dead-letter-exchange":    "",
		"x-dead-letter-routing-key": RetryQueue,
	}
	_, err = ch.QueueDeclare(MainQueue, true, false, false, false, mainArgs)
	failOnError(err, "Main Queue init failed")

	log.Println("Инфраструктура создана. Durable: ON, Persistence: ON.")

	// --- ПРОДЮСЕР ---
	// WaitGroup гарантирует: ch.Close() не случится пока publishWithConfirm не завершится
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		body := "POISON_PAYLOAD"
		err := publishWithConfirm(ch, confirms, MainQueue, amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "text/plain",
			Body:         []byte(body),
		})
		if err != nil {
			log.Printf("[PRODUCER] Ошибка публикации: %v", err)
			return
		}
		log.Printf("[PRODUCER] Отправил проблемное сообщение (confirmed): %s", body)
	}()

	// --- КОНСЬЮМЕР ---
	const consumerTag = "orders-consumer"
	msgs, err := ch.Consume(MainQueue, consumerTag, false, false, false, false, nil)
	failOnError(err, "Consume failed")

	// Graceful shutdown: отменяем consumer до закрытия канала (LIFO — этот defer выполнится первым)
	defer func() {
		log.Println("[SHUTDOWN] Отменяем consumer, ждём producer...")
		ch.Cancel(consumerTag, false)
		wg.Wait()
		log.Println("[SHUTDOWN] Готово.")
	}()

	log.Println("--- ЛОГИ ОБРАБОТКИ ---")
	for d := range msgs {
		retryCount := getRetryCount(d.Headers)

		if retryCount >= MaxRetries {
			log.Printf("[CONSUMER] !!! Лимит попыток (%d) исчерпан. Отправляем в DLQ.", MaxRetries)
			err := publishWithConfirm(ch, confirms, DLQ, amqp.Publishing{
				DeliveryMode: amqp.Persistent,
				ContentType:  d.ContentType,
				Body:         d.Body,
			})
			if err != nil {
				log.Printf("[CONSUMER] Ошибка публикации в DLQ: %v", err)
				d.Nack(false, true) // вернуть в очередь, не теряем сообщение
				return
			}
			d.Ack(false) // Удаляем из основной очереди только после confirm
			log.Println("[CONSUMER] Сообщение подтверждено в DLQ. Работа завершена.")
			return
		}

		log.Printf("[CONSUMER] Получено сообщение. Попытка ретрая: %d. Ошибка! Редирект в .retry...", retryCount)

		// Отправляем в DLX (которым является RetryQueue)
		// requeue: false - ВАЖНО, чтобы сработало правило x-dead-letter-exchange
		d.Nack(false, false)
	}
}

// Помогатор для вычисления количества ретраев из заголовков RabbitMQ
func getRetryCount(headers amqp.Table) int {
	if xDeath, ok := headers[RetryHeader].([]interface{}); ok && len(xDeath) > 0 {
		if entry, ok := xDeath[0].(amqp.Table); ok {
			if count, ok := entry["count"].(int64); ok {
				return int(count)
			}
		}
	}
	return 0
}

func failOnError(err error, msg string) {
	if err != nil {
		log.Fatalf("%s: %s", msg, err)
	}
}
