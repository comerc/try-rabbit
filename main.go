package main

import (
	"context"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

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
	for i := 0; i < 10; i++ {
		conn, err = amqp.Dial("amqp://guest:guest@127.0.0.1:5672/")
		if err == nil {
			break
		}
		log.Printf("Попытка подключения %d/10 failed: %v", i+1, err)
		time.Sleep(2 * time.Second)
	}
	failOnError(err, "Connection failed after retries")
	defer conn.Close()

	ch, err := conn.Channel()
	failOnError(err, "Channel failed")
	defer ch.Close()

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
	go func() {
		body := "POISON_PAYLOAD"
		err = ch.PublishWithContext(context.Background(), "", MainQueue, false, false,
			amqp.Publishing{
				DeliveryMode: amqp.Persistent,
				ContentType:  "text/plain",
				Body:         []byte(body),
			})
		log.Printf("[PRODUCER] Отправил проблемное сообщение: %s", body)
	}()

	// --- КОНСЬЮМЕР ---
	msgs, _ := ch.Consume(MainQueue, "", false, false, false, false, nil)

	log.Println("--- ЛОГИ ОБРАБОТКИ ---")
	for d := range msgs {
		retryCount := getRetryCount(d.Headers)

		if retryCount >= MaxRetries {
			log.Printf("[CONSUMER] !!! Лимит попыток (%d) исчерпан. Отправляем в DLQ.", MaxRetries)
			// Ручная пересылка в DLQ, так как цикл ретраев завершен
			ch.PublishWithContext(context.Background(), "", DLQ, false, false,
				amqp.Publishing{
					DeliveryMode: amqp.Persistent,
					ContentType:  d.ContentType,
					Body:         d.Body,
				})
			d.Ack(false) // Удаляем из основной очереди
			// Даём время на подтверждение и выходим
			time.Sleep(1 * time.Second)
			log.Println("[CONSUMER] Работа завершена.")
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
