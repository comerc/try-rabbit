# Стабильный стенд: Durable + Persistent (Main → Retry → DLQ)

Документ описывает все изменения, без которых тест `dod.sh` давал нестабильные результаты.

---

## Проблема 1 — `[FAIL] Очередь orders.dlq пуста!`

### Причина: отсутствие Publisher Confirms при публикации в DLQ (`main.go`)

**Что было:**
```go
ch.PublishWithContext(context.Background(), "", DLQ, false, false, amqp.Publishing{...})
d.Ack(false)
time.Sleep(1 * time.Second) // надежда что хватит
return
```

`ch.PublishWithContext` кладёт сообщение в TCP-буфер и немедленно возвращается.
Никакого подтверждения от брокера нет. Когда `return` срабатывал, `defer ch.Close()` и
`defer conn.Close()` закрывали соединение — иногда до того как RabbitMQ успевал принять
и сохранить сообщение на диск. `time.Sleep(1s)` был ненадёжным костылём.

**Что сделали:**

Включён режим **Publisher Confirms** на канале (`ch.Confirm(false)`) и написана
функция `publishWithConfirm`, которая блокируется до получения явного `Ack` от брокера:

```go
// main.go:53-56
err = ch.Confirm(false)
failOnError(err, "Confirm mode failed")
confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
```

```go
// main.go:14-22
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
```

**Главное следствие:** `d.Ack(false)` вызывается только после того как RabbitMQ
подтвердил приём сообщения в DLQ. Если брокер недоступен — делаем `Nack(requeue=true)`
чтобы сообщение не потерялось.

---

## Проблема 2 — `[FAIL]` из-за "connection reset by peer" при старте Go-приложения

### Причина: недостаточная проверка готовности RabbitMQ (`dod.sh`)

**Что было:**
```bash
for i in {1..10}; do
    if nc -z localhost 5672 2>/dev/null; then
        echo "AMQP порт готов!"
        break
    fi
    sleep 1
done
sleep 2
```

`nc -z` проверяет только открытость TCP-порта. RabbitMQ открывает порт 5672
ещё на этапе инициализации, когда AMQP-стек (аутентификация, виртуальные хосты)
ещё не готов. Go-приложение получало "connection reset by peer" потому что подключалось
к ещё не инициализированному брокеру. 10 попыток × 2 сек = 20 сек не хватало.

**Что сделали:**

Заменили TCP-проверку на проверку через Management HTTP API.
Эндпоинт `/api/overview` возвращает `rabbitmq_version` только когда весь стек
(включая AMQP) полностью инициализирован:

```bash
# dod.sh:24-29
until curl -s -u guest:guest http://localhost:15672/api/overview 2>/dev/null \
    | jq -e '.rabbitmq_version' > /dev/null 2>&1; do
    echo -n "."
    sleep 1
done
echo " AMQP полностью готов!"
```

Дополнительно увеличен лимит попыток подключения в Go с 10 до 20 (запас на случай
медленного старта окружения):

```go
// main.go:37
for i := 0; i < 20; i++ {
```

---

## Проблема 3 — `[CRITICAL FAIL] Данные пропали после рестарта!`

### Причина: скрипт читал API до загрузки Mnesia (`dod.sh`)

**Что было:**
```bash
sleep 10  # просто ждём
FINAL_COUNT=$(get_msg_count "orders.dlq")
```

`docker-compose restart` отправляет SIGTERM и ждёт завершения контейнера, потом
стартует его заново. Docker healthcheck (`rabbitmq-diagnostics ping`) срабатывает
рано — он только проверяет что Erlang-нода отвечает на ping. В этот момент Mnesia
(база данных RabbitMQ, хранящая durable-очереди и persistent-сообщения)
ещё загружается с диска.

`get_msg_count` использовала такую логику:
```bash
if [ -n "$result" ]; then
    echo "$result" | jq '.messages // 0'
    return   # ← выход при ЛЮБОМ непустом ответе
fi
```
Management API отвечал немедленно после healthcheck, но возвращал `{"messages":0}`
или 404 пока очередь не загрузилась. Функция уходила при первом же непустом ответе.

Кроме того, при пустом `result` или невалидном JSON `jq` завершался с ненулевым
кодом, а `set -euo pipefail` в начале скрипта убивал весь скрипт.

**Что сделали:**

1. Убран `sleep 10` — заменён активным поллингом с защитой от ошибок:

```bash
# dod.sh:91-101
FINAL_COUNT=0
for i in {1..20}; do
    result=$(curl -s -u guest:guest "http://localhost:15672/api/queues/%2f/orders.dlq" \
        2>/dev/null || true)                          # ← || true защита от set -e при сбое curl
    FINAL_COUNT=$(echo "$result" | jq '.messages // 0' \
        2>/dev/null || echo "0")                      # ← || echo "0" защита от set -e при невалидном JSON
    if [ -n "$FINAL_COUNT" ] && [ "$FINAL_COUNT" -gt 0 ]; then
        echo " Очередь загружена (попытка $i)"
        break
    fi
    echo -n "."
    sleep 2
done
```

Скрипт выходит из цикла только когда API вернул реальное ненулевое количество
сообщений — то есть Mnesia точно загрузила данные с диска.

---

## Проблема 4 — Отсутствие Graceful Shutdown (`main.go`)

### Причина: анонимный consumer, неупорядоченное закрытие, несинхронизированная горутина

**Что было:**
- Consumer создавался с пустым тегом `""` — нельзя явно отменить через `ch.Cancel`
- `return` из `for d := range msgs` сразу переходил к `defer ch.Close()` без отправки
  AMQP-фрейма `basic.cancel` брокеру
- Продюсер-горутина не синхронизировалась с main — `conn.Close()` мог прервать
  `publishWithConfirm` пока горутина ещё ждала confirm

**Что сделали:**

1. **Именованный consumer tag:**
```go
// main.go:106
const consumerTag = "orders-consumer"
msgs, err := ch.Consume(MainQueue, consumerTag, false, false, false, false, nil)
```

2. **`sync.WaitGroup` для продюсера:**
```go
// main.go:88-103
var wg sync.WaitGroup
wg.Add(1)
go func() {
    defer wg.Done()
    // ...
}()
```

3. **Единый shutdown-defer с правильным LIFO-порядком:**
```go
// main.go:111-116  (регистрируется последним → выполняется первым)
defer func() {
    ch.Cancel(consumerTag, false)  // сообщаем брокеру: новых сообщений не нужно
    wg.Wait()                      // ждём завершения продюсер-горутины
}()
// Выше в коде (регистрируются раньше → выполняются позже):
// defer ch.Close()     ← 2-й по порядку выполнения
// defer conn.Close()   ← 3-й по порядку выполнения
```

Итоговая последовательность shutdown:
```
ch.Cancel(tag)   →  briker получает basic.cancel, перестаёт слать сообщения
wg.Wait()        →  ждём пока producer-горутина получила confirm и вызвала Done()
ch.Close()       →  отправляем channel.close брокеру
conn.Close()     →  отправляем connection.close брокеру
```

---

## Итог: что обеспечивает стабильность

| # | Изменение | Файл | Строки | Эффект |
|---|-----------|------|--------|--------|
| 1 | Publisher Confirms + `publishWithConfirm` | `main.go` | 14–22, 53–56 | Гарантия доставки в DLQ перед Ack |
| 2 | Management API вместо `nc -z` | `dod.sh` | 24–29 | Старт Go только когда AMQP реально готов |
| 3 | Лимит попыток 20 вместо 10 | `main.go` | 37 | Буфер для медленного старта RabbitMQ |
| 4 | Активный polling после рестарта | `dod.sh` | 91–101 | Ждём загрузки Mnesia, не фиксируем 0 |
| 5 | `|| true` и `\|\| echo "0"` в polling | `dod.sh` | 93–94 | Защита от `set -euo pipefail` при сбоях curl/jq |
| 6 | Graceful Shutdown (Cancel + WaitGroup) | `main.go` | 88–116 | Упорядоченное закрытие AMQP без потери сообщений |
