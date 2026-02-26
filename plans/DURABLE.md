# План доработок: queue/rabbitmq — надёжность на уровне durable+persistent

Источник опыта: стенд `try-rabbit` (см. `plans/DONE.md`).
Целевой пакет: `git.korputeam.ru/newbackend/adapters/queue/rabbitmq`

Приоритеты: **HIGH** — потеря сообщений | **MEDIUM** — некорректный shutdown | **LOW** — тесты

---

## Проблема 1 — Publisher: нет Publisher Confirms (HIGH)

**Файл**: `publisher.go`

### Что сейчас

```go
// publisher.go:122
err = p.channel.Publish(        // ← устаревший метод без ctx
    p.cfg.Exchange,
    routingKey,
    false, false,
    amqpMsg,
)
```

Два дефекта одновременно:

1. **`channel.Publish` вместо `PublishWithContext`** — игнорирует контекст (таймаут, отмену).

2. **Нет Publisher Confirms** — `channel.Publish` кладёт сообщение в TCP-буфер и
   немедленно возвращает `nil`. Гарантий что брокер получил и записал на диск — нет.
   При `DeliveryMode: Persistent` вызывающий код уверен что сообщение сохранено, хотя
   это не так.

### Где ещё затронуто

Reconnect-блок в `Publish()` (строки 66–76) создаёт новый канал, но не включает
Confirm-режим. Поле `confirms` в структуре отсутствует.

### Требуемые изменения

**`publisher.go`**

1. Добавить поле `confirms <-chan amqp.Confirmation` в struct `Publisher`.

2. При каждом получении нового канала (блок `case <-p.closed:`) включать Confirm-режим:
   ```go
   if err := channel.Confirm(false); err != nil {
       // вернуть ошибку
   }
   p.confirms = channel.NotifyPublish(make(chan amqp.Confirmation, 1))
   ```

3. В `publish()` заменить `p.channel.Publish(...)` на `p.channel.PublishWithContext(ctx, ...)`
   и добавить ожидание confirm после вызова:
   ```go
   if c := <-p.confirms; !c.Ack {
       // вернуть ошибку или залогировать warn
   }
   ```

4. Инициализировать `confirms` в `NewPublisher` в закрытое состояние (аналогично
   текущему `closed`), чтобы первый вызов `Publish` сразу создал канал с confirms.

---

## Проблема 2 — Subscriber: нет confirms при публикации в retry-очередь (HIGH)

**Файл**: `subscriber.go:171`

### Что сейчас

```go
// subscriber.go:163–183
if pubErr := ch.Publish("", s.cfg.RetryQueueName, false, false, msg); pubErr != nil {
    // fallback: Nack(requeue=true)
    ...
    return nil
}
if ackErr := ch.Ack(d.DeliveryTag, false); ackErr != nil {   // ← Ack сразу после Publish
    ...
}
```

`ch.Publish` возвращает `nil` сразу после записи в TCP-буфер.
Затем `ch.Ack` подтверждает оригинальное сообщение как обработанное.
Если RabbitMQ не успел принять сообщение в retry-очередь (сетевой сбой, flush),
оригинальное сообщение теряется — оно уже Ack'd, а в retry его нет.

Fallback `Nack(requeue=true)` срабатывает только при транспортных ошибках
`ch.Publish`, не при broker-side nack.

### Требуемые изменения

**`subscriber.go`**

1. После `ch.Qos(...)` включить Confirm-режим:
   ```go
   if err := ch.Confirm(false); err != nil {
       return errors.Wrap(err, "confirm mode")
   }
   confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
   ```

2. Передать `confirms` в `handleDelivery` (или добавить как поле; функция уже принимает
   `ch *amqp.Channel`, так что проще добавить параметр).

3. В `handleDelivery` после `ch.Publish(retry)` дождаться confirm:
   ```go
   if pubErr := ch.Publish("", s.cfg.RetryQueueName, false, false, msg); pubErr != nil {
       // fallback Nack
       return nil
   }
   if c := <-confirms; !c.Ack {
       // брокер прислал Nack — откатываемся
       ch.Nack(d.DeliveryTag, false, true)
       return nil
   }
   ch.Ack(d.DeliveryTag, false)   // Ack только после broker confirm
   ```

---

## Проблема 3 — MultiSubscriber: нет confirms при публикации в retry-очередь (HIGH)

**Файл**: `multi_subscriber.go:221`

### Что сейчас

```go
// multi_subscriber.go:221
if pubErr := ch.Publish("", h.RetryQueueName, false, false, msg); pubErr != nil {
```

Идентичная проблема с `subscriber.go`. Retry-publish fire-and-forget, Ack сразу после.

### Требуемые изменения

**`multi_subscriber.go`**

Аналогично Проблеме 2:

1. В `connectAndConsume()` после `ch.Qos(...)` включить Confirm-режим и получить `confirms`.

2. Передать `confirms` в `handleDelivery` (добавить параметром, т.к. метод уже принимает `ch`).

3. Ждать confirm перед `ch.Ack`, откатываться через `Nack(requeue=true)` при broker nack.

---

## Проблема 4 — Subscriber: Graceful Shutdown без ch.Cancel (MEDIUM)

**Файл**: `subscriber.go`

### Что сейчас

```go
// subscriber.go:89–122
func (s *Subscriber) listen(ctx context.Context, handler queue.Handler) error {
    ch, err := s.dialer.Channel()
    defer ch.Close()                    // ← сразу закрывает канал

    deliveries, _ := ch.Consume(s.queueName, s.name, ...)

    for {
        select {
        case <-ctx.Done():
            return nil                  // ← выход → defer ch.Close()
        ...
        }
    }
}
```

При отмене контекста:
- `return nil` немедленно запускает `defer ch.Close()`
- AMQP-фрейм `basic.cancel` брокеру **не отправляется**
- Брокер продолжает считать consumer активным до закрытия TCP-соединения
- Если между `ctx.Done()` и `ch.Close()` была in-flight доставка — её судьба
  непредсказуема (канал уже закрывается пока `handleDelivery` могла бы её обработать)

  *Примечание*: `handleDelivery` в Subscriber вызывается синхронно (строка 117),
  поэтому in-flight issue проявляется только если контекст отменяется в момент
  между `<-deliveries` и началом `handleDelivery`. Это узкое окно, но оно есть.

### Требуемые изменения

**`subscriber.go`**

Добавить явную отмену consumer перед закрытием канала. Поскольку `s.name` уже содержит
consumer tag (строка 52–53), достаточно:

```go
// в listen(), после цикла или через defer зарегистрированный ПОСЛЕ defer ch.Close():
defer ch.Cancel(s.name, false)   // регистрируется последним → выполняется первым (LIFO)
defer ch.Close()
```

LIFO-порядок гарантирует: `ch.Cancel` → `ch.Close()`.
Брокер получает `basic.cancel`, перестаёт слать новые доставки, канал закрывается штатно.

---

## Проблема 5 — MultiSubscriber: consumer tags не отменяются при Graceful Shutdown (MEDIUM)

**Файл**: `multi_subscriber.go`

### Что сейчас

```go
// multi_subscriber.go:121–128
consumers := make([]namedConsumer, 0, len(handlers))
for _, h := range handlers {
    tag := uuid.NewString()          // ← tag создаётся
    dels, err := ch.Consume(h.QueueName, tag, ...)
    consumers = append(consumers, namedConsumer{dels, h})
    // tag нигде не сохраняется для последующего Cancel!
}
```

При `ctx.Done()` → `return nil` → `defer cancelFan()` → `defer ch.Close()`:
- `ch.Cancel(tag, false)` не вызывается ни для одного consumer tag
- Брокер не получает `basic.cancel`, не знает что consumer ушёл
- Аналогично Проблеме 4, только умноженное на число очередей

### Требуемые изменения

**`multi_subscriber.go`**

1. Сохранять теги в slice при создании consumers:
   ```go
   type namedConsumer struct {
       tag        string         // ← добавить поле
       deliveries <-chan amqp.Delivery
       handler    QueueHandler
   }
   ```

2. После цикла создания consumers зарегистрировать отмену через defer:
   ```go
   defer func() {
       for _, c := range consumers {
           _ = ch.Cancel(c.tag, false)
       }
   }()
   defer ch.Close()
   ```

   LIFO: Cancel всех tags → ch.Close().

---

## Проблема 6 — Интеграционные тесты: нестабильная проверка готовности (MEDIUM)

**Файл**: `test/suite_test.go:33`

### Что сейчас

```go
WaitingFor: wait.ForListeningPort("5672/tcp"),
```

Проверяет только открытость TCP-порта 5672. Идентично `nc -z localhost 5672` из dod.sh.

RabbitMQ открывает TCP-порт до завершения инициализации AMQP-стека
(аутентификация, virtual hosts, плагины). Тест может начать устанавливать соединение
в это окно и получить `connection reset by peer`.

В dod.sh это привело к `[FAIL]` при каждом втором прогоне, пока не заменили на
проверку Management API (`/api/overview`). В testcontainers эквивалент — ждать
лог-сообщения о полной готовности брокера.

### Требуемые изменения

**`test/suite_test.go`**

Заменить `wait.ForListeningPort` на стратегию по log-сообщению о завершении старта:

```go
WaitingFor: wait.ForLog("Server startup complete"),
```

Это сообщение RabbitMQ пишет в stdout только после того как AMQP-стек полностью
инициализирован. Гарантия аналогична проверке `/api/overview` из dod.sh.

Для дополнительной надёжности можно комбинировать:
```go
WaitingFor: wait.ForAll(
    wait.ForListeningPort("5672/tcp"),
    wait.ForLog("Server startup complete"),
),
```

---

## Сводная таблица изменений

| # | Файл | Строка | Проблема | Приоритет | Суть изменения |
|---|------|--------|----------|-----------|----------------|
| 1a | `publisher.go` | 66–76 | Нет Confirm-режима при создании канала | HIGH | `ch.Confirm(false)` + `NotifyPublish` при каждом reconnect |
| 1b | `publisher.go` | 122 | `ch.Publish` без ctx и без confirm | HIGH | `PublishWithContext` + `<-confirms` после |
| 2 | `subscriber.go` | 89, 171, 180 | Retry publish без confirm → Ack до гарантии брокера | HIGH | Confirm-режим в `listen()`, await confirm перед `ch.Ack` |
| 3 | `multi_subscriber.go` | 104, 221, 230 | То же для MultiSubscriber | HIGH | Аналогично пункту 2 |
| 4 | `subscriber.go` | 94, 109 | `ch.Cancel` не вызывается при shutdown | MEDIUM | `defer ch.Cancel(s.name, false)` перед `defer ch.Close()` |
| 5 | `multi_subscriber.go` | 123, 109 | Consumer tags не сохраняются, не отменяются | MEDIUM | Хранить tags, `defer ch.Cancel(tag)` для каждого |
| 6 | `test/suite_test.go` | 33 | TCP-ready ≠ AMQP-ready в тестах | MEDIUM | `wait.ForLog("Server startup complete")` |

---

## Порядок реализации

1. **Сначала** — Проблемы 2 и 3 (subscriber + multi_subscriber retry confirm): наиболее
   критичны, т.к. затрагивают потерю сообщений в рабочем retry-цикле.

2. **Затем** — Проблема 1 (publisher confirm): важна для любых publish-операций,
   но retry-цикл в subscriber критичнее — там двойная ставка (потеря + phantom ack).

3. **Затем** — Проблемы 4 и 5 (graceful shutdown): корректность протокола, не потеря данных.

4. **Последней** — Проблема 6 (тесты): снижает flakiness CI, не влияет на production.
