#!/bin/bash
set -euo pipefail

# Цвета для вывода
GREEN='\033[0;32m'
RED='\033[0;31m'
NC='\033[0m' # No Color
BLUE='\033[0;34m'

echo -e "${BLUE}>>> Запуск стенда проверки RabbitMQ Durable/Retry/DLQ...${NC}"

# 1. Запуск инфраструктуры
echo "1. Поднимаем Docker..."
docker-compose down
docker-compose up -d --build
echo "Ждем готовности RabbitMQ (healthcheck)..."
# Ждем пока контейнер станет healthy
until docker inspect --format='{{.State.Health.Status}}' rabbitmq_lab 2>/dev/null | grep -q "healthy"; do
    echo -n "."
    sleep 2
done
echo " RabbitMQ готов!"
# Дополнительная пауза для стабилизации AMQP соединения
echo "Финальная проверка AMQP порта..."
for i in {1..10}; do
    if nc -z localhost 5672 2>/dev/null; then
        echo "AMQP порт готов!"
        break
    fi
    echo -n "."
    sleep 1
done
sleep 2

# Функция для получения количества сообщений в очереди через API
get_msg_count() {
    queue_name=$1
    for i in {1..5}; do
        result=$(curl -s -u guest:guest http://localhost:15672/api/queues/%2f/$queue_name 2>/dev/null)
        if [ -n "$result" ]; then
            echo "$result" | jq '.messages // 0'
            return
        fi
        sleep 2
    done
    echo "0"
}

# 2. Запуск приложения Go
echo -e "2. Запускаем Go-приложение для генерации трафика..."
# Запускаем в фоне и сохраняем PID
go run main.go &
GO_PID=$!

echo "Ждем завершения Go-приложения..."
# Ждем завершения процесса с таймаутом
for i in {1..60}; do
    if ! kill -0 $GO_PID 2>/dev/null; then
        echo "Go-приложение завершилось"
        break
    fi
    sleep 1
done
# Даем время на синхронизацию сообщения в DLQ
echo "Ждем 10 секунд для синхронизации..."
sleep 10

# 3. Проверка попадания в DLQ
echo -e "3. Проверяем наличие сообщения в DLQ..."
COUNT=$(get_msg_count "orders.dlq")
echo "Количество сообщений в DLQ: $COUNT"

if [ "$COUNT" -gt 0 ]; then
    echo -e "${GREEN}[OK] Сообщение успешно упало в orders.dlq (Всего: $COUNT)${NC}"
else
    echo -e "${RED}[FAIL] Очередь orders.dlq пуста! Что-то пошло не так.${NC}"
    kill $GO_PID 2>/dev/null || true
    exit 1
fi

# 4. ТЕСТ НА ВЫЖИВАЕМОСТЬ (Перезагрузка)
echo -e "4. ${BLUE}Критический тест: Рестарт контейнера RabbitMQ...${NC}"
docker-compose restart rabbitmq
# docker-compose down
# docker-compose up -d --build
echo "Ждем готовности RabbitMQ после рестарта..."
# Ждем пока контейнер станет healthy
until docker inspect --format='{{.State.Health.Status}}' rabbitmq_lab 2>/dev/null | grep -q "healthy"; do
    echo -n "."
    sleep 2
done
echo " RabbitMQ готов!"
# Даем время на восстановление данных из диска
echo "Ждем 10 секунд для восстановления данных..."
sleep 10

# 5. Финальная проверка после рестарта
echo "5. Проверяем данные после "падения" сервера..."
FINAL_COUNT=$(get_msg_count "orders.dlq")

if [ "$FINAL_COUNT" -eq "$COUNT" ]; then
    echo -e "${GREEN}[SUCCESS] Данные выжили! В DLQ по-прежнему $FINAL_COUNT сообщений.${NC}"
    echo -e "${GREEN}Схема Durable + Persistent работает корректно.${NC}"
else
    echo -e "${RED}[CRITICAL FAIL] Данные пропали после рестарта!${NC}"
    echo "Было: $COUNT, Стало: $FINAL_COUNT"
fi

# Завершение
echo "Чистим процессы..."
kill $GO_PID 2>/dev/null || true
echo "Готово."