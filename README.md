# Payment Processing Service

Асинхронный сервис обработки платежей. Принимает запросы на оплату, эмулирует работу платёжного шлюза и уведомляет клиента о результате через webhook. Реальные списания не выполняются.

Стек: Python 3.12, FastAPI, Pydantic v2, SQLAlchemy 2.0 (async), PostgreSQL, RabbitMQ (FastStream), Alembic, Docker Compose.

## Запуск

Требуется Docker с Compose v2.

```bash
cp .env.example .env
# PowerShell: Copy-Item .env.example .env
docker compose up --build -d --wait
```

Миграции применяются автоматически перед запуском API и consumer. API доступен на `http://localhost:8000`, интерфейс RabbitMQ — на `http://localhost:15672` (учётные данные из `.env`). Пример конфигурации предназначен для локального запуска.

```bash
curl -H 'X-API-Key: local-development-key-change-me' http://localhost:8000/health
docker compose logs -f api consumer
docker compose down
```

## API

Все эндпоинты требуют заголовок `X-API-Key`. В примерах используется ключ из `.env.example`.

### Создание платежа

`POST /api/v1/payments`

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H 'X-API-Key: local-development-key-change-me' \
  -H 'Idempotency-Key: order-42' \
  -H 'Content-Type: application/json' \
  -d '{"amount":"1250.00","currency":"RUB","description":"Оплата заказа 42","metadata":{"order_id":42},"webhook_url":"https://example.com/webhook"}'
```

Ответ `202 Accepted`:

```json
{
  "payment_id": "4e8bcfe5-7a2c-4a98-a32b-0512fc5e4d7b",
  "status": "pending",
  "created_at": "2026-12-08T12:00:00Z"
}
```

Сумма должна быть положительной, с точностью до двух знаков после запятой. Валюты: RUB, USD, EUR. Заголовок `Idempotency-Key` обязателен. Повторный запрос с тем же ключом и данными возвращает существующий платёж; при изменении данных — `409 Conflict`.

### Получение платежа

`GET /api/v1/payments/{payment_id}`

```bash
curl -H 'X-API-Key: local-development-key-change-me' \
  http://localhost:8000/api/v1/payments/4e8bcfe5-7a2c-4a98-a32b-0512fc5e4d7b
```

Ответ `200 OK` содержит данные платежа, его статус и даты создания и обработки. Основные ошибки: `401` — ошибка авторизации, `404` — платёж не найден, `422` — ошибка валидации, `503` — недоступность БД.

### Webhook

После обработки платежа сервис отправляет POST на `webhook_url`:

```json
{
  "payment_id": "4e8bcfe5-7a2c-4a98-a32b-0512fc5e4d7b",
  "status": "succeeded",
  "amount": "1250.00",
  "currency": "RUB",
  "processed_at": "2026-12-08T12:00:04Z"
}
```

Успешная доставка — ответ `2xx`. При повторных попытках сохраняется идентификатор `X-Webhook-Event-Id`.

Для проверки замените `example.com` на доступный адрес получателя. Обращения к непубличным сетевым адресам и переходы по редиректам запрещены по умолчанию. Локальные адреса можно разрешить через `ALLOW_PRIVATE_WEBHOOKS=true` в изолированном тестовом окружении.

## Архитектура

Операции с БД вынесены в репозитории, бизнес-логика — в сервисный слой.

1. Платёж и событие Outbox создаются в одной транзакции. Уникальное ограничение на ключ идемпотентности защищает от дублей при конкурентных запросах.
2. Publisher захватывает записи через `FOR UPDATE SKIP LOCKED` и публикует persistent-сообщения с `mandatory=True` и publisher confirms. Событие отмечается опубликованным только после подтверждения брокера.
3. Consumer резервирует платёж в короткой транзакции и эмулирует шлюз вне неё (2–5 секунд, 90% успеха). Результат и запись `webhook_deliveries` сохраняются атомарно.
4. Webhook отправляется вне транзакции. Повторные попытки выполняет фоновый цикл того же consumer-процесса.

Счётчик попыток хранится в БД. Резервирование имеет ограниченный срок действия (lease), что позволяет восстанавливать незавершённые попытки после сбоя. Prefetch — 16, параллелизм доставки webhook — 8.

### Retry и DLQ

| Очередь | Назначение |
| --- | --- |
| `payments.new` | Обработка платежей |
| `payments.retry.1` | Повтор через 1 с |
| `payments.retry.2` | Повтор через 2 с |
| `payments.dlq` | Необработанные сообщения |

При технической ошибке предусмотрены три попытки (первая и два повтора). События retry и DLQ сохраняются через Outbox, возврат из retry-очередей происходит по TTL. После исчерпания попыток платёж получает статус `failed`, сообщение направляется в DLQ. Отказ шлюза — конечный `failed`, без повторной обработки.

Для webhook предусмотрены три попытки с задержками 1 и 2 секунды. При окончательной ошибке доставка отмечается `dead_at`, статус платежа не меняется.

Модель доставки — at-least-once. Consumer защищён от повторной обработки платежа; получатель webhook должен учитывать идентификатор уведомления.

## Структура проекта

```text
payment_service/
  api.py             HTTP API
  schemas.py         схемы Pydantic
  models.py          модели SQLAlchemy
  repositories/      операции с БД
  services.py        бизнес-логика
  broker.py          конфигурация RabbitMQ
  worker.py          consumer и фоновые задачи
  config.py, db.py   настройки и соединения
  queues.py          имена очередей
  webhook_urls.py    проверка адресов webhook
migrations/          миграции Alembic
tests/               тесты
```

## Тестирование

Модульные тесты (Python 3.12):

```bash
python -m pip install -e '.[test]'
python -m pytest -m 'not integration and not e2e' -q
```

Интеграционные и сквозные тесты запускаются в отдельном Compose-окружении. Перед запуском создайте `.env` и освободите порты 8000 и 15672.

```bash
export ALLOW_PRIVATE_WEBHOOKS=true
# PowerShell: $env:ALLOW_PRIVATE_WEBHOOKS = "true"
docker compose -p payment-check up --build -d --wait
docker compose -p payment-check --profile test run --rm --build -e RUN_E2E=1 tests
docker compose -p payment-check down -v
```

Последняя команда удаляет данные только тестового окружения. После тестирования сбросьте переменную `ALLOW_PRIVATE_WEBHOOKS`.

Проверяются API, конкурентная идемпотентность, Outbox, retry, DLQ и доставка webhook. Сквозные тесты используют локальный HTTP-приёмник; внешние сервисы не требуются.
