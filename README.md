# Payment Service — асинхронный сервис процессинга платежей

Сервис принимает платежи, обрабатывает их асинхронно через эмуляцию платёжного
шлюза и уведомляет клиента по webhook. Доставку обеспечивают transactional
outbox, идемпотентность по `Idempotency-Key`, повторные попытки с
экспоненциальной задержкой и dead letter queue.

Стек: FastAPI, Pydantic v2, SQLAlchemy 2.0 (async), PostgreSQL, RabbitMQ
(FastStream), Alembic, Docker Compose, uv.

## Архитектура

1. `POST /api/v1/payments`: API пишет платёж и outbox-событие `payment.created`
   в одной транзакции БД.
2. Relay (фоновая задача внутри API-процесса) забирает pending-строки outbox
   через `SELECT ... FOR UPDATE SKIP LOCKED` и публикует их в exchange
   `payments`.
3. Consumer читает `payments.new`, эмулирует платёжный шлюз (2-5с, 90% успех /
   10% отказ), обновляет статус и отправляет webhook.
4. При ошибке отправки сообщение уходит в `payments.new.retry.{1,2,3}`
   (TTL 2/4/8с) и возвращается в обработку; после 3 попыток — в DLQ.

**Outbox.** `POST /payments` пишет платёж и событие в одной транзакции, поэтому
событие не теряется и не появляется без платежа. Relay публикует pending-строки
с publisher confirms и помечает их `published` только после подтверждения
брокера. Если публикация падает, батч откатывается и строки уйдут на следующем
тике.

**At-least-once.** Дубликаты возможны (повтор батча после сбоя, передоставка
сообщений), их гасит идемпотентный consumer. Статус переходит из `pending` в
`succeeded`/`failed` одним CAS-апдейтом, а отдельный признак
`webhook_delivered_at` отделяет отправку webhook от обработки платежа.
Передоставка возобновляет обработку с той фазы, на которой она прервалась;
шлюз повторно не вызывается. Webhook может прийти дважды, поэтому получатель
должен дедуплицировать по `payment_id` и `status`.

## Быстрый старт

```bash
cp .env.example .env
make up          # = docker compose --profile demo up --build -d
make demo        # создаёт платёж и повторяет тот же запрос (идемпотентность)
make logs        # логи api и consumer
```

| Что | Где |
|---|---|
| API | http://localhost:8000 |
| Swagger | http://localhost:8000/docs |
| RabbitMQ management UI | http://localhost:15672 (guest/guest) |
| Webhook sink (профиль demo) | http://localhost:8080 |

Профиль `demo` добавляет контейнер `webhook-sink` — приёмник webhook'ов для
наблюдения за циклом. Без него (`docker compose up`) топология ровно из ТЗ
(postgres, rabbitmq, api, consumer плюс одноразовый `migrations`), но
демо-вебхуки будет некуда доставлять, и сообщения через ретраи уедут в DLQ.

При конфликте портов поменяйте `*_HOST_PORT` в `.env` (см. `.env.example`).

## Примеры запросов

Все эндпоинты ТЗ требуют `X-API-Key` (значение — `API_KEY` из `.env`).

```bash
# создать платёж, ответ 202 Accepted
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H 'X-API-Key: supersecret' \
  -H 'Idempotency-Key: order-42' \
  -H 'Content-Type: application/json' \
  -d '{
    "amount": "100.00",
    "currency": "USD",
    "description": "Order #42",
    "metadata": {"order_id": 42},
    "webhook_url": "http://webhook-sink:8080/webhook"
  }'
# {"payment_id":"...","status":"pending","created_at":"..."}

# повтор с тем же Idempotency-Key и телом: 202 и тот же payment_id,
# второй платёж не создаётся
# тот же ключ, но другое тело: 422
# без Idempotency-Key: 422; без X-API-Key или с неверным ключом: 401

# информация о платеже
curl -s http://localhost:8000/api/v1/payments/<payment_id> \
  -H 'X-API-Key: supersecret'
```

`webhook_url` в примерах указывает на хост внутри сети compose
(`http://webhook-sink:8080/webhook`): consumer шлёт webhook из контейнера,
`localhost` там означал бы сам контейнер consumer.

### Посмотреть, как работает

```bash
docker compose logs -f consumer webhook-sink
```

В логах consumer видны события обработки: `status_committed`, `webhook_sent`,
`retry_scheduled`, `sent_to_dlq`, всегда с `payment_id`.

Ретраи вживую: укажите `webhook_url: "http://webhook-sink:8080/webhook/flaky"` —
приёмник отвечает 500 на первые два вызова, в логах будут два `retry_scheduled`
(2с и 4с) и успешная доставка с третьей попытки.

DLQ вживую: укажите недостижимый `webhook_url` (например
`http://localhost:1/dead`). После 3 ретраев (2/4/8с) сообщение ляжет в
`payments.new.dlq`. Откройте management UI, Queues, `payments.new.dlq`, Get
messages — внутри исходное событие, заголовок `x-retry-count: 3` и брокерный
`x-death` с историей. Платёж при этом останется обработанным
(`succeeded`/`failed`), но без отметки о доставке уведомления.

## Конфигурация

Все настройки задаются переменными окружения (`.env`, см. `.env.example`):

| Переменная | Default | Описание |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://app:app@localhost:5432/payments` | PostgreSQL (в `.env.example` хост `postgres` для compose) |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | RabbitMQ (в `.env.example` хост `rabbitmq`) |
| `API_KEY` | `supersecret` | статический ключ для `X-API-Key` |
| `WEBHOOK_TIMEOUT_SECONDS` | `5.0` | таймаут HTTP-запроса webhook |
| `RETRY_DELAYS_SECONDS` | `[2,4,8]` | задержки ретраев; длина списка = число ретраев |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `1.0` | период поллинга outbox |
| `OUTBOX_BATCH_SIZE` | `10` | размер батча relay |
| `GATEWAY_MIN/MAX_DELAY_SECONDS` | `2.0` / `5.0` | задержка эмуляции шлюза |
| `GATEWAY_SUCCESS_RATE` | `0.9` | доля успешных оплат |

`RETRY_DELAYS_SECONDS` зашивается в `x-message-ttl` retry-очередей, а аргументы
очередей RabbitMQ иммутабельны: смена значений требует удаления очередей
(`make clean` удаляет volumes, или вручную в management UI). Оба сервиса должны
читать один `.env`.

## Design decisions

- «Retry: 3 попытки» реализовано как 3 повторные попытки после первичной (всего
  до 4 исполнений), задержки 2/4/8с по числу retry-очередей. В DLQ сообщение
  попадает после исчерпания этих повторов.
- Механика ретраев на стороне брокера: очереди `payments.new.retry.{1,2,3}` без
  консьюмеров с `x-message-ttl` (2000/4000/8000 мс) и dead-letter обратно в
  exchange `payments`. Счётчик попыток храним в заголовке `x-retry-count`
  (`x-death` не годится: брокер не инкрементирует его при ручном републише).
- Отказ шлюза (10%) — это бизнес-исход (статус `failed`, `processed_at`
  ставится, webhook отправляется), а не ошибка обработки. Ретраи и DLQ только
  для технических сбоев: БД недоступна, webhook не доставлен, неожиданное
  исключение.
- Идемпотентность POST: ключ плюс SHA-256 от нормализованного тела (суммы
  приводятся, `10.5` равно `10.50`). Повтор с тем же телом возвращает тот же
  ответ (202, тот же `payment_id`), с другим телом — 422. Гонка одинаковых
  ключей разрешается уникальным индексом: проигравший ловит 23505, откатывается
  и возвращает платёж победителя. Отсутствие или невалидность `Idempotency-Key`
  дают 422.
- Relay крутится внутри API-процесса (отдельный сервис в compose не плодил).
  SKIP LOCKED делает параллельные relay безопасными. API требует RabbitMQ на
  старте (lifespan), порядок задаётся healthcheck'ами compose.
- Webhook отправляется один раз; повторные попытки обеспечивает message-level
  retry (до 4 доставок: сразу/2/4/8с). Вложенный цикл ретраев внутри consumer'а
  не делается.
- Poison-сообщения (невалидный JSON или схема, неизвестный `payment_id`,
  испорченный `x-retry-count`) уходят в DLQ с первой доставки, минуя ретраи.
- Сбой публикации retry-копии пропагирует: reject отправляет оригинал в DLQ с
  неизрасходованным бюджетом ретраев, без потери сообщения и без зацикливания.
- DLQ никем не консьюмится — это хранилище для разбора: сообщения durable, с
  историей `x-death`. Платёж, чьё сообщение в DLQ, остаётся в финальном статусе
  без отправленного уведомления (или `pending`, если сбой был раньше).
- Auth: оба эндпоинта ТЗ закрыты `X-API-Key` (сравнение за константное время,
  единый 401 для отсутствующего и неверного ключа). `/health` и `/docs`
  оставлены открытыми для удобства проверки.
- Миграции выполняет одноразовый сервис `migrations` (тот же образ,
  `alembic upgrade head`); его сбой блокирует старт api и consumer.
- Enum'ы хранятся как VARCHAR + CHECK, не нативный PG enum: проще миграции, без
  `ALTER TYPE`.
- На проде стоит заменить поллинг outbox на LISTEN/NOTIFY и добавить
  SSRF-проверку `webhook_url`.

## Разработка

```bash
uv sync --all-groups          # окружение
make test                     # юнит-тесты на in-memory SQLite, docker не нужен
make test-integration         # сам поднимает postgres+rabbitmq (и останавливает
                              # api/consumer — тесту топологии нужен эксклюзивный
                              # доступ к payments.new); гонка идемпотентности и
                              # SKIP LOCKED на живом PG, DLX/TTL-цепочка на живом
                              # RabbitMQ. Нестандартные порты:
                              # make test-integration PG_PORT=5433
make lint                     # ruff check + format
make typecheck                # mypy
```

Юнит-тесты используют SQLite in-memory (модели на портативных типах), поэтому
`make test` работает на чистой машине без демонов. SQLite игнорирует
`FOR UPDATE SKIP LOCKED`, так что настоящие блокировки и asyncpg-ветка детекции
unique violation проверяются интеграционным набором.

## Структура проекта

```
src/app/
├── settings.py        # pydantic-settings, конфиг через env
├── db.py              # Base, engine, session_factory
├── models.py          # Payment, OutboxMessage
├── enums.py           # Currency, PaymentStatus, OutboxStatus, GatewayOutcome
├── schemas.py         # API-схемы, PaymentCreatedEvent, WebhookPayload
├── broker.py          # топология RabbitMQ и declare_topology
├── api/               # FastAPI: deps (auth, session), payments, main (lifespan+relay)
├── services/          # create_payment (идемпотентность+outbox), GatewayEmulator
├── outbox/relay.py    # поллинг-цикл: SKIP LOCKED, publish, mark published
├── consumer/          # FastStream: handlers (фазы + retry), webhooks, main
└── webhook_sink.py    # demo-приёмник (профиль demo)
migrations/            # alembic (async), 0001 — payments + outbox
tests/                 # юнит (SQLite, без docker) + integration (PG+RabbitMQ)
```
