.PHONY: up down clean logs test test-integration lint typecheck fmt migrate revision demo

# Профиль demo добавляет webhook-sink: без него демо-вебхуки некуда доставлять
up:
	docker compose --profile demo up --build -d

# Останавливает контейнеры, СОХРАНЯЯ данные (volumes)
down:
	docker compose --profile demo down

# Полная зачистка вместе с volumes (нужна, например, при смене RETRY_DELAYS_SECONDS)
clean:
	docker compose --profile demo down -v

logs:
	docker compose logs -f api consumer

test:
	uv run pytest

# Порты хоста для интеграционных тестов (совпадают с *_HOST_PORT из .env)
PG_PORT ?= 5432
RABBIT_PORT ?= 5672

# Самодостаточный запуск: поднимает инфраструктуру и гонит тесты с хоста.
# Тесты сами создают отдельную БД payments_test — данные сервиса не трогаются.
# api/consumer останавливаются: тесту топологии нужен эксклюзивный доступ
# к payments.new (поднять обратно — make up).
test-integration:
	docker compose up -d --wait postgres rabbitmq
	docker compose stop api consumer
	DATABASE_URL=postgresql+asyncpg://app:app@localhost:$(PG_PORT)/payments \
	RABBITMQ_URL=amqp://guest:guest@localhost:$(RABBIT_PORT)/ \
	uv run pytest -m integration --no-header

lint:
	uv run ruff check . && uv run ruff format --check .

typecheck:
	uv run mypy

fmt:
	uv run ruff format . && uv run ruff check --fix .

migrate:
	docker compose run --rm migrations

revision:
	uv run alembic revision --autogenerate -m "$(m)"

API ?= http://localhost:8000
KEY ?= supersecret

demo:
	@key="demo-$$(date +%s)"; \
	echo "== создание платежа (Idempotency-Key: $$key) =="; \
	resp=$$(curl -s -X POST $(API)/api/v1/payments \
	  -H "X-API-Key: $(KEY)" -H "Idempotency-Key: $$key" -H 'Content-Type: application/json' \
	  -d '{"amount":"100.00","currency":"USD","description":"demo","metadata":{"order":1},"webhook_url":"http://webhook-sink:8080/webhook"}'); \
	echo "$$resp" | python3 -m json.tool; \
	pid=$$(echo "$$resp" | python3 -c 'import sys,json; print(json.load(sys.stdin)["payment_id"])'); \
	echo "== повтор с тем же Idempotency-Key (тот же payment_id) =="; \
	curl -s -X POST $(API)/api/v1/payments \
	  -H "X-API-Key: $(KEY)" -H "Idempotency-Key: $$key" -H 'Content-Type: application/json' \
	  -d '{"amount":"100.00","currency":"USD","description":"demo","metadata":{"order":1},"webhook_url":"http://webhook-sink:8080/webhook"}' | python3 -m json.tool; \
	echo "== GET /api/v1/payments/$$pid =="; \
	curl -s $(API)/api/v1/payments/$$pid -H "X-API-Key: $(KEY)" | python3 -m json.tool; \
	echo "== обработку смотрите в: docker compose logs -f consumer webhook-sink =="
