# async-event-worker

[![CI](https://github.com/ptkguedes/async-event-worker/actions/workflows/ci.yml/badge.svg)](https://github.com/ptkguedes/async-event-worker/actions/workflows/ci.yml)

An event-driven backend in **Python 3.12**: a **FastAPI publisher** that answers `202 Accepted` immediately, and a **RabbitMQ worker** that processes messages in the background and stores results in **PostgreSQL**. Retry, dead-lettering, and idempotency are properties of the messaging design, not of a loop in application code.

The worker simulates the business step. What the project demonstrates is delivery and failure handling.

> Documentação completa em português: [README.pt-BR.md](README.pt-BR.md).

## What it does

The API validates the payload, publishes to `tasks.exchange`, and returns a `task_id`. It runs no business logic. On failure the worker calls `nack(requeue=False)`. RabbitMQ's native dead-lettering moves the message to the retry queue, which holds it for a 10-second TTL and routes it back. `TASK_MAX_RETRIES=3` means 3 retries, so 4 processing attempts in total. After that the worker publishes to `dlx_tasks`, which is terminal by design.

## Messaging patterns

| Pattern | Where it lives | What it guarantees |
|---|---|---|
| **TTL-based retry** | `tasks.retry` queue, `x-message-ttl` = `RETRY_TTL_MS` (10s) | Delay and redelivery come from the broker. `app/worker/retry.py` only reads the `x-death` header. |
| **Dead-letter queue** | `tasks.dlx.exchange` → `dlx_tasks` | After the retries are spent, the original body is published with failure headers. `dlx_tasks` has no dead-letter exchange, so a dead message cannot re-enter the topology. |
| **Idempotent claim** | `task_id` primary key, one `INSERT ... ON CONFLICT` | The worker claims a task in a single atomic statement. There is no read-then-write window. A live claim is a 15s lease. |
| **Fencing** | `claim_id` (UUID, migration `0003`) | A stale worker cannot overwrite a newer claim's result. Final writes match `claim_id` and `status = PROCESSING`. |

The lease has to cover the worst-case database I/O, not the simulated processing delay: `CLAIM_LEASE_SECONDS` (15s) is greater than `DB_CONNECT_TIMEOUT_SECONDS + DB_STATEMENT_TIMEOUT_MS/1000` (3s + 5s). If the database is down while a failure is being recorded, the message is still `nack`ed or dead-lettered. It is not left unacked.

Detail, including the claim SQL and the retry-count table: [docs/messaging.md](docs/messaging.md).

## Stack

Python 3.12 (`python:3.12-slim`, requires `>=3.12,<3.13`) · FastAPI · aio-pika · RabbitMQ 4.3 · SQLAlchemy 2.0 async · PostgreSQL 17 · Alembic · Docker Compose · pytest · ruff

## Run it

```bash
cp .env.example .env          # optional: the Compose defaults already work for local dev
docker compose up -d --build  # or: make up
```

```bash
curl -s -X POST localhost:8000/api/v1/tasks \
  -H "content-type: application/json" \
  -d '{"event_type":"order.created","payload":{"order_id":42}}'
```

| Surface | URL | Local credentials |
|---|---|---|
| OpenAPI | http://localhost:8000/docs | — |
| Health | http://localhost:8000/health | — |
| RabbitMQ management | http://localhost:15672 | `guest` / `guest` |
| PostgreSQL | `localhost:5432`, database `async_event_worker` | `app` / `app` |

Those passwords are the Compose defaults (`${VAR:-default}` only). They are for local development.

### See a message reach the dead-letter queue

`payload.force_failure: true` makes `simulate_processing` raise `TaskProcessingError` on every attempt.

```bash
curl -s -X POST localhost:8000/api/v1/tasks \
  -H "content-type: application/json" \
  -d '{"event_type":"demo.fail","payload":{"force_failure":true}}'

docker compose logs -f worker
# 3 "task rejected for retry" lines (retry_count 0, 1, 2), about 10s apart,
# then "task moved to dead letter queue"

docker compose exec rabbitmq rabbitmqctl list_queues name messages   # or: make dlq
```

About 30 seconds later, `dlx_tasks` has 1 message and `tasks` / `tasks.retry` are empty. The database row is `FAILED` with `attempts = 4`. The management UI **Get messages** view shows the original body plus `x-retry-count: 3`, `x-attempts: 4`, `x-failure-reason`, `x-original-exchange`, `x-original-routing-key`, and `x-failed-at`.

### Replay the dead-letter queue

`dlx_tasks` has no dead-letter exchange, so nothing in the topology moves a parked message back to `tasks`. Replay is a separate command:

```bash
docker compose exec api python -m app.worker.replay --dry-run
docker compose exec api python -m app.worker.replay --max-messages 100
# same thing: make replay-dlq args="--dry-run"
```

The command drains `dlx_tasks` into a `collections.deque` and republishes to `tasks.exchange` (routing key `tasks.process`) with `popleft`, so the oldest dead message is the first one back on the work queue. Each republish increments the `x-dlq-replay-count` header. The worker copies that header the next time it dead-letters the message, and once the count reaches `DLQ_REPLAY_MAX_ATTEMPTS` (default 3) the command leaves the message on `dlx_tasks` and logs `dlq message parked`. A poison payload cannot cycle forever. `--dry-run` builds the same plan and puts every message back. `--max-messages` stops the drain early; anything that was not pulled stays on the DLQ.

The deque is the FIFO because `append` and `popleft` are O(1). Taking from the front of a list with `list.pop(0)` shifts every remaining item, which is O(n) per message and O(n²) across the batch. Messages that go back to the DLQ are returned newest-first (`pop` on the right, also O(1)): `nack(requeue=True)` inserts at the head, and returning them in reverse restores the original order.

The republished message does not carry `x-death`, so the worker starts a fresh retry budget. The row is still `FAILED`, which the claim treats as available. Outside Compose, set `RABBITMQ_HOST=localhost` so `Settings` can reach the broker.

API examples, the four containers, and the Makefile: [docs/running.md](docs/running.md).

## Tests and CI

```bash
python3.12 -m venv .venv && .venv/bin/python -m pip install -e ".[dev]"

python -m pytest -q                 # unit tests only; no Postgres or RabbitMQ
python -m pytest -m integration -q  # needs both services (docker compose up -d postgres rabbitmq)
python -m pytest -m '' -q           # both suites
python -m ruff check .              # or: make lint
```

`pyproject.toml` sets `addopts` to `-m 'not integration'`, so a plain `pytest` run stays on the unit suite. The same commands are `make test`, `make test-integration`, `make test-all`, and `make lint`.

**95 test functions, 111 collected cases.** Two unit tests in `tests/unit/test_retry_policy.py` are parametrized (8 `x-death` header cases and 5 `decide` cases) and one in `tests/unit/test_dlq_replay.py` (6 `x-dlq-replay-count` cases), which is why collection is larger than the function count.

| Suite | Functions | Collected | Services |
|---|---|---|---|
| Unit (`tests/unit`, 10 modules) | 85 | 101 | none (in-memory fakes) |
| Integration (`tests/integration`, 4 modules) | 10 | 10 | PostgreSQL and RabbitMQ |
| Total | 95 | 111 | |

[GitHub Actions](.github/workflows/ci.yml) runs on every push and pull request: `ruff check`, the unit suite, and the integration suite. Integration runs against service containers (`postgres:17-alpine` and `rabbitmq:4.3-management-alpine`), not against Docker Compose. The job fails if those tests are skipped. Locally, the integration suite skips with an explanatory message when either service does not answer within 5 seconds.

What each file proves: [docs/testing.md](docs/testing.md).

## Limits

- No authentication and no rate limiting. This is a portfolio project, not a production system.
- Processing is simulated (`PROCESSING_DELAY_SECONDS`, default 0.5s). The interesting part is how a message is delivered, retried, and parked.
- Queue arguments are immutable in RabbitMQ. Changing `RETRY_TTL_MS` on a queue that already exists fails with `PRECONDITION_FAILED (406)` until the broker volume is recreated (`make reset-broker`).

## License

[MIT](LICENSE). Copyright 2026 Patrick Guedes de Melo.

## Read next

- [Architecture](docs/architecture.md) — components, layout, message flow
- [Messaging](docs/messaging.md) — topology, retry counting, claim, fencing, database timeouts
- [Running](docs/running.md) — Compose, API, dead-letter recipe, Makefile
- [Configuration](docs/configuration.md) — environment variables
- [Testing](docs/testing.md) — unit and integration suites
- [Operations](docs/operations.md) — durability, credentials, migrations, queue-argument trap
- [Português](README.pt-BR.md)
