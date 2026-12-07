# Running

[Back to the README](../README.md). Variable reference: [configuration](configuration.md).

## Docker Compose

```bash
cp .env.example .env     # optional: the defaults already work for local dev
docker compose up -d --build   # or: make up
docker compose ps        # or: make ps
```

`make up` is `docker compose up -d --build`. A plain `docker compose up -d` also starts the stack, using images that are already built.

The four containers:

| Service | Image | Host ports | Notes |
|---|---|---|---|
| `postgres` | `postgres:17-alpine` | `5432` | volume `pgdata`, healthcheck `pg_isready` |
| `rabbitmq` | `rabbitmq:4.3-management-alpine` | `5672` (AMQP), `15672` (UI) | volume `rabbitmqdata`, healthcheck `rabbitmq-diagnostics` |
| `api` | local build (`python:3.12-slim`) | `8000` | starts after the other two are healthy |
| `worker` | same local image | — | `restart: unless-stopped`, `stop_grace_period: 20s` |

**Migrations.** The `api` service command runs `alembic upgrade head` before uvicorn, so bringing Compose up already applies the schema. To run it by hand:

```bash
docker compose exec api alembic upgrade head     # or: make migrate
```

Useful addresses:

- API: <http://localhost:8000> (docs at `/docs`)
- RabbitMQ management: <http://localhost:15672> (default user/password `guest` / `guest`)
- PostgreSQL: `localhost:5432` (`app` / `app`, database `async_event_worker`)

## API

### `POST /api/v1/tasks` — publish an event (`202 Accepted`)

```bash
curl -i -X POST localhost:8000/api/v1/tasks \
  -H "content-type: application/json" \
  -d '{"event_type":"order.created","payload":{"order_id":42}}'
```

```http
HTTP/1.1 202 Accepted
```

The body below is the shape of `TaskAcceptedResponse`. The `task_id` and `accepted_at` values are examples, not a fixed response.

```json
{
  "task_id": "9f1c5b1e-6f0a-4a3b-8f2e-1d9f0b8c7a65",
  "status": "PENDING",
  "accepted_at": "2024-05-01T12:00:00.000000+00:00"
}
```

The API generates `task_id`, but the client may send one. That is the end-to-end idempotency key: resending the same request does not create a second task.

```bash
curl -s -X POST localhost:8000/api/v1/tasks \
  -H "content-type: application/json" \
  -d '{"task_id":"11111111-1111-1111-1111-111111111111","event_type":"order.created","payload":{"order_id":42}}'
```

### `GET /api/v1/tasks/{task_id}` — read the result

```bash
curl -s localhost:8000/api/v1/tasks/11111111-1111-1111-1111-111111111111
```

Example of a completed row (`TaskResponse`). Timestamps and the echoed payload depend on the run.

```json
{
  "task_id": "11111111-1111-1111-1111-111111111111",
  "event_type": "order.created",
  "payload": {"order_id": 42},
  "status": "COMPLETED",
  "attempts": 1,
  "result": {"processed_at": "2024-05-01T12:00:00.123456+00:00", "event_type": "order.created", "echo": {"order_id": 42}},
  "error": null,
  "created_at": "2024-05-01T12:00:00.000000+00:00",
  "updated_at": "2024-05-01T12:00:00.500000+00:00"
}
```

The route answers `404` with `detail: "task not found"` when the `task_id` does not exist, including the gap between the `202` and the worker claiming the task. The `202` response is not a database row.

### `GET /health`

```bash
curl -s localhost:8000/health
```

```json
{"status": "ok", "database": "ok", "broker": "ok"}
```

When the database or the broker does not answer, the status code is `503`. The top-level `status` is `degraded`, and the failing component is `error`.

## Recipe: watch a message land in `dlx_tasks`

A payload with `"force_failure": true` makes `simulate_processing` raise `TaskProcessingError` on every attempt. That is the deliberate trigger for the failure path, without changing code.

```bash
# 1) publish the doomed task
curl -s -X POST localhost:8000/api/v1/tasks \
  -H "content-type: application/json" \
  -d '{"event_type":"demo.fail","payload":{"force_failure":true}}'

# 2) follow the worker: 3 "task rejected for retry" lines (retry_count 0, 1, 2),
#    about 10s apart (the x-message-ttl), then "task moved to dead letter queue"
docker compose logs -f worker     # or: make logs

# 3) check the queues (about 30s later): dlx_tasks = 1, tasks = 0, tasks.retry = 0
docker compose exec rabbitmq rabbitmqctl list_queues name messages     # or: make dlq
```

In the UI at <http://localhost:15672> (`guest` / `guest`), **Queues** → `dlx_tasks` → **Get messages** shows the original body and the headers `x-retry-count: 3`, `x-attempts: 4`, `x-failure-reason`, `x-original-exchange`, `x-original-routing-key`, and `x-failed-at`.

The matching database row is `FAILED` with `attempts = 4`:

```bash
docker compose exec postgres psql -U app -d async_event_worker \
  -c "select task_id, status, attempts, error from tasks order by updated_at desc limit 1;"
```

## Replay `dlx_tasks`

Nothing in the topology moves a dead message back to `tasks`. Replay is explicit:

```bash
docker compose exec api python -m app.worker.replay --dry-run
docker compose exec api python -m app.worker.replay --max-messages 100
# or: make replay-dlq args="--dry-run"
```

The command drains the DLQ into a `collections.deque` and republishes with `popleft` (FIFO, O(1); `list.pop(0)` is O(n)). `x-dlq-replay-count` stops a message after `DLQ_REPLAY_MAX_ATTEMPTS` (default 3). How it works, including why the deque is returned newest-first on the way back, is in the README section **Replay the dead-letter queue**.

## Makefile

`make` may be missing on the host (Windows, for example). The right-hand column is the same command.

| Target | Equivalent command |
|---|---|
| `make up` | `docker compose up -d --build` |
| `make down` | `docker compose down` |
| `make ps` | `docker compose ps` |
| `make logs` | `docker compose logs -f` |
| `make migrate` | `docker compose exec api alembic upgrade head` |
| `make revision m="msg"` | `docker compose exec api alembic revision --autogenerate -m "msg"` |
| `make test` | `python -m pytest -q` |
| `make test-integration` | `python -m pytest -m integration -q` |
| `make test-all` | `python -m pytest -m '' -q` |
| `make lint` | `python -m ruff check .` |
| `make fmt` | `python -m ruff format . && python -m ruff check . --fix` |
| `make reset-broker` | `docker compose rm -sf rabbitmq`, then delete the `rabbitmqdata` volume |
| `make dlq` | `docker compose exec rabbitmq rabbitmqctl list_queues name messages` |
| `make replay-dlq` | `docker compose exec api python -m app.worker.replay` (pass `args="--dry-run"`) |
| `make shell` | `docker compose exec api bash` |

`make reset-broker` removes the RabbitMQ container and any volume whose name contains `rabbitmqdata`. It is required after a queue-argument change. See [operations](operations.md).
