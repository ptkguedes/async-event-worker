# Architecture

[Back to the README](../README.md). Portuguese write-up: [README.pt-BR.md](../README.pt-BR.md).

The API does not run business logic. It validates the payload, publishes the message, and returns `task_id` at once. The worker, in another process, does the work.

| Component | Responsibility |
|---|---|
| `app/api` (FastAPI) | Validates with Pydantic, publishes to `tasks.exchange`, and answers `202` with `task_id`. Also serves `GET /api/v1/tasks/{task_id}` and `GET /health`. |
| `app/worker` (consumer) | Consumes the `tasks` queue with manual ack, simulates processing, writes the result to Postgres, and chooses retry or the dead-letter exchange. |
| `app/core` | Single configuration (`config.py`), single topology (`topology.py`), connection and publisher (`broker.py`), JSON logging, constants, and exceptions. |
| `app/db` | `Task` model (SQLAlchemy 2.0 declarative), async session, and the repository that owns the idempotent claim. |
| RabbitMQ | Transport, delay between retries (via TTL), and native dead-lettering. |
| PostgreSQL | Task state and result. The `task_id` primary key is what makes the claim idempotent. |

## Layout

```
app/
  api/       main.py, deps.py, schemas.py, v1/tasks.py, v1/health.py
  worker/    main.py (entrypoint + callback), handlers.py, retry.py, replay.py
  core/      config.py, topology.py, broker.py, logging.py, constants.py, exceptions.py
  db/        base.py, models.py, session.py, repository.py
alembic/     env.py (async) + versions/0001_create_tasks_table.py,
             versions/0002_add_claimed_at_to_tasks.py,
             versions/0003_add_claim_id_to_tasks.py
tests/
  unit/          10 modules, no external service (in-memory fakes)
  integration/   conftest.py + success, idempotency, DLX, and timeout flows
```

## Message flow

```mermaid
flowchart LR
    client([HTTP client])
    api["FastAPI<br/>POST /api/v1/tasks<br/>202 Accepted"]
    tx{{"tasks.exchange<br/>(direct, durable)"}}
    tq[["queue tasks"]]
    worker["Worker<br/>manual ack"]
    db[("PostgreSQL<br/>tasks table")]
    rx{{"tasks.retry.exchange<br/>(native DLX of tasks)"}}
    rq[["queue tasks.retry<br/>x-message-ttl = 10000ms"]]
    dx{{"tasks.dlx.exchange"}}
    dq[["queue dlx_tasks<br/>(terminal)"]]

    client -->|"event_type + payload"| api
    api -->|"publish PERSISTENT<br/>rk: tasks.process"| tx
    tx --> tq
    tq -->|"deliver"| worker
    worker -->|"success: ack<br/>status COMPLETED + result"| db
    worker -.->|"failure: nack requeue=false<br/>status FAILED"| rx
    rx --> rq
    rq -.->|"TTL expiry<br/>rk: tasks.process"| tx
    worker ==>|"retries exhausted:<br/>publish + ack original"| dx
    dx ==> dq
```

Solid line: happy path. Dashed line: retry. Thick line: dead letter.

Both the API and the worker call `declare_topology()` at startup, so the two processes cannot drift. Every name and TTL comes from `Settings` in `app/core/config.py`. The spec itself is in [messaging](messaging.md).
