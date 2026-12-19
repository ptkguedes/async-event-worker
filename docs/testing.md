# Testing

[Back to the README](../README.md). Commands and the collected counts are in the README section **Tests and CI**.

The suites are split by the `integration` marker.

| Suite | Where | Needs a service? | Command |
|---|---|---|---|
| Unit (default) | `tests/unit` | no (in-memory fakes) | `python -m pytest -q` |
| Integration | `tests/integration` | **yes**: Postgres and RabbitMQ | `python -m pytest -m integration -q` |
| Both | — | yes | `python -m pytest -m '' -q` |

`addopts` in `pyproject.toml` already includes `-m 'not integration'`, so `pytest -q` runs only the unit suite. Passing `-m integration` or `-m ''` on the command line replaces that filter.

The unit suite includes `test_worker_failure_routing.py`, which **injects failure** on the error path: `session_scope` is replaced by a context that raises (Postgres down). The tests show that the message still gets a `nack` (or goes to the DLX on the last hop) and that the persistence error is logged as `failed to persist task failure`.

`test_dlq_replay.py` drives the replay command against an in-memory broker. It checks FIFO order (`popleft`), the `x-dlq-replay-count` cap, dry-run, and `--max-messages`.

## Integration suite

```bash
docker compose up -d postgres rabbitmq
python -m pytest -m integration -q
```

- The tests **skip with an explanatory message** (they do not fail) if Postgres or RabbitMQ does not answer within 5 seconds. CI does the opposite: a skip fails the job, because the workflow provides both services. See `.github/workflows/ci.yml`.
- The `topology_prefix` isolates queues, not the database. The suite runs `TRUNCATE TABLE tasks` before each test on the database pointed at by `TEST_DATABASE_URL`. The default is the same `async_event_worker` database Compose uses. To keep local dev rows, point `TEST_DATABASE_URL` at another database before running integration tests.
- `conftest.py` applies the schema with `alembic upgrade head`, so the migration is exercised for real.
- The test topology uses `topology_prefix="test_"` (`test_tasks`, `test_tasks.retry`, `test_dlx_tasks`) and `RETRY_TTL_MS=500`. Without the prefix, a worker running in Compose would compete with the in-process worker for the same messages.
- Overridable URLs: `TEST_DATABASE_URL` (default `postgresql+asyncpg://app:app@localhost:5432/async_event_worker`) and `TEST_AMQP_URL` (default `amqp://guest:guest@localhost:5672/`). CI sets both to `app` / `app` on `127.0.0.1`, because RabbitMQ refuses the `guest` user from a non-loopback address.

## What the integration files prove

| File | Flow | What it proves |
|---|---|---|
| `test_success_flow.py` | success | the task reaches `COMPLETED` with `result` set, `error` null, `attempts == 1`, and nothing in `test_dlx_tasks`. |
| `test_idempotency.py` | idempotency (spaced duplicate) | two deliveries of the same `task_id` produce **1 row**, `attempts == 1`, and the `result` is from the first delivery (the duplicate was acked without re-running). |
| `test_idempotency.py` | **concurrent** idempotency | two `handle_task` calls for the same `task_id` under `asyncio.gather`, synchronized with `asyncio.Event` (worker 1 stays inside the critical section until worker 2 has tried the claim). The shared spy counts **exactly 1** execution. Worker 1's outcome is `PROCESSED` and worker 2's is **required** to be `SKIPPED_CONCURRENT`. There is no `asyncio.sleep`: the waits have a ceiling and fail with an explanation. |
| `test_idempotency.py` | claim lease | a claim inside the lease returns `LOCKED`; after *backdating* `claimed_at`, the claim returns `CLAIMED` again; `COMPLETED` stays `ALREADY_COMPLETED`. |
| `test_idempotency.py` | `claim_id` **fencing** | lease expired plus a re-claim by another consumer: both report-backs from the zombie worker return `CLAIM_LOST`, and the row keeps reflecting the live owner, including after that owner writes `COMPLETED`. |
| `test_db_timeouts.py` | **database timeouts** | the GUC read back from the server shows that `connect_args` took effect; `select pg_sleep(...)` past the timeout raises `DBAPIError` with sqlstate `57014` without invalidating the connection; an engine built the way `alembic/env.py` builds one reports `statement_timeout = 0` (a migration cannot be killed halfway). |
| `test_dlx_routing.py` | DLX | exactly **1 message** in `test_dlx_tasks` with `x-attempts == 4` and `x-retry-count == 3`, a `FAILED` row with `attempts == 4`, and empty work and retry queues. |
| `test_queue_depth.py` | queue depth helper | `queue_message_count` issues a live passive `Queue.Declare`. A publish or a purge after the fixture declared the queue on the same robust channel must change the number the assertion reads. |

## Lint

```bash
python -m ruff check .     # or: make lint
python -m ruff format .    # or: make fmt
```

`make fmt` also runs `ruff check . --fix`.
