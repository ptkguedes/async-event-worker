# Messaging

[Back to the README](../README.md). Topology code: `app/core/topology.py`. Claim code: `app/db/repository.py`. Retry policy: `app/worker/retry.py`.

There is no retry loop in application code. Delay and redelivery come from the broker.

## Exchanges

| Name | Type | Durable | Role |
|---|---|---|---|
| `tasks.exchange` | `direct` | yes | Work entry. Receives publishes from the API and the return path from the retry queue. |
| `tasks.retry.exchange` | `direct` | yes | Target of the **native** dead-lettering of the `tasks` queue. |
| `tasks.dlx.exchange` | `direct` | yes | Final destination. The worker publishes here explicitly when retries are exhausted. |

## Queues and arguments

| Queue | `x-queue-type` | `x-message-ttl` | `x-dead-letter-exchange` | `x-dead-letter-routing-key` | Durable |
|---|---|---|---|---|---|
| `tasks` | `classic` | — | `tasks.retry.exchange` | `tasks.retry` | yes |
| `tasks.retry` | `classic` | `10000` (`RETRY_TTL_MS`) | `tasks.exchange` | `tasks.process` | yes |
| `dlx_tasks` | `classic` | — | **none, on purpose** | — | yes |

`dlx_tasks` is terminal. A dead-letter exchange on that queue would send a dead message back around the topology.

## Bindings

| Queue | Exchange | Routing key |
|---|---|---|
| `tasks` | `tasks.exchange` | `tasks.process` |
| `tasks.retry` | `tasks.retry.exchange` | `tasks.retry` |
| `dlx_tasks` | `tasks.dlx.exchange` | `tasks.dead` |

## How retries are counted (`x-death`)

1. The worker fails and calls `nack(requeue=False)`.
2. The native dead-letter exchange of `tasks` sends the message to `tasks.retry.exchange`. RabbitMQ adds or increments an `x-death` entry with `queue: tasks`, `reason: rejected`, `count: N`.
3. `tasks.retry` holds the message for `x-message-ttl`, then dead-letters it back to `tasks.exchange` with routing key `tasks.process`.

`retry_count_from_headers` sums the `count` field of `x-death` entries **whose queue is the work queue and whose `reason` is `rejected`**. Entries with `reason: expired`, produced by the retry queue's TTL, are ignored. On the first delivery the header is absent and `retry_count = 0`.

**`TASK_MAX_RETRIES=3` means 3 retries, so 4 processing attempts in total.** `decide(retry_count, max_retries)` returns `DEAD_LETTER` when `retry_count >= max_retries`.

| Delivery | `retry_count` | `attempts` stored | Decision on failure |
|---|---|---|---|
| 1st (original) | 0 | 1 | `RETRY` |
| 2nd | 1 | 2 | `RETRY` |
| 3rd | 2 | 3 | `RETRY` |
| 4th | 3 | 4 | `DEAD_LETTER` |

A task that fails every time ends as **1 message in `dlx_tasks`** and a row with `status = FAILED` and `attempts = 4`.

`mark_failed` writes `FAILED` and **clears `claimed_at` and `claim_id`**. The next delivery finds a row with no pending claim and claims it immediately, without waiting for the lease to expire. Clearing the token also makes the report-back at-most-once: repeating the same call does not match the row again. The `mark_failed` write sits in a defensive block. If Postgres is down, the worker logs `failed to persist task failure` and still `nack`s or publishes to the DLX. A message with neither ack nor nack would hold a prefetch slot forever.

## Headers on the dead message

| Header | Value |
|---|---|
| `x-retry-count` | `3` (retries consumed) |
| `x-attempts` | `4` (processing attempts in total) |
| `x-failure-reason` | message of the exception that failed processing |
| `x-original-exchange` | `tasks.exchange` |
| `x-original-routing-key` | `tasks.process` |
| `x-failed-at` | ISO-8601 UTC timestamp |
| `x-dlq-replay-count` | how many times this message has already been replayed out of the DLQ. Absent on the first death |

`publish_to_dlx` sets `x-original-exchange`, `x-original-routing-key`, and `x-failed-at`. The worker passes `x-retry-count`, `x-attempts`, and `x-failure-reason`, and copies `x-dlq-replay-count` when the delivery already has one. The **original body** is preserved. `python -m app.worker.replay` republishes that body to the work queue; see the README. The replay does not copy `x-death`, so the worker gives the message a fresh retry budget. The replay cap is the separate `x-dlq-replay-count` header.

## Idempotent claim

`task_id` is the primary key of `tasks`. Before any business step, the worker runs one atomic claim. The statement SQLAlchemy emits from `claim_for_processing` is equivalent to:

```sql
INSERT INTO tasks (task_id, event_type, payload, status, attempts, claimed_at, claim_id)
VALUES (:task_id, :event_type, :payload, 'PROCESSING', :attempts, now(), :claim_id)
ON CONFLICT (task_id) DO UPDATE
   SET status     = 'PROCESSING',
       attempts   = :attempts,
       claimed_at = now(),
       claim_id   = :claim_id,
       updated_at = now()
 WHERE tasks.status <> 'COMPLETED'
   AND (tasks.status <> 'PROCESSING'
        OR tasks.claimed_at IS NULL
        OR tasks.claimed_at < now() - :claim_lease_seconds * interval '1 second')
RETURNING task_id;
```

**The decision to process is whether this statement returns a row.** There is no `SELECT` before the upsert, so there is no read-then-write race: the read and the write are the same statement, evaluated on the database clock. A follow-up `SELECT` runs only when nothing was returned, and only to label the reason (`ALREADY_COMPLETED` versus `LOCKED`) for the log.

`claimed_at` is the claim **lease** (`CLAIM_LEASE_SECONDS`, default `15.0`): how long a `PROCESSING` row belongs to the consumer that claimed it. The lease has to cover the **worst case** of one processing attempt. That worst case is not `PROCESSING_DELAY_SECONDS` (0.5s). It is the database I/O ceiling, `DB_CONNECT_TIMEOUT_SECONDS + DB_STATEMENT_TIMEOUT_MS/1000` = 8s. Hence the invariant

**`CLAIM_LEASE_SECONDS > DB_CONNECT_TIMEOUT_SECONDS + DB_STATEMENT_TIMEOUT_MS/1000`**

(default: 15.0 > 8.0). While processing fits inside the lease, a live claim is never treated as stale by another delivery. Without the lease, two deliveries of the same `task_id` in the same prefetch window would both see "not COMPLETED yet" and run the side effect twice. The default lease is also below two retry intervals (`< 2 * RETRY_TTL_MS/1000`, 20s) and at least `PROCESSING_DELAY_SECONDS`, so a claim left by a dead worker expires with a retry still in budget. With deliveries at about 0s / 10s / 20s / 30s, a 15s lease frees the row before the third delivery and leaves the fourth in reserve.

| Row state | `claimed_at` | Claim result | What the worker does |
|---|---|---|---|
| absent | — | `CLAIMED` (INSERT) | processes (first delivery) |
| `PENDING` / `FAILED` | `NULL` | `CLAIMED` | processes — **this is what makes retry work** |
| `PROCESSING`, claim outside the lease | `>= lease` | `CLAIMED` | processes (dead worker, orphan claim) |
| `PROCESSING`, claim inside the lease | `< lease` | `LOCKED` | `nack(requeue=False)`: sends the message around the retry hop |
| `COMPLETED` | `NULL` | `ALREADY_COMPLETED` | ack only (duplicate, no side effect) |

`COMPLETED` is **never** claimable again, lease or not.

`LOCKED` is `nack`ed, not acked. An ack would lose the message forever if the live claim never reported back (Postgres down on the failure path, for example). With the `nack`, the concurrent duplicate comes back through retry and, on that next pass, finds the row `COMPLETED` (duplicate, ack) or `FAILED` (claimable). The cost is **1 hop of the retry budget** and about `RETRY_TTL_MS` of delay before the duplicate is acked. If the claim is still active on the last hop, the message goes to `dlx_tasks`. It is not dropped silently.

## Fencing report-backs (`claim_id`)

The lease decides who **enters** the critical section. It does not decide who **writes** at the end. If worker A stalls, the lease expires, and worker B claims the row, A can wake up and report back. Writing by `task_id` alone would overwrite B's state (a late `mark_failed` can even turn a `COMPLETED` row into a claimable `FAILED`).

The `claim_id` column (UUID, migration `0003`) is the **fencing token**: a new value on every claim. Both final writes are atomically conditional on it, with no `SELECT` before the write. `mark_completed` emits the equivalent of:

```sql
UPDATE tasks
   SET status = 'COMPLETED', result = :result, error = NULL,
       claimed_at = NULL, claim_id = NULL, updated_at = now()
 WHERE task_id = :task_id AND claim_id = :claim_id AND status = 'PROCESSING'
RETURNING task_id;
```

`mark_failed` uses the same predicate and also sets `error` and `attempts`. A lease predicate (`claimed_at > now() - lease`) would **not** do this job: after B re-claims, `claimed_at` is fresh again and A's write would pass. The token only needs `TA <> TB`. It does not depend on clocks or skew. When the update returns no row, a follow-up read only labels the reason.

| Result | Meaning | What the worker does |
|---|---|---|
| `WRITTEN` | the row belonged to this claim and received the final state | normal path (ack on success; `nack` or DLX on failure) |
| `CLAIM_LOST` | another consumer holds the claim now, or already finished the row | **ack**, no `nack` and no DLX publish, plus a WARNING. The current owner has its own delivery to finish the task, so a `nack` would be a duplicate retry and a DLX publish would be a spurious dead letter |
| `MISSING` | there is no row, so nobody holds the task | normal retry / DLX path. Acking here would lose the message |

Rejection is never silent. `task claim lost before completion` (success path, outcome `SKIPPED_CLAIM_LOST`) and `task claim lost before the failure report` (failure path) are logged as WARNING with the `task_id`. The outcome is a **return value**, not an exception. The retry / DLX chain of a task that really failed does not change, because there the claim and the report-back happen on the same delivery, milliseconds apart, inside the lease.

Fencing protects the **row**. It does not undo the side effect. If the lease expires and two workers both process, both side effects have already run. Closing that window is the job of `CLAIM_LEASE_SECONDS > DB_CONNECT_TIMEOUT_SECONDS + DB_STATEMENT_TIMEOUT_MS/1000`. While the database I/O ceiling fits inside the lease, a legitimately slow worker does not lose the claim.

## Database timeouts

The application engine (`app/db/session.py`) sets two ceilings. A Postgres that accepts TCP and never answers would hang the worker callback **before** any ack or nack, holding a prefetch slot forever.

| Variable | Default | Where it applies |
|---|---|---|
| `DB_CONNECT_TIMEOUT_SECONDS` | `3.0` | `timeout` argument of `asyncpg.connect` (connection establishment). On expiry, raises `TimeoutError`. |
| `DB_STATEMENT_TIMEOUT_MS` | `5000` | Postgres GUC `statement_timeout`, via `server_settings` (milliseconds, as a string). On expiry, raises `DBAPIError` with sqlstate `57014` and does **not** invalidate the connection. |

The **sum** of the two (8s) matters more than either one alone. It is the ceiling on how long a worker can sit in I/O inside the critical section, so it has to fit inside `CLAIM_LEASE_SECONDS` (15s). The reverse order — a timeout longer than the lease — would open a window where the claim expires while the worker is still processing, another consumer claims the row, and the side effect runs twice. Fencing would keep the database consistent, but the side effect would already have run twice.

A third value, `command_timeout`, is derived from `DB_STATEMENT_TIMEOUT_MS` plus a 1 second margin (`_COMMAND_TIMEOUT_MARGIN_SECONDS`). It is the client-side ceiling for the case where no server timeout ever fires. The margin makes the cancellation come from the server in normal operation, which produces the more informative error.

**Migrations are not affected.** `alembic/env.py` builds its own engine with `async_engine_from_config` and never imports `app/db/session.py`, so a long DDL runs with the server's default `statement_timeout` (`0`, disabled) and cannot be killed halfway. An integration test builds an engine the same way Alembic does and checks that.
