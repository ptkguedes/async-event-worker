# Configuration

[Back to the README](../README.md). Source of truth: `app/core/config.py` (pydantic-settings). The annotated list is `.env.example`.

Every variable is read from the environment or from a `.env` file. No queue name, exchange, routing key, TTL, or limit appears as a literal outside that module.

**URLs are derived, not written twice.** `Settings` builds `DATABASE_URL` and `AMQP_URL` from the root credential and host variables — the **same** ones `docker-compose.yml` passes to the Postgres and RabbitMQ containers. Setting the full URL still works as an **explicit override**: when it is non-empty, nothing is derived.

| Variable | Default | What it is for |
|---|---|---|
| `POSTGRES_USER` | `app` | Postgres user (container and application) |
| `POSTGRES_PASSWORD` | `app` | Postgres password; percent-encoded when the URL is derived |
| `POSTGRES_DB` | `async_event_worker` | database name |
| `POSTGRES_HOST` | `postgres` | connection host (`localhost` when running outside the containers) |
| `POSTGRES_PORT` | `5432` | port Compose publishes on the host |
| `DATABASE_URL` | derived from the five above | optional override of the async SQLAlchemy URL |
| `DB_CONNECT_TIMEOUT_SECONDS` | `3.0` | ceiling for **opening** the Postgres connection |
| `DB_STATEMENT_TIMEOUT_MS` | `5000` | per-statement ceiling (GUC `statement_timeout`); does not apply to migrations |
| `RABBITMQ_DEFAULT_USER` | `guest` | RabbitMQ user (container and application) |
| `RABBITMQ_DEFAULT_PASS` | `guest` | RabbitMQ password; percent-encoded when the URL is derived |
| `RABBITMQ_HOST` | `rabbitmq` | broker host (`localhost` outside the containers) |
| `RABBITMQ_PORT` | `5672` | AMQP port Compose publishes on the host |
| `RABBITMQ_VHOST` | `/` | vhost; `/` or empty means the URL ends in `/` |
| `AMQP_URL` | derived from the five above | optional override of the RabbitMQ URL |
| `TASK_MAX_RETRIES` | `3` | retries before the DLX (4 processing attempts) |
| `DLQ_REPLAY_MAX_ATTEMPTS` | `3` | how many times `python -m app.worker.replay` may send the same DLQ message back to the work queue before leaving it parked. Not a queue argument, so changing it does not need `make reset-broker` |
| `RETRY_TTL_MS` | `10000` | delay between retries (`x-message-ttl`); deliveries at about 0s / 10s / 20s / 30s |
| `WORKER_PREFETCH_COUNT` | `10` | in-flight messages per consumer (QoS) |
| `PROCESSING_DELAY_SECONDS` | `0.5` | duration of the simulated processing step |
| `CLAIM_LEASE_SECONDS` | `15.0` | lease of the idempotent claim. Must be `> DB_CONNECT_TIMEOUT_SECONDS + DB_STATEMENT_TIMEOUT_MS/1000`, `>= PROCESSING_DELAY_SECONDS`, and `< 2 * RETRY_TTL_MS/1000` |
| `TOPOLOGY_PREFIX` | empty | prefix for every queue and exchange name (the integration suite uses `test_`) |
| `LOG_LEVEL` | `INFO` | level of the JSON logs on stdout |

`.env.example` also documents `APP_NAME`, `ENVIRONMENT`, `API_HOST`, `API_PORT`, `DB_ECHO`, `DB_POOL_SIZE`, `DB_MAX_OVERFLOW`, and `RABBITMQ_MANAGEMENT_PORT`. Those exist in `Settings` or only as Compose port mappings. They are not a second copy of the table above.

Inside Compose, `POSTGRES_HOST` is the service name `postgres` and `POSTGRES_PORT` on the application containers is the **internal** port `5432`. `${POSTGRES_PORT}` in the host port mapping is a different thing: the port published on the machine.
