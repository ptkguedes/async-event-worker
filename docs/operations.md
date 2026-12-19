# Operations

[Back to the README](../README.md). How to start the stack: [running](running.md).

## Durability and delivery

- **Durable exchanges and queues.** They survive a broker restart.
- **`delivery_mode=PERSISTENT`** on every publish, including the DLX publish. The message is written to disk, not only held in memory.
- **Publisher confirms** (`channel(publisher_confirms=True)`). `await publish(...)` returns only after the broker ack, so the API never answers `202` for a message RabbitMQ did not accept.
- **QoS / prefetch** (`set_qos(prefetch_count=...)`). Limits in-flight messages per consumer, so the worker can scale horizontally without one process hoarding work.
- **Manual ack** (no `message.process()`). Where a failed message goes depends on the retry count, so `ack` and `nack` are explicit. A process that dies mid-processing causes a redelivery, and the idempotent claim avoids a duplicate side effect while the lease is still valid.
- **Result persisted before ack.** `COMPLETED` is written to Postgres before the message is confirmed.
- **Graceful shutdown.** On stop the worker cancels the consumer, waits for in-flight deliveries to ack or nack, and only then closes the channel. Closing earlier drops the ack (`basic.ack` on a closed channel) and RabbitMQ requeues the message.

## Credentials

The default credentials in `docker-compose.yml` (`app` / `app` for Postgres, `guest` / `guest` for RabbitMQ) are **for local development only**. The file uses only `${VAR:-default}`. There is no committed secret.

**Overriding a password in one place is enough.** `POSTGRES_PASSWORD` and `RABBITMQ_DEFAULT_PASS` reach the service container **and** the `api` / `worker` services, and `Settings` derives the URLs from them. There is no second copy of the password inside `DATABASE_URL` / `AMQP_URL`. The password is percent-encoded during derivation, so `@`, `:`, and `/` in it do not corrupt the URL. Anywhere that is not local dev, set `POSTGRES_USER`, `POSTGRES_PASSWORD`, `RABBITMQ_DEFAULT_USER`, and `RABBITMQ_DEFAULT_PASS` from the environment (or from a secret manager) and do not commit `.env`. `DATABASE_URL` / `AMQP_URL` stay available when the connection needs something the root variables cannot express (sslmode, an external pooler, and so on).

## Migrations `0002` and `0003`: `claimed_at` and `claim_id`

`0002_add_claimed_at_to_tasks.py` adds `claimed_at` (the claim lease). `0003_add_claim_id_to_tasks.py` adds `claim_id` (the fencing token for report-backs). Both are `ADD COLUMN ... NULL`, with no new index and no table rewrite. The `api` service command applies them on startup, or you can run `docker compose exec api alembic upgrade head`. **No queue argument changed**, so neither migration requires `make reset-broker`. The `rabbitmqdata` volume and the existing queues stay valid.

## Trap: `PRECONDITION_FAILED (406)`

Queue arguments are **immutable** in RabbitMQ. If you change `RETRY_TTL_MS`, an `x-dead-letter-*` argument, or any other argument of a queue that **already exists**, declaration fails with `PRECONDITION_FAILED (406)`. `declare_topology()` turns that into `TopologyError` and explains it. Two ways out:

```bash
make reset-broker     # deletes the RabbitMQ volume and recreates the queues from scratch
```

or use a different `TOPOLOGY_PREFIX` to create a new set of queues.

## WSL / UNC paths

When the project lives on a `\\wsl.localhost\...` path opened from Windows, the `.:/app` bind mount of the `api` and `worker` services can fail with `accessing specified distro mount service: ... ubuntu.sock: no such file or directory`. In that case, **run Compose from inside WSL** (where the path is a native `/home/<user>/...`), with Docker Desktop's WSL integration enabled. Alternatives: enable the integration under Docker Desktop → Settings → Resources → WSL integration, or temporarily remove the bind mount (the image already contains the code).

The same constraint applies to Python. `pyproject.toml` requires `>=3.12,<3.13`, so a newer Python on the host will not install the project. Use the `python:3.12-slim` image (the runtime the Dockerfile and CI use) or a 3.12 virtualenv:

```bash
python3.12 -m venv .venv && .venv/bin/python -m pip install -e ".[dev]"
```
