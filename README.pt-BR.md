# async-event-worker

[![CI](https://github.com/ptkguedes/async-event-worker/actions/workflows/ci.yml/badge.svg)](https://github.com/ptkguedes/async-event-worker/actions/workflows/ci.yml)

> Resumo em inglês, para leitura rápida: [README.md](README.md). Os mesmos assuntos, em inglês e separados por página: [docs/](docs/). Licença [MIT](LICENSE). Copyright 2026 Patrick Guedes de Melo.

Arquitetura orientada a eventos e mensageria assíncrona em Python 3.12: uma **API publisher**
(FastAPI) que aceita eventos e responde `202 Accepted` imediatamente, um **worker consumidor**
AMQP que processa as mensagens em segundo plano e persiste o resultado no PostgreSQL, com
**retry automático**, **Dead Letter Exchange (DLX)** e **garantia de idempotência**.

Stack: Python 3.12, FastAPI, RabbitMQ (aio-pika), PostgreSQL (SQLAlchemy 2.0 async + Alembic),
Pytest e Docker Compose.

---

## 1. Visão geral da arquitetura

O ponto central é que a API **não executa regra de negócio**. Ela valida o payload, publica a
mensagem e devolve o `task_id` na mesma hora; quem trabalha é o worker, em outro processo.

| Componente | Responsabilidade |
|---|---|
| `app/api` (FastAPI) | Valida via Pydantic, publica na `tasks.exchange` e responde `202` com o `task_id`. Também consulta o resultado (`GET /api/v1/tasks/{task_id}`) e o `GET /health`. |
| `app/worker` (consumer) | Consome a fila `tasks` com ack manual, simula o processamento, grava o resultado no Postgres e decide entre retentar ou mandar para a DLX. |
| `app/core` | Configuração única (`config.py`), topologia única (`topology.py`), conexão/publisher (`broker.py`), logging JSON, constantes e exceções. |
| `app/db` | Modelo `Task` (SQLAlchemy 2.0 declarativo), sessão async e repositório com o claim idempotente. |
| RabbitMQ | Transporte, atraso entre retentativas (via TTL) e dead lettering nativo. |
| PostgreSQL | Estado e resultado das tasks; a PRIMARY KEY `task_id` é o que garante a idempotência. |

Estrutura de pastas:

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
  unit/          10 arquivos, sem serviço externo (fakes em memória)
  integration/   conftest.py + os fluxos de sucesso, idempotência, DLX e timeouts
```

### Fluxo das mensagens

```mermaid
flowchart LR
    client([Cliente HTTP])
    api["API FastAPI<br/>POST /api/v1/tasks<br/>202 Accepted"]
    tx{{"tasks.exchange<br/>(direct, durable)"}}
    tq[["fila tasks"]]
    worker["Worker<br/>consumer com ack manual"]
    db[("PostgreSQL<br/>tabela tasks")]
    rx{{"tasks.retry.exchange<br/>(DLX nativa da fila tasks)"}}
    rq[["fila tasks.retry<br/>x-message-ttl = 10000ms"]]
    dx{{"tasks.dlx.exchange"}}
    dq[["fila dlx_tasks<br/>(terminal)"]]

    client -->|"event_type + payload"| api
    api -->|"publish PERSISTENT<br/>rk: tasks.process"| tx
    tx --> tq
    tq -->|"deliver"| worker
    worker -->|"sucesso: ack<br/>status COMPLETED + result"| db
    worker -.->|"falha: nack(requeue=false)<br/>status FAILED"| rx
    rx --> rq
    rq -.->|"expira pelo TTL<br/>rk: tasks.process"| tx
    worker ==>|"retentativas esgotadas:<br/>publish + ack na original"| dx
    dx ==> dq
```

Linha cheia = caminho feliz. Linha tracejada = retry. Linha grossa = dead letter.

---

## 2. Topologia do RabbitMQ

Declarada em um único lugar (`app/core/topology.py`), pela mesma função
`declare_topology()` que a API e o worker chamam no startup -- os dois processos nunca
divergem. Todos os nomes e valores vêm de `Settings` (`app/core/config.py`).

### Exchanges

| Nome | Tipo | Durable | Para que serve |
|---|---|---|---|
| `tasks.exchange` | `direct` | sim | Entrada do trabalho. Recebe do publisher e também o retorno da fila de retry. |
| `tasks.retry.exchange` | `direct` | sim | Destino do dead lettering **nativo** da fila `tasks`. |
| `tasks.dlx.exchange` | `direct` | sim | Destino final, usado explicitamente pelo worker quando as retentativas acabam. |

### Filas e TODOS os argumentos

| Fila | `x-queue-type` | `x-message-ttl` | `x-dead-letter-exchange` | `x-dead-letter-routing-key` | Durable |
|---|---|---|---|---|---|
| `tasks` | `classic` | — | `tasks.retry.exchange` | `tasks.retry` | sim |
| `tasks.retry` | `classic` | `10000` (`RETRY_TTL_MS`) | `tasks.exchange` | `tasks.process` | sim |
| `dlx_tasks` | `classic` | — | **nenhum (de propósito)** | — | sim |

`dlx_tasks` é **terminal**: não tem `x-dead-letter-exchange`. Se tivesse, a mensagem morta
voltaria a circular pela topologia.

### Bindings

| Fila | Exchange | Routing key |
|---|---|---|
| `tasks` | `tasks.exchange` | `tasks.process` |
| `tasks.retry` | `tasks.retry.exchange` | `tasks.retry` |
| `dlx_tasks` | `tasks.dlx.exchange` | `tasks.dead` |

### Regra de contagem das retentativas (header `x-death`)

Não existe loop de retry em código de aplicação. O atraso e a recontagem vêm da topologia:

1. O worker falha e dá `nack(requeue=False)`.
2. A DLX **nativa** da fila `tasks` manda a mensagem para `tasks.retry.exchange` e o RabbitMQ
   acrescenta/incrementa uma entrada no header `x-death` com
   `queue: tasks`, `reason: rejected`, `count: N`.
3. Na fila `tasks.retry` a mensagem espera o `x-message-ttl`, expira e é dead-lettered de volta
   para `tasks.exchange` com a routing key `tasks.process`.

`app/worker/retry.py` calcula `retry_count` somando o campo `count` das entradas de `x-death`
**cuja fila é a fila de trabalho e cujo `reason` é `rejected`** (entradas com `reason: expired`,
geradas pelo TTL da fila de retry, são ignoradas). Na primeira entrega o header não existe e
`retry_count = 0`.

**Decisão explícita: `TASK_MAX_RETRIES=3` significa 3 RETENTATIVAS, ou seja 4 processamentos no
total.** `decide(retry_count, max_retries)` devolve `DEAD_LETTER` quando
`retry_count >= max_retries`:

| Entrega | `retry_count` | `attempts` gravado | Decisão em caso de falha |
|---|---|---|---|
| 1a (original) | 0 | 1 | `RETRY` |
| 2a | 1 | 2 | `RETRY` |
| 3a | 2 | 3 | `RETRY` |
| 4a | 3 | 4 | `DEAD_LETTER` |

Resultado final de uma task que falha sempre: **1 mensagem em `dlx_tasks`** e a linha no banco
com `status = FAILED` e `attempts = 4`.

`mark_failed` grava `FAILED` e **zera `claimed_at` e `claim_id`**: a entrega da retentativa
seguinte encontra uma linha sem claim pendente e a reclama na hora, sem esperar o lease expirar.
Zerar o token também deixa a report-back **at-most-once**: repetir a mesma chamada não casa a
linha de novo. A escrita de
`mark_failed` roda num bloco defensivo -- se o Postgres estiver fora ela só loga
`failed to persist task failure` e o `nack`/`publish` na DLX acontece de qualquer forma, porque
uma mensagem sem ack e sem nack seguraria um slot de prefetch para sempre.

### Headers gravados na mensagem morta

| Header | Valor |
|---|---|
| `x-retry-count` | `3` (retentativas consumidas) |
| `x-attempts` | `4` (processamentos no total) |
| `x-failure-reason` | mensagem da exceção que derrubou o processamento |
| `x-original-exchange` | `tasks.exchange` |
| `x-original-routing-key` | `tasks.process` |
| `x-failed-at` | timestamp ISO-8601 UTC |
| `x-dlq-replay-count` | quantas vezes esta mensagem já voltou da DLQ; ausente na primeira morte |

O **corpo original** da mensagem é preservado intacto. O comando da seção 5 republica esse corpo na fila de trabalho.

### Garantia de idempotência

`task_id` é a PRIMARY KEY da tabela `tasks`. Antes de qualquer regra de negócio, o worker
executa um claim atômico em uma única instrução:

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

**A decisão de processar É o resultado desta instrução** (linha retornada ou não). Não existe
`SELECT` antes do `UPDATE`, portanto não existe janela de corrida: leitura e escrita são a mesma
instrução, avaliada pelo relógio do banco.

`claimed_at` é o **lease** do claim (`CLAIM_LEASE_SECONDS`, default `15.0`): ela diz por quanto
tempo uma linha `PROCESSING` pertence ao consumidor que a reclamou. O que
mantém a janela de execução dupla fechada é o lease cobrir o **pior caso** de duração de um
processamento, e esse pior caso não é o `PROCESSING_DELAY_SECONDS` (0.5s): é o teto de I/O de
banco, `DB_CONNECT_TIMEOUT_SECONDS + DB_STATEMENT_TIMEOUT_MS/1000` = 8s. Daí o invariante

**`CLAIM_LEASE_SECONDS > DB_CONNECT_TIMEOUT_SECONDS + DB_STATEMENT_TIMEOUT_MS/1000`**

(default: 15.0 > 8.0). Enquanto o processamento cabe dentro do lease, o claim
de uma entrega viva nunca é considerado obsoleto por outra. Sem o lease, duas entregas do
mesmo `task_id` na mesma janela de prefetch veriam as duas a linha "ainda não COMPLETED" e
executariam o efeito colateral duas vezes. Com o lease, os três resultados possíveis são:

| Estado da linha | `claimed_at` | Resultado do claim | O que o worker faz |
|---|---|---|---|
| inexistente | — | `CLAIMED` (INSERT) | processa (primeira entrega) |
| `PENDING` / `FAILED` | `NULL` | `CLAIMED` | processa -- **é isto que faz a retentativa funcionar** |
| `PROCESSING`, claim fora do lease | `>= lease` | `CLAIMED` | processa (worker morto, claim órfão) |
| `PROCESSING`, claim dentro do lease | `< lease` | `LOCKED` | `nack(requeue=False)`: devolve a mensagem para o hop de retry |
| `COMPLETED` | `NULL` | `ALREADY_COMPLETED` | só dá ack (duplicata, nenhum efeito colateral) |

`COMPLETED` **nunca** volta a ser reclamável, lease ou não.

Por que `LOCKED` recebe `nack` e não `ack`: dar ack perderia a mensagem para sempre se o claim
vivo nunca reportasse de volta (Postgres fora no meio do caminho de falha, por exemplo). Com o
`nack` a duplicata concorrente volta pelo retry e, nessa segunda passagem, encontra a linha
`COMPLETED` (vira duplicata, ack) ou `FAILED` (reclamável). O custo é **1 hop do orçamento de
retentativas** e ~`RETRY_TTL_MS` de atraso no ack da duplicata; se o claim ainda estiver ativo no
último hop, a mensagem vai para `dlx_tasks` -- nunca perda silenciosa.

### Fencing das report-backs (`claim_id`)

O lease resolve quem **entra** na seção crítica, mas não quem **escreve** no fim. Se o worker A
travar, o lease vencer e o worker B reclamar a linha, A pode acordar depois e reportar de volta --
e, escrevendo só por `task_id`, sobrescreveria o estado de B (um `mark_failed` atrasado chega a
transformar um `COMPLETED` em `FAILED` reclamável).

A coluna `claim_id` (UUID, migration `0003`) é o **token de fencing**: um valor novo a cada claim.
As duas escritas de estado final são atomicamente condicionais a ele, sem nenhum `SELECT` antes:

```sql
UPDATE tasks
   SET status = 'COMPLETED', result = :result, error = NULL,
       claimed_at = NULL, claim_id = NULL, updated_at = now()
 WHERE task_id = :task_id AND claim_id = :claim_id AND status = 'PROCESSING'
RETURNING task_id;
```

Um predicado de lease (`claimed_at > now() - lease`) **não** serviria: depois do re-claim de B o
`claimed_at` está fresco de novo e a escrita de A passaria. Com o token basta `TA <> TB`, sem
depender de relógio nem de skew. Os três resultados possíveis:

| Resultado | Significado | O que o worker faz |
|---|---|---|
| `WRITTEN` | a linha era desta reserva e recebeu o estado final | segue o fluxo normal (ack no sucesso; `nack`/DLX na falha) |
| `CLAIM_LOST` | outro consumidor detém o claim agora, ou já finalizou a linha | **ack**, sem `nack` e sem publish na DLX, mais um WARNING -- o dono atual tem a própria entrega para resolver a task, então `nack` seria retentativa duplicada e DLX seria dead letter espúrio |
| `MISSING` | não existe linha, ou seja ninguém detém a task | caminho normal de retry/DLX: dar ack aqui perderia a mensagem |

A rejeição **nunca** é silenciosa: `task claim lost before completion` (caminho de sucesso, com o
outcome próprio `SKIPPED_CLAIM_LOST`) e `task claim lost before the failure report` (caminho de
falha) saem como WARNING com o `task_id`. E ela chega como **valor de retorno**, não como exceção:
a cadeia de retry/DLX de uma task que realmente falha não muda em nada, porque ali o claim e a
report-back acontecem na mesma entrega, milissegundos depois, dentro do lease.

O fencing protege a **linha**, não desfaz o efeito colateral: se o lease vencer e dois workers
processarem, os dois efeitos aconteceram. Fechar essa janela é papel do invariante
`CLAIM_LEASE_SECONDS > DB_CONNECT_TIMEOUT_SECONDS + DB_STATEMENT_TIMEOUT_MS/1000`: enquanto o
teto de I/O de banco cabe dentro do lease, nenhum worker legitimamente lento perde o claim.

### Timeouts do banco

A engine da aplicação (`app/db/session.py`) define dois tetos, porque um Postgres que aceita o TCP
e nunca responde penduraria o callback do worker **antes** de qualquer ack/nack, segurando um slot
de prefetch para sempre:

| Variável | Default | Onde vigora |
|---|---|---|
| `DB_CONNECT_TIMEOUT_SECONDS` | `3.0` | parâmetro `timeout` do `asyncpg.connect` (estabelecimento da conexão); estourado, levanta `TimeoutError` |
| `DB_STATEMENT_TIMEOUT_MS` | `5000` | GUC `statement_timeout` do Postgres, via `server_settings` (milissegundos, como string); estourado, levanta `DBAPIError` com sqlstate `57014` e **não** invalida a conexão |

A **soma** dos dois (8s) importa mais que cada um isolado: ela é o teto do tempo que um worker
pode passar preso em I/O dentro da seção crítica, e por isso tem de caber dentro de
`CLAIM_LEASE_SECONDS` (15s). A ordenação inversa -- timeout maior que o lease -- deixaria uma
janela em que o claim expira com o worker ainda processando, outro consumidor reclama a linha e o
efeito colateral roda duas vezes. O fencing manteria o banco consistente, mas a idempotência do
efeito colateral já teria sido quebrada.

Um terceiro valor, `command_timeout`, é derivado de `DB_STATEMENT_TIMEOUT_MS` com 1s de margem: é
o teto do lado cliente, para o caso em que nenhum timeout do servidor chega a disparar. A margem
faz com que, em operação normal, o cancelamento venha do servidor (mensagem mais informativa).

**As migrations não são afetadas.** O `alembic/env.py` monta a própria engine com
`async_engine_from_config` e nunca importa `app/db/session.py`, portanto um DDL longo roda com o
`statement_timeout` default do servidor (`0`, desligado) e não pode ser morto no meio. Há um teste
de integração que monta a engine do mesmo jeito que o Alembic monta e verifica isso.

---

## 3. Subindo a stack com Docker Compose

```bash
cp .env.example .env     # opcional: os defaults ja funcionam para dev local
docker compose up -d     # ou: make up
docker compose ps        # ou: make ps
```

Os 4 containers:

| Serviço | Imagem | Portas no host | Observação |
|---|---|---|---|
| `postgres` | `postgres:17-alpine` | `5432` | volume `pgdata`, healthcheck com `pg_isready` |
| `rabbitmq` | `rabbitmq:4.3-management-alpine` | `5672` (AMQP), `15672` (UI) | volume `rabbitmqdata`, healthcheck com `rabbitmq-diagnostics` |
| `api` | build local | `8000` | sobe depois dos dois healthy |
| `worker` | build local (mesma imagem) | — | `restart: unless-stopped`, `stop_grace_period: 20s` |

**Migrations:** o `command` do serviço `api` roda `alembic upgrade head` antes do uvicorn, ou
seja, subir o Compose já aplica o schema. Para rodar manualmente:

```bash
docker compose exec api alembic upgrade head     # ou: make migrate
```

Endereços úteis:

- API: <http://localhost:8000> (docs em `/docs`)
- RabbitMQ Management: <http://localhost:15672> (usuário/senha default `guest`/`guest`)
- PostgreSQL: `localhost:5432` (`app`/`app`, banco `async_event_worker`)

---

## 4. Usando a API

### POST /api/v1/tasks -- publica um evento (202 Accepted)

```bash
curl -i -X POST localhost:8000/api/v1/tasks \
  -H "content-type: application/json" \
  -d '{"event_type":"order.created","payload":{"order_id":42}}'
```

```http
HTTP/1.1 202 Accepted
```

```json
{
  "task_id": "9f1c5b1e-6f0a-4a3b-8f2e-1d9f0b8c7a65",
  "status": "PENDING",
  "accepted_at": "2024-05-01T12:00:00.000000+00:00"
}
```

O `task_id` é gerado pela API, mas pode ser **informado pelo cliente** -- útil para
idempotência ponta a ponta (reenviar a mesma requisição não cria uma segunda task):

```bash
curl -s -X POST localhost:8000/api/v1/tasks \
  -H "content-type: application/json" \
  -d '{"task_id":"11111111-1111-1111-1111-111111111111","event_type":"order.created","payload":{"order_id":42}}'
```

### GET /api/v1/tasks/{task_id} -- consulta o resultado

```bash
curl -s localhost:8000/api/v1/tasks/11111111-1111-1111-1111-111111111111
```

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

Responde `404` quando o `task_id` não existe (inclusive no intervalo entre o `202` e o worker
reservar a task).

### GET /health

```bash
curl -s localhost:8000/health
```

```json
{"status": "ok", "database": "ok", "broker": "ok"}
```

Devolve `503` identificando o componente degradado quando o banco ou o broker não respondem.

---

## 5. Receita: ver uma mensagem cair em `dlx_tasks`

O payload com `"force_failure": true` faz `simulate_processing` levantar
`TaskProcessingError` em todas as tentativas -- é o gatilho deliberado para demonstrar o
caminho de falha sem alterar código.

```bash
# 1) publique a task condenada
curl -s -X POST localhost:8000/api/v1/tasks \
  -H "content-type: application/json" \
  -d '{"event_type":"demo.fail","payload":{"force_failure":true}}'

# 2) acompanhe o worker: 3 linhas "task rejected for retry" (retry_count 0, 1, 2),
#    com ~10s de intervalo (o x-message-ttl), e depois "task moved to dead letter queue"
docker compose logs -f worker     # ou: make logs

# 3) confira as filas (~30s depois): dlx_tasks = 1, tasks = 0, tasks.retry = 0
docker compose exec rabbitmq rabbitmqctl list_queues name messages     # ou: make dlq
```

Na UI em <http://localhost:15672> (`guest`/`guest`), aba **Queues** -> `dlx_tasks` ->
**Get messages** mostra o corpo original e os headers `x-retry-count: 3`, `x-attempts: 4`,
`x-failure-reason`, `x-original-exchange`, `x-original-routing-key` e `x-failed-at`.

No banco, a linha correspondente fica `FAILED` com `attempts = 4`:

```bash
docker compose exec postgres psql -U app -d async_event_worker \
  -c "select task_id, status, attempts, error from tasks order by updated_at desc limit 1;"
```

### Reprocessar a fila morta

`dlx_tasks` não tem dead-letter exchange: nada na topologia devolve uma mensagem estacionada para `tasks`. O replay é um comando à parte:

```bash
docker compose exec api python -m app.worker.replay --dry-run
docker compose exec api python -m app.worker.replay --max-messages 100
# o mesmo: make replay-dlq args="--dry-run"
```

O comando drena `dlx_tasks` para um `collections.deque` e republica em `tasks.exchange` (routing key `tasks.process`) com `popleft`: a mensagem morta há mais tempo é a primeira a voltar para a fila de trabalho. Cada republicação incrementa o header `x-dlq-replay-count`. O worker copia esse header na próxima vez que manda a mensagem para a DLQ e, quando o contador chega a `DLQ_REPLAY_MAX_ATTEMPTS` (default 3), o comando deixa a mensagem em `dlx_tasks` e loga `dlq message parked`. Um payload envenenado não circula para sempre. `--dry-run` monta o mesmo plano e devolve todas as mensagens. `--max-messages` interrompe a drenagem; o que não foi lido continua na DLQ.

O deque é o FIFO porque `append` e `popleft` são O(1). Tirar da frente de uma lista com `list.pop(0)` desloca o restante, O(n) por mensagem e O(n²) no lote. As mensagens que voltam para a DLQ saem da direita do deque (também O(1)), da mais nova para a mais antiga: `nack(requeue=True)` insere na cabeça, e devolver nessa ordem restaura a ordem original.

A mensagem republicada não carrega `x-death`, então o worker começa um orçamento novo de retentativas. A linha continua `FAILED`, e o claim trata esse estado como disponível. Fora do Compose, defina `RABBITMQ_HOST=localhost` para o `Settings` alcançar o broker.

---

## 6. Testes

Duas suítes separadas pelo marker `integration`:

| Suíte | Onde | Precisa de serviço? | Comando |
|---|---|---|---|
| Unitária (default) | `tests/unit` | não (fakes em memória) | `python -m pytest -q` |
| Integração | `tests/integration` | **sim**: Postgres + RabbitMQ | `python -m pytest -m integration -q` |
| Tudo | — | sim | `python -m pytest -m '' -q` |

O `addopts` do `pyproject.toml` já traz `-m 'not integration'`, portanto `pytest -q` roda
somente a suíte unitária.

A suíte unitária inclui `test_worker_failure_routing.py`, que faz **injeção de falha** no caminho
de erro: `session_scope` é substituído por um contexto que levanta (simulando o Postgres fora) e
os testes provam que a mensagem ainda recebe `nack` (ou vai para a DLX, no último hop) e que o
erro de persistência é logado como `failed to persist task failure`.

`test_dlq_replay.py` exercita o replay contra um broker em memória: ordem FIFO (`popleft`), o teto
de `x-dlq-replay-count`, o dry-run e o `--max-messages`.

### Suíte de integração

```bash
docker compose up -d postgres rabbitmq
python -m pytest -m integration -q
```

Detalhes importantes:

- Os testes **pulam com mensagem explicativa** (não falham) se o Postgres ou o RabbitMQ não
  responderem em 5s.
- **Atenção:** o isolamento por `topology_prefix` vale para as filas, não para o banco. A suíte
  roda `TRUNCATE TABLE tasks` antes de cada teste no banco apontado por `TEST_DATABASE_URL` --
  que por default é o mesmo `async_event_worker` do Compose. Se quiser preservar os dados de
  dev, aponte `TEST_DATABASE_URL` para outro banco antes de rodar a integração.
- O schema é aplicado pelo próprio `conftest.py` com `alembic upgrade head` -- isso valida a
  migration de verdade.
- A topologia de teste usa `topology_prefix="test_"` (`test_tasks`, `test_tasks.retry`,
  `test_dlx_tasks`) com `RETRY_TTL_MS=500`. Sem o prefixo, o worker que roda no Compose
  disputaria as mensagens com o worker in-process da suíte.
- URLs sobrescreviveis por ambiente: `TEST_DATABASE_URL`
  (default `postgresql+asyncpg://app:app@localhost:5432/async_event_worker`) e `TEST_AMQP_URL`
  (default `amqp://guest:guest@localhost:5672/`).

Os fluxos cobertos:

| Arquivo | Fluxo | O que prova |
|---|---|---|
| `test_success_flow.py` | sucesso | a task chega a `COMPLETED` com `result` preenchido, `error` nulo, `attempts == 1` e nada em `test_dlx_tasks`. |
| `test_idempotency.py` | idempotência (duplicata espaçada) | duas entregas do mesmo `task_id` produzem **1 linha**, `attempts == 1`, e o `result` é o da primeira entrega (a duplicata recebeu ack sem reexecutar). |
| `test_idempotency.py` | idempotência **concorrente** | duas `handle_task` do mesmo `task_id` em `asyncio.gather`, sincronizadas por `asyncio.Event` (o worker 1 fica preso dentro da seção crítica até o worker 2 ter tentado o claim): o spy compartilhado conta **exatamente 1** execução, o outcome do worker 1 é `PROCESSED` e o do worker 2 é **obrigatoriamente** `SKIPPED_CONCURRENT`. Sem `asyncio.sleep`: as esperas têm teto e falham explicadas. |
| `test_idempotency.py` | lease do claim | claim dentro do lease devolve `LOCKED`; depois de *backdating* o `claimed_at`, o claim volta a `CLAIMED`; `COMPLETED` segue `ALREADY_COMPLETED`. |
| `test_idempotency.py` | **fencing** do `claim_id` | lease vencido + re-claim por outro consumidor: as duas report-backs do worker zumbi devolvem `CLAIM_LOST` e a linha segue refletindo o dono vivo, inclusive depois de ele gravar `COMPLETED`. |
| `test_db_timeouts.py` | **timeouts do banco** | o GUC lido de volta do servidor prova que o `connect_args` vigorou; `select pg_sleep(...)` acima do timeout levanta `DBAPIError` com sqlstate `57014` sem invalidar a conexão; e a engine montada como o `alembic/env.py` monta reporta `statement_timeout = 0` (migration não pode ser morta no meio). |
| `test_dlx_routing.py` | DLX | exatamente **1 mensagem** em `test_dlx_tasks` com `x-attempts == 4` e `x-retry-count == 3`, linha `FAILED` com `attempts == 4`, filas de trabalho e de retry vazias. |

Lint e formatação:

```bash
python -m ruff check .     # ou: make lint
python -m ruff format .    # ou: make fmt
```

---

## 7. Alvos do Makefile

`make` pode não existir no host (Windows, por exemplo): use a coluna da direita.

| Alvo | Comando equivalente |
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
| `make reset-broker` | `docker compose rm -sf rabbitmq && docker volume rm <projeto>_rabbitmqdata` |
| `make dlq` | `docker compose exec rabbitmq rabbitmqctl list_queues name messages` |
| `make replay-dlq` | `docker compose exec api python -m app.worker.replay` (`args="--dry-run"`) |
| `make shell` | `docker compose exec api bash` |

---

## 8. Configuração

Todas as variáveis são lidas por `app/core/config.py` (pydantic-settings) do ambiente ou de um
arquivo `.env`. Nenhum nome de fila, exchange, routing key, TTL ou limite aparece como literal
fora desse módulo. Os principais:

**As URLs são derivadas, não escritas duas vezes.** `DATABASE_URL` e `AMQP_URL` são montadas por
`Settings` a partir das variáveis raiz de credencial e host -- as **mesmas** que o
`docker-compose.yml` entrega aos containers do Postgres e do RabbitMQ. Definir a URL completa
continua valendo como **override explícito**: quando ela vem preenchida (não vazia), nada é
derivado.

| Variável | Default | Para que serve |
|---|---|---|
| `POSTGRES_USER` | `app` | usuário do Postgres (container e aplicação) |
| `POSTGRES_PASSWORD` | `app` | senha do Postgres; percent-encoded na derivação da URL |
| `POSTGRES_DB` | `async_event_worker` | nome do banco |
| `POSTGRES_HOST` | `postgres` | host de conexão (`localhost` ao rodar fora dos containers) |
| `POSTGRES_PORT` | `5432` | porta publicada no host pelo Compose |
| `DATABASE_URL` | derivada das 5 acima | override opcional da conexão async do SQLAlchemy |
| `DB_CONNECT_TIMEOUT_SECONDS` | `3.0` | teto para ABRIR a conexão com o Postgres |
| `DB_STATEMENT_TIMEOUT_MS` | `5000` | teto por statement (GUC `statement_timeout`); não afeta as migrations |
| `RABBITMQ_DEFAULT_USER` | `guest` | usuário do RabbitMQ (container e aplicação) |
| `RABBITMQ_DEFAULT_PASS` | `guest` | senha do RabbitMQ; percent-encoded na derivação da URL |
| `RABBITMQ_HOST` | `rabbitmq` | host do broker (`localhost` fora dos containers) |
| `RABBITMQ_PORT` | `5672` | porta AMQP publicada no host pelo Compose |
| `RABBITMQ_VHOST` | `/` | vhost; `/` ou vazio = URL terminando em `/` |
| `AMQP_URL` | derivada das 5 acima | override opcional da conexão do RabbitMQ |
| `TASK_MAX_RETRIES` | `3` | retentativas antes da DLX (4 processamentos) |
| `DLQ_REPLAY_MAX_ATTEMPTS` | `3` | vezes que o replay pode devolver a mesma mensagem da DLQ; depois disso ela fica estacionada |
| `RETRY_TTL_MS` | `10000` | atraso entre retentativas (`x-message-ttl`); entregas em ~0s/10s/20s/30s |
| `WORKER_PREFETCH_COUNT` | `10` | mensagens em voo por consumidor (QoS) |
| `PROCESSING_DELAY_SECONDS` | `0.5` | duração do processamento simulado |
| `CLAIM_LEASE_SECONDS` | `15.0` | lease do claim idempotente; regra: `> DB_CONNECT_TIMEOUT_SECONDS + DB_STATEMENT_TIMEOUT_MS/1000` e `< 2 * RETRY_TTL_MS/1000` |
| `TOPOLOGY_PREFIX` | vazio | prefixo de todos os nomes de fila/exchange (a suíte de integração usa `test_`) |
| `LOG_LEVEL` | `INFO` | nível do logging JSON em stdout |

A lista completa está em `.env.example`.

---

## 9. Notas operacionais

### Garantias de durabilidade e entrega

- **Exchanges e filas duráveis**: sobrevivem ao restart do broker.
- **`delivery_mode=PERSISTENT`** em toda publicação (inclusive na DLX): a mensagem é gravada em
  disco, não só na memória.
- **Publisher confirms** (`channel(publisher_confirms=True)`): o `await publish(...)` só retorna
  depois do ack do broker, portanto a API nunca responde `202` para uma mensagem que o RabbitMQ
  não aceitou.
- **QoS / prefetch** (`set_qos(prefetch_count=...)`): limita as mensagens em voo por consumidor
  e permite escalar o worker horizontalmente sem que um único processo acumule trabalho.
- **Ack manual** (sem `message.process()`): o destino de uma mensagem que falhou depende da
  contagem de retentativas, então o `ack`/`nack` é explícito. Processo morto no meio do
  processamento = mensagem reentregue, e o claim idempotente evita efeito duplicado.
- **Resultado persistido antes do ack**: o `COMPLETED` é gravado no Postgres antes de confirmar
  a mensagem.

### Credenciais

As credenciais default do `docker-compose.yml` (`app`/`app` no Postgres, `guest`/`guest` no
RabbitMQ) servem **apenas para desenvolvimento local**. O arquivo usa exclusivamente
`${VAR:-default}`, sem segredo literal.

**Sobrescrever a senha em UM lugar basta.** `POSTGRES_PASSWORD` e `RABBITMQ_DEFAULT_PASS` chegam
ao container do serviço **e** aos serviços `api`/`worker`, e `Settings` deriva as URLs delas --
não existe mais uma segunda cópia da senha dentro de `DATABASE_URL`/`AMQP_URL`. A senha é
percent-encoded na derivação, portanto `@`, `:` e `/` nela não corrompem a URL. Em qualquer
ambiente que não seja dev local, defina `POSTGRES_USER`, `POSTGRES_PASSWORD`,
`RABBITMQ_DEFAULT_USER` e `RABBITMQ_DEFAULT_PASS` pelo ambiente (ou por um gerenciador de
segredos) e nunca commite o `.env`. `DATABASE_URL`/`AMQP_URL` continuam disponíveis quando a
conexão precisa de algo que as variáveis raiz não expressam (sslmode, pooler externo, etc.).

### Migrations `0002` e `0003`: `claimed_at` e `claim_id`

A migration `0002_add_claimed_at_to_tasks.py` adiciona a coluna `claimed_at` (lease do claim) e a
`0003_add_claim_id_to_tasks.py` adiciona `claim_id` (token de fencing das report-backs). As duas
são `ADD COLUMN ... NULL`, sem índice novo e sem reescrita de tabela. Elas são aplicadas pelo
`command` do serviço `api` no startup, ou manualmente com
`docker compose exec api alembic upgrade head`. **Nenhum argumento de fila mudou**, portanto
nenhuma das duas exige `make reset-broker`: o volume `rabbitmqdata` e as filas existentes seguem
válidos.

### Armadilha: `PRECONDITION_FAILED (406)`

Argumentos de fila são **imutáveis** no RabbitMQ. Se você mudar `RETRY_TTL_MS`, uma
`x-dead-letter-*` ou qualquer outro argumento de uma fila que **já existe**, a declaração falha
com `PRECONDITION_FAILED (406)` -- `declare_topology()` converte isso em `TopologyError` com a
explicação. Duas saídas:

```bash
make reset-broker     # apaga o volume do RabbitMQ e recria as filas do zero
```

ou use um `TOPOLOGY_PREFIX` diferente para criar um conjunto novo de filas.

### Ambiente: caminho WSL/UNC

Quando o projeto vive em um caminho `\\wsl.localhost\...` acessado do Windows, o bind mount
`.:/app` dos serviços `api` e `worker` pode falhar com
`accessing specified distro mount service: ... ubuntu.sock: no such file or directory`. Nesse
caso, **rode o Compose de dentro do WSL** (onde o caminho é `/home/<user>/...` nativo), com a
integração WSL do Docker Desktop habilitada. Alternativas: habilitar a integração WSL em
Docker Desktop > Settings > Resources > WSL integration, ou remover temporariamente o bind
mount (a imagem já contém o código).

O mesmo vale para o Python: o `pyproject.toml` exige `>=3.12,<3.13`, portanto um Python mais
novo no host não instala o projeto. Use a imagem `python:3.12-slim` (runtime canônico) ou um
virtualenv com Python 3.12:

```bash
python3.12 -m venv .venv && .venv/bin/python -m pip install -e ".[dev]"
```
