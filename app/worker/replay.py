"""Reprocessa a dead letter queue (`dlx_tasks`) de volta para a fila de trabalho.

A fila e terminal de proposito: nao tem `x-dead-letter-exchange`, entao nada na
topologia devolve uma mensagem morta para `tasks`. Este comando e o unico
caminho de volta, e ele e explicito.

1. Drena ate `max_messages` para um `collections.deque` (`append` a direita).
2. Consome com `popleft`. Isso e um FIFO: a mensagem morta ha mais tempo sai
   primeiro. `popleft` e O(1). `list.pop(0)` desloca o restante da lista, O(n),
   e a drenagem inteira vira O(n^2).
3. Republica na exchange de trabalho com `x-dlq-replay-count` incrementado, ou
   devolve a mensagem para a DLQ quando o contador ja atingiu o teto.

O worker copia esse header no proximo dead letter (`with_replay_count`), entao
o teto vale entre execucoes. Uma mensagem envenenada nao circula para sempre.

A republicacao NAO carrega `x-death`. O worker conta as retentativas so por
esse header, e a mensagem ganha um orcamento novo. O teto de replay e outro
contador.

`--dry-run` monta o mesmo plano e devolve tudo. `nack(requeue=True)` insere na
cabeca da fila, entao a devolucao sai pela direita do deque (a mais nova
primeiro) e a ordem original se mantem. As duas fases (drenar, depois decidir)
existem porque um nack no meio da drenagem poria a mensagem de volta na cabeca
e o pull seguinte a leria de novo.
"""

import argparse
import asyncio
import json
import logging
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol, runtime_checkable

import aio_pika
from aio_pika import DeliveryMode
from aio_pika.abc import AbstractExchange, AbstractIncomingMessage, AbstractQueue

from app.core.broker import BODY_TASK_ID, CONTENT_TYPE_JSON, BrokerConnection
from app.core.config import Settings, get_settings
from app.core.constants import X_DLQ_REPLAY_COUNT_HEADER
from app.core.logging import configure_logging

logger = logging.getLogger(__name__)

ReplayAction = Literal["replay", "park"]


@dataclass(frozen=True, slots=True)
class DeadLetter:
    """Mensagem ja tirada da DLQ, sem dependencia do broker."""

    body: bytes
    headers: dict[str, Any]
    message_id: str | None = None


@dataclass(frozen=True, slots=True)
class ReplayOutcome:
    """Uma mensagem drenada, na ordem em que saiu do deque (a mais antiga primeiro)."""

    task_id: str | None
    message_id: str | None
    action: ReplayAction
    # Valor que JA estava na mensagem. Um replay grava este valor + 1.
    replay_count: int


@dataclass
class ReplayReport:
    """Resultado de uma execucao. Em dry-run, `replay` quer dizer "republicaria"."""

    outcomes: list[ReplayOutcome] = field(default_factory=list)
    dry_run: bool = False

    @property
    def drained(self) -> int:
        return len(self.outcomes)

    @property
    def replayed(self) -> int:
        return sum(1 for outcome in self.outcomes if outcome.action == "replay")

    @property
    def parked(self) -> int:
        return sum(1 for outcome in self.outcomes if outcome.action == "park")


@runtime_checkable
class DeadLetterHandle(Protocol):
    """Mensagem retirada da DLQ e ainda sem ack nem nack."""

    letter: DeadLetter

    async def ack(self) -> None:
        """Remove a mensagem da DLQ."""

    async def requeue(self) -> None:
        """Devolve a mensagem para a DLQ."""


@runtime_checkable
class DeadLetterSource(Protocol):
    """Origem das mensagens mortas. Os testes substituem o broker por um fake."""

    async def pull(self) -> DeadLetterHandle | None:
        """Proxima mensagem, ou None quando a fila que estamos drenando acabou."""


@runtime_checkable
class WorkPublisher(Protocol):
    """Republica o corpo original na exchange de trabalho."""

    async def republish(self, letter: DeadLetter, replay_count: int) -> None:
        """Publica com `x-dlq-replay-count` igual a `replay_count` e espera o confirm."""


def replay_count_from_headers(headers: dict[str, Any] | None) -> int:
    """Le `x-dlq-replay-count`. Ausente, malformado ou negativo vale 0.

    So `int` conta. `bool` e subclasse de `int` em Python, mas um header
    booleano nao e um contador: devolve 0 em vez de trata-lo como 1.
    """
    if not headers:
        return 0
    count = headers.get(X_DLQ_REPLAY_COUNT_HEADER, 0)
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        return 0
    return count


def with_replay_count(
    headers: dict[str, Any],
    source_headers: dict[str, Any] | None,
) -> dict[str, Any]:
    """Copia `x-dlq-replay-count` para os headers do proximo dead letter.

    Contador 0 (mensagem que nunca foi reprocessada) nao grava o header: a
    primeira ida para a DLQ continua igual a de antes.
    """
    count = replay_count_from_headers(source_headers)
    if count == 0:
        return headers
    return {**headers, X_DLQ_REPLAY_COUNT_HEADER: count}


def task_id_from_body(body: bytes) -> str | None:
    """Le `task_id` do corpo JSON. Corpo invalido nao impede o replay."""
    try:
        payload = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    task_id = payload.get(BODY_TASK_ID)
    return task_id if isinstance(task_id, str) else None


def _outcome(handle: DeadLetterHandle, action: ReplayAction, count: int) -> ReplayOutcome:
    return ReplayOutcome(
        task_id=task_id_from_body(handle.letter.body),
        message_id=handle.letter.message_id,
        action=action,
        replay_count=count,
    )


async def _requeue_newest_first(handles: deque[DeadLetterHandle]) -> None:
    """Devolve mensagens sem inverter a ordem da DLQ.

    `nack(requeue=True)` insere na cabeca. Devolver da mais nova para a mais
    antiga (`pop` pela direita, O(1)) faz a mais antiga voltar para a frente,
    que e onde ela estava.
    """
    while handles:
        await handles.pop().requeue()


async def replay_dead_letters(
    source: DeadLetterSource,
    publisher: WorkPublisher,
    *,
    max_messages: int | None,
    max_replays: int,
    dry_run: bool,
) -> ReplayReport:
    """Drena a DLQ para um deque e republica (ou estaciona) em ordem FIFO.

    `max_messages` limita o quanto se tira da fila; o resto nem e lido.
    `max_replays` e o teto do header: `replay_count >= max_replays` fica na
    DLQ e entra no relatorio. Em dry-run nada e publicado e tudo volta.
    Se a republicacao falha, o que ainda nao teve ack volta para a DLQ e o
    erro sobe: o comando termina sem perder a mensagem.
    """
    if max_replays < 0:
        raise ValueError("max_replays must be zero or a positive integer")
    if max_messages is not None and max_messages < 1:
        raise ValueError("max_messages must be a positive integer")

    # Fase 1: drenar para um FIFO. Nada de ack/nack aqui, senao a mensagem
    # reentregue voltaria a sair no pull seguinte.
    fifo: deque[DeadLetterHandle] = deque()
    while max_messages is None or len(fifo) < max_messages:
        handle = await source.pull()
        if handle is None:
            break
        fifo.append(handle)

    report = ReplayReport(dry_run=dry_run)
    returning: deque[DeadLetterHandle] = deque()
    try:
        while fifo:
            handle = fifo.popleft()
            count = replay_count_from_headers(handle.letter.headers)
            if count >= max_replays:
                returning.append(handle)
                report.outcomes.append(_outcome(handle, "park", count))
                continue
            if dry_run:
                returning.append(handle)
                report.outcomes.append(_outcome(handle, "replay", count))
                continue

            try:
                # Publica ANTES do ack. Se o confirm falhar, a mensagem ainda
                # nao saiu da DLQ e o finally a devolve. O inverso perderia o corpo.
                await publisher.republish(handle.letter, count + 1)
            except Exception:
                returning.append(handle)
                returning.extend(fifo)
                fifo.clear()
                raise
            await handle.ack()
            report.outcomes.append(_outcome(handle, "replay", count))
    finally:
        await _requeue_newest_first(returning)
    return report


class _AioHandle:
    """Adapta uma mensagem do aio-pika ao handle que o replay conhece."""

    def __init__(self, message: AbstractIncomingMessage) -> None:
        self.letter = DeadLetter(
            body=message.body,
            headers=dict(message.headers) if message.headers else {},
            message_id=message.message_id,
        )
        self._message = message

    async def ack(self) -> None:
        await self._message.ack()

    async def requeue(self) -> None:
        await self._message.nack(requeue=True)


class _DlqSource:
    """Le a DLQ com basic.get. Fila vazia devolve None, sem esperar mensagem nova."""

    def __init__(self, queue: AbstractQueue) -> None:
        self._queue = queue

    async def pull(self) -> _AioHandle | None:
        message = await self._queue.get(fail=False)
        if message is None:
            return None
        return _AioHandle(message)


class _WorkPublisher:
    """Republica so o corpo e o contador. Nao copia x-death nem os outros headers."""

    def __init__(self, exchange: AbstractExchange, settings: Settings) -> None:
        self._exchange = exchange
        self._settings = settings

    async def republish(self, letter: DeadLetter, replay_count: int) -> None:
        message_id = letter.message_id or task_id_from_body(letter.body)
        message = aio_pika.Message(
            letter.body,
            headers={X_DLQ_REPLAY_COUNT_HEADER: replay_count},
            delivery_mode=DeliveryMode.PERSISTENT,
            content_type=CONTENT_TYPE_JSON,
            message_id=message_id,
        )
        await self._exchange.publish(message, routing_key=self._settings.tasks_routing_key)
        logger.info(
            "dlq message republished",
            extra={
                "task_id": task_id_from_body(letter.body),
                "message_id": message_id,
                "replay_count": replay_count,
                "routing_key": self._settings.tasks_routing_key,
            },
        )


def _log_report(report: ReplayReport, max_replays: int) -> None:
    logger.info(
        "dlq replay finished",
        extra={
            "drained": report.drained,
            "replayed": report.replayed,
            "parked": report.parked,
            "dry_run": report.dry_run,
            "max_replays": max_replays,
        },
    )
    for outcome in report.outcomes:
        if outcome.action != "park":
            continue
        logger.warning(
            "dlq message parked",
            extra={
                "task_id": outcome.task_id,
                "message_id": outcome.message_id,
                "replay_count": outcome.replay_count,
                "max_replays": max_replays,
                "dry_run": report.dry_run,
            },
        )


async def run_replay(
    settings: Settings,
    *,
    max_messages: int | None,
    max_replays: int,
    dry_run: bool,
) -> ReplayReport:
    """Abre o broker, reprocessa a DLQ e fecha a conexao (tambem em caso de erro)."""
    broker = BrokerConnection(settings)
    await broker.connect()
    try:
        report = await replay_dead_letters(
            _DlqSource(broker.topology.dlx_queue),
            _WorkPublisher(broker.topology.tasks_exchange, settings),
            max_messages=max_messages,
            max_replays=max_replays,
            dry_run=dry_run,
        )
    finally:
        await broker.close()
    _log_report(report, max_replays)
    return report


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.worker.replay",
        description=(
            "Republish messages from the dead letter queue (dlx_tasks) to the work queue. "
            "A collections.deque keeps the drain in FIFO order."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Plan the replay and put every message back. Nothing is published.",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Drain at most this many messages. The rest stay in the DLQ.",
    )
    parser.add_argument(
        "--max-replays",
        type=int,
        default=None,
        help=(
            "Park a message once x-dlq-replay-count reaches this value. "
            "Defaults to DLQ_REPLAY_MAX_ATTEMPTS."
        ),
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    """CLI: `python -m app.worker.replay`."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.max_messages is not None and args.max_messages < 1:
        parser.error("--max-messages must be a positive integer")
    if args.max_replays is not None and args.max_replays < 0:
        parser.error("--max-replays must be zero or a positive integer")

    settings = get_settings()
    configure_logging(settings.log_level)
    max_replays = settings.dlq_replay_max_attempts if args.max_replays is None else args.max_replays
    asyncio.run(
        run_replay(
            settings,
            max_messages=args.max_messages,
            max_replays=max_replays,
            dry_run=args.dry_run,
        )
    )


if __name__ == "__main__":
    main()
