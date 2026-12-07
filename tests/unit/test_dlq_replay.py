"""Replay da DLQ: FIFO no deque, teto de tentativas, dry-run e limite.

O broker e um fake. O que estes testes travam e a ordem em que as mensagens
saem do deque, a decisao de republicar ou estacionar, e o fato de que dry-run
e o limite nao publicam nem leem alem do combinado.
"""

import json
from typing import Any

import pytest
from aio_pika import DeliveryMode

from app.core.broker import BODY_EVENT_TYPE, BODY_PAYLOAD, BODY_TASK_ID
from app.core.config import Settings
from app.core.constants import (
    X_DLQ_REPLAY_COUNT_HEADER,
    X_FAILURE_REASON_HEADER,
    X_RETRY_COUNT_HEADER,
)
from app.worker.main import _send_to_dead_letter
from app.worker.replay import (
    DeadLetter,
    _build_parser,
    _WorkPublisher,
    main,
    replay_count_from_headers,
    replay_dead_letters,
    task_id_from_body,
)
from tests.fakes import FakeIncomingMessage, FakePublisher


class FakeHandle:
    """Handle em memoria: registra ack e requeue numa lista compartilhada."""

    def __init__(self, letter: DeadLetter, events: list[tuple[str, str | None]]) -> None:
        self.letter = letter
        self._events = events

    async def ack(self) -> None:
        self._events.append(("ack", task_id_from_body(self.letter.body)))

    async def requeue(self) -> None:
        self._events.append(("requeue", task_id_from_body(self.letter.body)))


class FakeSource:
    """DLQ em memoria. `pull` devolve None quando o que foi semeado acaba."""

    def __init__(self, letters: list[DeadLetter]) -> None:
        self.remaining = list(letters)
        self.pulls = 0
        self.events: list[tuple[str, str | None]] = []

    async def pull(self) -> FakeHandle | None:
        self.pulls += 1
        if not self.remaining:
            return None
        return FakeHandle(self.remaining.pop(0), self.events)


class FakeWorkPublisher:
    """Acumula republicacoes. `fail_on` levanta no task_id indicado."""

    def __init__(self, fail_on: str | None = None) -> None:
        self.published: list[tuple[DeadLetter, int]] = []
        self._fail_on = fail_on

    async def republish(self, letter: DeadLetter, replay_count: int) -> None:
        if task_id_from_body(letter.body) == self._fail_on:
            raise RuntimeError("confirm failed")
        self.published.append((letter, replay_count))


def _letter(task_id: str, replay_count: int | None = None) -> DeadLetter:
    headers: dict[str, Any] = {}
    if replay_count is not None:
        headers[X_DLQ_REPLAY_COUNT_HEADER] = replay_count
    body = json.dumps(
        {
            BODY_TASK_ID: task_id,
            BODY_EVENT_TYPE: "demo",
            BODY_PAYLOAD: {"n": task_id},
        }
    ).encode()
    return DeadLetter(body=body, headers=headers, message_id=task_id)


def _ids(published: list[tuple[DeadLetter, int]]) -> list[tuple[str | None, int]]:
    return [(task_id_from_body(letter.body), count) for letter, count in published]


@pytest.mark.parametrize(
    ("headers", "expected"),
    [
        pytest.param(None, 0, id="ausente"),
        pytest.param({}, 0, id="vazio"),
        pytest.param({X_DLQ_REPLAY_COUNT_HEADER: 2}, 2, id="contador-2"),
        pytest.param({X_DLQ_REPLAY_COUNT_HEADER: "2"}, 0, id="string-nao-conta"),
        pytest.param({X_DLQ_REPLAY_COUNT_HEADER: -1}, 0, id="negativo-nao-conta"),
        pytest.param({X_DLQ_REPLAY_COUNT_HEADER: True}, 0, id="bool-nao-conta"),
    ],
)
def test_replay_count_from_headers(headers: dict[str, Any] | None, expected: int) -> None:
    assert replay_count_from_headers(headers) == expected


async def test_replays_in_fifo_order() -> None:
    """A mais antiga (append primeiro) e a primeira a sair por popleft."""
    source = FakeSource([_letter("a"), _letter("b"), _letter("c")])
    publisher = FakeWorkPublisher()

    report = await replay_dead_letters(
        source,
        publisher,
        max_messages=None,
        max_replays=3,
        dry_run=False,
    )

    assert _ids(publisher.published) == [("a", 1), ("b", 1), ("c", 1)]
    assert [outcome.task_id for outcome in report.outcomes] == ["a", "b", "c"]
    assert [outcome.action for outcome in report.outcomes] == ["replay", "replay", "replay"]
    assert source.events == [("ack", "a"), ("ack", "b"), ("ack", "c")]
    # Tres mensagens e um pull que encontra a fila vazia.
    assert source.pulls == 4
    assert publisher.published[0][0].body == _letter("a").body
    assert report.replayed == 3
    assert report.parked == 0


async def test_parks_messages_that_reached_the_replay_cap() -> None:
    """Contador >= teto fica na DLQ. O anterior ao teto ainda e republicado."""
    source = FakeSource([_letter("a", 0), _letter("b", 3), _letter("c", 2)])
    publisher = FakeWorkPublisher()

    report = await replay_dead_letters(
        source,
        publisher,
        max_messages=None,
        max_replays=3,
        dry_run=False,
    )

    assert _ids(publisher.published) == [("a", 1), ("c", 3)]
    assert [(outcome.task_id, outcome.action) for outcome in report.outcomes] == [
        ("a", "replay"),
        ("b", "park"),
        ("c", "replay"),
    ]
    assert report.parked == 1
    # "b" volta depois das republicacoes, sozinha: nao ha inversao a observar.
    assert source.events == [("ack", "a"), ("ack", "c"), ("requeue", "b")]
    parked = report.outcomes[1]
    assert parked.replay_count == 3
    assert parked.message_id == "b"


async def test_dry_run_requeues_without_publishing() -> None:
    """Dry-run calcula o plano, nao publica, e devolve da mais nova para a mais antiga.

    O nack com requeue insere na cabeca. Devolver C, depois B, depois A recoloca
    a fila como A, B, C.
    """
    source = FakeSource([_letter("a", 0), _letter("b", 3), _letter("c", 1)])
    publisher = FakeWorkPublisher()

    report = await replay_dead_letters(
        source,
        publisher,
        max_messages=None,
        max_replays=3,
        dry_run=True,
    )

    assert publisher.published == []
    assert report.dry_run is True
    assert [(outcome.task_id, outcome.action) for outcome in report.outcomes] == [
        ("a", "replay"),
        ("b", "park"),
        ("c", "replay"),
    ]
    assert source.events == [("requeue", "c"), ("requeue", "b"), ("requeue", "a")]


async def test_max_messages_stops_the_drain() -> None:
    """So as N primeiras sao lidas. O resto nem chega a ser um pull."""
    source = FakeSource([_letter(name) for name in ("a", "b", "c", "d", "e")])
    publisher = FakeWorkPublisher()

    report = await replay_dead_letters(
        source,
        publisher,
        max_messages=2,
        max_replays=3,
        dry_run=False,
    )

    assert source.pulls == 2
    assert [task_id_from_body(letter.body) for letter in source.remaining] == ["c", "d", "e"]
    assert _ids(publisher.published) == [("a", 1), ("b", 1)]
    assert [outcome.task_id for outcome in report.outcomes] == ["a", "b"]
    assert report.drained == 2


async def test_republish_failure_returns_the_rest_to_the_dlq() -> None:
    """Confirm recusado: o que ja teve ack fica publicado; o resto volta em ordem."""
    source = FakeSource([_letter("a"), _letter("b"), _letter("c")])
    publisher = FakeWorkPublisher(fail_on="b")

    with pytest.raises(RuntimeError, match="confirm failed"):
        await replay_dead_letters(
            source,
            publisher,
            max_messages=None,
            max_replays=3,
            dry_run=False,
        )

    assert _ids(publisher.published) == [("a", 1)]
    assert source.events == [("ack", "a"), ("requeue", "c"), ("requeue", "b")]


async def test_republish_drops_x_death_and_sets_the_next_count(settings: Settings) -> None:
    """A mensagem que volta para a fila de trabalho nao herda o orcamento de retry gasto."""
    exchange_messages: list[tuple[Any, str]] = []

    class _Exchange:
        async def publish(self, message: Any, routing_key: str) -> None:
            exchange_messages.append((message, routing_key))

    letter = DeadLetter(
        body=json.dumps({BODY_TASK_ID: "a"}).encode(),
        headers={
            "x-death": [{"count": 3, "reason": "rejected"}],
            X_RETRY_COUNT_HEADER: 3,
            X_DLQ_REPLAY_COUNT_HEADER: 1,
        },
        message_id=None,
    )
    await _WorkPublisher(_Exchange(), settings).republish(letter, replay_count=2)

    assert len(exchange_messages) == 1
    message, routing_key = exchange_messages[0]
    assert routing_key == settings.tasks_routing_key
    assert message.body == letter.body
    assert dict(message.headers) == {X_DLQ_REPLAY_COUNT_HEADER: 2}
    assert message.delivery_mode == DeliveryMode.PERSISTENT
    assert message.message_id == "a"


async def test_dead_letter_preserves_replay_count_and_omits_it_when_absent(
    settings: Settings,
    fake_publisher: FakePublisher,
) -> None:
    """Sem esta copia o teto zeraria no proximo ciclo e o replay nao teria fim."""
    replayed = FakeIncomingMessage(
        body=b"{}",
        headers={X_DLQ_REPLAY_COUNT_HEADER: 2},
        exchange=settings.tasks_exchange_name,
        routing_key=settings.tasks_routing_key,
    )
    await _send_to_dead_letter(
        replayed,
        headers={X_FAILURE_REASON_HEADER: "boom"},
        publisher=fake_publisher,
    )

    assert replayed.acks == 1
    dead = fake_publisher.dlx_messages[0]
    assert dead.headers[X_DLQ_REPLAY_COUNT_HEADER] == 2
    assert dead.headers[X_FAILURE_REASON_HEADER] == "boom"

    fresh = FakeIncomingMessage(
        body=b"{}",
        exchange=settings.tasks_exchange_name,
        routing_key=settings.tasks_routing_key,
    )
    await _send_to_dead_letter(
        fresh,
        headers={X_FAILURE_REASON_HEADER: "boom"},
        publisher=fake_publisher,
    )
    assert X_DLQ_REPLAY_COUNT_HEADER not in fake_publisher.dlx_messages[1].headers


def test_cli_flags_cover_dry_run_limit_and_cap() -> None:
    """Os tres interruptores que o README documenta chegam no comando."""
    parser = _build_parser()
    args = parser.parse_args(["--dry-run", "--max-messages", "10", "--max-replays", "1"])
    assert args.dry_run is True
    assert args.max_messages == 10
    assert args.max_replays == 1

    defaults = parser.parse_args([])
    assert defaults.dry_run is False
    assert defaults.max_messages is None
    assert defaults.max_replays is None


def test_cli_rejects_a_non_positive_limit_before_touching_the_broker() -> None:
    with pytest.raises(SystemExit) as exc:
        main(["--max-messages", "0"])
    assert exc.value.code == 2
