"""A leitura de profundidade da fila precisa ir ao broker, nao ao cache.

`purged_topology` declara `test_tasks` no canal robusto do teste. Depois disso
`channel.declare_queue(..., passive=True)` no aio-pika devolve o objeto em
cache e a contagem daquela declaracao original. Sem um Queue.Declare passivo
de verdade, `wait_for_empty_queue` via a sobra de um teste anterior mesmo
depois do purge -- e o flake de CI em `test_published_task_is_processed_and_persisted`.
"""

import uuid

from aio_pika.abc import AbstractChannel

from app.core.broker import TaskPublisher
from app.core.config import Settings
from app.core.topology import DeclaredTopology, declare_topology
from tests.integration.conftest import queue_message_count

EVENT_TYPE = "integration.queue_depth"


async def test_queue_message_count_tracks_publish_and_purge(
    settings: Settings,
    purged_topology: DeclaredTopology,
    broker_channel: AbstractChannel,
) -> None:
    """Publicar e purgar mudam a profundidade lida no mesmo canal da fixture."""
    queue_name = settings.tasks_queue_name
    assert await queue_message_count(broker_channel, queue_name) == 0

    publisher = TaskPublisher.from_topology(purged_topology, settings)
    await publisher.publish(uuid.uuid4(), EVENT_TYPE, {"n": 1})

    assert await queue_message_count(broker_channel, queue_name) == 1

    await purged_topology.tasks_queue.purge()
    assert await queue_message_count(broker_channel, queue_name) == 0


async def test_queue_message_count_is_not_stuck_on_the_declare_snapshot(
    settings: Settings,
    broker_channel: AbstractChannel,
) -> None:
    """Uma sobra vista no declare nao pode sobreviver ao purge na leitura."""
    topology = await _declare_and_seed_leftover(broker_channel, settings)
    leftover_at_declare = topology.tasks_queue.declaration_result.message_count
    assert leftover_at_declare == 1

    await topology.tasks_queue.purge()
    assert await queue_message_count(broker_channel, settings.tasks_queue_name) == 0


async def _declare_and_seed_leftover(
    broker_channel: AbstractChannel,
    settings: Settings,
) -> DeclaredTopology:
    """Deixa 1 mensagem pronta e redeclara a topologia, como o teste seguinte faria."""
    topology = await declare_topology(broker_channel, settings)
    for queue in (topology.tasks_queue, topology.retry_queue, topology.dlx_queue):
        await queue.purge()

    publisher = TaskPublisher.from_topology(topology, settings)
    await publisher.publish(uuid.uuid4(), EVENT_TYPE, {"leftover": True})
    assert await queue_message_count(broker_channel, settings.tasks_queue_name) == 1

    # Nova declaracao no MESMO canal: e o que `purged_topology` faz no teste
    # seguinte, e o snapshot dessa declare e o que o cache devolvia.
    return await declare_topology(broker_channel, settings)
