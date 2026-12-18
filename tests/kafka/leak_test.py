"""Test for memory leaks in query processing.

Each test repeats the leak tracing setup, rather than using a fixture, to
ensure that the setup code is not included in the traced memory.
"""

import gc
import sys
import tracemalloc
from datetime import UTC, datetime

import pytest
import respx
from asgi_lifespan import LifespanManager
from fastapi import FastAPI
from safir.logging import LogLevel
from safir.metrics import metrics_configuration_factory

from qservkafka.config import config
from qservkafka.dependencies.context import context_dependency
from qservkafka.factory import Factory

from ..support.arq import ArqWorkers
from ..support.data import QservKafkaData
from ..support.kafka import KafkaTestManager
from ..support.qserv import MockQserv


@pytest.fixture(autouse=True)
def disable_metrics(monkeypatch: pytest.MonkeyPatch) -> None:
    """Disable the metrics events mock.

    Disable metrics events logging entirely, rather than using the mock.
    Otherwise, we accomulate metrics events in memory, which causes false
    positives for memory leaks.
    """
    monkeypatch.delenv("METRICS_MOCK")
    monkeypatch.setattr(config, "metrics", metrics_configuration_factory())


@pytest.fixture(autouse=True)
def set_log_level(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reduce log noise.

    The leak test runs a bunch of queries, so cut down on logging. Debug-level
    logging also appears to allocate a lot of memory. Hopefully this is not a
    real memory leak.
    """
    monkeypatch.setattr(config, "log_level", LogLevel.WARNING)


async def run_job(
    *,
    data: QservKafkaData,
    factory: Factory,
    kafka_manager: KafkaTestManager,
    mock_qserv: MockQserv,
    arq_workers: ArqWorkers,
    execution_id: int,
) -> None:
    """Run a single job end-to-end."""
    job = await kafka_manager.start_query("jobs/data")
    status = await kafka_manager.wait_for_status(
        "status/data-started", execution_id=str(execution_id)
    )
    assert status.query_info
    start_time = status.query_info.start_time
    await mock_qserv.store_results(job)
    qserv_status = data.read_qserv_status(
        "qserv/data-completed",
        query_id=execution_id,
        query_begin=start_time,
        last_update=datetime.now(tz=UTC),
    )
    await mock_qserv.update_status(execution_id, qserv_status)
    assert await arq_workers.run_workers(2) == 2
    await kafka_manager.wait_for_status(
        "status/data-completed", execution_id=str(execution_id)
    )


@pytest.mark.asyncio
@pytest.mark.timeout(300)
async def test_leak(
    *,
    data: QservKafkaData,
    app: FastAPI,
    kafka_manager: KafkaTestManager,
    mock_qserv: MockQserv,
    httpx2_mock: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test for memory leaks in a full end-to-end Kafka flow."""
    async with LifespanManager(app):
        factory = context_dependency.create_factory()
        arq_workers = ArqWorkers(factory._context)

        # Run a single job to force any memory allocations that only happen
        # once, during the first job.
        await run_job(
            data=data,
            factory=factory,
            kafka_manager=kafka_manager,
            mock_qserv=mock_qserv,
            arq_workers=arq_workers,
            execution_id=1,
        )

        # Start tracing memory.
        gc.collect()
        tracemalloc.start()
        start_usage = tracemalloc.get_traced_memory()[0]

        # Run 100 jobs through the system end to end.
        for i in range(2, 102):
            await run_job(
                data=data,
                factory=factory,
                kafka_manager=kafka_manager,
                mock_qserv=mock_qserv,
                arq_workers=arq_workers,
                execution_id=i,
            )

        # Delete as much known stored data as possible, force garbage
        # collection, and then stop tracing memory and gather usage.
        del arq_workers
        mock_qserv.reset()
        httpx2_mock.reset()
        gc.collect()
        end_usage = tracemalloc.get_traced_memory()[0]

        # In practice memory usage change is never zero because Python and its
        # libraries aggressively cache a lot of objects. Fail only if more
        # than 380KB was leaked.
        #
        # About 58KB of this is the HTTPX2 cache of parsed URLs, which is
        # limited to 128 entries and is full by the end of this test. Measured
        # usage is 305-337KB after 100 jobs and 326KB after 200 jobs, so it
        # does not grow in proportion to the number of jobs.
        limit = 380_000
        if end_usage - start_usage >= limit:
            snapshot = tracemalloc.take_snapshot()
            top_stats = snapshot.statistics("lineno")
            for stat in top_stats[:10]:
                sys.stdout.write(str(stat) + "\n")
            assert end_usage - start_usage < limit
        tracemalloc.stop()
