"""Test fixtures for qserv-kafka tests."""

from collections.abc import AsyncGenerator, Generator, Iterator
from contextlib import aclosing
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
import pytest_asyncio
import respx
from aiokafka import AIOKafkaConsumer
from aioresponses import aioresponses
from faststream.kafka import KafkaBroker, TestKafkaBroker
from faststream_fastapi import FastStreamAPI
from google.cloud import bigquery, bigquery_storage, storage
from httpx2 import ASGITransport, AsyncClient
from pydantic import MySQLDsn, RedisDsn, SecretStr
from rubin.gafaelfawr import MockGafaelfawr, register_mock_gafaelfawr
from rubin.repertoire import Discovery, register_mock_discovery
from safir.arq import ArqMode
from safir.database import create_database_engine
from safir.kafka import KafkaConnectionSettings, SecurityProtocol
from safir.logging import configure_logging
from safir.testing.containers import FullKafkaContainer
from safir.testing.slack import MockSlackWebhook, mock_slack_webhook
from sqlalchemy.ext.asyncio import AsyncEngine
from structlog.stdlib import BoundLogger, get_logger
from testcontainers.core.network import Network
from testcontainers.mysql import MySqlContainer
from testcontainers.redis import RedisContainer

from qservkafka.config import BackendType, config
from qservkafka.factory import Factory, build_process_context
from qservkafka.main import create_app

from .support.constants import REDIS_IMAGE
from .support.data import QservKafkaData
from .support.kafka import KafkaTestManager
from .support.qserv import MockQserv, register_mock_qserv


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--update-test-data",
        action="store_true",
        default=False,
        help="Overwrite expected test output with current results",
    )


def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    for item in items:
        item.add_marker(pytest.mark.httpx2(assert_all_called=False))


@pytest.fixture
def aioresponses_mock() -> Iterator[aioresponses]:
    with aioresponses() as mock:
        yield mock


@pytest_asyncio.fixture
async def app(
    *,
    kafka_connection_settings: KafkaConnectionSettings,
    mock_qserv: MockQserv,
    mock_slack: MockSlackWebhook,
    redis: RedisContainer,
    monkeypatch: pytest.MonkeyPatch,
) -> FastStreamAPI:
    redis_host = redis.get_container_host_ip()
    redis_port = redis.get_exposed_port(6379)
    redis_url = RedisDsn(f"redis://{redis_host}:{redis_port}/0")
    poll_interval = timedelta(milliseconds=100)
    monkeypatch.setattr(config, "arq_mode", ArqMode.production)
    monkeypatch.setattr(config, "redis_url", redis_url)
    monkeypatch.setattr(config, "kafka", kafka_connection_settings)
    monkeypatch.setattr(config, "backend_poll_interval", poll_interval)
    return create_app()


@pytest_asyncio.fixture
async def client(app: FastStreamAPI) -> AsyncGenerator[AsyncClient]:
    """Return an ``httpx2.AsyncClient`` configured to talk to the test app."""
    async with AsyncClient(
        base_url="https://example.com/", transport=ASGITransport(app=app)
    ) as client:
        yield client


@pytest.fixture
def data(request: pytest.FixtureRequest) -> QservKafkaData:
    update = request.config.getoption("--update-test-data")
    return QservKafkaData(
        Path(__file__).parent / "data", update_test_data=update
    )


@pytest_asyncio.fixture
async def engine(
    mysql: MySqlContainer, monkeypatch: pytest.MonkeyPatch, logger: BoundLogger
) -> AsyncGenerator[AsyncEngine]:
    """Construct a SQLAlchemy engine for the test database."""
    url = MySQLDsn(mysql.get_connection_url())
    password = SecretStr("INSECURE-PASSWORD")
    monkeypatch.setattr(config, "qserv_database_password", password)
    monkeypatch.setattr(config, "qserv_database_url", url)
    engine = create_database_engine(str(url), config.qserv_database_password)
    await MockQserv.initialize(engine, logger)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def factory(
    *,
    mock_qserv: MockQserv,
    mock_slack: MockSlackWebhook,
    redis: RedisContainer,
    monkeypatch: pytest.MonkeyPatch,
    logger: BoundLogger,
) -> AsyncGenerator[Factory]:
    """Provide a component factory for tests.

    This fixture doesn't require the app and doesn't start an actual Kafka
    instance. Only use this for unit tests without a real Kafka.
    """
    redis_host = redis.get_container_host_ip()
    redis_port = redis.get_exposed_port(6379)
    redis_url = RedisDsn(f"redis://{redis_host}:{redis_port}/0")
    monkeypatch.setattr(config, "redis_url", redis_url)
    kafka_broker = KafkaBroker(**config.kafka.to_faststream_params())
    context = await build_process_context(kafka_broker)
    async with TestKafkaBroker(kafka_broker):
        await context.connect()
        async with aclosing(context):
            yield context.build_factory(logger)


@pytest_asyncio.fixture
async def factory_bigquery(
    *,
    mock_slack: MockSlackWebhook,
    redis: RedisContainer,
    monkeypatch: pytest.MonkeyPatch,
    logger: BoundLogger,
) -> AsyncGenerator[Factory]:
    """Provide a component factory for tests.

    This fixture doesn't require the app and doesn't start an actual Kafka
    instance. Only use this for unit tests without a real Kafka.

    Replace this with a real BigQuery mock once one has been written.
    """
    redis_host = redis.get_container_host_ip()
    redis_port = redis.get_exposed_port(6379)
    redis_url = RedisDsn(f"redis://{redis_host}:{redis_port}/0")
    monkeypatch.setattr(config, "redis_url", redis_url)
    monkeypatch.setattr(config, "backend", BackendType.BIGQUERY)
    kafka_broker = KafkaBroker(**config.kafka.to_faststream_params())
    with (
        patch.object(bigquery, "Client"),
        patch.object(bigquery_storage, "BigQueryReadClient"),
        patch.object(storage, "Client"),
    ):
        context = await build_process_context(kafka_broker)
        async with TestKafkaBroker(kafka_broker):
            await context.connect()
            async with aclosing(context):
                yield context.build_factory(logger)


@pytest.fixture(scope="session")
def global_kafka_container(
    kafka_docker_network: Network,
) -> Iterator[FullKafkaContainer]:
    container = FullKafkaContainer()
    container.with_network(kafka_docker_network)
    container.with_network_aliases("kafka")
    with container as kafka:
        yield kafka


@pytest_asyncio.fixture
async def kafka_broker(
    kafka_connection_settings: KafkaConnectionSettings,
) -> AsyncGenerator[KafkaBroker]:
    broker = KafkaBroker(
        **kafka_connection_settings.to_faststream_params(),
        client_id="pytest-broker",
    )
    await broker.start()
    yield broker
    await broker.stop()


@pytest.fixture
def kafka_container(
    global_kafka_container: FullKafkaContainer,
) -> FullKafkaContainer:
    global_kafka_container.reset()
    return global_kafka_container


@pytest.fixture
def kafka_connection_settings(
    kafka_container: FullKafkaContainer, monkeypatch: pytest.MonkeyPatch
) -> KafkaConnectionSettings:
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS")
    monkeypatch.delenv("KAFKA_SECURITY_PROTOCOL")
    return KafkaConnectionSettings(
        bootstrap_servers=kafka_container.get_bootstrap_server(),
        security_protocol=SecurityProtocol.PLAINTEXT,
    )


@pytest.fixture(scope="session")
def kafka_docker_network() -> Iterator[Network]:
    with Network() as network:
        yield network


@pytest.fixture
def kafka_manager(
    data: QservKafkaData,
    kafka_broker: KafkaBroker,
    kafka_status_consumer: AIOKafkaConsumer,
) -> KafkaTestManager:
    return KafkaTestManager(data, kafka_broker, kafka_status_consumer)


@pytest_asyncio.fixture
async def kafka_status_consumer(
    kafka_connection_settings: KafkaConnectionSettings,
) -> AsyncGenerator[AIOKafkaConsumer]:
    consumer = AIOKafkaConsumer(
        config.job_status_topic,
        **kafka_connection_settings.to_aiokafka_params(),
        client_id="pytest-consumer",
    )
    await consumer.start()
    yield consumer
    await consumer.stop()


@pytest.fixture
def logger() -> BoundLogger:
    configure_logging(
        profile=config.log_profile,
        log_level=config.log_level,
        name="qservkafka",
        add_timestamp=True,
    )
    return get_logger("qservkafka")


@pytest.fixture(autouse=True)
def mock_discovery(
    httpx2_mock: respx.Router, monkeypatch: pytest.MonkeyPatch
) -> Discovery:
    monkeypatch.setenv("REPERTOIRE_BASE_URL", "https://example.com/repertoire")
    path = Path(__file__).parent / "data" / "discovery.json"
    return register_mock_discovery(httpx2_mock, path)


@pytest_asyncio.fixture(autouse=True)
async def mock_gafaelfawr(
    mock_discovery: Discovery,
    httpx2_mock: respx.Router,
    monkeypatch: pytest.MonkeyPatch,
) -> MockGafaelfawr:
    mock = await register_mock_gafaelfawr(httpx2_mock)
    token = mock.create_token("qserv-kafka", scopes=["admin:userinfo"])
    monkeypatch.setattr(config, "gafaelfawr_token", SecretStr(token))
    return mock


@pytest_asyncio.fixture(ids=["good"], params=[False])
async def mock_qserv(
    *,
    data: QservKafkaData,
    httpx2_mock: respx.Router,
    aioresponses_mock: aioresponses,
    engine: AsyncEngine,
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncGenerator[MockQserv]:
    """Mock the Qserv REST API.

    This mock is designed for pytest indirect parameterization. Tests that
    want to use flaky web services that fail ever other time should inject a
    parameter of `True`.

    Examples
    --------
    Add the following mark before tests that should repeat the test with a
    flaky web service.

    .. code-block:: python

       @pytest.mark.parametrize(
           "mock_qserv", [False, True], ids=["good", "flaky"], indirect=True
       )
    """
    if request.param:
        delay = timedelta(milliseconds=10)
        monkeypatch.setattr(config, "backend_retry_delay", delay)
    async with register_mock_qserv(
        data,
        httpx2_mock,
        aioresponses_mock,
        engine=engine,
        base_url=str(config.qserv_rest_url),
        flaky=request.param,
    ) as mock_qserv:
        yield mock_qserv


@pytest.fixture
def mock_slack(
    monkeypatch: pytest.MonkeyPatch, httpx2_mock: respx.Router
) -> MockSlackWebhook:
    """Mock a Slack webhook."""
    webhook = SecretStr("https://slack.example.com/webhook")
    monkeypatch.setattr(config.slack, "enabled", True)
    monkeypatch.setattr(config.slack, "webhook", webhook)
    return mock_slack_webhook(webhook.get_secret_value(), httpx2_mock)


@pytest.fixture(scope="session")
def mysql() -> Generator[MySqlContainer]:
    """Start a MySQL database container for testing."""
    assert config.qserv_database_password
    password = config.qserv_database_password.get_secret_value()
    with MySqlContainer(
        dialect="asyncmy", username="qserv", password=password
    ) as mysql:
        yield mysql


@pytest.fixture
def redis(redis_container: RedisContainer) -> RedisContainer:
    """Wrap the session fixture to clear data before each test."""
    redis_container.get_client().flushall()
    return redis_container


@pytest.fixture(scope="session")
def redis_container() -> Generator[RedisContainer]:
    """Start a Redis container for testing."""
    assert config.redis_password
    password = config.redis_password.get_secret_value()
    with RedisContainer(image=REDIS_IMAGE, password=password) as redis:
        yield redis
