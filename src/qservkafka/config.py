"""Application settings."""

from datetime import timedelta
from enum import StrEnum
from typing import Any, Self

from arq.connections import RedisSettings
from arq.constants import default_queue_name
from httpx2 import USE_CLIENT_DEFAULT, BasicAuth
from pydantic import (
    BaseModel,
    Field,
    HttpUrl,
    MySQLDsn,
    SecretStr,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict
from safir.arq import ArqMode, build_arq_redis_settings
from safir.kafka import KafkaConnectionSettings
from safir.logging import LogLevel, Profile
from safir.metrics import MetricsConfiguration, metrics_configuration_factory
from safir.pydantic import EnvRedisDsn, HumanTimedelta

from .constants import ARQ_TIMEOUT_GRACE

__all__ = [
    "BackendType",
    "Config",
    "SlackConfig",
    "config",
]


class BackendType(StrEnum):
    """Supported database backend types.

    These values use canonical capitalization (Qserv, BigQuery). Metrics
    events use separate hardcoded names (qserv_success, bigquery_success)
    so changes here don't affect metrics dashboards.
    """

    QSERV = "Qserv"
    BIGQUERY = "BigQuery"


class SlackConfig(BaseSettings):
    """Configuration for Slack exception notifications."""

    enabled: bool = Field(
        False,
        title="Slack enabled",
        description="Whether to send exceptions to Slack",
        validation_alias="QSERV_KAFKA_SLACK_ENABLED",
    )

    webhook: SecretStr | None = Field(
        None,
        title="Slack webhook for alerts",
        description="Alerts will be posted to this Slack webhook",
        validation_alias="QSERV_KAFKA_SLACK_WEBHOOK",
    )

    @model_validator(mode="after")
    def validate_config(self) -> Self:
        if self.enabled and self.webhook is None:
            msg = "If enabled is true, then webhook must be set"
            raise ValueError(msg)
        return self


class SentryConfig(BaseModel):
    """Sentry configuration for qserv-kafka.

    This configuration is not used internally because we want to initialize
    Sentry directly from environment variables before the config initialized.
    It has to be present in the Config model because we want to forbid unknown
    configuration settings, but we want to specify the values for these env
    vars under the ``config`` key in Phalanx. If we don't declare these
    settings in the Config model, then we'd get an error when we try to
    instantiate it.
    """

    enabled: bool = Field(False, title="Whether to send exceptions to Sentry")
    traces_sample_rate: float = Field(
        0.0,
        title="Sentry trace sample rate",
        description="The percentage of traces to be sent to sentry.",
        ge=0.0,
        le=1.0,
    )


class Config(BaseSettings):
    """Configuration for qserv-kafka."""

    model_config = SettingsConfigDict(
        env_prefix="QSERV_KAFKA_", case_sensitive=False
    )

    arq_fast_max_jobs: int = Field(
        50,
        title="Concurrent fast worker jobs per pod",
        description=(
            "Fast jobs are I/O-bound, so default to a higher default than"
            " the slow queue for CPU-intensive workers"
        ),
    )

    arq_fast_max_result_cells: int = Field(
        1000000,
        title="Maximum number of cells in the result for fast workers",
        description=(
            "Queries that complete immediately (for example, BigQuery cache"
            " hits) but whose results have more cells (rows times columns)"
            " than this are sent to the slow workers."
        ),
    )

    arq_fast_queue: str = Field(
        "arq:upload",
        title="arq queue for fast actions",
        description=(
            "Separate arq queue for fast actions such as starting jobs with"
            " table uploads. Jobs in this queue should take a couple of"
            " minutes or less to run."
        ),
    )

    arq_mode: ArqMode = Field(
        ArqMode.production,
        title="arq queue mode",
        description="Used by the test suite to switch to a mock queue",
    )

    arq_slow_max_jobs: int = Field(
        2,
        title="Concurrent result worker jobs per pod",
        description=(
            "Result workers can only use one CPU and are CPU-bound, so setting"
            " this value higher than 2 will normally not be helpful"
        ),
    )

    arq_slow_queue: str = Field(
        default_queue_name,
        title="arq queue for slow actions",
        description=(
            "The arq queue name that handles slow, resource-intensive"
            " operations such as result processing"
        ),
    )

    backend: BackendType = Field(
        BackendType.QSERV,
        title="Database backend",
        description="Which database backend to use (Qserv or BigQuery)",
    )

    backend_api_timeout: HumanTimedelta = Field(
        timedelta(seconds=30),
        title="Backend API call timeout",
        description=(
            "Timeout for individual backend API calls (get_job, "
            "list_jobs, etc.). Used by both Qserv REST API and BigQuery API."
        ),
    )

    backend_poll_interval: HumanTimedelta = Field(
        timedelta(seconds=1),
        title="Backend poll interval",
        description="How frequently to poll the backend for query status",
    )

    backend_retry_count: int = Field(
        3,
        title="Number of Backend retries",
        description=(
            "How many times to retry a Backend API call before giving up"
        ),
    )

    backend_retry_delay: HumanTimedelta = Field(
        timedelta(seconds=1),
        title="Backend retry delay",
        description="How long to pause between retries of backend API calls",
    )

    bigquery_location: str = Field(
        "US",
        title="BigQuery location",
        description="BigQuery processing location",
    )

    bigquery_max_bytes_billed: int | None = Field(
        None,
        title="BigQuery maximum bytes billed",
        description=(
            "Maximum bytes that can be billed for a single query. "
            "Queries exceeding this will fail. None means no limit."
        ),
    )

    bigquery_read_max_streams: int = Field(
        1,
        title="BigQuery Storage read streams",
        description=(
            "Maximum number of parallel BigQuery Storage API streams used to"
            " download a query result."
        ),
        ge=1,
    )

    max_result_bytes: int | None = Field(
        None,
        title="Maximum result bytes",
        description=(
            "Maximum bytes that can be returned for a single query. "
            "Results exceeding this will be truncated and returned with "
            "an overflow marker. None means no limit."
        ),
    )

    bigquery_project: str = Field(
        "",
        title="BigQuery project ID",
        description="GCP project ID containing the BigQuery datasets to query",
    )

    bigquery_job_project: str | None = Field(
        None,
        title="BigQuery job project ID",
        description=(
            "GCP project ID to use for BigQuery jobs. "
            "If not set, bigquery_project will be used."
        ),
    )

    bigquery_upload_dataset: str = Field(
        "tap_uploads",
        title="BigQuery upload dataset",
        description="Dataset that holds tables uploads.",
    )

    bigquery_upload_project: str | None = Field(
        None,
        title="BigQuery upload project ID",
        description=(
            "GCP project ID containing the dataset for table uploads."
            " If not set table uploads are not supported."
        ),
    )

    bigquery_upload_timeout: HumanTimedelta = Field(
        timedelta(minutes=5),
        title="BigQuery table upload timeout",
        description=(
            "Maximum time to wait for BigQuery to load an uploaded table."
        ),
    )

    consumer_group_id: str | None = Field(
        "qserv", title="Kafka consumer group ID"
    )

    gafaelfawr_token: SecretStr = Field(
        ...,
        title="Gafaelfawr token",
        description="Token to use for Gafaelfawr API calls",
    )

    job_cancel_topic: str = Field(
        "lsst.tap.job-delete", title="Topic for job cancellation requests"
    )

    job_run_batch_size: int = Field(10, title="Batch size for job requests")

    job_run_max_bytes: int = Field(
        10 * 1024 * 1024,
        title="Batch size in bytes for job requests",
        description=(
            "Wide queries may result in Kafka messages that are 500KiB or"
            " larger, so this number should be at least the batch size"
            " times the maximum typical size of a query request"
        ),
    )

    job_run_topic: str = Field(
        "lsst.tap.job-run", title="Topic for job requests"
    )

    job_status_topic: str = Field(
        "lsst.tap.job-status", title="Topic for job status"
    )

    kafka: KafkaConnectionSettings = Field(
        default_factory=KafkaConnectionSettings,
        title="Kafka connection settings",
    )

    log_level: LogLevel = Field(
        LogLevel.INFO, title="Log level of the application's logger"
    )

    log_profile: Profile = Field(
        Profile.production, title="Application logging profile"
    )

    metrics: MetricsConfiguration = Field(
        default_factory=metrics_configuration_factory,
        title="Metrics configuration",
    )

    name: str = Field("qserv-kafka", title="Name of application")

    parquet_batch_bytes: int = Field(
        32 * 1024 * 1024,
        title="VOParquet batch byte target",
        description=(
            "Approximate size in bytes of the row data to accumulate before"
            " converting it to an Arrow record batch when encoding VOParquet."
            " Python object overhead is not included. Batches are also"
            " limited by parquet_batch_cells."
        ),
        ge=1024 * 1024,
    )

    parquet_batch_cells: int = Field(
        250000,
        title="VOParquet batch cell limit",
        description=(
            "Maximum number of cells (rows times columns) to accumulate as"
            " Python objects before converting them to an Arrow record batch"
            " when encoding VOParquet. Limits memory usage for results with"
            " lots of small values, where Python object overhead is larger"
            " than the data. The maximum batch size in rows is this value"
            " divided by the column count (at least one row)."
        ),
        ge=1000,
        le=10000000,
    )

    parquet_row_group_bytes: int = Field(
        128 * 1024 * 1024,
        title="VOParquet row group byte target",
        description=(
            "Target size in bytes of the uncompressed Arrow data in each"
            " Parquet row group. A whole row group is held in memory while it"
            " is written, so peak encoder memory is a few times this value."
        ),
        ge=1024 * 1024,
    )

    qserv_database_overflow: int = Field(
        20,
        title="Qserv MySQL connection overflow",
        description=(
            "The maximum number of connections to open to the Qserv MySQL"
            " server above and beyond the pool size. Connections will then"
            " be closed when idle until the connection count returns to the"
            " pool size."
        ),
    )

    qserv_database_password: SecretStr | None = Field(
        None, title="Qserv MySQL password"
    )

    qserv_database_pool_size: int = Field(
        10,
        title="Qserv MySQL pool size",
        description=(
            "Number of Qserv MySQL connections to keep open. The number of"
            " open connections will not drop below this even if the Qserv"
            " Kafka bridge is idle."
        ),
    )

    qserv_database_connect_timeout: int = Field(
        10,
        title="Qserv database connection timeout",
        description=(
            "Timeout (seconds) for establishing a database connection to Qserv"
        ),
    )

    qserv_database_read_timeout: int = Field(
        60,
        title="Qserv database read timeout",
        description="Timeout (seconds) for reading from the Qserv database",
    )

    qserv_database_url: MySQLDsn | None = Field(
        None,
        title="Qserv MySQL DSN",
        description="Required when backend is Qserv",
    )

    qserv_delete_queries: bool = Field(
        True,
        title="Delete completed queries",
        description=(
            "Whether to clean up completed queries explicitly after each"
            " query completes. If set to false, the query results are left"
            " in Qserv for it to clean up itself."
        ),
    )

    qserv_rest_max_connections: int = Field(
        15,
        title="Max Qserv REST API connections",
        description=(
            "How many connections the bridge will open to the Qserv REST API"
            " simultaneously. This should be set to a little larger than the"
            " job run queue batch size to provide some headroom for the"
            " job monitor and any cancel processing."
        ),
    )

    qserv_rest_password: SecretStr | None = Field(
        None,
        title="Qserv REST API password",
        description=(
            "HTTP Basic Authentication password. If set, the REST API username"
            " must also be set."
        ),
    )

    qserv_rest_send_api_version: bool = Field(
        True,
        title="Send Qserv REST API version",
        description=(
            "If true, send the expected Qserv REST API version as part of"
            " each request, which will cause Qserv to reject the request if"
            " the API version is not known"
        ),
    )

    qserv_rest_url: HttpUrl | None = Field(
        None,
        title="Qserv REST API URL",
        description="Required when backend is Qserv",
    )

    qserv_rest_username: str | None = Field(
        None,
        title="Qserv REST API username",
        description=(
            "HTTP Basic Authentication username. If set, the REST API username"
            " must also be set."
        ),
    )

    qserv_upload_delete_timeout: HumanTimedelta = Field(
        timedelta(minutes=5),
        title="Qserv table upload timeout",
        description=(
            "Maximum timeout for a REST API call to Qserv to delete an"
            " uploaded table. This includes the time spent waiting for a free"
            " connection."
        ),
    )

    qserv_upload_timeout: HumanTimedelta = Field(
        timedelta(minutes=5),
        title="Qserv table upload timeout",
        description=(
            "Maximum timeout for a REST API call to Qserv to upload a table."
            " This includes the time spent waiting for a free connection and"
            " the time spent downloading the table and schema from its source."
        ),
    )

    redis_max_connections: int = Field(
        15,
        title="Redis connection pool size",
        description=(
            "Should be larger than the batch size to handle simultaneous"
            " quota requests for the batch, plus an extra connection for"
            " the background monitor and another for cancel messages"
        ),
    )

    redis_password: SecretStr = Field(
        ..., title="Redis password", description="Password for Redis server"
    )

    redis_url: EnvRedisDsn = Field(
        ...,
        title="Redis DSN",
        description="DSN for the Redis server storing query state",
    )

    result_timeout: HumanTimedelta = Field(
        timedelta(minutes=10),
        title="Timeout for result processing",
        description=(
            "How long to wait for result processing: retrieving the result"
            " rows from the backend, encoding them, and writing them to the"
            " upload PUT URL. This should be aligned with the Kubernetes"
            " shutdown grace period."
        ),
    )

    sentry: SentryConfig | None = Field(None, title="Sentry configuration")

    slack: SlackConfig = Field(SlackConfig(), title="Slack configuration")

    tap_service: str = Field(
        ...,
        title="TAP service name",
        description="Used to determine which TAP quota to apply",
    )

    @property
    def arq_redis_settings(self) -> RedisSettings:
        """Redis settings for arq."""
        return build_arq_redis_settings(self.redis_url, self.redis_password)

    @property
    def rest_authentication(self) -> Any:
        """Authentication setting for Qserv REST API client."""
        if self.qserv_rest_username and self.qserv_rest_password:
            return BasicAuth(
                username=self.qserv_rest_username,
                password=self.qserv_rest_password.get_secret_value(),
            )
        else:
            return USE_CLIENT_DEFAULT

    @property
    def cleanup_worker_timeout(self) -> timedelta:
        """Backend API timeout plus a grace period for arq workers."""
        return self.qserv_upload_delete_timeout + ARQ_TIMEOUT_GRACE

    @property
    def result_worker_timeout(self) -> timedelta:
        """Result timeout plus a grace period for arq workers."""
        return self.result_timeout + ARQ_TIMEOUT_GRACE

    @property
    def upload_worker_timeout(self) -> timedelta:
        """Backend upload timeout plus a grace period for arq workers."""
        if self.backend == BackendType.BIGQUERY:
            return self.bigquery_upload_timeout + ARQ_TIMEOUT_GRACE
        return self.qserv_upload_timeout + ARQ_TIMEOUT_GRACE

    @field_validator("qserv_database_url")
    @classmethod
    def _validate_qserv_database_url(
        cls, v: MySQLDsn | None
    ) -> MySQLDsn | None:
        """Ensure that the Qserv DSN uses a compatible dialect."""
        if v is not None and v.scheme not in ("mysql", "mysql+asyncmy"):
            msg = "Only mysql or mysql+asyncmy DSN schemes are supported"
            raise ValueError(msg)
        return v

    @model_validator(mode="after")
    def _validate_qserv_rest_authentication(self) -> Self:
        have_username = self.qserv_rest_username is not None
        have_password = self.qserv_rest_password is not None
        if have_username != have_password:
            msg = "Set both or neither of REST API username and password"
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _validate_bigquery_config(self) -> Self:
        if self.backend == BackendType.BIGQUERY:
            if not self.bigquery_project:
                msg = "bigquery_project must be set when backend is BigQuery"
                raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _validate_qserv_config(self) -> Self:
        if self.backend == BackendType.QSERV:
            if self.qserv_database_url is None:
                msg = "qserv_database_url must be set when backend is Qserv"
                raise ValueError(msg)
            if self.qserv_rest_url is None:
                msg = "qserv_rest_url must be set when backend is Qserv"
                raise ValueError(msg)
        return self


config = Config()
"""Configuration for qserv-kafka."""
