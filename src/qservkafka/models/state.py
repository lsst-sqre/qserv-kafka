"""Models for tracking the state of running queries."""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Self, override

from pydantic import BaseModel, Field
from safir.datetime import format_datetime_for_logging
from vo_models.uws.types import ExecutionPhase

from ..events import BigQuerySuccessEvent, QservSuccessEvent
from .kafka import (
    JobError,
    JobQueryInfo,
    JobResultInfo,
    JobRun,
    JobStatus,
    JobTimings,
)
from .query import AsyncQueryPhase, QueryStatus
from .votable import UploadStats

__all__ = [
    "Query",
    "RunningQuery",
    "StartedQuery",
]


class Query(BaseModel):
    """Represents a started query with no backend status."""

    queued: Annotated[
        datetime | None, Field(title="Kafka queue time of query")
    ] = None

    start: datetime = Field(
        default_factory=lambda: datetime.now(tz=UTC),
        title="Receipt time of query",
    )

    job: Annotated[JobRun, Field(title="Full job request")]

    @property
    def elapsed(self) -> timedelta:
        """Elapsed time since query was submitted."""
        start = self.queued or self.start
        return datetime.now(tz=UTC) - start

    def to_logging_context(self) -> dict[str, str | float]:
        """Convert to variables for a structlog logging context."""
        result = self.job.to_logging_context()
        if self.queued:
            result["queued"] = format_datetime_for_logging(self.queued)
        result["start_time"] = format_datetime_for_logging(self.start)
        return result


class StartedQuery(Query):
    """Represents a query that has been dispatched to the backend."""

    query_id: Annotated[str, Field(title="ID of query")]

    created: Annotated[datetime, Field(title="Creation time of query")]

    @classmethod
    def from_query(cls, query: Query, query_id: str) -> Self:
        """Convert a new query to a started query.

        Parameters
        ----------
        query
            New query.
        query_id
            Backend query ID.

        Returns
        -------
        StartedQuery
            Query state.
        """
        return cls(
            query_id=query_id,
            queued=query.queued,
            start=query.start,
            created=datetime.now(tz=UTC),
            job=query.job,
        )

    def has_results(self) -> bool:
        """Whether this query has results that may need to be deleted."""
        return False

    @override
    def to_logging_context(self) -> dict[str, str | float]:
        results = super().to_logging_context()
        results["backend_id"] = self.query_id
        return results


class RunningQuery(StartedQuery):
    """Represents a running query with a known status."""

    status: Annotated[QueryStatus, Field(title="Last known status")]

    completed: Annotated[
        datetime | None,
        Field(
            title="When query completion was seen",
            description=(
                "Records when the bridge became aware that the query"
                " completed, as opposed to when the backend completed the"
                " query completed. This includes delays from polling and"
                " any backend delays not included in its elapsed query time."
            ),
        ),
    ] = None

    queue_elapsed: Annotated[
        timedelta | None,
        Field(
            title="Time spent in arq queue",
            description=(
                "Measures the time from when job completion was seen to when"
                " results processing starts in the arq worker"
            ),
        ),
    ] = None

    result_queued: Annotated[
        bool, Field(title="Whether queued for result procesing")
    ]

    @classmethod
    def from_started_query(
        cls, query: StartedQuery, status: QueryStatus
    ) -> Self:
        """Convert a started query to full query state by recording status.

        Parameters
        ----------
        query
            Query with no status.
        status
            Initial status of query.

        Returns
        -------
        Query
            Query state.
        """
        return cls(
            query_id=query.query_id,
            queued=query.queued,
            start=query.start,
            created=query.created,
            job=query.job,
            status=status,
            result_queued=False,
        )

    @override
    def has_results(self) -> bool:
        """Whether this query has results that may need to be deleted."""
        return self.status.status == AsyncQueryPhase.COMPLETED

    def to_completed_job_status(self, stats: UploadStats) -> JobStatus:
        """Construct a Kafka job status message for a completed query."""
        return JobStatus(
            job_id=self.job.job_id,
            execution_id=self.query_id,
            status=ExecutionPhase.COMPLETED,
            query_info=self.to_job_query_info(finished=True),
            result_info=JobResultInfo(
                total_rows=stats.rows,
                total_bytes=stats.total_bytes,
                result_location=self.job.result_location,
                format=self.job.result_format.format,
            ),
            timings=self.to_job_timings(stats),
            metadata=self.job.to_job_metadata(),
        )

    def to_job_query_info(self, *, finished: bool = False) -> JobQueryInfo:
        """Build job query information based on query status.

        Parameters
        ----------
        finished
            Whether the query is finished and therefore the end time should be
            set to now.

        Returns
        -------
        JobQueryInfo
            Corresponding query information.
        """
        return JobQueryInfo(
            start_time=self.start,
            progress=self.status.progress,
            end_time=datetime.now(tz=UTC) if finished else None,
        )

    def to_job_timings(self, stats: UploadStats) -> JobTimings:
        """Build the user-facing timings for a completed query.

        Parameters
        ----------
        stats
            Statistics from the uploaded results.

        Returns
        -------
        JobTimings
            Query execution and result preparation times.
        """
        now = datetime.now(tz=UTC)
        return JobTimings(
            query_execution=self._backend_reported_elapsed(now),
            result_preparation=stats.elapsed,
        )

    def to_job_status(
        self,
        status: ExecutionPhase = ExecutionPhase.EXECUTING,
        error: JobError | None = None,
    ) -> JobStatus:
        """Construct a Kafka job status message from the query."""
        finished = status != ExecutionPhase.EXECUTING
        return JobStatus(
            job_id=self.job.job_id,
            execution_id=self.query_id,
            timestamp=self.status.last_update or datetime.now(tz=UTC),
            status=status,
            query_info=self.to_job_query_info(finished=finished),
            error=error,
            metadata=self.job.to_job_metadata(),
        )

    def to_success_event[T: QservSuccessEvent | BigQuerySuccessEvent](
        self, event_class: type[T], stats: UploadStats
    ) -> T:
        """Construct the query success event for a completed query.

        Parameters
        ----------
        backend
            Type of the backend.
        stats
            Statistics from the uploaded results.

        Returns
        -------
        QuerySuccessEvent
            A query success event of the appropriate underlying type.
        """
        now = datetime.now(tz=UTC)
        completed = self.completed or now
        backend_elapsed = completed - self.start
        backend_elapsed_sec = backend_elapsed.total_seconds()
        backend_size = self.status.result_bytes
        if backend_elapsed_sec > 0:
            backend_rate = backend_size / backend_elapsed_sec
        else:
            backend_rate = None
        elapsed = now - (self.queued or self.start)
        return event_class(
            job_id=self.job.job_id,
            username=self.job.owner,
            elapsed=elapsed,
            kafka_elapsed=self.start - self.queued if self.queued else None,
            submit_elapsed=self.created - self.start,
            backend_elapsed=backend_elapsed,
            queue_elapsed=self.queue_elapsed,
            result_elapsed=stats.elapsed,
            rows=stats.rows,
            encoded_size=stats.data_bytes,
            result_size=stats.total_bytes,
            rate=stats.data_bytes / elapsed.total_seconds(),
            result_rate=stats.data_bytes / stats.elapsed.total_seconds(),
            upload_tables=len(self.job.upload_tables),
            backend_reported_elapsed=self._backend_reported_elapsed(now),
            backend_size=backend_size,
            backend_rate=backend_rate,
            **self.status.to_success_event_fields(),
        )

    @override
    def to_logging_context(self) -> dict[str, Any]:
        result = super().to_logging_context()
        result.update(self.status.to_logging_context())
        return result

    def _backend_reported_elapsed(self, now: datetime) -> timedelta:
        """Time the backend reported spending on the query.

        Parameters
        ----------
        now
            Current time, used if the query has not been seen to complete.

        Returns
        -------
        timedelta
            Time from the backend starting the query to its last status
            update.
        """
        reported_end = self.status.last_update or self.completed or now
        return reported_end - self.status.query_begin
