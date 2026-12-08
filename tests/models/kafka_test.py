"""Tests for the Kafka models."""

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError
from vo_models.uws.types import ExecutionPhase

from qservkafka.models.kafka import (
    DependentTableUpload,
    JobError,
    JobErrorCode,
    JobMetadata,
    JobQueryInfo,
    JobResultFormat,
    JobResultInfo,
    JobResultSerialization,
    JobResultType,
    JobRun,
    JobStatus,
    JobTimings,
    ReplicatedTableUpload,
)
from qservkafka.models.progress import ChunkProgress
from qservkafka.models.votable import VOTableSize


def test_job_run() -> None:
    job = JobRun.model_validate(
        {
            "query": "SELECT TOP 10 * FROM table",
            "database": "dp1",
            "jobID": "uws123",
            "ownerID": "me",
            "resultDestination": (
                "https://bucket/results_uws123.xml?X-Goog-Signature=a82c76..."
            ),
            "resultLocation": "https://results.example.com/",
            "resultFormat": {
                "format": {"type": "VOTable", "serialization": "BINARY2"},
                "envelope": {
                    "header": (
                        '<VOTable xmlns="http://www.ivoa.net/xml/VOTable'
                        '/v1.3" version="1.3"><RESOURCE type="results">'
                        '<TABLE><FIELD ID="col_0" arraysize="*" '
                        'datatype="char" name="col1"/>'
                    ),
                    "footer": "</TABLE></RESOURCE></VOTable>",
                    "footerOverflow": (
                        '</TABLE><INFO name="QUERY_STATUS"'
                        ' value="OVERFLOW"/></RESOURCE></VOTABLE>'
                    ),
                },
                "columnTypes": [
                    {"name": "col_0", "datatype": "char", "arraysize": "*"}
                ],
            },
        }
    )
    assert job.owner == "me"
    assert (
        job.result_format.format.serialization
        == JobResultSerialization.BINARY2
    )
    assert job.result_format.envelope.footer == "</TABLE></RESOURCE></VOTable>"
    assert job.result_format.column_types[0].arraysize == VOTableSize(
        limit=None, variable=True
    )


def test_job_status() -> None:
    now = datetime.now(tz=UTC)
    start = now - timedelta(hours=1)
    end = now - timedelta(seconds=5)

    # Success.
    status = JobStatus(
        job_id="uws-123",
        execution_id="123",
        timestamp=now,
        status=ExecutionPhase.COMPLETED,
        query_info=JobQueryInfo(
            start_time=start,
            end_time=end,
            progress=ChunkProgress(total_chunks=167, completed_chunks=167),
        ),
        result_info=JobResultInfo(
            total_rows=1000,
            total_bytes=52428800,
            result_location="https://results.example.com/1",
            format=JobResultFormat(
                type=JobResultType.VOTable,
                serialization=JobResultSerialization.BINARY2,
            ),
        ),
        timings=JobTimings(
            query_execution=timedelta(seconds=6),
            result_preparation=timedelta(seconds=2),
        ),
        metadata=JobMetadata(
            query="SELECT TOP 10 * FROM table", database="dp1"
        ),
    )
    assert status.model_dump(mode="json", exclude_none=True) == {
        "jobID": "uws-123",
        "executionID": "123",
        "timestamp": int(now.timestamp() * 1000),
        "status": "COMPLETED",
        "queryInfo": {
            "startTime": int(start.timestamp() * 1000),
            "endTime": int(end.timestamp() * 1000),
            "progress": {
                "totalChunks": 167,
                "completedChunks": 167,
            },
        },
        "resultInfo": {
            "totalRows": 1000,
            "totalBytes": 52428800,
            "resultLocation": "https://results.example.com/1",
            "format": {"type": "VOTable", "serialization": "BINARY2"},
        },
        "timings": {
            "queryExecutionMs": 6000,
            "resultPreparationMs": 2000,
        },
        "metadata": {"query": "SELECT TOP 10 * FROM table", "database": "dp1"},
    }

    seen = JobStatus.model_validate(status.model_dump(mode="json"))
    assert seen.timings == status.timings

    # Failure with error.
    status = JobStatus(
        job_id="uws-123",
        execution_id="123",
        timestamp=now,
        status=ExecutionPhase.ERROR,
        error=JobError(
            code=JobErrorCode.backend_error, message="Syntax Error at line 1"
        ),
        metadata=JobMetadata(
            query="SELECT TOP 10 * FROM dp1.Table", database="dp1"
        ),
    )
    assert status.model_dump(mode="json", exclude_none=True) == {
        "jobID": "uws-123",
        "executionID": "123",
        "timestamp": int(now.timestamp() * 1000),
        "status": "ERROR",
        "errorInfo": {
            "errorCode": "backend_error",
            "errorMessage": "Syntax Error at line 1",
        },
        "metadata": {
            "query": "SELECT TOP 10 * FROM dp1.Table",
            "database": "dp1",
        },
    }


def test_upload_table_dependent() -> None:
    job = JobRun.model_validate(
        {
            "query": "SELECT TOP 10 * FROM table",
            "jobID": "uws123",
            "ownerID": "me",
            "resultDestination": "https://bucket/result.xml",
            "resultFormat": {
                "format": {"type": "VOTable", "serialization": "BINARY2"},
                "envelope": {
                    "header": "<VOTable>",
                    "footer": "</VOTable>",
                    "footerOverflow": "</VOTable>",
                },
                "columnTypes": [],
            },
            "uploadTables": [
                {
                    "tableName": "user_me.mysources",
                    "sourceUrl": "https://gcs.example.com/data.csv",
                    "schemaUrl": "https://gcs.example.com/schema.json",
                    "partitionType": "dependent",
                    "idColName": "objectId",
                    "refDirectorDatabase": "dp1",
                    "refDirectorTable": "Object",
                    "refDirectorIdColName": "objectId",
                }
            ],
        }
    )
    assert len(job.upload_tables) == 1
    upload = job.upload_tables[0]
    assert isinstance(upload, DependentTableUpload)
    assert upload.id_col_name == "objectId"
    assert upload.ref_director_database == "dp1"
    assert upload.ref_director_table == "Object"
    assert upload.ref_director_id_col_name == "objectId"


@pytest.mark.parametrize(
    ("table_name", "valid"),
    [
        ("user_me.mysources", True),
        ("my-project.tap_uploads.user_me_uws123_mysources", True),
        ("mysources", False),
        ("user_me..mysources", False),
    ],
)
def test_upload_table_name(*, table_name: str, valid: bool) -> None:
    data = {
        "tableName": table_name,
        "sourceUrl": "gs://bucket/data.csv",
        "schemaUrl": "gs://bucket/schema.json",
    }
    if valid:
        ReplicatedTableUpload.model_validate(data)
    else:
        with pytest.raises(ValidationError):
            ReplicatedTableUpload.model_validate(data)
