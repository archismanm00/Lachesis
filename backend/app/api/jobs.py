
import json
import time
from datetime import datetime, timezone
from uuid import UUID

from fastapi import (
    APIRouter,
    Depends,
    HTTPException,
    Query,
    status,
)
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.orm import Session

from backend.app.db.session import SessionLocal, get_db
from backend.app.models.benchmark import (
    BenchmarkJob,
    Dataset,
    JobLog,
    JobMetric,
)
from backend.app.schemas.job import (
    JobCreate,
    JobLogResponse,
    JobMetricResponse,
    JobResponse,
)


router = APIRouter(prefix="/api/v1/jobs", tags=["Benchmark Jobs"])

VALID_ENGINES = {"mapreduce", "spark_rdd", "spark_sql"}

VALID_QUERIES = {
    "event_type_counts",
    "top_repos",
    "star_fork_ratio",
}

ALLOWED_OPTIONS = {
    "top_k",
    "min_activity",
    "runner",
    "master",
}

TERMINAL_STATUSES = {"completed", "failed", "cancelled"}


def validate_options(engine: str, query: str, options: dict):
    unknown = set(options) - ALLOWED_OPTIONS

    if unknown:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported options: {sorted(unknown)}",
        )

    if "top_k" in options:
        value = options["top_k"]
        if (
            not isinstance(value, int)
            or isinstance(value, bool)
            or not 1 <= value <= 100
        ):
            raise HTTPException(
                status_code=400,
                detail="top_k must be an integer between 1 and 100.",
            )

    if "min_activity" in options:
        value = options["min_activity"]
        if (
            not isinstance(value, int)
            or isinstance(value, bool)
            or not 1 <= value <= 1_000_000
        ):
            raise HTTPException(
                status_code=400,
                detail="min_activity must be between 1 and 1000000.",
            )

    if "runner" in options:
        if engine != "mapreduce" or options["runner"] not in {"inline", "local"}:
            raise HTTPException(
                status_code=400,
                detail="MapReduce runner must be inline or local.",
            )

    if "master" in options:
        if engine not in {"spark_rdd", "spark_sql"}:
            raise HTTPException(
                status_code=400,
                detail="master is only valid for Spark engines.",
            )

        master = options["master"]
        if not isinstance(master, str) or not (
            master.startswith("local[") and master.endswith("]")
        ):
            raise HTTPException(
                status_code=400,
                detail="Only local Spark execution is currently supported.",
            )


@router.post(
    "",
    response_model=JobResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
def submit_job(
    payload: JobCreate,
    db: Session = Depends(get_db),
):
    if payload.engine not in VALID_ENGINES:
        raise HTTPException(status_code=400, detail="Unsupported engine.")

    if payload.query not in VALID_QUERIES:
        raise HTTPException(status_code=400, detail="Unsupported query.")

    dataset = db.get(Dataset, payload.dataset_id)

    if dataset is None:
        raise HTTPException(status_code=404, detail="Dataset not found.")

    validate_options(payload.engine, payload.query, payload.options)

    job = BenchmarkJob(
        dataset_id=dataset.id,
        engine=payload.engine,
        query=payload.query,
        status="pending",
        options=payload.options,
    )

    db.add(job)
    db.commit()
    db.refresh(job)

    return job


@router.get("", response_model=list[JobResponse])
def list_jobs(
    limit: int = Query(default=50, ge=1, le=200),
    db: Session = Depends(get_db),
):
    return (
        db.query(BenchmarkJob)
        .order_by(BenchmarkJob.created_at.desc())
        .limit(limit)
        .all()
    )


@router.get("/{job_id}/logs", response_model=list[JobLogResponse])
def get_job_logs(
    job_id: UUID,
    after_id: int = Query(default=0, ge=0),
    limit: int = Query(default=1000, ge=1, le=10000),
    db: Session = Depends(get_db),
):
    job = db.get(BenchmarkJob, job_id)

    if job is None:
        raise HTTPException(status_code=404, detail="Job not found.")

    statement = (
        select(JobLog)
        .where(
            JobLog.job_id == job_id,
            JobLog.id > after_id,
        )
        .order_by(JobLog.id.asc())
        .limit(limit)
    )

    return db.execute(statement).scalars().all()


@router.get("/{job_id}/metrics", response_model=list[JobMetricResponse])
def get_job_metrics(
    job_id: UUID,
    limit: int = Query(default=10000, ge=1, le=50000),
    db: Session = Depends(get_db),
):
    job = db.get(BenchmarkJob, job_id)

    if job is None:
        raise HTTPException(status_code=404, detail="Job not found.")

    statement = (
        select(JobMetric)
        .where(JobMetric.job_id == job_id)
        .order_by(
            JobMetric.timestamp.asc(),
            JobMetric.id.asc(),
        )
        .limit(limit)
    )

    return db.execute(statement).scalars().all()


def stream_job_logs(job_id: UUID, after_id: int):
    """Stream new log records using Server-Sent Events."""

    last_id = after_id

    while True:
        with SessionLocal() as db:
            job = db.get(BenchmarkJob, job_id)

            if job is None:
                yield (
                    "event: error\n"
                    'data: {"message":"Job not found"}\n\n'
                )
                return

            statement = (
                select(JobLog)
                .where(
                    JobLog.job_id == job_id,
                    JobLog.id > last_id,
                )
                .order_by(JobLog.id.asc())
                .limit(500)
            )

            entries = db.execute(statement).scalars().all()
            current_status = job.status

            for entry in entries:
                payload = {
                    "id": entry.id,
                    "job_id": str(entry.job_id),
                    "timestamp": entry.timestamp.isoformat(),
                    "stream": entry.stream,
                    "message": entry.message,
                }

                yield (
                    f"id: {entry.id}\n"
                    "event: log\n"
                    f"data: {json.dumps(payload)}\n\n"
                )

                last_id = entry.id

        if current_status in TERMINAL_STATUSES and not entries:
            yield (
                "event: complete\n"
                f'data: {json.dumps({"status": current_status})}\n\n'
            )
            return

        if not entries:
            yield ": keep-alive\n\n"

        time.sleep(1)


@router.get("/{job_id}/logs/stream")
def stream_job_logs_endpoint(
    job_id: UUID,
    after_id: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
):
    if db.get(BenchmarkJob, job_id) is None:
        raise HTTPException(status_code=404, detail="Job not found.")

    return StreamingResponse(
        stream_job_logs(job_id, after_id),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/{job_id}", response_model=JobResponse)
def get_job(
    job_id: UUID,
    db: Session = Depends(get_db),
):
    job = db.get(BenchmarkJob, job_id)

    if job is None:
        raise HTTPException(status_code=404, detail="Job not found.")

    return job
