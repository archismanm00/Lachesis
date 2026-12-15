
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class JobCreate(BaseModel):
    dataset_id: UUID
    engine: str
    query: str
    options: dict[str, Any] = Field(default_factory=dict)


class JobResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    dataset_id: UUID
    engine: str
    query: str
    status: str
    options: dict[str, Any]
    result: dict[str, Any] | list[Any] | None
    duration_seconds: float | None
    exit_code: int | None
    stdout: str | None
    stderr: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class JobLogResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    job_id: UUID
    timestamp: datetime
    stream: str
    message: str


class JobMetricResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    job_id: UUID
    timestamp: datetime
    elapsed_seconds: float
    cpu_percent: float
    memory_bytes: int
