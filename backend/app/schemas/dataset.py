from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class DatasetResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    granularity: str
    file_count: int
    total_bytes: int
    created_at: datetime
    files: list[str] = []