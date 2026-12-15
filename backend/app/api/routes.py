import gzip
import json
import shutil
import uuid
from pathlib import Path

from fastapi import APIRouter, Depends, File, Form, HTTPException, UploadFile, status
from sqlalchemy.orm import Session

from backend.app.core.config import settings
from backend.app.db.session import get_db
from backend.app.models.benchmark import Dataset
from backend.app.schemas.dataset import DatasetResponse


router = APIRouter(prefix="/api/v1")

GRANULARITIES = {"hourly", "daily", "weekly"}

ENGINES = [
    {
        "id": "mapreduce",
        "name": "Hadoop MapReduce (mrjob)",
        "description": "MapReduce implementation using mrjob.",
        "available": True,
    },
    {
        "id": "spark_rdd",
        "name": "Apache Spark RDD",
        "description": "Distributed processing using Spark RDD transformations.",
        "available": True,
    },
    {
        "id": "spark_sql",
        "name": "Apache Spark SQL",
        "description": "Distributed processing using Spark SQL and DataFrames.",
        "available": True,
    },
]

QUERIES = [
    {
        "id": "event_type_counts",
        "name": "Event Type Counts",
        "description": "Count events grouped by GitHub event type.",
        "parameters": [],
    },
    {
        "id": "top_repos",
        "name": "Top Repositories",
        "description": "Find repositories with the highest event counts.",
        "parameters": [
            {
                "name": "top_k",
                "type": "integer",
                "default": 10,
                "minimum": 1,
                "maximum": 100,
            }
        ],
    },
    {
        "id": "star_fork_ratio",
        "name": "Star/Fork Ratio",
        "description": "Compare WatchEvent and ForkEvent activity by repository.",
        "parameters": [
            {
                "name": "top_k",
                "type": "integer",
                "default": 10,
                "minimum": 1,
                "maximum": 100,
            },
            {
                "name": "min_activity",
                "type": "integer",
                "default": 3,
                "minimum": 1,
                "maximum": 1000000,
            },
        ],
    },
]


def dataset_to_response(dataset: Dataset) -> DatasetResponse:
    directory = Path(dataset.storage_path) / dataset.granularity

    files = sorted(
        file.name
        for file in directory.glob("*.json.gz")
        if file.is_file()
    ) if directory.exists() else []

    return DatasetResponse(
        id=dataset.id,
        name=dataset.name,
        granularity=dataset.granularity,
        file_count=dataset.file_count,
        total_bytes=dataset.total_bytes,
        created_at=dataset.created_at,
        files=files,
    )


@router.get("/engines")
def list_engines():
    return {"engines": ENGINES}


@router.get("/queries")
def list_queries():
    return {"queries": QUERIES}


@router.post(
    "/datasets",
    response_model=DatasetResponse,
    status_code=status.HTTP_201_CREATED,
)
def upload_dataset(
    name: str = Form(..., min_length=1, max_length=255),
    granularity: str = Form(...),
    files: list[UploadFile] = File(...),
    db: Session = Depends(get_db),
):
    name = name.strip()
    granularity = granularity.strip().lower()

    if not name:
        raise HTTPException(status_code=400, detail="Dataset name cannot be empty.")

    if granularity not in GRANULARITIES:
        raise HTTPException(
            status_code=400,
            detail=f"Granularity must be one of: {', '.join(sorted(GRANULARITIES))}.",
        )

    if not files:
        raise HTTPException(status_code=400, detail="Upload at least one dataset file.")

    dataset_id = uuid.uuid4()
    dataset_root = settings.data_dir.resolve() / str(dataset_id)
    destination = dataset_root / granularity

    seen_names = set()
    total_bytes = 0
    saved_files = []

    try:
        destination.mkdir(parents=True, exist_ok=False)

        for upload in files:
            original_name = (upload.filename or "").replace("\\", "/")
            filename = Path(original_name).name

            if (
                not filename
                or filename != original_name
                or not filename.endswith(".json.gz")
            ):
                raise HTTPException(
                    status_code=400,
                    detail="Every file must have a simple filename ending in .json.gz.",
                )

            normalized_name = filename.lower()
            if normalized_name in seen_names:
                raise HTTPException(
                    status_code=400,
                    detail=f"Duplicate filename: {filename}",
                )
            seen_names.add(normalized_name)

            target = destination / filename

            with target.open("wb") as output:
                shutil.copyfileobj(upload.file, output)

            file_size = target.stat().st_size

            if file_size == 0:
                raise HTTPException(
                    status_code=400,
                    detail=f"{filename} is empty.",
                )

            # Verify gzip readability and that the file contains JSON objects.
            try:
                with gzip.open(target, "rt", encoding="utf-8") as compressed:
                    first_record = next(
                        (line for line in compressed if line.strip()),
                        None,
                    )

                if first_record is None:
                    raise ValueError("The compressed file contains no records.")

                record = json.loads(first_record)

                if not isinstance(record, dict):
                    raise ValueError("The first JSON record must be an object.")

            except (OSError, EOFError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid dataset file {filename}: {exc}",
                ) from exc

            saved_files.append(filename)
            total_bytes += file_size

        dataset = Dataset(
            id=dataset_id,
            name=name,
            granularity=granularity,
            storage_path=str(dataset_root),
            file_count=len(saved_files),
            total_bytes=total_bytes,
        )

        db.add(dataset)
        db.commit()
        db.refresh(dataset)

        return dataset_to_response(dataset)

    except HTTPException:
        db.rollback()
        shutil.rmtree(dataset_root, ignore_errors=True)
        raise

    except Exception:
        db.rollback()
        shutil.rmtree(dataset_root, ignore_errors=True)
        raise

    finally:
        for upload in files:
            upload.file.close()


@router.get("/datasets", response_model=list[DatasetResponse])
def list_datasets(db: Session = Depends(get_db)):
    datasets = db.query(Dataset).order_by(Dataset.created_at.desc()).all()
    return [dataset_to_response(dataset) for dataset in datasets]


@router.get("/datasets/{dataset_id}", response_model=DatasetResponse)
def get_dataset(dataset_id: uuid.UUID, db: Session = Depends(get_db)):
    dataset = db.get(Dataset, dataset_id)

    if dataset is None:
        raise HTTPException(status_code=404, detail="Dataset not found.")

    return dataset_to_response(dataset)