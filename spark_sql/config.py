import os
from pathlib import Path

DEFAULT_DATA_DIR = Path(__file__).resolve().parent.parent / "data"

DATA_DIR = Path(
    os.environ.get("DATA_DIR", str(DEFAULT_DATA_DIR))
).resolve()

GRANULARITIES = ("hourly", "daily", "weekly")


def input_files(granularity):
    if granularity not in GRANULARITIES:
        raise ValueError(
            f"Invalid granularity: {granularity}. "
            f"Expected one of {GRANULARITIES}."
        )

    directory = DATA_DIR / granularity

    return sorted(
        str(path)
        for path in directory.glob("*.json.gz")
        if path.is_file()
    )