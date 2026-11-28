from pathlib import Path

DATA_DIR = Path(__file__).resolve().parent.parent / 'data'
GRANULARITIES = ('hourly', 'daily', 'weekly')


def input_files(granularity):
    if granularity not in GRANULARITIES:
        raise ValueError(f'granularity must be one of {GRANULARITIES}')
    return sorted(str(p) for p in (DATA_DIR / granularity).glob('*.json.gz'))
