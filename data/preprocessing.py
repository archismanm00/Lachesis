import gzip
import json
from pathlib import Path

path = Path(__file__).parent / 'hourly/2015-01-01-15.json.gz'

n = 0
with gzip.open(path, 'rt') as f:
    for line in f:
        event = json.loads(line)
        n += 1

print(f"Number of events: {n}")