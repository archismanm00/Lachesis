import gzip
import json
from pathlib import Path

events = [
    {"type": "WatchEvent", "repo": {"name": "alice/project-a"}, "actor": {"login": "alice"}},
    {"type": "ForkEvent", "repo": {"name": "alice/project-a"}, "actor": {"login": "alice"}},
    {"type": "PushEvent", "repo": {"name": "alice/project-a"}, "actor": {"login": "alice"}},
    {"type": "WatchEvent", "repo": {"name": "bob/project-b"}, "actor": {"login": "bob"}},
    {"type": "ForkEvent", "repo": {"name": "bob/project-b"}, "actor": {"login": "bob"}},
    {"type": "IssuesEvent", "repo": {"name": "bob/project-b"}, "actor": {"login": "bob"}},
]

path = Path("tests/fixtures/sample.json.gz")
with gzip.open(path, "wt", encoding="utf-8") as f:
    for event in events:
        f.write(json.dumps(event) + "\n")

print(f"Created {path.resolve()}")
