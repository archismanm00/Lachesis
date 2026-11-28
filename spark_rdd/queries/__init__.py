import json


def parse_events(lines):
    """Parse JSON lines into event dicts, skipping lines that aren't valid JSON."""
    def parse(line):
        try:
            return [json.loads(line)]
        except ValueError:
            return []
    return lines.flatMap(parse)
