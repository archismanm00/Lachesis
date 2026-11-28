"""Count GH Archive events by type (PushEvent, WatchEvent, ForkEvent, ...).

Spark RDD version of MapReduce/queries/event_type_counts.py.
reduceByKey combines on each partition before the shuffle, like a combiner.
"""
from operator import add

from queries import parse_events


def add_args(parser):
    pass


def run(sc, lines, args):
    counts = (parse_events(lines)
              .map(lambda e: (e.get('type', 'UNKNOWN'), 1))
              .reduceByKey(add))
    return counts.collect()
