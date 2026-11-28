"""Count GH Archive events by type (PushEvent, WatchEvent, ForkEvent, ...).

Spark SQL version of MapReduce/queries/event_type_counts.py.
"""

QUERY = """
SELECT COALESCE(type, 'UNKNOWN') AS type,
       COUNT(*)                  AS events
FROM events
GROUP BY COALESCE(type, 'UNKNOWN')
"""


def add_args(parser):
    pass


def run(spark, args):
    return [(row.type, row.events) for row in spark.sql(QUERY).collect()]
