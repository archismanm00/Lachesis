"""Top K most active repositories by event count (multi-stage top-K).

Spark SQL version of MapReduce/queries/top_repos.py.
Spark plans ORDER BY ... LIMIT k as a "TakeOrderedAndProject": each partition
keeps its own top K and the results are merged, the same two stages as the
MapReduce version, without writing the per-repo counts to disk in between.
"""

QUERY = """
SELECT repo.name AS repo,
       COUNT(*)  AS events
FROM events
WHERE repo.name IS NOT NULL
GROUP BY repo.name
ORDER BY events DESC, repo DESC
LIMIT {top_k}
"""


def add_args(parser):
    parser.add_argument('--top-k', type=int, default=10)


def run(spark, args):
    rows = spark.sql(QUERY.format(top_k=int(args.top_k))).collect()
    return [(row.repo, row.events) for row in rows]
