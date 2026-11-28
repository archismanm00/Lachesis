"""Rank repos by stars per fork (join).

Spark SQL version of MapReduce/queries/star_fork_ratio.py.
`stars` and `forks` are built as two separate relations and inner-joined on
repo, so a repo needs at least one star and one fork. For large inputs Spark
runs this as a sort-merge join (a shuffle, like a reduce-side join); for
small ones it may broadcast the smaller side instead.
"""

QUERY = """
WITH stars AS (
    SELECT repo.name AS repo, COUNT(*) AS stars
    FROM events
    WHERE type = 'WatchEvent' AND repo.name IS NOT NULL
    GROUP BY repo.name
),
forks AS (
    SELECT repo.name AS repo, COUNT(*) AS forks
    FROM events
    WHERE type = 'ForkEvent' AND repo.name IS NOT NULL
    GROUP BY repo.name
)
SELECT repo,
       stars / forks AS ratio,
       stars,
       forks
FROM stars
JOIN forks USING (repo)
WHERE stars + forks >= {min_activity}
ORDER BY ratio DESC, stars DESC, repo DESC
LIMIT {top_k}
"""


def add_args(parser):
    parser.add_argument('--top-k', type=int, default=10)
    parser.add_argument('--min-activity', type=int, default=3,
                        help='minimum stars + forks for a repo to be ranked')


def run(spark, args):
    query = QUERY.format(top_k=int(args.top_k), min_activity=int(args.min_activity))
    return [(row.repo, (round(row.ratio, 2), row.stars, row.forks))
            for row in spark.sql(query).collect()]
