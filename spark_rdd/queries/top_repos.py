"""Top K most active repositories by event count (multi-stage top-K).

Spark RDD version of MapReduce/queries/top_repos.py.
Stage 1 (reduceByKey) counts events per repo. Stage 2 (top) keeps each
partition's top K and merges them on the driver. Unlike the chained Hadoop
jobs, the per-repo counts never get written to HDFS between the stages.
"""
from operator import add

from queries import parse_events


def add_args(parser):
    parser.add_argument('--top-k', type=int, default=10)


def run(sc, lines, args):
    repo_counts = (parse_events(lines)
                   .map(lambda e: (e.get('repo') or {}).get('name'))
                   .filter(bool)
                   .map(lambda repo: (repo, 1))
                   .reduceByKey(add))
    # Same ordering as the MapReduce version: count, then repo name, descending.
    return repo_counts.top(args.top_k, key=lambda kv: (kv[1], kv[0]))
