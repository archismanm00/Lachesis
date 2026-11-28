"""Rank repos by stars per fork (join).

Spark RDD version of MapReduce/queries/star_fork_ratio.py.
Builds stars(repo, n) and forks(repo, n) as two separate RDDs, then joins
them on repo. RDD.join is an inner, shuffle-based join (the Spark equivalent
of a reduce-side join), so a repo needs at least one star and one fork.
"""
from operator import add

from queries import parse_events


def add_args(parser):
    parser.add_argument('--top-k', type=int, default=10)
    parser.add_argument('--min-activity', type=int, default=3,
                        help='minimum stars + forks for a repo to be ranked')


def count_per_repo(events, event_type):
    return (events
            .filter(lambda e: e.get('type') == event_type)
            .map(lambda e: (e.get('repo') or {}).get('name'))
            .filter(bool)
            .map(lambda repo: (repo, 1))
            .reduceByKey(add))


def run(sc, lines, args):
    # Both relations read the same events, so keep them in memory
    # instead of re-reading and re-parsing the input twice.
    events = (parse_events(lines)
              .filter(lambda e: e.get('type') in ('WatchEvent', 'ForkEvent'))
              .cache())

    stars = count_per_repo(events, 'WatchEvent')
    forks = count_per_repo(events, 'ForkEvent')

    min_activity = args.min_activity
    ranked = (stars.join(forks)  # (repo, (stars, forks))
              .filter(lambda kv: sum(kv[1]) >= min_activity)
              .map(lambda kv: (kv[1][0] / kv[1][1], kv[1][0], kv[1][1], kv[0])))

    # Ratio first, ties broken by more stars, as in the MapReduce version.
    top = ranked.top(args.top_k)
    return [(repo, (round(ratio, 2), s, f)) for ratio, s, f, repo in top]
