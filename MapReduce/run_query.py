"""Run a MapReduce query over one data/ granularity folder.

Usage: python MapReduce/run_query.py event_type_counts --granularity daily/hourly/weekly --runner inline/local/hadoop
       python MapReduce/run_query.py top_repos --top-k 10
       python MapReduce/run_query.py star_fork_ratio --min-activity 5

"""
import argparse
import sys

from config import GRANULARITIES, input_files
from queries.event_type_counts import EventTypeCounts
from queries.top_repos import TopRepos
from queries.star_fork_ratio import StarForkRatio

QUERIES = {
    'event_type_counts': EventTypeCounts,
    'top_repos': TopRepos,
    'star_fork_ratio': StarForkRatio,
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('query', choices=QUERIES)
    parser.add_argument('--granularity', choices=GRANULARITIES, default='hourly', help='choose: hourly, daily, weekly')
    parser.add_argument('--runner', default='inline', help='mrjob runner: inline, local, hadoop, ...')
    args, job_args = parser.parse_known_args()

    files = input_files(args.granularity)
    if not files:
        sys.exit(f'No .json.gz files found in data/{args.granularity}/')

    job = QUERIES[args.query](args=['-r', args.runner, *job_args, *files])
    with job.make_runner() as runner:
        runner.run()
        results = list(job.parse_output(runner.cat_output()))

    for key, value in sorted(results, key=lambda kv: kv[1], reverse=True):
        print(f'{key}\t{value}')


if __name__ == '__main__':
    main()
