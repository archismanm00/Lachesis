"""Run a Spark SQL query over one data/ granularity folder.

Usage: python spark_sql/run_query.py event_type_counts --granularity daily
       python spark_sql/run_query.py top_repos --top-k 10
       python spark_sql/run_query.py star_fork_ratio --min-activity 3
"""
import argparse
import sys

from pyspark.sql import SparkSession

from config import GRANULARITIES, input_files
from queries import event_type_counts, load_events, star_fork_ratio, top_repos

QUERIES = {
    'event_type_counts': event_type_counts,
    'top_repos': top_repos,
    'star_fork_ratio': star_fork_ratio,
}


def main():
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument('--granularity', choices=GRANULARITIES, default='hourly', help='choose: hourly, daily, weekly')
    common.add_argument('--master', default='local[*]', help="Spark master: 'local[*]', 'local[4]', yarn, ... (quote it in zsh)")

    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest='query', required=True)
    for name, query in QUERIES.items():
        query.add_args(subparsers.add_parser(name, parents=[common]))
    args = parser.parse_args()

    files = input_files(args.granularity)
    if not files:
        sys.exit(f'No .json.gz files found in data/{args.granularity}/')

    spark = SparkSession.builder.master(args.master).appName(args.query).getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    try:
        load_events(spark, files)
        results = QUERIES[args.query].run(spark, args)
    finally:
        spark.stop()

    for key, value in sorted(results, key=lambda kv: kv[1], reverse=True):
        print(f'{key}\t{value}')


if __name__ == '__main__':
    main()
