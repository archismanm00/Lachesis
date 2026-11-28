"""Run a Spark RDD query over one data/ granularity folder.

Usage: python spark_rdd/run_query.py event_type_counts --granularity daily
       python spark_rdd/run_query.py top_repos --top-k 10
       python spark_rdd/run_query.py star_fork_ratio --min-activity 3
"""
import argparse
import sys

from pyspark import SparkConf, SparkContext

from config import GRANULARITIES, input_files
from queries import event_type_counts, star_fork_ratio, top_repos

QUERIES = {
    'event_type_counts': event_type_counts,
    'top_repos': top_repos,
    'star_fork_ratio': star_fork_ratio,
}


def main():
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument('--granularity', choices=GRANULARITIES, default='hourly', help='choose: hourly, daily, weekly')
    common.add_argument('--master', default='local[*]', help='Spark master: local[*], local[4], yarn, ...')

    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest='query', required=True)
    for name, query in QUERIES.items():
        query.add_args(subparsers.add_parser(name, parents=[common]))
    args = parser.parse_args()

    files = input_files(args.granularity)
    if not files:
        sys.exit(f'No .json.gz files found in data/{args.granularity}/')

    conf = SparkConf().setMaster(args.master).setAppName(args.query)
    sc = SparkContext(conf=conf)
    sc.setLogLevel('ERROR')
    # Ship the queries package to the executors (needed on a cluster).
    sc.addPyFile(str(_queries_zip()))
    try:
        lines = sc.textFile(','.join(files))
        results = QUERIES[args.query].run(sc, lines, args)
    finally:
        sc.stop()

    for key, value in sorted(results, key=lambda kv: kv[1], reverse=True):
        print(f'{key}\t{value}')


def _queries_zip():
    import shutil
    import tempfile
    from pathlib import Path

    here = Path(__file__).resolve().parent
    out = Path(tempfile.mkdtemp()) / 'queries'
    return shutil.make_archive(str(out), 'zip', root_dir=here, base_dir='queries')


if __name__ == '__main__':
    main()
