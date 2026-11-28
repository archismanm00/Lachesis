"""Top K most active repositories by event count (multi-stage top-K).

Step 1 counts events per repo. Step 2 finds the global top K.
On Hadoop these run as two chained jobs, with step 1's output written to
HDFS and read back as step 2's input.
"""
import heapq
import json

from mrjob.job import MRJob
from mrjob.step import MRStep


class TopRepos(MRJob):

    def configure_args(self):
        super().configure_args()
        self.add_passthru_arg('--top-k', type=int, default=10)

    def steps(self):
        return [
            MRStep(mapper=self.mapper_repo,
                   combiner=self.sum_counts,
                   reducer=self.reducer_repo_totals),
            MRStep(combiner=self.local_top_k,
                   reducer=self.global_top_k),
        ]

    # Step 1: count events per repo

    def mapper_repo(self, _, line):
        try:
            event = json.loads(line)
        except ValueError:
            self.increment_counter('errors', 'bad_json', 1)
            return
        repo = (event.get('repo') or {}).get('name')
        if repo:
            yield repo, 1

    def sum_counts(self, repo, counts):
        yield repo, sum(counts)

    def reducer_repo_totals(self, repo, counts):
        # A single key routes every repo total to one reducer in step 2.
        yield None, (sum(counts), repo)

    # Step 2: global top K

    def local_top_k(self, _, count_repo_pairs):
        # Each mapper only forwards its own top K, so the final reducer
        # sees at most K * num_mappers records instead of every repo.
        for pair in heapq.nlargest(self.options.top_k, count_repo_pairs):
            yield None, pair

    def global_top_k(self, _, count_repo_pairs):
        for count, repo in heapq.nlargest(self.options.top_k, count_repo_pairs):
            yield repo, count


if __name__ == '__main__':
    TopRepos.run()
