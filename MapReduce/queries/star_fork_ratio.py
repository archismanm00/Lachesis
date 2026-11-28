"""Rank repos by stars per fork (reduce-side join).

Step 1 builds two separate relations from the event stream:
    stars(repo, n)  from WatchEvents
    forks(repo, n)  from ForkEvents
Each record is tagged with the relation it came from.

Step 2 is the reduce-side join: records from both relations are keyed by
repo, so the shuffle brings a repo's star row and fork row to the same
reducer, which combines them. It is an inner join, so a repo needs at least
one star and one fork (that also avoids dividing by zero forks).

Step 3 keeps the top K repos by stars/fork, as in top_repos.py.
"""
import heapq
import json

from mrjob.job import MRJob
from mrjob.step import MRStep

RELATIONS = {'WatchEvent': 'stars', 'ForkEvent': 'forks'}


class StarForkRatio(MRJob):

    def configure_args(self):
        super().configure_args()
        self.add_passthru_arg('--top-k', type=int, default=10)
        self.add_passthru_arg('--min-activity', type=int, default=3,
                              help='minimum stars + forks for a repo to be ranked')

    def steps(self):
        return [
            MRStep(mapper=self.mapper_tag_events,
                   combiner=self.sum_counts,
                   reducer=self.reducer_relation_totals),
            MRStep(reducer=self.reducer_join),
            MRStep(combiner=self.local_top_k,
                   reducer=self.global_top_k),
        ]

    # Step 1: stars per repo and forks per repo, as two tagged relations

    def mapper_tag_events(self, _, line):
        try:
            event = json.loads(line)
        except ValueError:
            self.increment_counter('errors', 'bad_json', 1)
            return
        relation = RELATIONS.get(event.get('type'))
        repo = (event.get('repo') or {}).get('name')
        if relation and repo:
            yield (relation, repo), 1

    def sum_counts(self, key, counts):
        yield key, sum(counts)

    def reducer_relation_totals(self, key, counts):
        relation, repo = key
        yield repo, (relation, sum(counts))

    # Step 2: reduce-side join on repo name

    def reducer_join(self, repo, tagged_counts):
        totals = {'stars': 0, 'forks': 0}
        for relation, count in tagged_counts:
            totals[relation] = count
        stars, forks = totals['stars'], totals['forks']

        if stars == 0 or forks == 0:
            self.increment_counter('join', 'unmatched_repos', 1)
            return
        if stars + forks < self.options.min_activity:
            self.increment_counter('join', 'below_min_activity', 1)
            return
        self.increment_counter('join', 'ranked_repos', 1)
        yield None, (stars / forks, stars, forks, repo)

    # Step 3: global top K by ratio (ties broken by more stars)

    def local_top_k(self, _, rows):
        for row in heapq.nlargest(self.options.top_k, rows):
            yield None, row

    def global_top_k(self, _, rows):
        for ratio, stars, forks, repo in heapq.nlargest(self.options.top_k, rows):
            yield repo, (round(ratio, 2), stars, forks)


if __name__ == '__main__':
    StarForkRatio.run()
