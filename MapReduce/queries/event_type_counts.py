"""Count GH Archive events by type (PushEvent, WatchEvent, ForkEvent, ...)."""
import json

from mrjob.job import MRJob


class EventTypeCounts(MRJob):

    def mapper(self, _, line):
        try:
            event = json.loads(line)
        except ValueError:
            self.increment_counter('errors', 'bad_json', 1)
            return
        yield event.get('type', 'UNKNOWN'), 1

    def combiner(self, event_type, counts):
        yield event_type, sum(counts)

    def reducer(self, event_type, counts):
        yield event_type, sum(counts)


if __name__ == '__main__':
    EventTypeCounts.run()
