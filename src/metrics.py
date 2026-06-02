# import sys
import logging

from prometheus_client.metrics_core import GaugeMetricFamily
from collections import defaultdict


def site_key_from_filename(file_name: str):
    return file_name.split('/')[-1].split('_')[0]


def codops_from_filename(file_name: str):
    return site_key_from_filename(file_name).split('0')[0]


def daily_hourly(file_name: str):
    is_daily = 'daily' in file_name.split('/')
    is_hourly = 'hourly' in file_name.split('/')
    if is_daily and is_hourly:
        return 'unknown frequency'
    if is_daily:
        return 'daily'
    elif is_hourly:
        return 'hourly'
    return 'unknown frequency'


class EventCollector:
    events_per_type = defaultdict(int)
    n_raw_lines = 0
    collected_events = 0
    events_count_sitekey = "demo_events_count"

    @classmethod
    def collect_filename(cls, file_name):
        cls.site_key = site_key_from_filename(file_name)
        cls.frequency = daily_hourly(file_name)

    @classmethod
    def collect_raw_line(cls, raw):
        cls.n_raw_lines += 1

    @classmethod
    def collect_event(cls, event_type, event):
        cls.collected_events += 1
        cls.events_per_type[event_type] += 1

    def collect(self):
        logging.info('Collecting number of events, total size and number of event types')

        metric_family = GaugeMetricFamily(self.site_key,
                                          "Events count",
                                          labels=["site_key", "daily_hourly", "count_of", "event_type"])

        not_an_event_type = "not an event type"
        metric_family.add_metric([self.site_key, self.frequency, "raw lines", not_an_event_type], self.n_raw_lines)
        metric_family.add_metric([self.site_key, self.frequency, "processed lines", not_an_event_type], self.collected_events)
        metric_family.add_metric([self.site_key,
                                  self.frequency,
                                  "unprocessed lines (raw lines - processed lines)",
                                  not_an_event_type],
                                 self.n_raw_lines - self.collected_events)

        for event_type, count in self.events_per_type.items():
            metric_family.add_metric([self.site_key, self.frequency, "events by event type", event_type], count)

        yield metric_family
