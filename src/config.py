import os

SQS_EVENT_QUEUE = os.getenv('SQS_EVENT_QUEUE', 'event_type_partitioner')

LOKI_URL = os.getenv('LOKI_URL')
SENTRY_DSN = os.getenv('SENTRY_DSN', 'https://e93395a5adcf4323b9b5eb5ba3307dd6@sentry.ebu.io/34')

LOG_EVERY_N_EVENTS = int(os.getenv('LOG_EVERY_N_EVENTS', 10**5))
UPDATE_MESSAGE_VISIBILITY_EVERY_N_EVENTS = int(os.getenv('UPDATE_MESSAGE_VISIBILITY_EVERY_N_EVENTS', 10**6))

DEST_BUCKET = os.getenv('DEST_BUCKET')  # by default we want to store to the same bucket
FOLDER_PARTITIONED = os.getenv('FOLDER_PARTITIONED', 'events_by_type')

PUSHGATEWAY_ADDRESS = os.getenv('PUSHGATEWAY_ADDRESS', 'monitoring.peach.local:9091')

JSON_SAMPLE_PARTIAL = bool(os.getenv('JSON_SAMPLE_PARTIAL', 'true') == 'true')  # do we try smaller samples sizes before sampling everything
JSON_INITIAL_SAMPLE_SIZE = int(os.getenv('JSON_INITIAL_SAMPLE_SIZE', 2**20))  # ~1M events
JSON_SAMPLE_SCALING_FACTOR = float(os.getenv('JSON_SAMPLE_SCALING_FACTOR', 2.0))  # doubles on each failure
JSON_SAMPLE_MAX_RETRIES = int(os.getenv('JSON_SAMPLE_MAX_RETRIES', 5))  # max number of attempts before going with sample_size=-1

DUCKDB_MEMORY_LIMIT = os.getenv('DUCKDB_MEMORY_LIMIT')
