import os
import sys
import logging
import threading
import urllib.parse

import boto3
import orjson
import json
import smart_open

from file_utils import File_Access
from file_utils import Compression_Strategy
from prometheus_client import push_to_gateway, generate_latest, CollectorRegistry

import config as c
from metrics import EventCollector


TOPICS_BLACKLIST = {
    'pilot_topics',
}


if c.SENTRY_DSN:
    import sentry_sdk
    from sentry_sdk.integrations.logging import LoggingIntegration

    sentry_logging = LoggingIntegration(
        level=logging.INFO,           # Capture info and above as breadcrumbs
        event_level=logging.WARNING,  # Send errors as events
    )

    sentry_sdk.init(
        dsn=c.SENTRY_DSN,
        attach_stacktrace=True,
        integrations=[sentry_logging],
    )

    with sentry_sdk.configure_scope() as scope:
        scope.set_tag('component', __file__)


def notify_sentry(exception, message=''):
    print('Trying to send to sentry')
    if c.SENTRY_DSN:
        print(f'Exception to sentry: {exception}')
        sentry_sdk.capture_exception(exception)
        if message:
            print(f'Message to sentry: {message}')
            sentry_sdk.capture_message(message)


s3 = boto3.client('s3')
registry = CollectorRegistry()
registry.register(EventCollector())

sqs = boto3.resource('sqs', region_name='eu-west-1')
queue = sqs.get_queue_by_name(QueueName=c.SQS_EVENT_QUEUE)


def _extract_event_type(event):
    if 'data' in event:  # SR and BR mobile case
        if event['data'].get('action'):  # minor BR case
            return event['data']['action']
        return event['data']['event']
    return event['event']['type']


def partitioner(message):
    event = orjson.loads(message.body)

    logging.info(event)

    partitions = {}

    logging.debug(f'Received event: {json.dumps(event, indent=4)}')

    record = orjson.loads(event['Message'])['Records'][0]
    bucket = record['s3']['bucket']['name']
    key = urllib.parse.unquote_plus(
        record['s3']['object']['key'], encoding='utf-8')
    size = record['s3']['object']['size']

    topic = key.split("/")[2]
    if topic in TOPICS_BLACKLIST:
        logging.info(f'Skipping processing file {key} as it is blacklisted')
        ack_message(message)
        sys.exit(0)

    file_name = f's3://{bucket}/{key}'
    logging.info(f'Processing file {key} from the bucket {bucket}')
    logging.info(f'Compressed file size is {round(int(size) / 1024**2, 2)}MB')

    # TODO handle media_heartbeats files, no need to read and parse them, upload directly

    EventCollector.collect_filename(file_name)

    for raw in smart_open.open(file_name):
        EventCollector.collect_raw_line(raw)
        try:
            data = orjson.loads(raw)   # TODO find a better way instead of deserialization
            event_type = _extract_event_type(data)

            if event_type not in partitions:  # create file for each event type
                partitions[event_type] = File_Access.get_instance(event_type)
                partitions[event_type].open()

            partitions[event_type].write(raw)  # write each line into the right event_type file

            EventCollector.collect_event(event_type, data)

            if EventCollector.n_raw_lines % c.LOG_EVERY_N_EVENTS == 0:
                logging.info(f'Processing event #{EventCollector.n_raw_lines}')

            if EventCollector.n_raw_lines % c.UPDATE_MESSAGE_VISIBILITY_EVERY_N_EVENTS == 0:
                update_message_visibility(message)
        except Exception as e:
            logging.warning(f'Failed with {e}')
            notify_sentry(e, f'Faulty file: {file_name}')

    for event_type in partitions:
        try:
            partitions[event_type].close()
            partitions[event_type].compress()
            put_events_file(bucket, key, event_type)  # put event_type file into s3
        finally:
            partitions[event_type].remove()

    logging.info(f'{EventCollector.n_raw_lines} records have been partitioned to {len(partitions)} files')
    return EventCollector.n_raw_lines


def update_message_visibility(message):
    logging.debug('Attempting to change visibility for the message to 300s')
    message.change_visibility(
        VisibilityTimeout=300,
    )


def put_events_file(bucket, key, event_type):
    tmp_filename = '{}.json.gz'.format(Compression_Strategy.event_filename(event_type))

    # have zzebu00000000053_events instead of zzebu00000000053_heartbeats in the path
    # WARNING, make sure we have no other event types that contain "_heartbeats"
    key = key.replace('_heartbeats', '_events')
    topic = key.split("/")[2]
    daily_hourly = key.split("/")[1]
    (_, *path) = key.split('/')  # we skip initial folder peach-events/
    dest_key = os.path.join(c.FOLDER_PARTITIONED, event_type, *path)
    logging.info(f'dest_key {dest_key}')

    progress = ProgressPercentage(s3, bucket, tmp_filename, os.path.getsize(tmp_filename))
    try:
        logging.info(f'Put {tmp_filename} into S3 bucket s3://{bucket}/{dest_key}')
        s3.upload_file(tmp_filename, bucket, dest_key, Callback=progress)
    except Exception as e:
        logging.error(str(e))
        logging.error(f'Error putting object {tmp_filename} in bucket {bucket}.')
        raise e

    tagging = {
        'TagSet': [
            {'Key': 'event_type', 'Value': event_type},
            {'Key': 'topic', 'Value': topic},
            {'Key': 'daily_hourly', 'Value': daily_hourly}
        ]
    }
    # , {'Key':'topic', 'Value': topic}
    try:
        logging.info(f'Tag {tmp_filename} into S3 bucket: event_type: {event_type}, topic: {topic}, daily_hourly: {daily_hourly}')
        s3.put_object_tagging(Bucket=bucket, Key=dest_key, Tagging=tagging)
    except Exception as e:
        logging.error(str(e))
        logging.error(f'Error tagging object {tmp_filename} in bucket {bucket}.')
        raise e


class ProgressPercentage(object):
    def __init__(self, client, bucket, filename, size):
        self._filename = filename
        self._size = size
        self._seen_so_far = 0
        self._lock = threading.Lock()

    def __call__(self, bytes_amount):
        with self._lock:
            self._seen_so_far += bytes_amount
            percentage = int((self._seen_so_far / self._size) * 100)
            logging.info(f'{self._filename}. {self._seen_so_far} bytes / {self._size} bytes done. {percentage}% completed')
            sys.stdout.flush()


def fetch_current_task():
    messages = queue.receive_messages(
        MaxNumberOfMessages=1,
        VisibilityTimeout=1200,  # TODO: Increase later, or adjust based on some value...
    )
    if not messages:
        return

    return messages[0]


def ack_message(message):
    resp = queue.delete_messages(
        Entries=[
            {
                'Id': 'default',
                'ReceiptHandle': message.receipt_handle,
            },
        ]
    )
    if len(resp.get('Successful', [])) != 1:
        raise RuntimeError(f'Failed to delete message from the queue. Response: {resp}')


def main():
    try:
        logging.debug('event_type partitioner started')

        message = fetch_current_task()
        if not message:
            logging.warning('The queue is empty')
            return

        partitioner(message)

        # logging.debug("Will push these metrics:")
        # logging.debug(generate_latest(registry).decode())

        # logging.debug('Expose metrics to Prometheus using push_to_gateway')
        # logging.debug(c.PUSHGATEWAY_ADDRESS)
        # push_to_gateway(c.PUSHGATEWAY_ADDRESS, job='peach_event_partitioner', registry=registry)
        # logging.debug('Done exposing metrics to Prometheus')

        ack_message(message)
        logging.debug('event_type partitioner is finished')
    except Exception as e:
        logging.error(str(e))
        notify_sentry(e)
        raise e


if __name__ == '__main__':
    main()
