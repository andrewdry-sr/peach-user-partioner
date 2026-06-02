import json
import logging
from enum import Enum
from urllib.parse import unquote
from dataclasses import dataclass

import boto3
import duckdb

import config as c


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('s3_converter')


class FileEventType(Enum):
    MIXED = "mixed"
    SINGLE = "single"


@dataclass
class FilePathInfo:
    key: str
    file_event_type: FileEventType
    frequency: str
    bucket: str


class S3JsonToParquetConverter:
    # Frequencies that require combining files from the same time period
    COMBINE_FREQUENCIES = {'hourly'}
    ALLOWED_FREQUENCIES = {'hourly', 'daily'}

    def __init__(self, queue_name: str, region: str = 'eu-west-1'):
        self.session = boto3.Session()

        sqs = self.session.resource('sqs', region_name=region)
        self.queue = sqs.get_queue_by_name(QueueName=queue_name)
        logger.info(f'Subscribing to SQS {queue_name}')

        self.con = duckdb.connect()
        self._setup_duckdb()

    def _setup_duckdb(self):
        '''Initialize DuckDB with necessary extensions and AWS credentials.'''
        try:
            self.con.execute("INSTALL httpfs; INSTALL parquet;")
            self.con.execute("LOAD httpfs; LOAD parquet;")

            # Currently DuckDB has a bug that doesn't allow to use STS credentials
            # TODO skip next step once they fix it
            creds = self.session.get_credentials().get_frozen_credentials()
            self.con.execute(f'''
                SET s3_access_key_id='{creds.access_key}';
                SET s3_secret_access_key='{creds.secret_key}';
                SET s3_session_token='{creds.token}';
                SET s3_region='eu-west-1';
            ''')
            self.con.execute("SET temp_directory = '/tmp';")

            if c.DUCKDB_MEMORY_LIMIT is not None:
                self.con.execute(f"SET memory_limit = '{c.DUCKDB_MEMORY_LIMIT}GB';")

            logger.info("DuckDB setup completed successfully")
        except Exception as e:
            logger.error(f"Failed to setup DuckDB: {str(e)}")
            raise

    def fetch_message(self):
        '''Fetch a single message from the SQS queue.'''
        messages = self.queue.receive_messages(
            MaxNumberOfMessages=1,
            VisibilityTimeout=1200,
        )
        return messages[0] if messages else None

    def ack_message(self, message):
        '''Delete the processed message from the queue.'''
        resp = self.queue.delete_messages(
            Entries=[{
                'Id': 'default',
                'ReceiptHandle': message.receipt_handle,
            }]
        )
        if len(resp.get('Successful', [])) != 1:
            raise RuntimeError(f'Failed to delete message from the queue. Response: {resp}')
        logger.info("Successfully acknowledged message")

    def process_message(self, message):
        '''Process an SQS message containing S3 event information.'''
        try:
            message_body = json.loads(json.loads(message.body)['Message'])
            records = message_body.get('Records', [])
            logger.info(f'Fetched message from SQS: {records}')
            for record in records:
                if record.get('eventSource') == 'aws:s3' and 's3' in record:
                    self._process_s3_record(record['s3'])

            # Only acknowledge if all processing was successful
            self.ack_message(message)
        except Exception as e:
            logger.error(f"Failed to process message: {str(e)}")
            raise

    def parse_file_path(self, bucket: str, key: str) -> FilePathInfo:
        '''
        '''
        file_event_type = self.__detect_file_event_type(key)
        frequency = self.__detect_frequency(key, file_event_type)
        return FilePathInfo(
            key=key,
            file_event_type=file_event_type,
            frequency=frequency,
            bucket=bucket,
        )

    def __detect_file_event_type(self, key: str) -> FileEventType:
        '''
        Detects whether file is a mixed file (with all event types combined)
        or partitioned (with a single event type per file)
        '''

        if key.startswith('peach-events'):
            return FileEventType.MIXED
        if key.startswith('events_by_type'):
            return FileEventType.SINGLE

        raise ValueError(f'Failed to extract file event type (mixed or single event type) for {key}')

    def __detect_frequency(self, key: str, file_event_type: FileEventType) -> str:
        '''
        Detect the frequency of the file based on its path
        Example path:
        peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz
        events_by_type/media_play/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz
        '''
        parts = key.split('/')

        if file_event_type == FileEventType.MIXED:
            frequency = parts[1]
        elif file_event_type == FileEventType.SINGLE:
            frequency = parts[2]

        if frequency not in self.ALLOWED_FREQUENCIES:
            raise ValueError(f'Can not find allowed connector frequency for file {key}')
        return frequency

    def _process_s3_record(self, s3_record):
        '''Process individual S3 record from the SQS message.'''
        try:
            bucket = s3_record['bucket']['name']
            key = unquote(s3_record['object']['key'])
            file_path_info = self.parse_file_path(bucket, key)
            self._process_file(file_path_info)
        except Exception as e:
            logger.error(f"Failed to process S3 record: {str(e)}")
            raise

    def _prepare_input_and_output_keys(self, file_path_info: FilePathInfo):
        if file_path_info.frequency in self.COMBINE_FREQUENCIES:
            # For frequencies that need combination (for now hourly), process all files from that time period
            base_path = '/'.join(file_path_info.key.split('/')[:-1])
            input_pattern = f"s3://{file_path_info.bucket}/{base_path}/*.json.gz"
            output_key = f"s3://{file_path_info.bucket}/{base_path}/aggregated.parquet"
            return (input_pattern, output_key)

        # For other frequencies (like daily), just process the single file
        input_pattern = f"s3://{file_path_info.bucket}/{file_path_info.key}"
        output_key = input_pattern.replace('.json.gz', '.parquet')
        return (input_pattern, output_key)

    def _generate_sample_sizes(self) -> list[int]:
        '''
        Generate sample sizes to try, until we succeed or sample all events (-1) if nothing else works
        Can disable with setting JSON_SAMPLE_PARTIAL = false
        '''

        if not c.JSON_SAMPLE_PARTIAL:
            return [-1]

        return [
            int(c.JSON_INITIAL_SAMPLE_SIZE * (c.JSON_SAMPLE_SCALING_FACTOR ** i))
            for i in range(c.JSON_SAMPLE_MAX_RETRIES)
        ] + [-1]

    def _process_file(self, file_path_info: FilePathInfo):
        '''Use DuckDB to convert json file(s) based on the detected frequency into Parquet'''
        logger.info(f"Processing {file_path_info.frequency} file: s3://{file_path_info.bucket}/{file_path_info.key}")
        (input_pattern, output_key) = self._prepare_input_and_output_keys(file_path_info)

        sample_sizes = self._generate_sample_sizes()
        for sample_size in sample_sizes:
            try:
                query = f'''
                    COPY (
                        SELECT * FROM read_json_auto(
                        [
                            '{input_pattern}',
                        ], union_by_name=true, sample_size={sample_size})
                    ) TO '{output_key}' (FORMAT 'parquet', CODEC 'zstd', COMPRESSION_LEVEL 3, PARQUET_VERSION V2)
                '''
                logger.info(f'Query to execute: {query}')
                self.con.execute(query)
                logger.info(f'Successfully converted to: {output_key}')
                return  # if we reached here - means we finished successfully
            except duckdb.InvalidInputException as e:
                logger.error(f'Failed with detect schema with sample size {sample_size}, need larger sample size: {str(e)}')
            except Exception as e:
                logger.error(f'Failed to process file {file_path_info.key}: {str(e)}')
                raise

    def close(self):
        '''Clean up resources.'''
        self.con.close()


def main():
    converter = S3JsonToParquetConverter(queue_name=c.SQS_EVENT_QUEUE)
    try:
        message = converter.fetch_message()
        if not message:
            logger.info("No messages available, waiting...")
            return

        converter.process_message(message)
    except Exception as e:
        logger.error(f"Processing failed: {str(e)}")
        raise
    finally:
        converter.close()


if __name__ == "__main__":
    main()
