import json
import pytest
from copy import deepcopy
from unittest.mock import Mock, patch, call

import duckdb

from parquet_converter import S3JsonToParquetConverter, FileEventType, FilePathInfo


SAMPLE_SQS_EVENT = {
    'Type': 'Notification',
    'MessageId': 'fa30a3f0-2616-532d-9231-c3e424a73196',
    'TopicArn': 'arn:aws:sns:eu-west-1:000355291881:peach-prod-codops-s3-changes',
    'Message': '''{
        "Records": [{
            "eventSource": "aws:s3",
            "s3": {
                "arn": "arn:aws:s3:::peach-members-zzebu",
                "bucket": {
                    "name": "peach-members-zzebu"
                },
                "object": {
                    "key": "peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz",
                    "size": 8261,
                    "eTag": "5700d8641d1912906620f73208fc3db5-1",
                    "versionId": "K7SWguxNFTknkDMz1Nv2vFS1i7v0QpUn"
                }
            }
        }
    ]}''',
}


SAMPLE_SQS_EVENT_PARTITIONED_FILE = {
    'Type': 'Notification',
    'MessageId': 'fa30a3f0-2616-532d-9231-c3e424a73196',
    'TopicArn': 'arn:aws:sns:eu-west-1:000355291881:peach-prod-codops-s3-changes',
    'Message': '''{
        "Records": [{
            "eventSource": "aws:s3",
            "s3": {
                "arn": "arn:aws:s3:::peach-members-zzebu",
                "bucket": {
                    "name": "peach-members-zzebu"
                },
                "object": {
                    "key": "events_by_type/media_play/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz",
                    "size": 8261,
                    "eTag": "5700d8641d1912906620f73208fc3db5-1",
                    "versionId": "K7SWguxNFTknkDMz1Nv2vFS1i7v0QpUn"
                }
            }
        }
    ]}''',
}


@pytest.fixture
def mock_sqs_queue():
    return Mock(
        receive_messages=Mock(return_value=[]),
        delete_messages=Mock(return_value={'Successful': [{'Id': 'default'}]}),
    )


@pytest.fixture
def mock_boto3_session():
    session = Mock()
    session.get_credentials.return_value.get_frozen_credentials.return_value = Mock(
        access_key='test-key',
        secret_key='test-secret',
        token='test-token',
    )
    return session


@pytest.fixture
def mock_duckdb_connection():
    return Mock(
        execute=Mock(return_value=None),
        close=Mock(return_value=None),
    )


@pytest.fixture
def converter(mock_sqs_queue, mock_boto3_session, mock_duckdb_connection):
    with patch('boto3.Session', return_value=mock_boto3_session), \
         patch('duckdb.connect', return_value=mock_duckdb_connection):
        mock_boto3_session.resource.return_value.get_queue_by_name.return_value = mock_sqs_queue
        converter = S3JsonToParquetConverter(queue_name='test-queue')
        yield converter


def test_initialization(converter, mock_duckdb_connection):
    '''Test converter initialization and DuckDB setup.'''
    expected_calls = [
        call('INSTALL httpfs; INSTALL parquet;'),
        call('LOAD httpfs; LOAD parquet;'),
        call('''
                SET s3_access_key_id='test-key';
                SET s3_secret_access_key='test-secret';
                SET s3_session_token='test-token';
                SET s3_region='eu-west-1';
            '''),
        call("SET temp_directory = '/tmp';"),
    ]

    mock_duckdb_connection.execute.assert_has_calls(expected_calls, any_order=True)


def test_detect_frequency_with_real_paths(converter):
    '''Test frequency detection with real path patterns.'''
    file_event_type = FileEventType.MIXED

    # Test hourly path
    hourly_key = "peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz"
    assert converter._S3JsonToParquetConverter__detect_frequency(hourly_key, file_event_type) == "hourly"

    # Test daily path
    daily_key = "peach-events/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz"
    assert converter._S3JsonToParquetConverter__detect_frequency(daily_key, file_event_type) == "daily"

    # Test invalid path
    invalid_key = "peach-events/invalid/zzebu00000000053_events/2025-01-20/file.json.gz"
    with pytest.raises(ValueError, match='Can not find allowed connector frequency'):
        converter._S3JsonToParquetConverter__detect_frequency(invalid_key, file_event_type)


def test_detect_file_event_type_with_real_paths(converter):
    '''Test file event type detection with real path patterns.'''

    # Test full (mixed event types) file
    hourly_key = "peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz"
    assert converter._S3JsonToParquetConverter__detect_file_event_type(hourly_key) == FileEventType.MIXED

    # Test partitioned path
    daily_key = "events_by_type/media_play/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz"
    assert converter._S3JsonToParquetConverter__detect_file_event_type(daily_key) == FileEventType.SINGLE

    # Test invalid path
    invalid_key = "invalid/hourly/zzebu00000000053_events/2025-01-20/file.json.gz"
    with pytest.raises(ValueError, match='Failed to extract file event type'):
        converter._S3JsonToParquetConverter__detect_file_event_type(invalid_key)


def test_url_encoded_keys(converter, mock_duckdb_connection):
    '''Test handling of URL-encoded keys in S3 events.'''
    encoded_event = deepcopy(SAMPLE_SQS_EVENT)
    encoded_event['Message'] = encoded_event['Message'].replace(
        'peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009',
        'peach-events/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events%2B0%2B0006021009',
    )

    mock_message = Mock(body=json.dumps(encoded_event))
    converter.process_message(mock_message)

    query_call = mock_duckdb_connection.execute.call_args_list[-1]
    query = query_call[0][0]
    assert 'zzebu00000000053_events+0+0006021009.json.gz' in query
    assert 'zzebu00000000053_events+0+0006021009.parquet' in query


def test_fetch_message(converter, mock_sqs_queue):
    '''Test fetching message with a real S3 event structure.'''
    mock_message = Mock(
        body=json.dumps(SAMPLE_SQS_EVENT),
        receipt_handle='test-receipt-handle',
    )
    mock_sqs_queue.receive_messages.return_value = [mock_message]

    received_message = converter.fetch_message()
    assert received_message == mock_message
    assert json.loads(received_message.body) == SAMPLE_SQS_EVENT
    mock_sqs_queue.receive_messages.assert_called_with(MaxNumberOfMessages=1, VisibilityTimeout=1200)


def test_detect_frequency_with_real_paths_when_hourly_path_given(converter):
    hourly_key = "peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz"
    file_event_type = FileEventType.MIXED

    assert converter._S3JsonToParquetConverter__detect_frequency(hourly_key, file_event_type) == "hourly"


def test_detect_frequency_with_real_paths_when_daily_path_given(converter):
    daily_key = "peach-events/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz"
    file_event_type = FileEventType.MIXED

    assert converter._S3JsonToParquetConverter__detect_frequency(daily_key, file_event_type) == "daily"


def test_detect_frequency_with_real_paths_when_invalid_path_given(converter):
    invalid_key = "peach-events/invalid/zzebu00000000053_events/2025-01-20/file.json.gz"
    file_event_type = FileEventType.MIXED
    with pytest.raises(ValueError, match='Can not find allowed connector frequency'):
        converter._S3JsonToParquetConverter__detect_frequency(invalid_key, file_event_type)


def test_prepare_input_and_output_keys_hourly(converter):
    file_path_info = FilePathInfo(
        key='peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz',
        file_event_type=FileEventType.MIXED,
        frequency='hourly',
        bucket='peach-members-zzebu',
    )

    (input_pattern, output_key) = converter._prepare_input_and_output_keys(file_path_info)
    expected_input_pattern = 's3://peach-members-zzebu/peach-events/hourly/zzebu00000000053_events/2025-01-20/*.json.gz'
    expected_output_key = 's3://peach-members-zzebu/peach-events/hourly/zzebu00000000053_events/2025-01-20/aggregated.parquet'
    assert input_pattern == expected_input_pattern
    assert output_key == expected_output_key


def test_prepare_input_and_output_keys_daily(converter):
    file_path_info = FilePathInfo(
        key='peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz',
        file_event_type=FileEventType.MIXED,
        frequency='daily',
        bucket='peach-members-zzebu',
    )

    (input_pattern, output_key) = converter._prepare_input_and_output_keys(file_path_info)
    expected_input_pattern = 's3://peach-members-zzebu/peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz'
    expected_output_key = 's3://peach-members-zzebu/peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.parquet'
    assert input_pattern == expected_input_pattern
    assert output_key == expected_output_key


def test_process_message(converter, mock_duckdb_connection):
    '''Test processing a real S3 event.'''
    mock_message = Mock(
        body=json.dumps(SAMPLE_SQS_EVENT),
        receipt_handle='test-receipt-handle',
    )

    converter.process_message(mock_message)

    # Verify DuckDB query
    query_calls = mock_duckdb_connection.execute.call_args_list[-1]
    query = query_calls[0][0]

    # Check query contains expected paths
    assert 's3://peach-members-zzebu/peach-events/hourly/zzebu00000000053_events/2025-01-20/*.json.gz' in query
    assert 'TO \'s3://peach-members-zzebu/peach-events/hourly/zzebu00000000053_events/2025-01-20/aggregated.parquet\'' in query
    assert 'FORMAT \'parquet\'' in query
    assert 'CODEC \'zstd\'' in query
    assert 'COMPRESSION_LEVEL 3' in query
    assert 'PARQUET_VERSION V2' in query


def test_process_file_hourly(converter, mock_duckdb_connection):
    '''Test processing an hourly file'''
    file_path_info = FilePathInfo(
        key='peach-events/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz',
        file_event_type=FileEventType.MIXED,
        frequency='hourly',
        bucket='peach-members-zzebu',
    )

    converter._process_file(file_path_info)

    base_path = 'peach-events/hourly/zzebu00000000053_events/2025-01-20'
    expected_input = f's3://{file_path_info.bucket}/{base_path}/*.json.gz'
    expected_output = f's3://{file_path_info.bucket}/{base_path}/aggregated.parquet'

    query_call = mock_duckdb_connection.execute.call_args_list[-1]
    query = query_call[0][0]

    assert expected_input in query
    assert expected_output in query
    assert "CODEC 'zstd'" in query
    assert "COMPRESSION_LEVEL 3" in query


def test_process_file_daily(converter, mock_duckdb_connection):
    '''Test processing a daily file'''
    file_path_info = FilePathInfo(
        key='peach-events/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz',
        file_event_type=FileEventType.MIXED,
        frequency='daily',
        bucket='peach-members-zzebu',
    )

    converter._process_file(file_path_info)

    expected_input = 's3://peach-members-zzebu/peach-events/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz'
    expected_output = 's3://peach-members-zzebu/peach-events/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.parquet'

    query_call = mock_duckdb_connection.execute.call_args_list[-1]
    query = query_call[0][0]

    assert expected_input in query
    assert expected_output in query
    assert "CODEC 'zstd'" in query
    assert "COMPRESSION_LEVEL 3" in query


def test_process_partitioned_file_daily(converter, mock_duckdb_connection):
    '''Test processing a single event type file'''
    file_path_info = FilePathInfo(
        key='events_by_type/media_play/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz',
        file_event_type=FileEventType.SINGLE,
        frequency='daily',
        bucket='peach-members-zzebu',
    )

    converter._process_file(file_path_info)

    base_path = 'events_by_type/media_play/daily/zzebu00000000053_events/2025-01-20'
    expected_input = f's3://{file_path_info.bucket}/{base_path}/zzebu00000000053_events+0+0006021009.json.gz'
    expected_output = f's3://{file_path_info.bucket}/{base_path}/zzebu00000000053_events+0+0006021009.parquet'

    query_call = mock_duckdb_connection.execute.call_args_list[-1]
    query = query_call[0][0]

    assert expected_input in query
    assert expected_output in query
    assert "CODEC 'zstd'" in query
    assert "COMPRESSION_LEVEL 3" in query


def test_process_partitioned_file_hourly(converter, mock_duckdb_connection):
    '''Test processing a single event type file'''
    file_path_info = FilePathInfo(
        key='events_by_type/media_play/hourly/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz',
        file_event_type=FileEventType.SINGLE,
        frequency='hourly',
        bucket='peach-members-zzebu',
    )

    converter._process_file(file_path_info)

    base_path = 'events_by_type/media_play/hourly/zzebu00000000053_events/2025-01-20'
    expected_input = f's3://{file_path_info.bucket}/{base_path}/*.json.gz'
    expected_output = f's3://{file_path_info.bucket}/{base_path}/aggregated.parquet'

    query_call = mock_duckdb_connection.execute.call_args_list[-1]
    query = query_call[0][0]

    assert expected_input in query
    assert expected_output in query
    assert "CODEC 'zstd'" in query
    assert "COMPRESSION_LEVEL 3" in query


def test_generate_sample_sizes_without_partial_sampling(converter):
    '''Test that sample size is only -1 when partial sampling is disabled'''
    with patch('config.JSON_SAMPLE_PARTIAL', False):
        assert converter._generate_sample_sizes() == [-1]


def test_generate_sample_sizes(converter):
    '''Test that sample sizes are generated correctly'''
    with (
        patch('config.JSON_INITIAL_SAMPLE_SIZE', 2**20),
        patch('config.JSON_SAMPLE_SCALING_FACTOR', 2.0),
        patch('config.JSON_SAMPLE_MAX_RETRIES', 5)
    ):
        expected_sizes = [
            1048576,      # Initial size (2^20)
            2097152,      # After 1st retry (2^21)
            4194304,      # After 2nd retry (2^22)
            8388608,      # After 3rd retry (2^23)
            16777216,     # After 4th retry (2^24)
            -1,           # Final fallback
        ]

        actual_sizes = converter._generate_sample_sizes()
        assert actual_sizes == expected_sizes


def test_process_file_with_sample_size_retries(converter, mock_duckdb_connection):
    '''Test that processing retries with larger sample sizes on schema detection failures'''
    file_path_info = FilePathInfo(
        key='peach-events/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz',
        file_event_type=FileEventType.MIXED,
        frequency='daily',
        bucket='peach-members-zzebu',
    )

    with (
        patch('config.JSON_INITIAL_SAMPLE_SIZE', 2**20),
        patch('config.JSON_SAMPLE_SCALING_FACTOR', 2.0),
        patch('config.JSON_SAMPLE_MAX_RETRIES', 5)
    ):
        # Mock DuckDB to fail twice with InvalidInputException, then succeed
        def execute_side_effect(query):
            if 'sample_size=1048576' in query:
                raise duckdb.InvalidInputException("Schema detection failed with sample size 1048576")
            if 'sample_size=2097152' in query:
                raise duckdb.InvalidInputException("Schema detection failed with sample size 2097152")
            return  # Success on third try

        mock_duckdb_connection.execute.side_effect = execute_side_effect

        # Process the file
        converter._process_file(file_path_info)

    # Check that DuckDB was called with increasing sample sizes
    calls = mock_duckdb_connection.execute.call_args_list
    queries = [call[0][0] for call in calls if 'SELECT * FROM read_json_auto' in call[0][0]]

    assert len(queries) == 3
    assert 'sample_size=1048576' in queries[0]  # First attempt
    assert 'sample_size=2097152' in queries[1]  # Second attempt
    assert 'sample_size=4194304' in queries[2]  # Third attempt (successful)


def test_process_file_exhausts_sample_sizes(converter, mock_duckdb_connection):
    '''Test that processing attempts all sample sizes and uses -1 as last resort'''
    file_path_info = FilePathInfo(
        key='peach-events/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz',
        file_event_type=FileEventType.MIXED,
        frequency='daily',
        bucket='peach-members-zzebu',
    )

    # Mock DuckDB to fail with InvalidInputException until the final attempt
    def execute_side_effect(query):
        if 'sample_size=-1' not in query:
            raise duckdb.InvalidInputException("Schema detection failed")
        return  # Success only with sample_size=-1

    mock_duckdb_connection.execute.side_effect = execute_side_effect

    # Process the file
    converter._process_file(file_path_info)

    # Check that DuckDB was called with all sample sizes and finally with -1
    calls = mock_duckdb_connection.execute.call_args_list
    queries = [call[0][0] for call in calls if 'SELECT * FROM read_json_auto' in call[0][0]]

    # Verify all sample sizes were attempted
    sample_sizes = converter._generate_sample_sizes()
    assert len(queries) == len(sample_sizes)

    # Check the final attempt used sample_size=-1
    assert 'sample_size=-1' in queries[-1]


def test_process_file_fails_with_non_schema_error(converter, mock_duckdb_connection):
    '''Test that non-schema related errors are raised immediately without retrying'''
    file_path_info = FilePathInfo(
        key='peach-events/daily/zzebu00000000053_events/2025-01-20/zzebu00000000053_events+0+0006021009.json.gz',
        file_event_type=FileEventType.MIXED,
        frequency='daily',
        bucket='peach-members-zzebu',
    )

    # Mock DuckDB to fail with a different type of error
    mock_duckdb_connection.execute.side_effect = duckdb.Error("Generic DuckDB error")

    # Verify that the error is raised without retrying
    with pytest.raises(duckdb.Error, match="Generic DuckDB error"):
        converter._process_file(file_path_info)

    # Check that DuckDB was called only once
    calls = mock_duckdb_connection.execute.call_args_list
    queries = [call[0][0] for call in calls if 'SELECT * FROM read_json_auto' in call[0][0]]
    assert len(queries) == 1
