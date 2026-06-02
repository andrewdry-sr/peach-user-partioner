import time
import json
from itertools import groupby

import boto3
import redis

import config as c


REDIS_KEY = 's3_indexer_{}'

s3 = boto3.client('s3')


def list_all_s3_objects(bucket_name, prefix):
    """
    Lists all objects in an S3 bucket with a given prefix.
    Parameters:
    bucket_name (str): The name of the S3 bucket.
    prefix (str): The prefix to filter the object list.
    Returns:
    list: A list of dictionaries, where each dictionary represents an S3 object.
    """
    objects = []
    kwargs = {'Bucket': bucket_name, 'Prefix': prefix}
    while True:
        response = s3.list_objects_v2(**kwargs)
        for obj in response['Contents']:
            objects.append(obj['Key'])
        if 'NextContinuationToken' in response:
            kwargs['ContinuationToken'] = response['NextContinuationToken']
        else:
            break
    return objects


def _create_paths(paths):
    '''
        Creates a tree-like structure from the input like:
        [
            ['sesr', 'events', 'daily', '2022-01-01', 'file1.json.gz'],
            ['sesr', 'events', 'daily', '2022-01-01', 'file2.json.gz'],
            ['sesr', 'events', 'daily', '2022-01-02', 'file3.json.gz']
        ]

        {
            'sesr': {
                'events': {
                    'daily': {
                        '2022-01-01': {
                            'file1.json.gz': None,
                            'file2.json.gz': None
                        },
                        '2022-01-02': {
                            'file3.json.gz': None
                        }
                    }
                }
            }
        }
    '''

    _vals = [[a, [c for _, *c in b]] for (a, b) in groupby(sorted(paths, key=lambda x: x[0]), key=lambda x: x[0])]
    return {a: None if not b[0] else _create_paths(b) for (a, b) in _vals}


def process_s3_bucket(codops, rc):
    all_complete_files = list_all_s3_objects(f'peach-members-{codops}', 'peach-events')
    all_partitioned_files = list_all_s3_objects(f'peach-members-{codops}', 'events_by_type')
    print('Num complete files', len(all_complete_files))
    print('Num partial files', len(all_partitioned_files))
    tree = _create_paths([x.split('/') for x in all_partitioned_files + all_complete_files])
    rc.set(REDIS_KEY.format(codops), json.dumps(tree), ex=c.REDIS_TTL)


if __name__ == '__main__':
    rc = redis.StrictRedis(host='redis_v2.peach.local', port=6385, password=c.REDIS_PASSWORD, db=1, decode_responses=True)

    for codops in c.CODOPS.split(','):
        print(f'Processing codops: {codops}')
        start_time = time.time()
        process_s3_bucket(codops, rc)
        print(f'Finished processing {codops} in {time.time() - start_time}')
