import os
import logging
import gzip
import shutil
from enum import Enum


debug_level = os.environ.get("LOGLEVEL", "INFO")
debug_filename = os.environ.get("DEBUG_FILENAME", '/dev/stdout')

compression_strategy = os.environ.get("COMPRESSION_STRATEGY", "STRG_COMPUTE")
data_workdir = os.environ.get("DATA_WORKDIR", "/tmp")

logging.basicConfig(filename=debug_filename, level=debug_level)


class Strategies(Enum):
    STORAGE = "STRG_STORAGE"
    COMPUTE = "STRG_COMPUTE"


class File_Access():
    def get_instance(event_type):
        if Strategies[Compression_Strategy.strategy].value == Strategies['STORAGE'].value:
            return Storage_Strategy(event_type)
        else:
            return Compute_Strategy(event_type)


class Compression_Strategy():
    strategy = (Strategies['STORAGE'].name
                if compression_strategy == Strategies['STORAGE'].value
                else Strategies['COMPUTE'].name)
    logging.info("Partition is computed with {} strategy.".format(strategy))

    def compress(self):
        pass

    def close(self):
        self._file_descriptor.close()

    def event_filename(event_type):
        return '{}/{}'.format(data_workdir, event_type)


class Storage_Strategy(Compression_Strategy):
    def __init__(self, event_type):
        self.filename = '{}.json.gz'.format(
            Compression_Strategy.event_filename(event_type))

    def write(self, record):
        try:
            self._file_descriptor.write(bytes(record, 'utf-8'))
        except Exception as e:
            logging.error('Error writing record {} in file {}.'.format(record, self.filename))
            raise e

    def open(self, mode='wb'):
        try:
            self._file_descriptor = gzip.open(self.filename, mode=mode)
        except Exception as e:
            logging.error('Error creating file {} in {} mode.'.format(self.filename, mode))
            raise e

    def remove(self):
        try:
            os.remove(self.filename)
        except Exception as e:
            logging.error('Error removing file {}.'.format(self.filename))
            raise e


class Compute_Strategy(Compression_Strategy):
    def __init__(self, event_type):
        self.filename = '{}.json'.format(
            Compression_Strategy.event_filename(event_type))

    def compress(self):
        try:
            with open(self.filename, 'rb') as f_in:
                with gzip.open('{}.gz'.format(self.filename), 'wb') as f_out:
                    shutil.copyfileobj(f_in, f_out)  # compress event_type file
        except Exception as e:
            logging.error('Error compressing file {}.'.format(self.filename))
            raise e

    def open(self, mode='w'):
        try:
            self._file_descriptor = open(self.filename, mode=mode)
        except Exception as e:
            logging.error('Error creating file {} in {} mode.'.format(self.filename, mode))
            raise e

    def write(self, record):
        try:
            self._file_descriptor.write(record)
        except Exception as e:
            logging.error('Error writing record {} in file {}.'.format(record, self.filename))
            raise e

    def remove(self):
        try:
            os.remove(self.filename)
            os.remove('{}.gz'.format(self.filename))
        except Exception as e:
            logging.error('Error removing files {}(.gz).'.format(self.filename))
            raise e
