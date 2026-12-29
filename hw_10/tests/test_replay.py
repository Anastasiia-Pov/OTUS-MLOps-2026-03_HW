import json
import math
import os
import tempfile
import unittest
from datetime import datetime
from unittest.mock import patch

import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))
import replay


class ReplayTests(unittest.TestCase):
    def test_local_and_s3_directories_and_serialization(self):
        with tempfile.TemporaryDirectory() as root:
            folder = os.path.join(root, 'bucket', 'input_data', '2019-08-22.parquet')
            os.makedirs(folder)
            pq.write_table(pa.table({'tx_amount': [12.5], 'tx_time_seconds': [42],
                                     'tx_time_days': [1], 'tx_fraud': [0],
                                     'tx_datetime': [datetime(2019, 8, 22)]}),
                           os.path.join(folder, 'part-00000.snappy.parquet'))
            open(os.path.join(folder, '_SUCCESS'), 'w').close()
            local_rows = list(replay.records([os.path.join(root, 'bucket', 'input_data')]))
            self.assertEqual(len(local_rows), 1)
            old = os.getcwd()
            try:
                os.chdir(root)
                with patch('pyarrow.fs.S3FileSystem', return_value=fs.LocalFileSystem()):
                    remote_rows = list(replay.records(['s3://bucket/input_data']))
                    glob_rows = list(replay.records(['s3a://bucket/input_data/**/*.parquet']))
            finally:
                os.chdir(old)
            self.assertEqual(remote_rows, local_rows)
            self.assertEqual(glob_rows, local_rows)
            payload = json.loads(json.dumps(replay.json_safe(local_rows[0]), allow_nan=False))
            self.assertEqual(payload['tx_datetime'], '2019-08-22T00:00:00')
            self.assertEqual(payload['tx_amount'], 12.5)

    def test_no_files_is_an_error_and_nan_is_json_null(self):
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaises(ValueError):
                list(replay.records([root]))
        self.assertIsNone(replay.json_safe(float('nan')))
        self.assertIsNone(replay.json_safe(float('inf')))


if __name__ == '__main__':
    unittest.main()
