import json
import os
import tempfile
import unittest
from datetime import datetime
from unittest.mock import patch

import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq

from src import replay


class ReplayTests(unittest.TestCase):
    def test_object_storage_directories_and_serialization(self):
        with tempfile.TemporaryDirectory() as root:
            folder = os.path.join(root, 'bucket', 'input_data', '2019-08-22.parquet')
            os.makedirs(folder)
            pq.write_table(pa.table({'tx_amount': [12.5], 'tx_time_seconds': [42],
                                     'tx_time_days': [1], 'tx_fraud': [0],
                                     'tx_datetime': [datetime(2019, 8, 22)]}),
                           os.path.join(folder, 'part-00000.snappy.parquet'))
            open(os.path.join(folder, '_SUCCESS'), 'w').close()
            old = os.getcwd()
            try:
                os.chdir(root)
                with patch('pyarrow.fs.S3FileSystem', return_value=fs.LocalFileSystem()):
                    remote_rows = list(replay.records(['s3://bucket/input_data']))
                    glob_rows = list(replay.records(['s3a://bucket/input_data/**/*.parquet']))
            finally:
                os.chdir(old)
            self.assertEqual(len(remote_rows), 1)
            self.assertEqual(glob_rows, remote_rows)
            payload = json.loads(json.dumps(replay.json_safe(remote_rows[0]), allow_nan=False))
            self.assertEqual(payload['tx_datetime'], '2019-08-22T00:00:00')
            self.assertEqual(payload['tx_amount'], 12.5)

    def test_no_files_is_an_error_and_nan_is_json_null(self):
        with patch("pyarrow.fs.S3FileSystem", return_value=fs.LocalFileSystem()):
            with self.assertRaisesRegex(ValueError, "No CSV or Parquet"):
                list(replay.records(["s3://missing-bucket/input_data"]))
        with self.assertRaisesRegex(ValueError, "Object Storage URI"):
            list(replay.records(["input_data/"]))
        self.assertIsNone(replay.json_safe(float('nan')))
        self.assertIsNone(replay.json_safe(float('inf')))


if __name__ == '__main__':
    unittest.main()
