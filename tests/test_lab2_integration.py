"""Small Spark fixtures for Lab 2 batch and SQL; run through run_lab2.ps1."""
import csv
import sys
import tempfile
import unittest
from pathlib import Path
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
from common import spark_session
from lab2_batch import add_event_ts, ingest, read_source
from lab2_query import run_queries


class Lab2BatchIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark_session('ADM-Lab2-Integration')
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.csv = self.root / 'small.csv'

    def write_csv(self, rows, columns=None):
        columns = columns or ['instant', 'dteday', 'yr', 'mnth', 'hr', 'temp', 'hum', 'cnt']
        with self.csv.open('w', newline='', encoding='utf-8') as handle:
            writer = csv.DictWriter(handle, columns)
            writer.writeheader()
            writer.writerows(rows)

    def test_missing_required_column_rejected(self):
        self.write_csv([{'instant': 1}], ['instant'])
        with self.assertRaisesRegex(ValueError, 'Missing required'):
            read_source(self.spark, self.csv)

    def test_timestamp_boundary_and_invalid_hour(self):
        self.write_csv([
            {'instant': 1, 'dteday': '2011-01-01', 'yr': 0, 'mnth': 1, 'hr': 0,
             'temp': 0.2, 'hum': 0.5, 'cnt': 3},
            {'instant': 2, 'dteday': '2012-12-31', 'yr': 1, 'mnth': 12, 'hr': 23,
             'temp': 0.3, 'hum': 0.4, 'cnt': 4},
            {'instant': 3, 'dteday': '2012-12-31', 'yr': 1, 'mnth': 12, 'hr': 24,
             'temp': 0.3, 'hum': 0.4, 'cnt': 4},
        ])
        frame = add_event_ts(read_source(self.spark, self.csv))
        rows = frame.select('instant', F.date_format('event_ts', 'yyyy-MM-dd HH:mm:ss').alias('text'))
        rows = rows.orderBy('instant').collect()
        self.assertEqual(rows[0].text, '2011-01-01 00:00:00')
        self.assertEqual(rows[1].text, '2012-12-31 23:00:00')
        self.assertIsNone(rows[2].text)

    def test_round_trip_partition_and_scale(self):
        self.write_csv([
            {'instant': 1, 'dteday': '2011-01-01', 'yr': 0, 'mnth': 1, 'hr': 0,
             'temp': 0.2, 'hum': 0.5, 'cnt': 3},
            {'instant': 2, 'dteday': '2012-12-31', 'yr': 1, 'mnth': 12, 'hr': 23,
             'temp': 0.3, 'hum': 0.4, 'cnt': 4},
        ])
        bronze = self.root / 'bronze'
        scaled = self.root / 'scale'
        result = ingest(self.spark, self.csv, bronze, scaled, 10)
        self.assertEqual((result['source_rows'], result['bronze_rows'], result['scale_demo_rows']), (2, 2, 20))
        self.assertEqual(result['null_event_ts'], 0)
        self.assertEqual(result['partition_directories'], ['yr=0/mnth=1', 'yr=1/mnth=12'])
        self.assertGreater(result['bronze_parquet_bytes'], 0)
        self.assertGreater(result['scale_parquet_bytes'], 0)
        report = self.root / 'report'
        report.mkdir()
        queries = run_queries(self.spark, bronze, self.csv, report)
        self.assertEqual(queries['sum_hourly_rows'], 2)
        self.assertEqual(queries['highest_hour']['hr'], 23)
        self.assertTrue(queries['independent_csv_match'])
        self.assertTrue(queries['partition_filters_present'])


if __name__ == '__main__':
    unittest.main()
