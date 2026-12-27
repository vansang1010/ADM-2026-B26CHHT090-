"""Lab 2: CSV to partitioned Bronze Parquet and a measured replica demo."""
import argparse
from pathlib import Path

from pyspark.sql import functions as F

from common import ROOT, ensure_dirs, spark_session
from lab2_core import inspect_csv, parquet_bytes, write_json

REQUIRED = {'instant', 'dteday', 'yr', 'mnth', 'hr', 'temp', 'hum', 'cnt'}


def read_source(spark, source):
    frame = spark.read.csv(str(source), header=True, inferSchema=True)
    missing = sorted(REQUIRED - set(frame.columns))
    if missing:
        raise ValueError(f'Missing required columns: {missing}')
    return frame


def add_event_ts(frame):
    return frame.withColumn('event_ts', F.to_timestamp(
        F.concat(F.col('dteday').cast('string'), F.lit(' '),
                 F.lpad(F.col('hr').cast('string'), 2, '0'), F.lit(':00:00')),
        'yyyy-MM-dd HH:mm:ss'))


def ingest(spark, source, bronze, scaled_path, scale=10):
    if scale not in (10, 15):
        raise ValueError('Only the required 10x and 15x experiments are supported')
    source_info = inspect_csv(source)
    frame = add_event_ts(read_source(spark, source))
    frame.printSchema()
    frame.show(4, truncate=False)
    rows = frame.count()
    null_ts = frame.filter(F.col('event_ts').isNull()).count()
    if null_ts:
        raise ValueError(f'{null_ts} invalid event_ts values')
    if rows != source_info['rows']:
        raise AssertionError('CSV row count changed during Spark ingestion')

    frame.repartition(2).write.mode('overwrite').partitionBy('yr', 'mnth').parquet(str(bronze))
    bronze_frame = spark.read.parquet(str(bronze))
    bronze_rows = bronze_frame.count()
    if bronze_rows != rows:
        raise AssertionError(f'Bronze row count {bronze_rows} differs from source {rows}')
    partitions = sorted(str(path.relative_to(bronze)).replace('\\', '/')
                        for path in Path(bronze).glob('yr=*/mnth=*') if path.is_dir())

    scaled = (frame.crossJoin(spark.range(0, scale).toDF('replica'))
              .withColumn('synthetic_id', F.concat_ws('-', F.col('instant'), F.col('replica'))))
    scaled.repartition(4).write.mode('overwrite').parquet(str(scaled_path))
    scaled_rows = spark.read.parquet(str(scaled_path)).count()
    if scaled_rows != rows * scale:
        raise AssertionError(f'Scale row count {scaled_rows} differs from {rows * scale}')
    return {'source_rows': rows, 'bronze_rows': bronze_rows, 'scale_demo_rows': scaled_rows,
            'scale_factor': scale, 'null_event_ts': null_ts, 'source_sha256': source_info['sha256'],
            'source_columns': frame.columns, 'bronze_partitions': ['yr', 'mnth'],
            'partition_directories': partitions, 'bronze_parquet_bytes': parquet_bytes(bronze),
            'scale_parquet_bytes': parquet_bytes(scaled_path),
            'notice': f'{scale}x rows are replicas for local testing, not independent observations'}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--scale', type=int, choices=(10, 15), default=10)
    args = parser.parse_args()
    ensure_dirs()
    source = ROOT / 'data/raw/hour.csv'
    if not source.exists():
        raise SystemExit('Missing data/raw/hour.csv; run scripts/generate_data.py')
    spark = spark_session('ADM-Lab2-Batch')
    try:
        scaled_path = ROOT / 'lake' / ('scale_demo' if args.scale == 10 else 'scale_demo_15')
        result = ingest(spark, source, ROOT / 'lake/bronze', scaled_path, args.scale)
        report = ROOT / 'reports/lab2'
        write_json(report / f'batch_{args.scale}.json', result)
        if args.scale == 10:
            write_json(ROOT / 'reports/lab2_batch.json', result)
        print(result)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
