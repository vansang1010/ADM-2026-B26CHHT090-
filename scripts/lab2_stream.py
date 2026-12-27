"""Lab 2: replay 4 completed JSON files into a local Spark file stream."""
import argparse
import json
import shutil
import time
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, DoubleType, StringType
from pyspark.sql import functions as F
from common import ROOT, spark_session, ensure_dirs
from lab2_core import (emit_batch, first_events, inspect_csv, parquet_bytes,
                       prepare_demo_dir, split_events, write_json)

schema = StructType([
    StructField('event_id',LongType()), StructField('event_time',StringType()),
    StructField('hr',IntegerType()), StructField('temp',DoubleType()),
    StructField('hum',DoubleType()), StructField('cnt',IntegerType()),
    StructField('source',StringType())])


def run_stream(spark, source, inbox, outbox, checkpoint, max_files_per_trigger):
    events = first_events(source, 120)
    batches = split_events(events, 4)
    stream = (spark.readStream.schema(schema)
              .option('maxFilesPerTrigger', max_files_per_trigger)
              .json(str(inbox))
              .withColumn('event_ts', F.to_timestamp('event_time', 'yyyy-MM-dd HH:mm:ss')))
    query = None
    try:
        query = (stream.writeStream.format('parquet')
                 .option('path', str(outbox))
                 .option('checkpointLocation', str(checkpoint))
                 .trigger(processingTime='2 seconds').start())
        for batch_id, batch in enumerate(batches):
            target = inbox / f'batch_{batch_id:02d}.json'
            pending = ROOT / 'stream' / f'pending_{batch_id:02d}.tmp'
            emit_batch(batch, target, pending)
            print(f'Emitted file {batch_id + 1}/4: {target.name}, {len(batch)} events')
            time.sleep(2.5)
        query.processAllAvailable()
        progress = [{'batch_id': item['batchId'], 'num_input_rows': item['numInputRows'],
                     'timestamp': item['timestamp'], 'duration_ms': item.get('durationMs', {})}
                    for item in query.recentProgress]
        output = spark.read.parquet(str(outbox))
        rows = output.count()
        output_ids = {row['event_id'] for row in output.select('event_id').collect()}
        unique_ids = len(output_ids)
        input_ids = {event['event_id'] for event in events}
        null_ts = output.filter(F.col('event_ts').isNull()).count()
        file_counts = {path.name: sum(1 for _ in path.open(encoding='utf-8'))
                       for path in sorted(inbox.glob('batch_*.json'))}
        result = {'emitted_files': len(file_counts), 'events_per_file': file_counts,
                  'expected_events': len(events), 'received_events': rows,
                  'unique_event_ids': unique_ids, 'exact_id_set_match': output_ids == input_ids,
                  'null_event_ts': null_ts,
                  'max_files_per_trigger': max_files_per_trigger,
                  'progress': progress, 'checkpoint_exists': (checkpoint / 'offsets').exists(),
                  'parquet_bytes': parquet_bytes(outbox),
                  'source_sha256': inspect_csv(source)['sha256'],
                  'engine': 'Spark Structured Streaming file source'}
        assert len(file_counts) == 4 and all(n == 30 for n in file_counts.values())
        assert rows == unique_ids == 120 and output_ids == input_ids and null_ts == 0
        assert result['checkpoint_exists'] and sum(item['num_input_rows'] for item in progress) == 120
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return result
    finally:
        if query is not None and query.isActive:
            query.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--max-files-per-trigger', type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    ensure_dirs()
    source = ROOT / 'data/raw/hour.csv'
    if not source.exists():
        raise SystemExit('Run scripts/generate_data.py first')
    suffix = '' if args.max_files_per_trigger == 1 else '_trigger2'
    inbox = ROOT / 'stream' / ('inbox' + suffix)
    checkpoint = ROOT / 'stream' / ('checkpoint' + suffix)
    outbox = ROOT / 'lake' / ('stream_bronze' + suffix)
    for path in (inbox, checkpoint, outbox):
        prepare_demo_dir(path, ROOT)
    spark = spark_session('ADM-Lab2-Stream')
    try:
        result = run_stream(spark, source, inbox, outbox, checkpoint, args.max_files_per_trigger)
        evidence_json = ROOT / 'reports/lab2' / f'json_trigger{args.max_files_per_trigger}'
        evidence_json.mkdir(parents=True, exist_ok=True)
        for source_json in sorted(inbox.glob('batch_*.json')):
            shutil.copyfile(source_json, evidence_json / source_json.name)
        write_json(ROOT / 'reports/lab2' / f'stream_{args.max_files_per_trigger}.json', result)
        if args.max_files_per_trigger == 1:
            write_json(ROOT / 'reports/lab2_stream.json', result)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
