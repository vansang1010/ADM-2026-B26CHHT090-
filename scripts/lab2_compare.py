"""Independent cross-check of measured Lab 2 JSON and local output files."""
import json
from pathlib import Path

from common import ROOT
from lab2_core import hourly_summary_csv, inspect_csv, parquet_bytes, write_json

report = ROOT / 'reports/lab2'


def load(name):
    return json.loads((report / name).read_text(encoding='utf-8'))


def count_json_lines(path):
    with path.open(encoding='utf-8') as handle:
        rows = [json.loads(line) for line in handle if line.strip()]
    return rows


def main():
    source = inspect_csv(ROOT / 'data/raw/hour.csv')
    first = load('batch_10.json')
    second = load('batch_15.json')
    query = load('query.json')
    streams = {trigger: load(f'stream_{trigger}.json') for trigger in (1, 2)}
    checks = {
        'source_17544_rows_17_columns': source['rows'] == 17544 and len(source['columns']) == 17,
        'source_no_missing_or_identity_error': source['missing_cells'] == source['cnt_identity_errors'] == 0,
        'source_hash_unchanged': all(item['source_sha256'] == source['sha256'] for item in
                                     (first, second, *streams.values())),
        'bronze_count_unchanged': first['bronze_rows'] == second['bronze_rows'] == source['rows'],
        'scale_10_count_and_bytes': first['scale_demo_rows'] == source['rows'] * 10 and
                                    first['scale_parquet_bytes'] == parquet_bytes(ROOT / 'lake/scale_demo'),
        'scale_15_count_and_bytes': second['scale_demo_rows'] == source['rows'] * 15 and
                                    second['scale_parquet_bytes'] == parquet_bytes(ROOT / 'lake/scale_demo_15'),
        '24_bronze_partitions': len(second['partition_directories']) == 24,
        'sql_group_counts': query['sum_hourly_rows'] == query['sum_monthly_rows'] == source['rows'],
        'hourly_query_matches_csv': query['hourly'] == hourly_summary_csv(ROOT / 'data/raw/hour.csv'),
        'partition_filters_present': query['partition_filters_present'],
    }
    for trigger, item in streams.items():
        suffix = '' if trigger == 1 else '_trigger2'
        inbox = ROOT / 'stream' / ('inbox' + suffix)
        evidence_json = report / f'json_trigger{trigger}'
        inbox_files = sorted(inbox.glob('batch_*.json'))
        evidence_files = sorted(evidence_json.glob('batch_*.json'))
        events = [event for file in sorted(inbox.glob('batch_*.json')) for event in count_json_lines(file)]
        checks[f'stream_{trigger}_files_rows_ids'] = (
            len(inbox_files) == 4 and len(events) == 120 and
            len({event['event_id'] for event in events}) == 120 and
            item['received_events'] == item['unique_event_ids'] == 120 and item['exact_id_set_match'])
        checks[f'stream_{trigger}_json_evidence_exact_copy'] = (
            len(evidence_files) == len(inbox_files) == 4 and
            all(source_file.name == evidence_file.name and
                source_file.read_bytes() == evidence_file.read_bytes()
                for source_file, evidence_file in zip(inbox_files, evidence_files)))
        checks[f'stream_{trigger}_progress_checkpoint'] = (
            sum(progress['num_input_rows'] for progress in item['progress']) == 120 and
            item['checkpoint_exists'])
    result = {
        'source_sha256': source['sha256'], 'source_rows': source['rows'],
        'scale': [{'factor': x['scale_factor'], 'rows': x['scale_demo_rows'],
                   'bytes': x['scale_parquet_bytes']} for x in (first, second)],
        'highest_hour': query['highest_hour'],
        'stream_progress_rows': {str(k): [p['num_input_rows'] for p in v['progress']]
                                 for k, v in streams.items()},
        'checks': checks, 'all_pass': all(checks.values()),
    }
    write_json(report / 'independent_check.json', result)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if not result['all_pass']:
        raise AssertionError('At least one Lab 2 independent check failed')


if __name__ == '__main__':
    main()
