"""Pure Python checks and event conversion shared by the Lab 2 jobs."""
import csv
import hashlib
import json
import shutil
from pathlib import Path

REQUIRED = {'instant', 'dteday', 'yr', 'mnth', 'hr', 'temp', 'hum', 'cnt'}


def inspect_csv(path):
    path = Path(path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    with path.open(newline='', encoding='utf-8') as handle:
        reader = csv.DictReader(handle)
        columns = reader.fieldnames or []
        missing = sorted(REQUIRED - set(columns))
        if missing:
            raise ValueError(f'Missing required columns: {missing}')
        rows = 0
        missing_cells = 0
        identity_errors = 0
        for row in reader:
            rows += 1
            missing_cells += sum(value is None or value == '' for value in row.values())
            if {'casual', 'registered'} <= set(columns):
                identity_errors += int(int(row['cnt']) != int(row['casual']) + int(row['registered']))
    return {'source': str(path), 'sha256': digest, 'rows': rows, 'columns': columns,
            'missing_cells': missing_cells, 'cnt_identity_errors': identity_errors}


def event_from_row(row):
    hour = int(row['hr'])
    if not 0 <= hour <= 23:
        raise ValueError(f'Invalid hour: {hour}')
    return {'event_id': int(row['instant']),
            'event_time': f"{row['dteday']} {hour:02d}:00:00",
            'hr': hour, 'temp': float(row['temp']), 'hum': float(row['hum']),
            'cnt': int(row['cnt']), 'source': 'local_file_replay'}


def first_events(path, count=120):
    with Path(path).open(newline='', encoding='utf-8') as handle:
        events = [event_from_row(row) for _, row in zip(range(count), csv.DictReader(handle))]
    if len(events) != count:
        raise ValueError(f'Expected {count} source rows, found {len(events)}')
    if len({event['event_id'] for event in events}) != count:
        raise ValueError('Duplicate event_id in source rows')
    return events


def split_events(events, files=4):
    if files <= 0 or len(events) % files:
        raise ValueError('Event count must divide evenly into a positive number of files')
    size = len(events) // files
    return [events[index:index + size] for index in range(0, len(events), size)]


def emit_batch(batch, target, pending):
    if not batch:
        raise ValueError('Refusing to emit an empty batch')
    target, pending = Path(target), Path(pending)
    with pending.open('w', encoding='utf-8') as handle:
        for event in batch:
            handle.write(json.dumps(event, ensure_ascii=False) + '\n')
    pending.replace(target)


def parquet_bytes(path):
    return sum(file.stat().st_size for file in Path(path).rglob('*.parquet'))


def hourly_summary_csv(path):
    buckets = {}
    with Path(path).open(newline='', encoding='utf-8') as handle:
        for row in csv.DictReader(handle):
            hour = int(row['hr'])
            count, total = buckets.get(hour, (0, 0))
            buckets[hour] = (count + 1, total + int(row['cnt']))
    return [{'hr': hour, 'n': count, 'avg_cnt': round(total / count, 2)}
            for hour, (count, total) in sorted(buckets.items())]


def write_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')


def prepare_demo_dir(path, root):
    """Reset only a Lab 2 owned output directory beneath this project root."""
    path = Path(path).resolve()
    root = Path(root).resolve()
    allowed = {
        'stream/inbox', 'stream/checkpoint', 'lake/stream_bronze',
        'stream/inbox_trigger2', 'stream/checkpoint_trigger2',
        'lake/stream_bronze_trigger2',
    }
    if not path.is_relative_to(root) or path.relative_to(root).as_posix() not in allowed:
        raise ValueError(f'Not an approved Lab 2 demo directory: {path}')
    marker = path / '.lab2_demo'
    if path.exists():
        if not marker.is_file():
            raise ValueError(f'Refusing to reset unmarked directory: {path}')
        shutil.rmtree(path)
    path.mkdir(parents=True)
    marker.write_text('Lab 2 demo output; safe to reset for a new run.\n', encoding='utf-8')
