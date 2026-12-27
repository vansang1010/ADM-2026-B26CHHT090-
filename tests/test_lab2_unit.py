import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
import generate_data
from lab2_core import (emit_batch, event_from_row, first_events, hourly_summary_csv,
                       inspect_csv, prepare_demo_dir, split_events)


class Lab2UnitTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.csv = Path(self.temp.name) / 'hour.csv'

    def make_csv(self, rows, columns=None):
        columns = columns or generate_data.COLUMNS
        with self.csv.open('w', newline='', encoding='utf-8') as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)

    def sample(self, instant=1, hour=0):
        return dict.fromkeys(generate_data.COLUMNS, '0') | {
            'instant': str(instant), 'dteday': '2011-01-01', 'yr': '0',
            'mnth': '1', 'hr': str(hour), 'temp': '0.2', 'hum': '0.5',
            'cnt': '3', 'casual': '1', 'registered': '2'}

    def test_inspect_csv_identity_and_columns(self):
        self.make_csv([self.sample()])
        result = inspect_csv(self.csv)
        self.assertEqual((result['rows'], len(result['columns'])), (1, 17))
        self.assertEqual((result['missing_cells'], result['cnt_identity_errors']), (0, 0))
        self.assertEqual(len(result['sha256']), 64)

    def test_missing_required_column_rejected(self):
        self.make_csv([{'instant': 1}], columns=['instant'])
        with self.assertRaisesRegex(ValueError, 'Missing required'):
            inspect_csv(self.csv)

    def test_event_hours_and_invalid_hour(self):
        self.assertEqual(event_from_row(self.sample(hour=0))['event_time'], '2011-01-01 00:00:00')
        self.assertEqual(event_from_row(self.sample(hour=23))['event_time'], '2011-01-01 23:00:00')
        with self.assertRaisesRegex(ValueError, 'Invalid hour'):
            event_from_row(self.sample(hour=24))

    def test_split_120_events_into_four_files(self):
        batches = split_events(list(range(120)), 4)
        self.assertEqual([len(batch) for batch in batches], [30] * 4)
        with self.assertRaises(ValueError):
            split_events(list(range(119)), 4)

    def test_first_events_reject_duplicate_ids(self):
        self.make_csv([self.sample(1), self.sample(1)])
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            first_events(self.csv, 2)

    def test_emit_batch_writes_complete_json_file(self):
        target = Path(self.temp.name) / 'batch_00.json'
        pending = Path(self.temp.name) / 'pending.tmp'
        batch = [event_from_row(self.sample(instant=i + 1)) for i in range(30)]
        emit_batch(batch, target, pending)
        lines = target.read_text(encoding='utf-8').splitlines()
        self.assertEqual(len(lines), 30)
        self.assertEqual(len({json.loads(line)['event_id'] for line in lines}), 30)
        self.assertFalse(pending.exists())
        with self.assertRaisesRegex(ValueError, 'empty'):
            emit_batch([], target, pending)

    def test_generator_does_not_overwrite_existing_file(self):
        root = Path(self.temp.name)
        target = root / 'data/raw/hour.csv'
        target.parent.mkdir(parents=True)
        target.write_text('sentinel', encoding='utf-8')
        with patch.object(generate_data, 'ROOT', root):
            generate_data.generate()
        self.assertEqual(target.read_text(encoding='utf-8'), 'sentinel')

    def test_hourly_summary_matches_hand_calculation(self):
        first = self.sample(1, 8)
        second = self.sample(2, 8)
        third = self.sample(3, 9)
        second['cnt'] = '5'
        third['cnt'] = '10'
        self.make_csv([first, second, third])
        self.assertEqual(hourly_summary_csv(self.csv), [
            {'hr': 8, 'n': 2, 'avg_cnt': 4.0},
            {'hr': 9, 'n': 1, 'avg_cnt': 10.0},
        ])

    def test_demo_reset_rejects_unmarked_and_unapproved_paths(self):
        root = Path(self.temp.name)
        inbox = root / 'stream/inbox'
        inbox.mkdir(parents=True)
        (inbox / 'important.txt').write_text('keep', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'unmarked'):
            prepare_demo_dir(inbox, root)
        self.assertTrue((inbox / 'important.txt').exists())
        with self.assertRaisesRegex(ValueError, 'approved'):
            prepare_demo_dir(root / 'data/raw', root)

    def test_demo_reset_allows_only_marked_directory(self):
        root = Path(self.temp.name)
        inbox = root / 'stream/inbox'
        prepare_demo_dir(inbox, root)
        (inbox / 'old.json').write_text('{}', encoding='utf-8')
        prepare_demo_dir(inbox, root)
        self.assertFalse((inbox / 'old.json').exists())
        self.assertTrue((inbox / '.lab2_demo').is_file())


if __name__ == '__main__':
    unittest.main()
