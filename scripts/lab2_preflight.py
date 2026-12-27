"""Read-only source and environment inventory for Lab 2."""
import platform
import sys
from common import ROOT
from lab2_core import inspect_csv, write_json
import pyspark

source = ROOT / 'data' / 'raw' / 'hour.csv'
result = inspect_csv(source)
result.update({'python': platform.python_version(), 'pyspark': pyspark.__version__,
               'platform': platform.platform(), 'java_home': __import__('os').environ.get('JAVA_HOME')})
assert result['rows'] == 17544 and len(result['columns']) == 17
assert result['missing_cells'] == 0 and result['cnt_identity_errors'] == 0
write_json(ROOT / 'reports/lab2/preflight.json', result)
print(f"L2.0 PASS: {result['rows']} rows, {len(result['columns'])} columns, SHA256 {result['sha256']}")
