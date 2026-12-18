"""Kiểm tra CSV độc lập bằng thư viện chuẩn; không thay thế kết quả Spark."""
import csv
import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "raw" / "hour.csv"
FIELDS = ("temp", "hum", "windspeed", "cnt")

with SOURCE.open(newline="", encoding="utf-8") as handle:
    reader = csv.DictReader(handle)
    columns = reader.fieldnames
    rows = list(reader)

assert columns is not None and len(columns) == 17
assert len(rows) == 17544

description = {}
for field in FIELDS:
    values = [float(row[field]) for row in rows]
    description[field] = {
        "count": len(values),
        "mean": statistics.mean(values),
        "stddev_sample": statistics.stdev(values),
        "min": min(values),
        "max": max(values),
    }

result = {
    "method": "Python csv/statistics, independent of Spark",
    "source": "data/raw/hour.csv",
    "rows": len(rows),
    "columns": columns,
    "sample": rows[:10],
    "missing_cells": sum(value == "" for row in rows for value in row.values()),
    "cnt_identity_errors": sum(
        int(row["cnt"]) != int(row["casual"]) + int(row["registered"])
        for row in rows
    ),
    "description": description,
}
target = ROOT / "reports" / "lab1" / "independent_check.json"
target.parent.mkdir(parents=True, exist_ok=True)
target.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps({key: value for key, value in result.items() if key != "sample"}, indent=2))
