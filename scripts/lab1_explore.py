"""Khảo sát sơ bộ Bike Sharing bằng Spark, không thay đổi dữ liệu đầu vào."""
import json

from common import ROOT, spark_session, ensure_dirs
from pyspark.sql import functions as F


ensure_dirs()
spark = spark_session("Lab1-BikeSharing-Exploration")
try:
    source = ROOT / "data" / "raw" / "hour.csv"
    df = spark.read.csv(str(source), header=True, inferSchema=True)
    df.printSchema()
    df.show(10, truncate=False)

    rows = df.count()
    columns = len(df.columns)
    print("Number of rows:", rows)
    print("Number of columns:", columns)

    fields = ["temp", "hum", "windspeed", "cnt"]
    summary = df.select(*fields).describe()
    summary.show(truncate=False)

    # Lưu số liệu gốc để đối chiếu với bảng trong báo cáo.
    result = {
        "source": str(source.relative_to(ROOT)).replace("\\", "/"),
        "rows": rows,
        "columns": columns,
        "schema": [{"name": f.name, "type": f.dataType.simpleString()} for f in df.schema.fields],
        "sample": [r.asDict() for r in df.limit(10).collect()],
        "description": [r.asDict() for r in summary.collect()],
    }
    outfile = ROOT / "reports" / "lab1" / "exploration.json"
    outfile.parent.mkdir(parents=True, exist_ok=True)
    outfile.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    assert columns == 17 and rows in (17544, 17379)
    assert df.filter(F.col("cnt") != F.col("casual") + F.col("registered")).count() == 0
finally:
    spark.stop()
