"""Lab 2: baseline SQL, partition pruning, and a student-designed hourly query."""
import contextlib
import io

from pyspark.sql import functions as F
from common import ROOT, spark_session
from lab2_core import hourly_summary_csv, write_json

MONTH_SQL = ('SELECT yr, mnth, COUNT(*) AS n, ROUND(AVG(cnt), 2) AS avg_cnt '
             'FROM bike_bronze GROUP BY yr, mnth ORDER BY yr, mnth')
HOUR_SQL = ('SELECT hr, COUNT(*) AS n, ROUND(AVG(cnt), 2) AS avg_cnt '
            'FROM bike_bronze GROUP BY hr ORDER BY hr')


def run_queries(spark, bronze, source, report):
    frame = spark.read.parquet(str(bronze))
    frame.createOrReplaceTempView('bike_bronze')
    months = [row.asDict() for row in spark.sql(MONTH_SQL).collect()]
    hours = [row.asDict() for row in spark.sql(HOUR_SQL).collect()]
    independent = hourly_summary_csv(source)
    if hours != independent:
        raise AssertionError('Spark hourly aggregate differs from independent CSV calculation')
    source_rows = sum(row['n'] for row in hours)
    if source_rows != frame.count() or source_rows != sum(row['n'] for row in months):
        raise AssertionError('Group counts do not add up to Bronze rows')
    winner = max(hours, key=lambda row: (row['avg_cnt'], -row['hr']))
    filtered = frame.filter((F.col('yr') == 0) & (F.col('mnth') == 1))
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        filtered.explain(True)
    physical_plan = output.getvalue()
    (report / 'partition_plan.txt').write_text(physical_plan.rstrip() + '\n', encoding='utf-8')
    result = {'monthly_sql': MONTH_SQL, 'hourly_sql': HOUR_SQL,
              'monthly': months, 'hourly': hours, 'highest_hour': winner,
              'sum_monthly_rows': sum(row['n'] for row in months),
              'sum_hourly_rows': source_rows,
              'independent_csv_match': True,
              'partition_filters_present': 'PartitionFilters' in physical_plan}
    write_json(report / 'query.json', result)
    print('MONTHLY SQL:', MONTH_SQL)
    spark.sql(MONTH_SQL).show(24, truncate=False)
    print('HOURLY SQL:', HOUR_SQL)
    spark.sql(HOUR_SQL).show(24, truncate=False)
    print('Highest AVG(cnt) hour:', winner)
    print('PartitionFilters:', result['partition_filters_present'])
    print(physical_plan)
    return result


def main():
    report = ROOT / 'reports/lab2'
    report.mkdir(parents=True, exist_ok=True)
    spark = spark_session('ADM-Lab2-SQL')
    try:
        run_queries(spark, ROOT / 'lake/bronze', ROOT / 'data/raw/hour.csv', report)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
