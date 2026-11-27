"""Batch: суточный отчёт по event-time из сырой таблицы + сверка потерь/дублей."""
from common import build_spark, ensure_tables

spark = build_spark("iot-batch-report")
spark.sparkContext.setLogLevel("ERROR")
ensure_tables(spark)

# Пересчитываем отчёт целиком из сырого слоя: поздние события учтены, дублей нет (event_id уникален)
spark.sql(
    """
    SELECT CAST(event_time AS DATE) AS day,
           run_id, device_id,
           COUNT(*)                 AS cnt,
           ROUND(AVG(value), 3)     AS avg_value,
           MIN(value)               AS min_value,
           MAX(value)               AS max_value
    FROM lake.iot.events
    WHERE metric = 'temperature'
    GROUP BY CAST(event_time AS DATE), run_id, device_id
    """
).writeTo("lake.iot.daily_report").using("iceberg").createOrReplace()

print("\n=== daily_report ===")
spark.sql("SELECT * FROM lake.iot.daily_report ORDER BY day, device_id").show(50, truncate=False)

print("=== сверка: сырой слой ===")
spark.sql(
    """
    SELECT COUNT(*) AS rows_total,
           COUNT(DISTINCT event_id) AS unique_event_ids,
           COUNT(*) - COUNT(DISTINCT event_id) AS duplicates_in_lake
    FROM lake.iot.events
    """
).show()

print("Точная сверка live/raw выполняется scripts/verify.py по ID и одинаковым окнам.")
spark.stop()
