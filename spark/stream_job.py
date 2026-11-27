"""Два streaming-запроса из одного топика Kafka.

Job A (raw ingest)  - ничего не теряет: без watermark, запись в Iceberg через MERGE по event_id.
                      Дубли внутри микробатча режутся dropDuplicates, дубли между батчами и при
                      повторной обработке после рестарта - условием NOT MATCHED в MERGE.
Job B (live metrics) - event-time окна 1 минута, watermark 2 минуты, dropDuplicatesWithinWatermark.
                      Очень поздние события (старше watermark) сюда не попадают, но они уже лежат
                      в сыром слое (Job A) и учитываются суточным batch-отчётом.
"""
import os
import json
import threading
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from common import build_spark, ensure_tables, ensure_serving, publish_live

spark = build_spark("iot-stream")
spark.sparkContext.setLogLevel("WARN")
ensure_tables(spark)
ensure_serving(spark)
checkpoint = os.environ.get("CHECKPOINT_ROOT", "/checkpoints/v2")

schema = StructType(
    [
        StructField("event_id", StringType()),
        StructField("run_id", StringType()),
        StructField("device_id", StringType()),
        StructField("metric", StringType()),
        StructField("value", DoubleType()),
        StructField("event_ts_ms", LongType()),
    ]
)

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
    .option("subscribe", os.environ["KAFKA_TOPIC"])
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "true")
    .load()
)

events = (
    raw.select(
        F.from_json(F.col("value").cast("string"), schema).alias("e"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )
    .select("e.*", "kafka_partition", "kafka_offset")
    .where(F.col("event_id").isNotNull())  # битые сообщения отбрасываем (в проде - в DLQ-топик)
    .withColumn("event_time", (F.col("event_ts_ms") / 1000).cast("timestamp"))
    .withColumn("run_id", F.coalesce(F.col("run_id"), F.lit("legacy")))
    .withColumn("ingest_time", F.current_timestamp())
    .drop("event_ts_ms")
)


# ---------------- Job A: сырой слой, идемпотентный MERGE ----------------
def upsert_events(batch_df, batch_id):
    batch_df = batch_df.dropDuplicates(["event_id"])
    batch_df.createOrReplaceTempView("batch_events")
    batch_df.sparkSession.sql(
        """
        MERGE INTO lake.iot.events t
        USING batch_events s
        ON t.event_id = s.event_id
        WHEN NOT MATCHED THEN INSERT *
        """
    )


q_raw = (
    events.writeStream.foreachBatch(upsert_events)
    .option("checkpointLocation", checkpoint + "/raw")
    .trigger(processingTime="3 seconds")
    .queryName("raw_ingest")
    .start()
)

# ---------------- Job B: live-метрики по event-time ----------------
live = (
    events.withWatermark("event_time", "2 minutes")
    .dropDuplicatesWithinWatermark(["event_id"])
    .groupBy(F.window("event_time", "1 minute"), "run_id", "device_id")
    .agg(
        F.count("*").alias("cnt"),
        F.avg("value").alias("avg_value"),
        F.max("value").alias("max_value"),
        F.sort_array(F.collect_set("event_id")).alias("event_ids"),
    )
    .select(F.col("window.start").alias("window_start"), "run_id", "device_id", "cnt", "avg_value", "max_value", "event_ids")
)


def upsert_live(batch_df, batch_id):
    batch_df = batch_df.persist()
    batch_df.createOrReplaceTempView("batch_live")
    batch_df.sparkSession.sql(
        """
        MERGE INTO lake.iot.live_metrics t
        USING batch_live s
        ON t.window_start = s.window_start AND t.device_id = s.device_id AND t.run_id = s.run_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    # Если PostgreSQL недоступен, batch не подтверждается; повтор безопасен в обоих sink.
    publish_live(batch_df.sparkSession, batch_df.collect())
    batch_df.unpersist()


q_live = (
    live.writeStream.outputMode("append")  # окно выдаётся один раз, когда watermark его закрыл
    .foreachBatch(upsert_live)
    .option("checkpointLocation", checkpoint + "/live")
    .trigger(processingTime="3 seconds")
    .queryName("live_metrics")
    .start()
)


def save_progress():
    path = Path(checkpoint) / "status.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    while True:
        try:
            result = {q.name: {"active": q.isActive, "run_id":str(q.runId), "query_id":str(q.id), "progress": q.lastProgress,
                              "exception": str(q.exception()) if q.exception() else None}
                      for q in (q_raw, q_live)}
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(result, default=str))
            tmp.replace(path)
        except Exception as exc:
            print("progress snapshot failed:", exc, flush=True)
        threading.Event().wait(2)


threading.Thread(target=save_progress, daemon=True).start()
spark.streams.awaitAnyTermination()
