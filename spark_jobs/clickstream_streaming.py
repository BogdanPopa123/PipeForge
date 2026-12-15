"""Spark Structured Streaming version of examples/clickstream (Kafka -> windows -> lake).

The built-in `pf stream` job is a single-process micro-batch engine; this is the same logic on a
cluster: event-time windows, watermark, checkpointed offsets, exactly-once file sink.

    docker compose --profile spark up -d
    docker compose run --rm pipeforge pf produce --kafka redpanda:9092 --topic clicks --total 50000
    docker compose run --rm pipeforge spark-submit --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        spark_jobs/clickstream_streaming.py --bootstrap redpanda:9092 --once
"""
import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

SCHEMA = StructType([
    StructField("event_id", StringType()), StructField("user_id", IntegerType()), StructField("page", StringType()),
    StructField("action", StringType()), StructField("device", StringType()), StructField("amount", DoubleType()),
    StructField("ts", StringType()),
])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="redpanda:9092")
    ap.add_argument("--topic", default="clicks")
    ap.add_argument("--lake", default="examples/clickstream/lake")
    ap.add_argument("--watermark", default="15 seconds")
    ap.add_argument("--once", action="store_true", help="process everything available, then stop")
    a = ap.parse_args()
    a.lake = os.path.abspath(a.lake)      # executors run in another working directory: never hand them relative paths

    spark = SparkSession.builder.appName("pipeforge-clickstream").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", a.topic).option("startingOffsets", "earliest").load())
    parsed = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"), F.col("value").cast("string").alias("payload"))
    events = (parsed.select("e.*").withColumn("event_time", F.to_timestamp("ts"))
              .where("user_id IS NOT NULL AND event_time IS NOT NULL"))          # same checks as stream.yml
    dead = parsed.where("e.user_id IS NULL OR e.ts IS NULL").select("payload")

    windows = (events.withWatermark("event_time", a.watermark)
               .groupBy(F.window("event_time", "1 minute"), "page")
               .agg(F.count("*").alias("views"), F.approx_count_distinct("user_id").alias("unique_users"))
               .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "page", "views", "unique_users"))

    def start(df, name, mode="append"):
        w = (df.writeStream.format("parquet").outputMode(mode)
             .option("path", f"{a.lake}/gold/clickstream_spark/{name}")
             .option("checkpointLocation", f"{a.lake}/_checkpoints/clickstream_spark/{name}"))
        return (w.trigger(availableNow=True) if a.once else w.trigger(processingTime="5 seconds")).start()

    queries = [start(windows, "page_views_1m"), start(events.withColumn("event_date", F.to_date("event_time")), "events"),
               start(dead, "dead_letter")]
    for q in queries:
        q.awaitTermination()


if __name__ == "__main__":
    main()
