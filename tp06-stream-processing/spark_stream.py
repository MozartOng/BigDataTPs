"""spark_stream.py - TP06: Spark Structured Streaming on the Kafka topic campus-events.

Run (Spark 3.5.3 / Scala 2.12):
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 spark_stream.py

Options let you do the Task 4 experiments without editing the code, e.g.:
    spark_stream.py --trigger "5 seconds" --tag expA          # Experiment A
    spark_stream.py --window "2 minutes" --tag expB           # Experiment B
    spark_stream.py --window "2 minutes" --slide "1 minute" --tag expC   # Experiment C
    spark_stream.py --watermark "2 minutes" --tag expD        # Experiment D
    spark_stream.py                                           # Experiment E: stop, restart, same checkpoint
    spark_stream.py --query late --campus-tz Africa/Algiers   # Task 5 only
    spark_stream.py --query both                              # counts + late alerts together

Use a different --tag for each experiment: a checkpoint is tied to the query that
created it, so changing the window or watermark on an old checkpoint can fail.
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, date_format, from_json, from_utc_timestamp, to_timestamp, window
)
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--query", choices=["counts", "late", "both"], default="counts")
    p.add_argument("--window", default="1 minute", help="window duration")
    p.add_argument("--slide", default=None, help="slide duration (makes it a sliding window)")
    p.add_argument("--watermark", default="30 seconds")
    p.add_argument("--trigger", default=None, help="processing-time trigger, e.g. '5 seconds'")
    p.add_argument("--tag", default="base", help="suffix for the checkpoint folder")
    p.add_argument("--late-after", default="08:15:00", help="campus-time limit for a valid check-in")
    p.add_argument("--campus-tz", default="Africa/Algiers", help="timezone of the campus")
    return p.parse_args()


def checkpoint_path(name, tag):
    # Baseline keeps the path required by the handout.
    suffix = "" if tag == "base" else f"-{tag}"
    return f"./checkpoint/{name}{suffix}"


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("CampusRealTimeAnalytics")
        .config("spark.sql.session.timeZone", "UTC")  # print timestamps in UTC, explicitly
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Kafka messages are just bytes, so we declare the JSON structure ourselves.
    schema = StructType([
        StructField("eventId", IntegerType(), True),
        StructField("studentId", StringType(), True),
        StructField("eventType", StringType(), True),
        StructField("department", StringType(), True),
        StructField("eventTime", StringType(), True),
    ])

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "campus-events")
        .option("startingOffsets", "earliest")
        .load()
    )

    json_events = raw.selectExpr("CAST(value AS STRING) AS json")

    parsed = (
        json_events
        .select(from_json(col("json"), schema).alias("e"))
        .select("e.*")
        .withColumn("event_ts", to_timestamp(col("eventTime")))
        .filter(col("event_ts").isNotNull())   # drop malformed / unparsable events
    )

    checkins = parsed.filter(col("eventType") == "check-in")

    queries = []

    # ---- Query 1: check-ins per department in event-time windows -------------
    if args.query in ("counts", "both"):
        if args.slide:
            win = window(col("event_ts"), args.window, args.slide)
        else:
            win = window(col("event_ts"), args.window)

        counts = (
            checkins
            .withWatermark("event_ts", args.watermark)
            .groupBy(win, col("department"))
            .count()
        )

        writer = (
            counts.writeStream
            .outputMode("update")
            .format("console")
            .option("truncate", "false")
            .option("checkpointLocation", checkpoint_path("campus-events", args.tag))
        )
        if args.trigger:
            writer = writer.trigger(processingTime=args.trigger)
        queries.append(writer.queryName("counts").start())

    # ---- Query 2 (Task 5): check-ins after the campus limit (default 08:15) --
    if args.query in ("late", "both"):
        late = (
            checkins
            # Convert the UTC event time to campus wall-clock time.
            .withColumn("local_time", from_utc_timestamp(col("event_ts"), args.campus_tz))
            .filter(date_format(col("local_time"), "HH:mm:ss") > args.late_after)
            .select("studentId", "department", "eventTime", "local_time")
        )

        writer = (
            late.writeStream
            .outputMode("append")
            .format("console")
            .option("truncate", "false")
            .option("checkpointLocation", checkpoint_path("late-checkins", args.tag))
        )
        if args.trigger:
            writer = writer.trigger(processingTime=args.trigger)
        queries.append(writer.queryName("late_checkins").start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
