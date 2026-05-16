#!/usr/bin/env python3
"""
CS523 Final Project — HBase-only Streaming Processor

Reads Wikimedia edit events from Kafka, computes:
  - windowed namespace counts  (1 min / 30 sec slide)
  - per-user edit counts       (1 min tumbling)
  - anomalies                  (users with > 5 edits/min)

All results are written directly to HBase via REST (Stargate) using
foreachBatch, so no HDFS or Hive dependency is needed.

HBase tables used:
  wikimedia_counts      — aggregated namespace edit counts
  wikimedia_anomalies   — flagged high-frequency users
"""

import base64
import urllib.parse
import requests
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, from_json, when, window
from pyspark.sql.types import LongType, StringType, StructField, StructType

# ─── Config ───────────────────────────────────────────────────────────────────
KAFKA_BROKER = "kafka-server:9092"
KAFKA_TOPIC  = "wikimedia-events"
HBASE_URL    = "http://127.0.0.1:8080"

# ─── Kafka event schema ───────────────────────────────────────────────────────
schema = StructType([
    StructField("id",        LongType(),   True),
    StructField("type",      StringType(), True),
    StructField("title",     StringType(), True),
    StructField("user",      StringType(), True),
    StructField("bot",       StringType(), True),
    StructField("namespace", LongType(),   True),
    StructField("timestamp", LongType(),   True),
])

# ─── HBase REST helpers ───────────────────────────────────────────────────────
def _b64(val):
    return base64.b64encode(str(val).encode()).decode()

def hbase_put(table, row_key, family, fields):
    cells = [{"column": _b64(f"{family}:{k}"), "$": _b64(v)} for k, v in fields.items()]
    payload = {"Row": [{"key": _b64(row_key), "Cell": cells}]}
    url = f"{HBASE_URL}/{table}/{urllib.parse.quote(row_key, safe='')}"
    r = requests.put(
        url,
        json=payload,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        timeout=10,
    )
    r.raise_for_status()

# ─── foreachBatch writers ─────────────────────────────────────────────────────
def write_counts_to_hbase(df, epoch_id):
    for row in df.collect():
        win_start = str(row["window"]["start"])
        ns        = str(row["namespace"] if row["namespace"] is not None else "unknown")
        row_key   = f"COUNTS_{win_start}_{ns}"
        hbase_put("wikimedia_counts", row_key, "stats", {
            "namespace":    ns,
            "change_count": str(row["change_count"]),
            "window_start": win_start,
            "window_end":   str(row["window"]["end"]),
        })
        print(f"[HBASE] counts → {row_key}  count={row['change_count']}")


def write_anomalies_to_hbase(df, epoch_id):
    for row in df.collect():
        win_start = str(row["window"]["start"])
        user      = str(row["user"] if row["user"] is not None else "unknown")
        row_key   = f"ANOMALY_{win_start}_{user}"
        hbase_put("wikimedia_anomalies", row_key, "stats", {
            "user":            user,
            "user_edit_count": str(row["user_edit_count"]),
            "window_start":    win_start,
            "window_end":      str(row["window"]["end"]),
            "anomaly":         "true",
        })
        print(f"[HBASE] anomaly → {row_key}  edits={row['user_edit_count']}")


# ─── Spark session ────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("WikimediaHBaseOnlyProcessor") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ─── Kafka source ─────────────────────────────────────────────────────────────
df_raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

df_parsed = (
    df_raw.selectExpr("CAST(value AS STRING) as json")
    .select(from_json(col("json"), schema).alias("data"))
    .select("data.*")
)

df_with_time = df_parsed.withColumn(
    "event_time", (col("timestamp") / 1000).cast("timestamp")
)

# ─── Windowed namespace counts ────────────────────────────────────────────────
windowed_counts = (
    df_with_time
    .withWatermark("event_time", "1 minute")
    .groupBy(window(col("event_time"), "1 minute", "30 seconds"), col("namespace"))
    .agg(count("*").alias("change_count"))
)

# ─── Per-user counts + anomaly filter ────────────────────────────────────────
user_counts = (
    df_with_time
    .withWatermark("event_time", "1 minute")
    .groupBy(window(col("event_time"), "1 minute"), col("user"))
    .agg(count("*").alias("user_edit_count"))
)

anomalies = (
    user_counts
    .filter(col("user_edit_count") > 5)
    .withColumn("anomaly", when(col("user_edit_count") > 5, True).otherwise(False))
)

# ─── Stream queries ───────────────────────────────────────────────────────────
q_counts = (
    windowed_counts.writeStream
    .outputMode("update")
    .option("checkpointLocation", "/tmp/spark_checkpoint/counts")
    .foreachBatch(write_counts_to_hbase)
    .start()
)

q_anomalies = (
    anomalies.writeStream
    .outputMode("update")
    .option("checkpointLocation", "/tmp/spark_checkpoint/anomalies")
    .foreachBatch(write_anomalies_to_hbase)
    .start()
)

q_counts.awaitTermination()
