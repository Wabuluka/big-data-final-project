#!/usr/bin/env python3
"""
CS523 Final Project — HBase-Only Bonus: Spark SQL Enrichment

Reads wikimedia_counts and wikimedia_anomalies directly from HBase REST,
joins with namespace_labels.csv, produces enriched rankings and anomaly
summaries, then writes all results back to HBase (no HDFS / Hive needed).

HBase tables written:
  wikimedia_enriched          — namespace counts enriched with labels + rank
  wikimedia_anomaly_summary   — per-user peak edits and flagged window count
"""

import base64
import urllib.parse
import requests
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max as _max, min as _min, count as _count, rank
from pyspark.sql.window import Window

# ─── Config ───────────────────────────────────────────────────────────────────
HBASE_URL   = "http://localhost:8080"
SCRIPT_DIR  = os.path.dirname(os.path.abspath(__file__))
NS_CSV_PATH = os.path.join(SCRIPT_DIR, "namespace_labels.csv")

# ─── HBase REST helpers ───────────────────────────────────────────────────────
def _b64(val):
    return base64.b64encode(str(val).encode()).decode()

def _decode(b64str):
    return base64.b64decode(b64str).decode("utf-8")

def hbase_scan(table):
    """Fetch all rows from an HBase table via REST; return list of dicts."""
    url = f"{HBASE_URL}/{table}/*"
    r = requests.get(url, headers={"Accept": "application/json"}, timeout=30)
    r.raise_for_status()
    raw_rows = r.json().get("Row", [])
    rows = []
    for row in raw_rows:
        obj = {"rowKey": _decode(row["key"])}
        for cell in row.get("Cell", []):
            qualifier = _decode(cell["column"]).split(":")[1]
            obj[qualifier] = _decode(cell["$"])
        rows.append(obj)
    return rows

def hbase_put(table, row_key, family, fields):
    """Write a single row to HBase via REST PUT."""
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

# ─── Spark session ────────────────────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("WikimediaHBaseSQLEnrich") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ─── Load data from HBase into Spark DataFrames ───────────────────────────────
print("\nReading wikimedia_counts from HBase...")
counts_rows = hbase_scan("wikimedia_counts")
counts_df = spark.createDataFrame(
    [
        {
            "window_start":  r.get("window_start", ""),
            "window_end":    r.get("window_end", ""),
            "namespace":     int(r["namespace"]) if r.get("namespace") else 0,
            "change_count":  int(r["change_count"]) if r.get("change_count") else 0,
        }
        for r in counts_rows
        if r.get("namespace") and r.get("change_count")
    ]
)

print("Reading wikimedia_anomalies from HBase...")
anomaly_rows = hbase_scan("wikimedia_anomalies")
anomalies_df = spark.createDataFrame(
    [
        {
            "user":            r.get("user", ""),
            "user_edit_count": int(r["user_edit_count"]) if r.get("user_edit_count") else 0,
            "window_start":    r.get("window_start", ""),
            "window_end":      r.get("window_end", ""),
        }
        for r in anomaly_rows
        if r.get("user") and r.get("user_edit_count")
    ]
)

# ─── Load namespace reference CSV ─────────────────────────────────────────────
print("Reading namespace_labels.csv...")
ns_ref_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(f"file://{NS_CSV_PATH}")

# ─── Register temp views for SQL ─────────────────────────────────────────────
counts_df.createOrReplaceTempView("windowed_counts")
anomalies_df.createOrReplaceTempView("anomalies")
ns_ref_df.createOrReplaceTempView("ns_labels")

# ─── Query 1: Enriched namespace activity with ranking ───────────────────────
print("\n=== ENRICHED NAMESPACE ACTIVITY ===")

enriched = spark.sql("""
    SELECT wc.window_start,
           wc.window_end,
           wc.namespace,
           ns.label        AS namespace_label,
           ns.description,
           ns.type         AS namespace_type,
           wc.change_count,
           RANK() OVER (
               PARTITION BY wc.window_start
               ORDER BY wc.change_count DESC
           ) AS activity_rank
    FROM   windowed_counts wc
    LEFT JOIN ns_labels ns ON wc.namespace = ns.namespace
    ORDER BY wc.window_start DESC, wc.change_count DESC
""")

enriched.show(30, truncate=False)

# ─── Query 2: Anomaly summary — top offenders ────────────────────────────────
print("\n=== TOP ANOMALOUS USERS ===")

anomaly_summary = spark.sql("""
    SELECT user,
           MAX(user_edit_count) AS peak_edits_per_min,
           COUNT(*)             AS flagged_windows,
           MIN(window_start)    AS first_flagged,
           MAX(window_start)    AS last_flagged
    FROM   anomalies
    GROUP  BY user
    ORDER  BY peak_edits_per_min DESC
    LIMIT  20
""")

anomaly_summary.show(20)

# ─── Write enriched results back to HBase ────────────────────────────────────
print("\nWriting enriched results to HBase...")

for row in enriched.collect():
    ns        = str(row["namespace"])
    win_start = str(row["window_start"])
    row_key   = f"ENRICHED_{win_start}_{ns}"
    hbase_put("wikimedia_enriched", row_key, "stats", {
        "window_start":    win_start,
        "window_end":      str(row["window_end"]),
        "namespace":       ns,
        "namespace_label": str(row["namespace_label"] or ""),
        "description":     str(row["description"] or ""),
        "namespace_type":  str(row["namespace_type"] or ""),
        "change_count":    str(row["change_count"]),
        "activity_rank":   str(row["activity_rank"]),
    })

print(f"Saved {enriched.count()} rows to HBase wikimedia_enriched")

print("Writing anomaly summary to HBase...")

for row in anomaly_summary.collect():
    user    = str(row["user"])
    row_key = f"SUMMARY_{user}"
    hbase_put("wikimedia_anomaly_summary", row_key, "stats", {
        "user":             user,
        "peak_edits":       str(row["peak_edits_per_min"]),
        "flagged_windows":  str(row["flagged_windows"]),
        "first_flagged":    str(row["first_flagged"]),
        "last_flagged":     str(row["last_flagged"]),
    })

print(f"Saved {anomaly_summary.count()} rows to HBase wikimedia_anomaly_summary")

spark.stop()
print("\nDone.")
