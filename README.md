# CS523 Final Project — Wikimedia Big Data Pipeline (HBase-Only)

Same real-time Wikipedia edit analytics as the original project, but **all storage is HBase**. HDFS, Hive, and Parquet files are completely removed.

---

## Architecture

```
Wikimedia SSE (https://stream.wikimedia.org/v2/stream/recentchange)
        │
        ▼
wikimedia_producer.py          [Python — kafka-python + requests]
        │  topic: wikimedia-events
        ▼
Apache Kafka 3.x               [broker: kafka-server:9092]
        │
        ├──────────────────────────────────────────┐
        ▼                                          ▼
streaming_processor.py         storage/hbase_writer.js
[PySpark Structured Streaming] [Node.js — kafkajs + node-fetch]
  foreachBatch → HBase REST      wikimedia_raw (event:*)
  wikimedia_counts (stats:*)
  wikimedia_anomalies (stats:*)
        │
        ▼
Apache HBase 2.x (REST/Stargate on :8080)
  ├── wikimedia_raw            raw edit events
  ├── wikimedia_counts         windowed namespace counts
  └── wikimedia_anomalies      high-frequency users flagged
        │
        ▼
dashboard/server.js            [Node.js — Express on port 3000]
        │  /api/namespace-counts
        │  /api/recent
        │  /api/stats
        │  /api/anomalies          ← new in this version
        ▼
http://localhost:3000          [Chart.js + anomalies table]

── BONUS ────────────────────────────────────────────────────────────────────
bonus/spark_sql_join.py        reads HBase → Spark SQL JOIN + RANK
                               writes back to HBase:
                                 wikimedia_enriched
                                 wikimedia_anomaly_summary
```

---

## HBase Tables

| Table | Column Family | Row Key Pattern | Purpose |
|---|---|---|---|
| `wikimedia_raw` | `event` | `NS{ns}_{ts}_{id}` | Raw edit events |
| `wikimedia_counts` | `stats` | `COUNTS_{window_start}_{ns}` | Windowed namespace edit counts |
| `wikimedia_anomalies` | `stats` | `ANOMALY_{window_start}_{user}` | Users with >5 edits/min |
| `wikimedia_enriched` | `stats` | `ENRICHED_{window_start}_{ns}` | Counts + namespace labels + rank |
| `wikimedia_anomaly_summary` | `stats` | `SUMMARY_{user}` | Per-user peak edits + flagged count |

---

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | Python 3.x — kafka-python, requests |
| Message broker | Apache Kafka 3.x |
| Stream processing | Apache Spark 3.4 + PySpark (`foreachBatch` → HBase REST) |
| Storage | Apache HBase 2.x — REST/Stargate on port 8080 |
| Storage writer | Node.js 18+ — kafkajs, node-fetch |
| Dashboard API | Node.js 18+ — Express, cors, node-fetch |
| Frontend | Vanilla HTML/JS + Chart.js (CDN) |

---

## Setup

### Step 1 — Install Python dependencies
```bash
pip install kafka-python pyspark requests
```

### Step 2 — Install Node.js dependencies
```bash
cd storage && npm install
cd ../dashboard && npm install
```

### Step 3 — Create Kafka topic
```bash
kafka-topics.sh --create --topic wikimedia-events \
  --bootstrap-server kafka-server:9092 \
  --partitions 3 \
  --replication-factor 1
```

### Step 4 — Create HBase tables
Run the provided script inside the container:
```bash
bash /opt/my_code/cs523-hbase-only/storage/hbase_schema.sh
```

Or manually in `hbase shell`:
```
create 'wikimedia_raw', 'event'
create 'wikimedia_counts', 'stats'
create 'wikimedia_anomalies', 'stats'
create 'wikimedia_enriched', 'stats'
create 'wikimedia_anomaly_summary', 'stats'
```

---

## Starting the Pipeline

Open **5 terminals** inside the container:

| Terminal | Command |
|---|---|
| 1 | `python /opt/my_code/cs523-hbase-only/wikimedia_producer.py` |
| 2 | `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 /opt/my_code/cs523-hbase-only/streaming_processor.py` |
| 3 | `cd /opt/my_code/cs523-hbase-only/storage && node hbase_writer.js` |
| 4 | `cd /opt/my_code/cs523-hbase-only/dashboard && node server.js` |

Dashboard: **http://localhost:3000**

---

## Bonus — Spark SQL Enrichment (HBase I/O)

```bash
spark-submit /opt/my_code/cs523-hbase-only/bonus/spark_sql_join.py
```

Reads `wikimedia_counts` and `wikimedia_anomalies` from HBase, joins with
`namespace_labels.csv` using a `LEFT JOIN` and window `RANK()`, then writes
enriched results back to HBase:

- `wikimedia_enriched`
- `wikimedia_anomaly_summary`

---

## Differences from the original project

| Original | This version |
|---|---|
| Spark writes Parquet to HDFS | Spark writes to HBase via `foreachBatch` + REST |
| Hive external tables on HDFS | Removed — all data lives in HBase |
| Bonus reads HDFS Parquet | Bonus reads HBase REST, writes back to HBase |
| Dashboard: 3 API endpoints | Dashboard: 4 API endpoints (+ `/api/anomalies`) |
| No anomaly panel in UI | Anomaly table added to dashboard |
