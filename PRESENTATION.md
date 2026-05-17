# CS523 Final Project — Presentation Script
## Wikimedia Real-Time Big Data Pipeline (HBase-Only)
### ~15 Minutes

---

## SLIDE 1 — Title (30 sec)

**Title:** Real-Time Wikipedia Edit Analytics with Apache Kafka, Spark & HBase

**Speaker notes:**
> "Today I'm walking through my CS523 final project — a real-time analytics pipeline built
> entirely on open-source big data tools. The system ingests every Wikipedia edit happening
> anywhere in the world, right now, and makes them queryable and visualized within seconds.
> The twist: no HDFS, no Hive, no Parquet. Everything lands directly in HBase."

---

## SLIDE 2 — The Problem / Motivation (1 min)

**Bullet points:**
- Wikipedia processes **hundreds of edits per minute** across all languages
- Detecting patterns (bot activity, namespace hotspots, coordinated editing) requires streaming analytics
- Traditional batch pipelines (HDFS → Hive → query) add minutes of latency
- Goal: **sub-second ingest, second-level query latency**, from a single Docker environment

**Speaker notes:**
> "Wikipedia publishes every edit in real time via a public Server-Sent Events API.
> This is a classic streaming problem — you can't wait until midnight to batch-process
> the day's edits if you want to catch coordinated vandalism or a traffic spike while it's
> happening. The project is also a constraint exercise: I replaced the typical HDFS + Hive
> storage layer with HBase, which cuts out the file-system overhead entirely."

---

## SLIDE 3 — Architecture Overview (2 min)

**Diagram to show:**

```
Wikimedia SSE API  (live edit stream)
        │
        ▼
wikimedia_producer.py        ← Python: SSE → JSON → Kafka
        │  topic: wikimedia-events  (3 partitions)
        ▼
    Apache Kafka
        │
        ├──────────────────────────────────────────────┐
        ▼                                              ▼
streaming_processor.py                    storage/hbase_writer.js
(PySpark Structured Streaming)            (Node.js / kafkajs)
 • 1-min sliding window counts             • writes every raw event
 • anomaly detection (>5 edits/min)        • table: wikimedia_raw
 • tables: wikimedia_counts
           wikimedia_anomalies
        │                                              │
        └─────────────────────┬─────────────────────┘
                              ▼
                  Apache HBase 2.x  (REST/Stargate :8080)
                    ├── wikimedia_raw
                    ├── wikimedia_counts
                    └── wikimedia_anomalies
                              │
                              ▼
                   dashboard/server.js  (Express :3000)
                              │
                              ▼
                  http://localhost:3000  (Chart.js)
```

**Key design decision to highlight:**
> "HBase exposes a REST interface called Stargate on port 8080. That means Python,
> Node.js, and Spark can all write to HBase with plain HTTP — no special connector
> or HDFS dependency. That's what makes this architecture clean."

**Bullet points:**
- Two consumers read from the same Kafka topic in parallel
- Kafka acts as a buffer — either consumer can lag or restart without data loss
- HBase is the single source of truth; the dashboard reads directly from it

---

## SLIDE 4 — Tech Stack (30 sec)

| Layer | Technology |
|---|---|
| Live data source | Wikimedia SSE (public HTTP stream) |
| Ingestion | Python 3 — `kafka-python`, `requests` |
| Message broker | Apache Kafka 3.x (3 partitions) |
| Stream processing | Apache Spark 3.4 — PySpark Structured Streaming |
| Raw storage writer | Node.js 18 — `kafkajs`, `node-fetch` |
| Storage | Apache HBase 2.x — REST/Stargate |
| API | Node.js — Express |
| Frontend | Vanilla HTML/JS + Chart.js |
| Runtime | Docker Compose (4 containers) |

**Speaker notes:**
> "The stack is deliberately polyglot. Python is the natural choice for SSE streaming
> and Spark jobs. Node.js is ideal for the event-driven Kafka consumer and for the
> Express API server. The whole thing runs in four Docker containers and needs no
> cloud account."

---

## SLIDE 5 — Component 1: The Producer (1.5 min)

**File:** `wikimedia_producer.py`

**Show these lines:**
- Line 9 — the Wikimedia SSE URL
- Lines 25–28 — opens an HTTP streaming connection with `stream=True`
- Lines 29–40 — the parse loop: filters `data:` lines, decodes JSON, sends to Kafka
- Line 45 — exponential backoff (5 s → 60 s max) on disconnects

**Speaker notes:**
> "The producer is a long-running Python script. It opens a persistent HTTP connection
> to the Wikimedia SSE endpoint — which is basically an infinite HTTP response that
> trickles events forever. For every line that starts with `data:`, it deserializes the
> JSON and calls `producer.send()` to publish to the `wikimedia-events` Kafka topic.
> If the connection drops, it backs off and reconnects — up to 60 seconds between attempts."

**Live command (optional):**
```bash
docker exec cs523bdt-lab bash -c "tail -10 /tmp/producer.log"
```

Expected output:
```
Connecting to https://stream.wikimedia.org/v2/stream/recentchange ...
Connected. Streaming events...
Sent: Rose (fleur)
Sent: Q138648518
Sent: Category:Files with coordinates
```

---

## SLIDE 6 — Component 2: Apache Kafka (1 min)

**Bullet points:**
- Topic `wikimedia-events` with **3 partitions**
- Replication factor 1 (single-node dev environment)
- Two consumer groups reading in parallel:
  - `hbase-storage-group` — `hbase_writer.js` (raw events)
  - Spark default group — `streaming_processor.py` (aggregations)

**Why Kafka here?**
- Decouples producer speed from consumer processing speed
- If Spark is slow (long micro-batch), Kafka buffers the backlog
- Both consumers get an independent cursor — neither blocks the other

**Live command:**
```bash
docker exec cs523bdt-lab bash -c \
  "kafka-topics.sh --describe --topic wikimedia-events \
   --bootstrap-server kafka-server:9092"

docker exec cs523bdt-lab bash -c \
  "kafka-consumer-groups.sh --bootstrap-server kafka-server:9092 \
   --group hbase-storage-group --describe"
```

---

## SLIDE 7 — Component 3: HBase Raw Storage Writer (1.5 min)

**File:** `storage/hbase_writer.js`

**Show these lines:**
- Lines 26–40 — `buildHBasePayload()`: base64-encodes the row key, column names, and values (HBase REST requirement)
- Lines 43–60 — `writeToHBase()`: plain HTTP PUT to `http://127.0.0.1:8080/{table}/{rowKey}`
- Line 75 — Row key format: `NS{namespace}_{timestamp}_{id}`

**Row key design — why it matters:**
> "HBase stores rows in sorted order by row key. The `NS{namespace}_{timestamp}` prefix
> means all edits in namespace 0 (main articles) sort together and in time order. We can
> scan a specific namespace range with a single HBase range scan instead of a full table scan."

**Live scan:**
```bash
docker exec cs523bdt-lab bash -c "
  echo \"scan 'wikimedia_raw', {LIMIT => 3}\" | hbase shell 2>/dev/null \
  | grep -v 'SLF4J\|hadoop\|HBase Shell\|help\|exit\|Reference\|stty\|Took\|^$'
"
```

Expected output:
```
ROW                              COLUMN+CELL
 NS0_1778967175_2570397598       column=event:bot,   value=false
 NS0_1778967175_2570397598       column=event:title, value=Rose (fleur)
 NS0_1778967175_2570397598       column=event:user,  value=SomeUser
```

---

## SLIDE 8 — Component 4: Spark Structured Streaming (2 min)

**File:** `streaming_processor.py`

**Two stream queries running simultaneously:**

**Query 1 — Windowed namespace counts** (lines 113–118):
```python
df_with_time
  .withWatermark("event_time", "1 minute")
  .groupBy(window(col("event_time"), "1 minute", "30 seconds"), col("namespace"))
  .agg(count("*").alias("change_count"))
```
- Sliding window: 1-minute window, advances every 30 seconds
- Watermark: allows up to 1 minute of late-arriving events
- Result written to `wikimedia_counts` table

**Query 2 — Anomaly detection** (lines 121–133):
```python
user_counts = df_with_time
  .groupBy(window(..., "1 minute"), col("user"))
  .agg(count("*").alias("user_edit_count"))

anomalies = user_counts.filter(col("user_edit_count") > 5)
```
- Any user who makes more than **5 edits in a single minute** is flagged
- Written to `wikimedia_anomalies` — these show up in the dashboard table

**Key architectural point:**
> "Instead of `writeStream.format('parquet')` saving files to HDFS, we use `foreachBatch`.
> Every micro-batch triggers our `write_counts_to_hbase()` function, which loops over the
> rows and does plain HTTP PUTs to HBase REST. No HDFS, no Hive, no storage connector needed."

**Live check:**
```bash
docker exec cs523bdt-lab bash -c \
  "grep -E 'HBASE|progress' /tmp/spark.log | tail -10"
```

---

## SLIDE 9 — Component 5: Live Dashboard (2 min)

**Open in browser:** `http://localhost:3000`

**Walk through each panel:**

| Panel | Data source |
|---|---|
| Total Edits counter | `wikimedia_counts` → `stats:change_count` sum |
| Raw Events counter | Row count from `wikimedia_raw` |
| Bot vs Human split | `event:bot` field in `wikimedia_raw` |
| Namespace bar chart | `wikimedia_counts` (or fallback to raw scan) |
| Edit rate line chart | `wikimedia_counts` grouped by `window_start` |
| Live Edit Feed (table) | Last 20 rows from `wikimedia_raw` |
| Anomalous Users table | Rows from `wikimedia_anomalies` |

**Highlight the smart fallback:**
> "If Spark hasn't produced aggregations yet — say, right after startup — the
> `/api/namespace-counts` endpoint computes counts on the fly from `wikimedia_raw`.
> Once Spark is running and `wikimedia_counts` is populated, it switches to the
> pre-aggregated data automatically. The dashboard works from second one."

**Highlight auto-refresh:**
> "The dashboard polls all four API endpoints every 3 seconds. You can watch the Raw
> Events counter increment in real time as edits flow in."

**Show the APIs directly:**
```bash
curl -s http://localhost:3000/api/stats
curl -s http://localhost:3000/api/namespace-counts | python3 -m json.tool
curl -s http://localhost:3000/api/anomalies       | python3 -m json.tool
```

---

## SLIDE 10 — Bonus: Spark SQL Enrichment (2 min)

**File:** `bonus/spark_sql_join.py`

**What it does — 4 steps:**
1. Reads `wikimedia_counts` from HBase → Spark DataFrame (via REST)
2. Reads `wikimedia_anomalies` from HBase → Spark DataFrame
3. Reads `bonus/namespace_labels.csv` → reference DataFrame (namespace ID → human name)
4. Runs two SQL queries and writes results back to HBase

**Query 1 — Enriched counts with ranking:**
```sql
SELECT
  wc.namespace,
  nl.label AS namespace_name,
  wc.change_count,
  wc.window_start,
  RANK() OVER (PARTITION BY wc.window_start ORDER BY wc.change_count DESC) AS rank
FROM wikimedia_counts wc
LEFT JOIN namespace_labels nl ON wc.namespace = nl.namespace_id
```
→ Written to `wikimedia_enriched`

**Query 2 — Per-user anomaly summary:**
```sql
SELECT
  user,
  MAX(user_edit_count) AS peak_edits,
  COUNT(*) AS flagged_windows,
  MIN(window_start) AS first_seen,
  MAX(window_start) AS last_seen
FROM wikimedia_anomalies
GROUP BY user
```
→ Written to `wikimedia_anomaly_summary`

**Run it:**
```bash
docker exec cs523bdt-lab bash -c \
  "spark-submit /opt/my_code/cs523-hbase-only/bonus/spark_sql_join.py 2>/dev/null"
```

**Key point:**
> "This batch job reads from HBase, does SQL JOINs and window functions in Spark,
> and writes enriched results back to HBase — all without HDFS ever being involved."

---

## SLIDE 11 — HBase Table Design Summary (1 min)

| Table | Written by | Row Key Pattern | Purpose |
|---|---|---|---|
| `wikimedia_raw` | `hbase_writer.js` | `NS{ns}_{ts}_{id}` | Every raw edit event |
| `wikimedia_counts` | `streaming_processor.py` | `COUNTS_{win}_{ns}` | Windowed namespace counts |
| `wikimedia_anomalies` | `streaming_processor.py` | `ANOMALY_{win}_{user}` | Users >5 edits/min |
| `wikimedia_enriched` | `bonus/spark_sql_join.py` | `ENRICHED_{win}_{ns}` | Counts + labels + rank |
| `wikimedia_anomaly_summary` | `bonus/spark_sql_join.py` | `SUMMARY_{user}` | Peak edits per user |

**Row key design principles used:**
- Prefix by type (`NS`, `COUNTS`, `ANOMALY`, `ENRICHED`, `SUMMARY`) → avoids hotspotting across tables
- Include `window_start` timestamp → natural time-ordering within a namespace or user
- Include unique ID at the end → prevents overwrites when two events share the same second

**Live verification:**
```bash
docker exec cs523bdt-lab bash -c "echo 'list' | hbase shell 2>/dev/null | grep wikimedia"
```

---

## SLIDE 12 — Key Design Decisions & Trade-offs (1 min)

**Decision 1: HBase REST instead of HDFS + Hive**
- Pro: any language can write/read via plain HTTP — no connector, no HDFS client
- Con: HBase REST has higher per-row overhead than HDFS bulk writes; not ideal for GB+ batch loads
- Verdict: right trade-off for a streaming/low-latency use case

**Decision 2: `foreachBatch` in Spark instead of a native HBase connector**
- Pro: zero dependency on HBase JARs in the Spark classpath; easier to run in Docker
- Con: `df.collect()` pulls data to the driver — acceptable for aggregation output (small), not for raw rows
- Verdict: correct pattern for the aggregation queries in this project

**Decision 3: Two Kafka consumers instead of one**
- `hbase_writer.js` writes every raw event (high throughput, simple)
- `streaming_processor.py` aggregates (lower throughput, stateful)
- Separating them keeps Spark from being in the critical path for raw storage

**Decision 4: Dashboard fallback logic**
- If `wikimedia_counts` is empty, compute from `wikimedia_raw`
- Avoids a "no data" screen during the first minutes of startup

---

## SLIDE 13 — Conclusion & Demo Recap (30 sec)

**What was built:**
- End-to-end real-time pipeline: live data → Kafka → HBase → dashboard in under 5 seconds latency
- Anomaly detection on a live stream with no pre-labeled training data
- Bonus batch enrichment layer using Spark SQL window functions
- All running in a single `docker-compose up` command

**What was replaced vs. the original project:**
| Removed | Replaced with |
|---|---|
| HDFS file storage | HBase REST writes |
| Hive external tables | HBase table scans |
| Parquet files | HBase column families |
| 3 dashboard API endpoints | 4 endpoints (+ `/api/anomalies`) |

**Closing line:**
> "The result is a system that's easier to operate — one container, one storage engine,
> one HTTP port — while handling the same analytical workload as the original HDFS-based design."

---

## TIMING REFERENCE

| Slide | Time |
|---|---|
| 1 — Title | 0:30 |
| 2 — Problem | 1:00 |
| 3 — Architecture | 2:00 |
| 4 — Tech stack | 0:30 |
| 5 — Producer | 1:30 |
| 6 — Kafka | 1:00 |
| 7 — HBase writer | 1:30 |
| 8 — Spark streaming | 2:00 |
| 9 — Dashboard | 2:00 |
| 10 — Bonus SQL | 2:00 |
| 11 — Table design | 1:00 |
| 12 — Design decisions | 1:00 |
| 13 — Conclusion | 0:30 |
| **Total** | **~16 min** |

> Tip: slides 4, 11, and 12 can be cut short if you're running over time.
> Slides 9 (live dashboard) and 10 (bonus) are the most impressive live demos — protect those.
