# CS523 Final Project — Demo Guide
### Wikimedia Real-Time Big Data Pipeline (HBase-Only)

---

## Before You Start — Pre-Demo Checklist

Run these commands on your **host machine** (not inside the container):

```bash
# 1. Verify all 4 containers are running
docker ps --format "table {{.Names}}\t{{.Status}}"
```

Expected output:
```
NAMES               STATUS
cs523bdt-lab        Up X minutes
kafka-server        Up X minutes
zookeeper-server    Up X minutes
hive-metastore-db   Up X minutes
```

```bash
# 2. Verify all services are alive inside the container
docker exec cs523bdt-lab bash -c "
  echo '--- HBase REST:' && curl -s http://127.0.0.1:8080/version | grep -o 'rest [^ ]*' &&
  echo '--- Producer:' && ps aux | grep wikimedia_producer | grep -v grep | awk '{print \$1, \$11}' &&
  echo '--- HBase Writer:' && ps aux | grep hbase_writer | grep -v grep | awk '{print \$1, \$11}' &&
  echo '--- Dashboard:' && ps aux | grep 'node server' | grep -v grep | awk '{print \$1, \$11}'
"

# 3. Verify dashboard is serving live data
curl -s http://localhost:3000/api/stats
```

> If anything is not running, see **Section 7 — Restart Runbook** at the bottom.

---

## Section 1 — Introduce the Architecture (2 min)

**What to say:**
> "This project builds a real-time analytics pipeline for Wikipedia edits — no HDFS, no Hive, no Parquet files. Everything flows through Kafka and lands in HBase."

**Draw / show this flow:**

```
Wikipedia (live edits)
        │
        ▼
  wikimedia_producer.py          ← Python: streams SSE → Kafka
        │   topic: wikimedia-events (3 partitions)
        ▼
   Apache Kafka
        │
        ├─────────────────────────────────┐
        ▼                                 ▼
streaming_processor.py          hbase_writer.js
(PySpark Structured Streaming)  (Node.js / kafkajs)
 • windowed namespace counts     • writes every raw event
 • anomaly detection             • table: wikimedia_raw
 • tables: wikimedia_counts,
           wikimedia_anomalies
        │                                 │
        └──────────────┬──────────────────┘
                       ▼
              Apache HBase 2.x
              (REST/Stargate :8080)
                       │
                       ▼
            dashboard/server.js
            (Express API :3000)
                       │
                       ▼
          http://localhost:3000
          (Chart.js live dashboard)
```

**Key design decision to highlight:**
> "We replaced HDFS + Hive + Parquet with HBase. The REST/Stargate API on port 8080 means Python, Node.js, and Spark can all write to HBase without any special connector — just plain HTTP PUT/GET."

---

## Section 2 — Show the Docker Environment (1 min)

**Command to run:**
```bash
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

**Point out:**
- `zookeeper-server` — coordinates both Kafka and HBase
- `kafka-server` — message broker on port 9092
- `hive-metastore-db` — Postgres (used by Spark internally, not our pipeline)
- `cs523bdt-lab` — the main container running everything: HBase, Spark, our code

**Show the volume mount:**
```bash
# Our code folder on the host is mounted directly into the container
ls my_code/cs523-hbase-only/
```

---

## Section 3 — Show the Producer (1 min)

**Command to run:**
```bash
docker exec cs523bdt-lab bash -c "tail -20 /tmp/producer.log"
```

**What you'll see:**
```
Connecting to https://stream.wikimedia.org/v2/stream/recentchange ...
Connected. Streaming events...
Sent: Category:Files with coordinates missing SDC location
Sent: Rose (fleur)
Sent: Q138648518
```

**Explain:**
> "This Python script connects to the Wikimedia Server-Sent Events stream — a public API that fires an event every time any page on any Wikipedia is created or edited. Each event is serialized as JSON and published to the `wikimedia-events` Kafka topic."

**Show the code briefly** — [wikimedia_producer.py](wikimedia_producer.py):
- Line 9: the SSE URL
- Lines 29–41: the parsing loop — reads `data:` lines, decodes JSON, sends to Kafka
- Line 45: exponential backoff on disconnects

---

## Section 4 — Show Kafka (1 min)

**Command to run:**
```bash
# Describe the topic — 3 partitions, replication factor 1
docker exec cs523bdt-lab bash -c \
  "kafka-topics.sh --describe --topic wikimedia-events --bootstrap-server kafka-server:9092"

# Show the consumer group lag (how far behind each consumer is)
docker exec cs523bdt-lab bash -c \
  "kafka-consumer-groups.sh --bootstrap-server kafka-server:9092 --group hbase-storage-group --describe"
```

**Explain:**
> "Kafka decouples our producer from the two consumers. If either consumer falls behind or crashes, Kafka buffers the events. The 3 partitions allow parallel consumption."

---

## Section 5 — Show HBase Raw Storage (2 min)

**Command to run:**
```bash
# Scan the first 5 raw events from HBase
docker exec cs523bdt-lab bash -c "
  echo \"scan 'wikimedia_raw', {LIMIT => 5}\" | hbase shell 2>/dev/null \
  | grep -v 'SLF4J\|hadoop\|HBase Shell\|help\|exit\|Reference\|Version\|stty\|Took\|^$'
"
```

**What you'll see:**
```
ROW                                COLUMN+CELL
 NS0_1778967175_2570397598         column=event:bot, timestamp=..., value=false
 NS0_1778967175_2570397598         column=event:id, timestamp=..., value=2570397598
 NS0_1778967175_2570397598         column=event:namespace, timestamp=..., value=0
 NS0_1778967175_2570397598         column=event:title, timestamp=..., value=Rose (fleur)
 NS0_1778967175_2570397598         column=event:user, timestamp=..., value=SomeUser
```

**Explain the row key design:**
> "`NS{namespace}_{timestamp}_{id}` — this design gives us natural time-ordering within each namespace, and lets us scan a specific namespace range efficiently using HBase's sorted row keys."

**Show the live writer log:**
```bash
docker exec cs523bdt-lab bash -c "tail -10 /tmp/hbase_writer.log"
```

**Show the count of rows so far:**
```bash
curl -s http://localhost:3000/api/stats
```

---

## Section 6 — Show Spark Streaming (2 min)

**Command to run:**
```bash
# See what Spark is processing
docker exec cs523bdt-lab bash -c "grep -E 'HBASE|MicroBatch|progress' /tmp/spark.log | tail -20"
```

**Show the streaming processor code briefly** — [streaming_processor.py](streaming_processor.py):
- Lines 31–39: the Kafka event schema
- Lines 113–118: windowed namespace count — `1 minute window, 30 second slide`
- Lines 121–126: per-user edit counts — `1 minute tumbling window`
- Lines 128–132: anomaly filter — `user_edit_count > 5`
- Lines 135–141 and 143–150: `writeStream.foreachBatch()` — calls our HBase REST PUT for each micro-batch

**Key point to highlight:**
> "Instead of writing Parquet to HDFS and querying with Hive, `foreachBatch` lets us push aggregation results directly to HBase over plain HTTP. No connectors, no HDFS dependency."

**Show the aggregated counts table:**
```bash
# See what Spark has written to wikimedia_counts
docker exec cs523bdt-lab bash -c "
  echo \"scan 'wikimedia_counts', {LIMIT => 5}\" | hbase shell 2>/dev/null \
  | grep -v 'SLF4J\|hadoop\|HBase Shell\|help\|exit\|Reference\|Version\|stty\|^$'
"
```

**Show anomalies (if any have been detected):**
```bash
curl -s http://localhost:3000/api/anomalies | python3 -m json.tool
```

---

## Section 7 — Show the Live Dashboard (2 min)

**Open in browser:** [http://localhost:3000](http://localhost:3000)

**Walk through each panel:**

| Panel | What it shows | Data source |
|---|---|---|
| **Total Edits** | Sum from `wikimedia_counts` | HBase `stats:change_count` |
| **Raw Events** | Row count in `wikimedia_raw` | HBase REST scan |
| **Bot / Human split** | `event:bot` field breakdown | HBase `wikimedia_raw` |
| **Namespace bar chart** | Edits per namespace (top 8) | `wikimedia_counts` or fallback to `wikimedia_raw` |
| **Edit Rate line chart** | Edits per time window | `wikimedia_counts` grouped by `window_start` |
| **Live Edit Feed** | Most recent 20 events | `wikimedia_raw` reversed scan |
| **Anomalous Users** | Users with >5 edits/min | `wikimedia_anomalies` |

**Explain the fallback logic:**
> "The dashboard has a smart fallback: if Spark hasn't written aggregations yet, `/api/namespace-counts` computes the counts on the fly from `wikimedia_raw`. Once Spark is running, it switches to the pre-aggregated `wikimedia_counts` table automatically."

**Point out the auto-refresh:**
> "The dashboard polls every 3 seconds — you can watch the Raw Events counter climb in real time."

**Show the API directly:**
```bash
# Open a second terminal and run these live during the demo
curl -s http://localhost:3000/api/stats
curl -s http://localhost:3000/api/namespace-counts | python3 -m json.tool
curl -s http://localhost:3000/api/recent | python3 -m json.tool | head -30
curl -s http://localhost:3000/api/anomalies | python3 -m json.tool
```

---

## Section 8 — Bonus: Spark SQL Enrichment (2 min)

> "For the bonus, we added a batch Spark SQL job that reads from HBase, does a LEFT JOIN with a reference CSV, applies a window RANK function, and writes enriched results back to HBase — all without HDFS."

**Run it:**
```bash
docker exec cs523bdt-lab bash -c \
  "spark-submit /opt/my_code/cs523-hbase-only/bonus/spark_sql_join.py 2>/dev/null"
```

**What it does:**
1. Reads `wikimedia_counts` → Spark DataFrame (via HBase REST)
2. Reads `wikimedia_anomalies` → Spark DataFrame
3. Reads `bonus/namespace_labels.csv` → reference DataFrame
4. **Query 1:** LEFT JOIN counts + namespace labels + `RANK() OVER (PARTITION BY window_start ORDER BY change_count DESC)`
5. **Query 2:** `GROUP BY user` → `MAX(edits)`, `COUNT(flagged_windows)`, first/last seen
6. Writes results back to `wikimedia_enriched` and `wikimedia_anomaly_summary`

**Show the enriched output after it runs:**
```bash
docker exec cs523bdt-lab bash -c "
  echo \"scan 'wikimedia_enriched', {LIMIT => 5}\" | hbase shell 2>/dev/null \
  | grep -v 'SLF4J\|hadoop\|HBase Shell\|help\|exit\|Reference\|Version\|stty\|^$'
"

docker exec cs523bdt-lab bash -c "
  echo \"scan 'wikimedia_anomaly_summary', {LIMIT => 5}\" | hbase shell 2>/dev/null \
  | grep -v 'SLF4J\|hadoop\|HBase Shell\|help\|exit\|Reference\|Version\|stty\|^$'
"
```

---

## Section 9 — HBase Table Summary (wrap-up)

**Show all 5 tables exist:**
```bash
docker exec cs523bdt-lab bash -c "echo 'list' | hbase shell 2>/dev/null | grep wikimedia"
```

**Expected:**
```
wikimedia_anomalies
wikimedia_anomaly_summary
wikimedia_counts
wikimedia_enriched
wikimedia_raw
```

**Summary table to recite:**

| Table | Written by | Purpose |
|---|---|---|
| `wikimedia_raw` | `hbase_writer.js` | Every raw edit event |
| `wikimedia_counts` | `streaming_processor.py` (Spark) | Windowed namespace aggregations |
| `wikimedia_anomalies` | `streaming_processor.py` (Spark) | Users with >5 edits/min |
| `wikimedia_enriched` | `bonus/spark_sql_join.py` | Counts + namespace labels + rank |
| `wikimedia_anomaly_summary` | `bonus/spark_sql_join.py` | Per-user peak edits + total flagged windows |

---

## Restart Runbook (if something breaks during the demo)

### Full restart from scratch
```bash
# On host machine, in the project directory
docker-compose down -v
docker-compose up -d
# Wait ~30 seconds for containers to stabilize, then run setup:
docker exec cs523bdt-lab bash -c "start-hbase.sh" 2>/dev/null
sleep 15
docker exec -d cs523bdt-lab bash -c "\$HBASE_HOME/bin/hbase rest start -p 8080 > /tmp/hbase-rest.log 2>&1"
sleep 8
docker exec cs523bdt-lab bash -c "bash /opt/my_code/cs523-hbase-only/storage/hbase_schema.sh 2>/dev/null | grep -E 'Created|TABLE|Error'"
docker exec cs523bdt-lab bash -c "kafka-topics.sh --create --topic wikimedia-events --bootstrap-server kafka-server:9092 --partitions 3 --replication-factor 1"
docker exec -d cs523bdt-lab bash -c "python3 /opt/my_code/cs523-hbase-only/wikimedia_producer.py > /tmp/producer.log 2>&1"
docker exec -d cs523bdt-lab bash -c "cd /opt/my_code/cs523-hbase-only/storage && node hbase_writer.js > /tmp/hbase_writer.log 2>&1"
docker exec -d cs523bdt-lab bash -c "cd /opt/my_code/cs523-hbase-only/dashboard && node server.js > /tmp/dashboard.log 2>&1"
docker exec -d cs523bdt-lab bash -c "spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2 /opt/my_code/cs523-hbase-only/streaming_processor.py > /tmp/spark.log 2>&1"
```

### Just restart one service
```bash
# Producer only
docker exec -d cs523bdt-lab bash -c "python3 /opt/my_code/cs523-hbase-only/wikimedia_producer.py > /tmp/producer.log 2>&1"

# HBase writer only
docker exec -d cs523bdt-lab bash -c "cd /opt/my_code/cs523-hbase-only/storage && node hbase_writer.js > /tmp/hbase_writer.log 2>&1"

# Dashboard only
docker exec -d cs523bdt-lab bash -c "cd /opt/my_code/cs523-hbase-only/dashboard && node server.js > /tmp/dashboard.log 2>&1"

# Spark only
docker exec -d cs523bdt-lab bash -c "spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.1.2 /opt/my_code/cs523-hbase-only/streaming_processor.py > /tmp/spark.log 2>&1"
```

### Check all logs at once
```bash
docker exec cs523bdt-lab bash -c "
  echo '=== PRODUCER ===' && tail -3 /tmp/producer.log
  echo '=== HBASE WRITER ===' && tail -3 /tmp/hbase_writer.log
  echo '=== DASHBOARD ===' && tail -3 /tmp/dashboard.log
  echo '=== SPARK ===' && tail -3 /tmp/spark.log
"
```

### HBase REST not responding
```bash
docker exec -d cs523bdt-lab bash -c "\$HBASE_HOME/bin/hbase rest start -p 8080 > /tmp/hbase-rest.log 2>&1"
sleep 8 && curl http://localhost:8080/version
```

### Port 3000 already in use
```bash
lsof -i :3000 | awk 'NR>1 {print $2}' | xargs kill -9
```

---

## Demo Timing Reference

| Section | Time | Key command / action |
|---|---|---|
| Pre-demo checklist | Before demo | `docker ps`, `curl localhost:3000/api/stats` |
| 1. Architecture | 2 min | Explain the diagram |
| 2. Docker environment | 1 min | `docker ps` |
| 3. Producer | 1 min | `tail /tmp/producer.log` |
| 4. Kafka | 1 min | `kafka-topics.sh --describe` |
| 5. HBase raw storage | 2 min | `hbase shell` scan + writer log |
| 6. Spark streaming | 2 min | Spark log + code walkthrough |
| 7. Live dashboard | 2 min | Open browser, hit API endpoints |
| 8. Bonus SQL enrichment | 2 min | `spark-submit bonus/spark_sql_join.py` |
| 9. Table summary wrap-up | 1 min | `list` in hbase shell |
| **Total** | **~14 min** | |
