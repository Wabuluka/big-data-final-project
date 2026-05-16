# CS523 — HBase-Only Pipeline: Full Setup & Run Guide

This guide tears down the original environment (if running) and walks you through every step to run the HBase-only version of the Wikimedia pipeline from scratch.

All storage is HBase — no HDFS writes, no Hive, no Parquet files.

---

## Table of Contents

1. [Tear Down the Old Setup](#1-tear-down-the-old-setup)
2. [Architecture Overview](#2-architecture-overview)
3. [Step 1 — Start Docker](#step-1--start-docker)
4. [Step 2 — Enter the Container](#step-2--enter-the-container)
5. [Step 3 — Install Python Dependencies](#step-3--install-python-dependencies)
6. [Step 4 — Install Node.js Dependencies](#step-4--install-nodejs-dependencies)
7. [Step 5 — Create the Kafka Topic](#step-5--create-the-kafka-topic)
8. [Step 6 — Create HBase Tables](#step-6--create-hbase-tables)
9. [Step 7 — Run the Pipeline (4 terminals)](#step-7--run-the-pipeline-4-terminals)
10. [Step 8 — Open the Dashboard](#step-8--open-the-dashboard)
11. [Step 9 (Bonus) — Spark SQL Enrichment via HBase](#step-9-bonus--spark-sql-enrichment-via-hbase)
12. [Stopping Everything](#stopping-everything)
13. [Connection Reference](#connection-reference)
14. [Troubleshooting](#troubleshooting)

---

## 1. Tear Down the Old Setup

Run these commands **on your host machine** (not inside the container), from the folder that contains `docker-compose.yml`:

```bash
cd /path/to/cs523-bdt
```

### Stop and remove all containers + delete all stored data

```bash
docker-compose down -v
```

The `-v` flag deletes the named Docker volumes (Hive Metastore PostgreSQL data). This gives you a completely clean slate.

### Confirm everything is gone

```bash
docker ps -a | grep -E "zookeeper-server|kafka-server|hive-metastore-db|cs523bdt-lab"
```

Expected output: nothing (no lines printed).

### Optional — remove pulled images to force a fresh pull

```bash
docker rmi mmukadam/cs523bdt-lab:v3.3 \
           mmukadam/kafka:v7.4.0 \
           mmukadam/zookeeper:v3.8 \
           mmukadam/postgres:v16
```

Skip this unless you suspect the images are corrupted.

---

## 2. Architecture Overview

```
Wikimedia SSE (https://stream.wikimedia.org/v2/stream/recentchange)
        │
        ▼
wikimedia_producer.py          [Python — requests, kafka-python]
        │  topic: wikimedia-events
        ▼
Apache Kafka 3.4               [kafka-server:9092]
        │
        ├──────────────────────────────────────────────┐
        ▼                                              ▼
streaming_processor.py                    storage/hbase_writer.js
[PySpark — foreachBatch → HBase REST]     [Node.js — kafkajs, node-fetch]
  wikimedia_counts   (stats:*)              wikimedia_raw (event:*)
  wikimedia_anomalies (stats:*)
        │
        ▼
Apache HBase 2.x (REST/Stargate on :8080)
  ├── wikimedia_raw          raw edit events
  ├── wikimedia_counts       windowed namespace counts
  └── wikimedia_anomalies    high-frequency users (> 5 edits/min)
        │
        ▼
dashboard/server.js  [Node.js Express — port 3000]
  /api/namespace-counts   reads wikimedia_counts
  /api/recent             reads wikimedia_raw
  /api/stats              reads both tables
  /api/anomalies          reads wikimedia_anomalies   ← new
        │
        ▼
http://localhost:3000  [Chart.js + anomaly table]

── BONUS ────────────────────────────────────────────────────────────────────
bonus/spark_sql_join.py
  reads  wikimedia_counts + wikimedia_anomalies from HBase REST
  joins  with namespace_labels.csv in Spark SQL (LEFT JOIN + RANK)
  writes wikimedia_enriched + wikimedia_anomaly_summary back to HBase
```

### HBase tables

| Table | Family | Row key pattern | Written by |
|---|---|---|---|
| `wikimedia_raw` | `event` | `NS{ns}_{ts}_{id}` | hbase_writer.js |
| `wikimedia_counts` | `stats` | `COUNTS_{window_start}_{ns}` | streaming_processor.py |
| `wikimedia_anomalies` | `stats` | `ANOMALY_{window_start}_{user}` | streaming_processor.py |
| `wikimedia_enriched` | `stats` | `ENRICHED_{window_start}_{ns}` | bonus/spark_sql_join.py |
| `wikimedia_anomaly_summary` | `stats` | `SUMMARY_{user}` | bonus/spark_sql_join.py |

---

## Step 1 — Start Docker

From the project root on your **host machine** (where `docker-compose.yml` is):

```bash
docker-compose up -d
```

Four containers start:

| Container | Role | Approx. startup |
|---|---|---|
| `zookeeper-server` | Coordinates Kafka and HBase | ~10 s |
| `kafka-server` | Message broker | ~15 s |
| `hive-metastore-db` | PostgreSQL (still used by the image, but we won't use Hive) | ~10 s |
| `cs523bdt-lab` | Hadoop, HBase, Spark, all big-data tools | ~60–90 s |

Wait ~90 seconds, then confirm all four are running:

```bash
docker ps --format "table {{.Names}}\t{{.Status}}"
```

Expected:
```
NAMES                 STATUS
cs523bdt-lab          Up X minutes
kafka-server          Up X minutes
hive-metastore-db     Up X minutes
zookeeper-server      Up X minutes
```

Watch the main container finish booting (optional):

```bash
docker logs -f cs523bdt-lab
```

Press `Ctrl+C` when you see services settle. Proceed when HBase REST is up:

```bash
curl -s http://localhost:8080/version
```

You should see a JSON or XML response with the HBase version. If you get "connection refused", wait 20 more seconds and retry.

---

## Step 2 — Enter the Container

Open a shell inside the lab container. You will repeat this command for **each new terminal** in Step 7.

```bash
docker exec -it cs523bdt-lab /bin/bash
```

Navigate to the HBase-only project:

```bash
cd /opt/my_code/cs523-hbase-only
```

Confirm the files are there:

```bash
ls -R
```

You should see all project files listed.

---

## Step 3 — Install Python Dependencies

Inside the container:

```bash
pip install kafka-python requests pyspark
```

Verify:

```bash
python3 -c "from kafka import KafkaProducer; import requests; print('OK')"
```

Expected output: `OK`

If `pip` itself is missing:

```bash
python3 /opt/my_code/cs523-hbase-only/../cs523-final-project-big-data/get-pip.py
pip install kafka-python requests pyspark
```

---

## Step 4 — Install Node.js Dependencies

Install dependencies for the HBase writer and the dashboard:

```bash
cd /opt/my_code/cs523-hbase-only/storage
npm install

cd /opt/my_code/cs523-hbase-only/dashboard
npm install
```

Verify:

```bash
node -e "require('kafkajs'); require('node-fetch'); console.log('storage OK')"
cd /opt/my_code/cs523-hbase-only/dashboard
node -e "require('express'); require('node-fetch'); require('cors'); console.log('dashboard OK')"
```

---

## Step 5 — Create the Kafka Topic

```bash
kafka-topics.sh --create \
  --topic wikimedia-events \
  --bootstrap-server kafka-server:9092 \
  --partitions 3 \
  --replication-factor 1
```

If the topic already exists from a previous run, delete and recreate it:

```bash
kafka-topics.sh --delete --topic wikimedia-events --bootstrap-server kafka-server:9092
kafka-topics.sh --create --topic wikimedia-events --bootstrap-server kafka-server:9092 --partitions 3 --replication-factor 1
```

Confirm:

```bash
kafka-topics.sh --list --bootstrap-server kafka-server:9092
```

Expected output: `wikimedia-events`

---

## Step 6 — Create HBase Tables

Run the provided schema script:

```bash
bash /opt/my_code/cs523-hbase-only/storage/hbase_schema.sh
```

This creates all five HBase tables in one shot. You should see output ending with:

```
wikimedia_anomaly_summary
wikimedia_anomalies
wikimedia_counts
wikimedia_enriched
wikimedia_raw
5 row(s)
```

**Alternative — run manually in `hbase shell`:**

```bash
hbase shell
```

Then paste:

```
create 'wikimedia_raw', 'event'
create 'wikimedia_counts', 'stats'
create 'wikimedia_anomalies', 'stats'
create 'wikimedia_enriched', 'stats'
create 'wikimedia_anomaly_summary', 'stats'
list
exit
```

Verify HBase REST can see the tables:

```bash
curl -s http://localhost:8080/ | head -20
```

---

## Step 7 — Run the Pipeline (4 terminals)

Open **4 separate terminals** on your host, and run `docker exec -it cs523bdt-lab /bin/bash` in each one before running the command for that terminal.

Run the terminals **in order** — wait for each one to show its ready message before starting the next.

---

### Terminal 1 — Kafka Producer

Streams live Wikipedia edit events into Kafka.

```bash
python3 /opt/my_code/cs523-hbase-only/wikimedia_producer.py
```

**Wait for this output before moving to Terminal 2:**
```
Connecting to https://stream.wikimedia.org/v2/stream/recentchange ...
Connected. Streaming events...
Sent: Talk:Some_Article
Sent: User:SomeEditor
...
```

---

### Terminal 2 — PySpark Streaming Processor

Reads from Kafka, computes windowed namespace counts and anomalies, writes both to HBase via REST.

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  /opt/my_code/cs523-hbase-only/streaming_processor.py
```

**Note:** The first run downloads the Kafka connector (~100 MB). This is normal and only happens once.

**Wait for this output before moving to Terminal 3:**
```
[HBASE] counts → COUNTS_2026-...  count=12
[HBASE] counts → COUNTS_2026-...  count=7
```

If anomalies appear, they look like:
```
[HBASE] anomaly → ANOMALY_2026-..._SomeBot  edits=8
```

---

### Terminal 3 — HBase Raw Event Writer

Consumes every Kafka message and writes the raw event to `wikimedia_raw`.

```bash
cd /opt/my_code/cs523-hbase-only/storage
node hbase_writer.js
```

**Wait for this output before moving to Terminal 4:**
```
Connecting to Kafka broker...
[KAFKA] Connected. Subscribing to topic: wikimedia-events
[HBASE] Wrote: NS0_1715123456789_12345
[HBASE] Wrote: NS1_1715123456800_12346
...
```

---

### Terminal 4 — Dashboard Server

Serves the live dashboard at http://localhost:3000.

```bash
cd /opt/my_code/cs523-hbase-only/dashboard
node server.js
```

**Ready when you see:**
```
Dashboard running at http://localhost:3000
```

---

## Step 8 — Open the Dashboard

Open your browser on the **host machine** and go to:

**http://localhost:3000**

You should see:

- **4 stat cards** — Total Edits, Raw Events, Bot Edits, Human Edits
- **Bar chart** — Edits by namespace (last window)
- **Line chart** — Edit rate over time (updates every 8 seconds)
- **Live Edit Feed** — last 20 raw events from `wikimedia_raw`
- **Anomalous Users table** — high-frequency editors from `wikimedia_anomalies`

> Data takes ~30–60 seconds to appear after all 4 terminals are running.

If the dashboard shows "Waiting for data…" after 2 minutes, check the troubleshooting section below.

### Other useful URLs

| Service | URL |
|---|---|
| Live Dashboard | http://localhost:3000 |
| HBase Master UI | http://localhost:16010 |
| HBase REST (Stargate) | http://localhost:8080 |
| HDFS NameNode UI | http://localhost:9870 |
| YARN Resource Manager | http://localhost:8088 |
| Spark Job UI | http://localhost:4040 |

### Verify data directly via curl

```bash
# Raw events in HBase
curl -s "http://localhost:8080/wikimedia_raw/*?limit=2" \
  -H "Accept: application/json" | python3 -m json.tool | head -30

# Namespace counts in HBase
curl -s "http://localhost:8080/wikimedia_counts/*" \
  -H "Accept: application/json" | python3 -m json.tool | head -30

# Anomalies in HBase
curl -s "http://localhost:8080/wikimedia_anomalies/*" \
  -H "Accept: application/json" | python3 -m json.tool | head -30

# Dashboard API endpoints
curl -s http://localhost:3000/api/stats | python3 -m json.tool
curl -s http://localhost:3000/api/anomalies | python3 -m json.tool
```

---

## Step 9 (Bonus) — Spark SQL Enrichment via HBase

After the pipeline has been running for at least **2–3 minutes** (so `wikimedia_counts` and `wikimedia_anomalies` have data), open a fifth terminal and run:

```bash
docker exec -it cs523bdt-lab /bin/bash
spark-submit /opt/my_code/cs523-hbase-only/bonus/spark_sql_join.py
```

This job:
1. Reads `wikimedia_counts` from HBase REST → Spark DataFrame
2. Reads `wikimedia_anomalies` from HBase REST → Spark DataFrame
3. Loads `namespace_labels.csv` locally
4. Runs two Spark SQL queries:
   - **Enriched activity** — `LEFT JOIN` counts with namespace labels + `RANK()` by window
   - **Anomaly summary** — aggregates per-user peak edits and total flagged windows
5. Writes both results back to HBase (`wikimedia_enriched`, `wikimedia_anomaly_summary`)

Expected output:
```
Reading wikimedia_counts from HBase...
Reading wikimedia_anomalies from HBase...
Reading namespace_labels.csv...

=== ENRICHED NAMESPACE ACTIVITY ===
+--------------------+-------------------+---------+----------------+...
|window_start        |window_end         |namespace|namespace_label |...
+--------------------+-------------------+---------+----------------+...
|2026-05-15 12:00:00 |2026-05-15 12:01:00|0        |Main Article    |...

=== TOP ANOMALOUS USERS ===
...

Saved 24 rows to HBase wikimedia_enriched
Saved 5 rows to HBase wikimedia_anomaly_summary

Done.
```

Verify the bonus tables in HBase:

```bash
curl -s "http://localhost:8080/wikimedia_enriched/*" \
  -H "Accept: application/json" | python3 -m json.tool | head -40

curl -s "http://localhost:8080/wikimedia_anomaly_summary/*" \
  -H "Accept: application/json" | python3 -m json.tool
```

---

## Stopping Everything

### Stop the pipeline processes

Press `Ctrl+C` in each of the 4 terminal windows (Terminals 1–4).

### Stop Docker (keep stored data)

```bash
docker-compose down
```

### Stop Docker and delete all data (full clean)

```bash
docker-compose down -v
```

---

## Connection Reference

| Service | Inside container | From host browser |
|---|---|---|
| Kafka Broker | `kafka-server:9092` | `localhost:9092` |
| ZooKeeper | `zookeeper-server:2181` | `localhost:2181` |
| HBase REST | `localhost:8080` | `localhost:8080` |
| Dashboard | `localhost:3000` | `localhost:3000` |
| HBase Master UI | `localhost:16010` | `localhost:16010` |
| Lab password | `DEcs523bdt_Feb2026` | — |

---

## Troubleshooting

**`curl http://localhost:8080/version` → connection refused**
HBase REST (Stargate) hasn't started yet. Wait 30 more seconds after the container is up and retry. You can also check: `docker logs cs523bdt-lab | grep -i "stargate\|REST"`.

**`kafka-topics.sh` → `Connection refused`**
Kafka is still starting. Wait 20 seconds and retry. Confirm: `docker ps | grep kafka-server` shows `Up`.

**`spark-submit` stalls downloading the Kafka connector**
The container needs outbound internet access. Confirm: `curl -s https://repo1.maven.org/maven2/ | head -5`. If blocked, check Docker network settings.

**`streaming_processor.py` runs but no `[HBASE] counts` lines appear**
The Spark watermark requires at least one 30-second window to close. Wait 60–90 seconds from the first `Sent:` line in Terminal 1.

**Dashboard shows no data after 2 minutes**
- Check Terminal 3 (hbase_writer.js) is running and printing `[HBASE] Wrote:` lines.
- Test the API directly: `curl -s http://localhost:3000/api/recent`
- Test HBase directly: `curl -s "http://localhost:8080/wikimedia_raw/*?limit=1" -H "Accept: application/json"`

**`pip install` fails with SSL errors**
```bash
pip install --trusted-host pypi.org --trusted-host files.pythonhosted.org kafka-python requests pyspark
```

**`hbase shell` → can't connect to ZooKeeper**
ZooKeeper may still be initialising. Wait and retry. Check: `echo ruok | nc localhost 2181` — should return `imok`.

**Bonus script errors: `r.json().get("Row", [])` returns empty**
The bonus script reads from HBase — it needs data there first. Make sure Terminals 1–3 have been running for at least 2–3 minutes before running the bonus job.
