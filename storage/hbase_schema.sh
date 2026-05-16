#!/usr/bin/env bash
# Creates all HBase tables for the HBase-only pipeline.
# Run this inside the cs523bdt-lab container before starting the pipeline.
#
# Usage:
#   bash /opt/my_code/cs523-hbase-only/storage/hbase_schema.sh

hbase shell <<'HBASE_EOF'
# ── Core tables ───────────────────────────────────────────────────────────────

# Raw edit events written by hbase_writer.js
create 'wikimedia_raw', 'event'

# Windowed namespace edit counts written by streaming_processor.py
create 'wikimedia_counts', 'stats'

# Anomalous users (> 5 edits / min) written by streaming_processor.py
create 'wikimedia_anomalies', 'stats'

# ── Bonus tables (populated by bonus/spark_sql_join.py) ───────────────────────

# Enriched namespace counts joined with human-readable labels + rank
create 'wikimedia_enriched', 'stats'

# Per-user anomaly summary (peak edits, total flagged windows)
create 'wikimedia_anomaly_summary', 'stats'

list
HBASE_EOF
