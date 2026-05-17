#!/usr/bin/env node
'use strict';

// This service is the bridge between Kafka and HBase.
// It consumes real-time Wikimedia edit events from a Kafka topic
// and persists each event as a row in HBase via the HBase REST API.

const { Kafka } = require('kafkajs');
const fetch = require('node-fetch');

// ─── Configuration ────────────────────────────────────────────────────────────
// Centralized constants make it easy to reconfigure the pipeline
// without hunting through the code.
const KAFKA_BROKER    = 'kafka-server:9092';
const KAFKA_TOPIC     = 'wikimedia-events';  // topic produced by the SSE ingest service
const KAFKA_GROUP_ID  = 'hbase-storage-group'; // consumer group — lets Kafka track our read offset
const HBASE_BASE_URL  = 'http://127.0.0.1:8080'; // HBase REST gateway (port 8080 by default)
const HBASE_TABLE     = 'wikimedia_raw';          // pre-created HBase table

// ─── Kafka setup ──────────────────────────────────────────────────────────────
// KafkaJS client — only a consumer is needed here; no producing back to Kafka.
const kafka = new Kafka({
  clientId: 'hbase-writer',
  brokers: [KAFKA_BROKER],
});

// The consumer group ID lets multiple instances of this service share the load
// across Kafka partitions (horizontal scalability).
const consumer = kafka.consumer({ groupId: KAFKA_GROUP_ID });

// ─── Base64 helpers ───────────────────────────────────────────────────────────
// HBase REST (HBase REST) requires all row keys, column names, and cell values
// to be Base64-encoded before they are sent over the wire.
const b64 = (str) => Buffer.from(String(str)).toString('base64');

// ─── Build HBase REST payload ─────────────────────────────────────────────────
// HBase REST uses a JSON structure where each row contains a key and an array
// of cells. Each cell maps a column (family:qualifier) to a value — both
// must be Base64-encoded per the HBase REST wire format.
function buildHBasePayload(rowKey, fields) {
  // Map each field to a HBase cell under the "event" column family.
  // Column format: "event:<qualifier>"  e.g. event:title, event:user
  const cells = Object.entries(fields).map(([qualifier, value]) => ({
    column: b64(`event:${qualifier}`), // column family + qualifier, Base64-encoded
    $: b64(value),                     // cell value, Base64-encoded ("$" is HBase REST's value key)
  }));

  // HBase REST expects a "Row" array — each element is one HBase row.
  return {
    Row: [
      {
        key: b64(rowKey), // the row key that determines sort order and region assignment
        Cell: cells,
      },
    ],
  };
}

// ─── Write a single row to HBase via REST ─────────────────────────────────────
// Sends an HTTP PUT to the HBase REST endpoint:
//   PUT /<table>/<rowKey>
// Using PUT (idempotent) means re-sending the same event won't create duplicates.
async function writeToHBase(rowKey, fields) {
  const url     = `${HBASE_BASE_URL}/${HBASE_TABLE}/${encodeURIComponent(rowKey)}`;
  const payload = buildHBasePayload(rowKey, fields);

  const response = await fetch(url, {
    method: 'PUT',
    headers: {
      'Content-Type': 'application/json',
      'Accept':       'application/json',
    },
    body: JSON.stringify(payload),
  });

  // Any non-2xx status from HBase REST means the write failed — surface it so
  // the caller can log the error without crashing the consumer loop.
  if (!response.ok) {
    const body = await response.text();
    throw new Error(`HTTP ${response.status}: ${body}`);
  }
}

// ─── Process a single Kafka message ──────────────────────────────────────────
// Deserializes the JSON payload from Kafka, extracts the relevant event fields,
// constructs a unique row key, then writes the event to HBase.
async function processMessage(messageValue) {
  const event = JSON.parse(messageValue.toString());

  // Extract fields with safe defaults — guards against sparse or malformed events.
  const id        = event.id        ?? '';
  const type      = event.type      ?? '';   // e.g. "edit", "new"
  const title     = event.title     ?? '';   // article title
  const user      = event.user      ?? '';   // editor username
  const bot       = String(event.bot ?? false); // whether the edit was made by a bot
  const namespace = event.namespace ?? 0;    // 0 = main article namespace
  const timestamp = event.timestamp ?? Date.now();

  // Row key design: NS{namespace}_{timestamp}_{id}
  // — Namespace prefix allows scans to be isolated by wiki namespace.
  // — Timestamp component provides chronological ordering within each namespace.
  // — ID suffix guarantees uniqueness for events with the same millisecond timestamp.
  const rowKey = `NS${namespace}_${timestamp}_${id}`;

  const fields = { id, type, title, user, bot, namespace, timestamp };

  await writeToHBase(rowKey, fields);
  console.log(`[HBASE] Wrote: ${rowKey}`);
}

// ─── Main consumer loop ───────────────────────────────────────────────────────
// Connects to Kafka, subscribes to the topic, then enters a continuous loop
// where each arriving message is processed and written to HBase.
async function run() {
  console.log('Connecting to Kafka broker...');
  await consumer.connect();
  console.log(`[KAFKA] Connected. Subscribing to topic: ${KAFKA_TOPIC}`);

  // fromBeginning: false — only process events that arrive after this service
  // starts, avoiding a replay of the full historical backlog on restart.
  await consumer.subscribe({ topic: KAFKA_TOPIC, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        await processMessage(message.value);
      } catch (err) {
        // Log and continue — a single bad event should not stall the consumer.
        console.error(`HBase write error: ${err.message}`);
      }
    },
  });
}

// ─── Graceful shutdown ────────────────────────────────────────────────────────
// On Ctrl-C (SIGINT), disconnect the Kafka consumer cleanly so the broker
// can immediately reassign partitions to another instance rather than waiting
// for a session timeout.
process.on('SIGINT', async () => {
  console.log('\nSIGINT received — shutting down gracefully...');
  try {
    await consumer.disconnect();
    console.log('Kafka consumer disconnected.');
  } catch (err) {
    console.error(`Error during shutdown: ${err.message}`);
  }
  process.exit(0);
});

// ─── Entry point ──────────────────────────────────────────────────────────────
// Top-level error handler: if `run()` rejects (e.g. Kafka unreachable on startup),
// log the fatal error and exit with a non-zero code so the container restarts.
run().catch((err) => {
  console.error(`Fatal error: ${err.message}`);
  process.exit(1);
});
