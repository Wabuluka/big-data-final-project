#!/usr/bin/env node
'use strict';

const express = require('express');
const fetch   = require('node-fetch');
const cors    = require('cors');
const path    = require('path');

// ─── Configuration ────────────────────────────────────────────────────────────
const PORT           = 3000;
const HBASE_BASE_URL = 'http://127.0.0.1:8080';

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ─── HBase decode helper ──────────────────────────────────────────────────────
function decode(b64str) {
  return Buffer.from(b64str, 'base64').toString('utf-8');
}

// ─── Parse raw HBase REST response into plain JS objects ─────────────────────
function parseHBaseRows(rawRows) {
  if (!rawRows || !Array.isArray(rawRows)) return [];

  return rawRows.map((row) => {
    const obj = { rowKey: decode(row.key) };
    if (Array.isArray(row.Cell)) {
      row.Cell.forEach((cell) => {
        const qualifier = decode(cell.column).split(':')[1];
        obj[qualifier]  = decode(cell.$);
      });
    }
    return obj;
  });
}

// ─── Fetch rows from an HBase table, newest first via REVERSED scan ──────────
async function fetchHBaseTable(table, limit = null) {
  const params = new URLSearchParams({ reversed: 'true' });
  if (limit) params.set('limit', limit);
  const url = `${HBASE_BASE_URL}/${table}/*?${params}`;

  const response = await fetch(url, { headers: { Accept: 'application/json' } });
  if (response.status === 404) return [];
  if (!response.ok) throw new Error(`HBase ${table} responded with HTTP ${response.status}`);
  const text = await response.text();
  if (!text || text.trim() === '') return [];
  const json = JSON.parse(text);
  return parseHBaseRows(json.Row);
}

// ─── GET /api/namespace-counts ───────────────────────────────────────────────
// Tries wikimedia_counts first; falls back to computing from wikimedia_raw
app.get('/api/namespace-counts', async (req, res) => {
  try {
    let counts = [];

    try {
      const rows = await fetchHBaseTable('wikimedia_counts');
      const latestByNamespace = {};
      for (const row of rows) {
        const ns = row.namespace;
        if (!latestByNamespace[ns] || row.window_start > latestByNamespace[ns].window_start) {
          latestByNamespace[ns] = row;
        }
      }
      counts = Object.values(latestByNamespace).map((r) => ({
        namespace:    r.namespace,
        change_count: Number(r.change_count ?? 0),
      }));
    } catch (_) {}

    if (!counts.length) {
      const raw = await fetchHBaseTable('wikimedia_raw', 2000);
      const cutoff = Math.floor((Date.now() - 2 * 60 * 1000) / 1000); // 2 min ago in seconds
      const recent = raw.filter(r => Number(r.timestamp) >= cutoff);
      const byNs = {};
      for (const row of (recent.length ? recent : raw.slice(0, 200))) {
        const ns = row.namespace ?? 'unknown';
        byNs[ns] = (byNs[ns] ?? 0) + 1;
      }
      counts = Object.entries(byNs).map(([namespace, change_count]) => ({ namespace, change_count }));
    }

    res.json({ counts });
  } catch (err) {
    console.error(`/api/namespace-counts error: ${err.message}`);
    res.status(500).json({ error: err.message });
  }
});

// ─── GET /api/edit-rate ───────────────────────────────────────────────────────
// Tries wikimedia_counts first; falls back to bucketing wikimedia_raw by minute
app.get('/api/edit-rate', async (req, res) => {
  try {
    let series = [];

    try {
      const rows = await fetchHBaseTable('wikimedia_counts');
      const byWindow = {};
      for (const row of rows) {
        const w = row.window_start;
        if (w) byWindow[w] = (byWindow[w] ?? 0) + Number(row.change_count ?? 0);
      }
      series = Object.entries(byWindow)
        .sort(([a], [b]) => (a > b ? 1 : -1))
        .slice(-20)
        .map(([window_start, total]) => ({ window_start, total }));
    } catch (_) {}

    if (!series.length) {
      const raw = await fetchHBaseTable('wikimedia_raw', 2000);
      const byMinute = {};
      for (const row of raw) {
        const ts = Number(row.timestamp) * 1000; // timestamp is in seconds, convert to ms
        if (!ts) continue;
        const bucket = new Date(Math.floor(ts / 60000) * 60000).toISOString();
        byMinute[bucket] = (byMinute[bucket] ?? 0) + 1;
      }
      series = Object.entries(byMinute)
        .sort(([a], [b]) => (a > b ? 1 : -1))
        .slice(-20)
        .map(([window_start, total]) => ({ window_start, total }));
    }

    res.json({ series });
  } catch (err) {
    console.error(`/api/edit-rate error: ${err.message}`);
    res.status(500).json({ error: err.message });
  }
});

// ─── GET /api/recent ──────────────────────────────────────────────────────────
// Fetches a large batch from wikimedia_raw and returns the 20 most recent by timestamp
app.get('/api/recent', async (req, res) => {
  try {
    const events = (await fetchHBaseTable('wikimedia_raw', 2000))
      .sort((a, b) => Number(b.timestamp) - Number(a.timestamp))
      .slice(0, 20);

    res.json({ events });
  } catch (err) {
    console.error(`/api/recent error: ${err.message}`);
    res.status(500).json({ error: err.message });
  }
});

// ─── GET /api/stats ───────────────────────────────────────────────────────────
// Aggregates totals and bot/human breakdown from both HBase tables
app.get('/api/stats', async (req, res) => {
  try {
    const [countRows, rawRows] = await Promise.all([
      fetchHBaseTable('wikimedia_counts'),
      fetchHBaseTable('wikimedia_raw', 2000),
    ]);

    const total_edits  = countRows.reduce((sum, r) => sum + Number(r.change_count ?? 0), 0);
    const total_events = rawRows.length;
    const bot_edits    = rawRows.filter((r) => r.bot === 'true').length;
    const human_edits  = total_events - bot_edits;

    res.json({ total_edits, total_events, bot_edits, human_edits });
  } catch (err) {
    console.error(`/api/stats error: ${err.message}`);
    res.status(500).json({ error: err.message });
  }
});

// ─── GET /api/anomalies ───────────────────────────────────────────────────────
// Returns the 20 most recent anomalous users from wikimedia_anomalies
app.get('/api/anomalies', async (req, res) => {
  try {
    const rows = (await fetchHBaseTable('wikimedia_anomalies'))
      .sort((a, b) => {
        // Sort by window_start descending, then by edit count descending
        if (b.window_start !== a.window_start) {
          return b.window_start > a.window_start ? 1 : -1;
        }
        return Number(b.user_edit_count) - Number(a.user_edit_count);
      })
      .slice(0, 20)
      .map((r) => ({
        user:            r.user,
        user_edit_count: Number(r.user_edit_count ?? 0),
        window_start:    r.window_start,
        window_end:      r.window_end,
      }));

    res.json({ anomalies: rows });
  } catch (err) {
    console.error(`/api/anomalies error: ${err.message}`);
    res.status(500).json({ error: err.message });
  }
});

// ─── Graceful shutdown ────────────────────────────────────────────────────────
process.on('SIGINT', () => {
  console.log('\nSIGINT received — shutting down dashboard server...');
  process.exit(0);
});

// ─── Start server ─────────────────────────────────────────────────────────────
app.listen(PORT, () => {
  console.log(`Dashboard running at http://localhost:${PORT}`);
});
