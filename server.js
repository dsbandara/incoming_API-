#!/usr/bin/env node
/**
 * Call-In Web UI (port 9001)
 * - Serves dashboard from /public
 * - SSE at /events (relays feed from call_in_api TCP 8081)
 * - Recent cache at /api/recent
 * - Health at /health
 * - /dl proxy for recordings (secure, hides AUTH_TOKEN)
 */

const express = require('express');
const http = require('http');
const net = require('net');
const path = require('path');
const url = require('url');

const UI_PORT     = parseInt(process.env.UI_PORT || '9001', 10);

// Feed (TCP JSON lines) from call_in_api.js
const FEED_HOST   = process.env.FEED_HOST || '127.0.0.1';
const FEED_PORT   = parseInt(process.env.FEED_PORT || '8081', 10);
const FEED_TOKEN  = process.env.FEED_TOKEN || ''; // must match TOKEN in call_in_api

// Recording API (HTTP) from call_in_api.js
const REC_HOST    = process.env.REC_HOST || '127.0.0.1';
const REC_PORT    = parseInt(process.env.REC_PORT || '8082', 10);
const AUTH_TOKEN  = process.env.AUTH_TOKEN || ''; // must match AUTH_TOKEN in call_in_api

const recent = [];
const MAX_RECENT = 500;
function pushRecent(obj) {
  recent.push(obj);
  if (recent.length > MAX_RECENT) recent.shift();
}

let feedSock = null;
let feedBuf = '';
let sseClients = new Set();

function connectFeed() {
  if (feedSock) try { feedSock.destroy(); } catch {}
  feedSock = net.connect({ host: FEED_HOST, port: FEED_PORT });

  feedSock.on('connect', () => {
    console.log(`[call_in_ui] Connected to feed ${FEED_HOST}:${FEED_PORT}`);
    if (FEED_TOKEN) {
      feedSock.write(`AUTH ${FEED_TOKEN}\n`);
    }
  });

  feedSock.on('data', chunk => {
    feedBuf += chunk.toString('utf8');
    let idx;
    while ((idx = feedBuf.indexOf('\n')) >= 0) {
      const line = feedBuf.slice(0, idx).trim();
      feedBuf = feedBuf.slice(idx + 1);
      if (!line) continue;
      if (line.startsWith('OK')) continue;
      try {
        const obj = JSON.parse(line);
        if (obj.type && obj.type !== 'heartbeat') pushRecent(obj);
        const payload = `data: ${JSON.stringify(obj)}\n\n`;
        for (const res of [...sseClients]) {
          try { res.write(payload); } catch { sseClients.delete(res); }
        }
      } catch {}
    }
  });

  feedSock.on('close', () => {
    console.log('[call_in_ui] Feed socket closed, reconnecting in 1s…');
    setTimeout(connectFeed, 1000);
  });
  feedSock.on('error', e => console.log('[call_in_ui] Feed socket error:', e.message));
}
connectFeed();

const app = express();
app.use(express.static(path.join(__dirname, 'public'), { fallthrough: true }));

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    feed: { host: FEED_HOST, port: FEED_PORT },
    rec_api: { host: REC_HOST, port: REC_PORT, secured: !!AUTH_TOKEN }
  });
});

app.get('/api/recent', (req, res) => res.json(recent));

app.get('/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();
  sseClients.add(res);
  res.write(`data: ${JSON.stringify({ type: 'hello', ts: new Date().toISOString() })}\n\n`);
  req.on('close', () => sseClients.delete(res));
});

/** Secure proxy to /recording on call_in_api.js */
app.get('/dl', (req, res) => {
  const date = req.query.date;
  const filename = req.query.filename;
  if (!date || !filename) {
    return res.status(400).json({ error: 'Missing date or filename' });
  }

  const apiUrl = `http://${REC_HOST}:${REC_PORT}/recording?auth_token=${encodeURIComponent(AUTH_TOKEN)}&date=${encodeURIComponent(date)}&filename=${encodeURIComponent(filename)}`;
  console.log(`[call_in_ui] Proxying recording: ${apiUrl}`);

  http.get(apiUrl, (r) => {
    if (r.statusCode !== 200) {
      res.status(r.statusCode).set(r.headers);
      r.pipe(res);
      return;
    }
    res.setHeader('Content-Disposition', `attachment; filename="${path.basename(filename)}"`);
    res.setHeader('Content-Type', 'audio/x-wav');
    r.pipe(res);
  }).on('error', (err) => {
    res.status(500).json({ error: 'Download failed', message: err.message });
  });
});

app.listen(UI_PORT, () => {
  console.log(`[call_in_ui] Web UI on :${UI_PORT}, feed ${FEED_HOST}:${FEED_PORT}, rec-api ${REC_HOST}:${REC_PORT}`);
});

