#!/usr/bin/env node
'use strict';
/**
 * NEXUS Live Monitor · zero-dependency static server + demo fallback
 *
 *   node server.js            → http://127.0.0.1:8787
 *   node server.js 9000       → custom port
 *   PORT=9000 node server.js
 *
 * Only serves the static single-file dashboard and /health.
 * /api/* intentionally answers 503 {"demo":true} so the page switches to its
 * built-in synthetic demo data. Point CONFIG.apiUrl / CONFIG.streamUrl in
 * index.html (or reverse-proxy this server) to your own monitoring backend.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');

const PORT = Number(process.env.PORT || process.argv[2] || 8787);
const ROOT = __dirname;
const TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.ico': 'image/x-icon',
  '.md': 'text/markdown; charset=utf-8'
};

const server = http.createServer((req, res) => {
  let u;
  try { u = new URL(req.url || '/', `http://127.0.0.1:${PORT}`); } catch (e) { res.writeHead(400); return res.end('bad request'); }

  if (u.pathname === '/health') {
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    return res.end(JSON.stringify({ ok: true, service: 'nexus-live-monitor' }));
  }
  if (u.pathname === '/api/showcase-data' || u.pathname === '/api/stream') {
    res.writeHead(503, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
    return res.end(JSON.stringify({ ok: false, demo: true, message: 'No backend connected; built-in demo data is used.' }));
  }

  let p;
  try { p = decodeURIComponent(u.pathname); } catch (e) { res.writeHead(400); return res.end('bad request'); }
  if (p === '/' || p === '') p = '/index.html';
  const target = path.normalize(path.join(ROOT, p));
  if (target !== ROOT && !target.startsWith(ROOT + path.sep)) {
    res.writeHead(403, { 'content-type': 'text/plain; charset=utf-8' });
    return res.end('forbidden');
  }
  fs.stat(target, (err, st) => {
    if (err || !st.isFile()) {
      res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
      return res.end('Not found');
    }
    res.writeHead(200, {
      'content-type': TYPES[path.extname(target).toLowerCase()] || 'application/octet-stream',
      'cache-control': 'no-cache'
    });
    fs.createReadStream(target).pipe(res);
  });
});

server.on('error', (e) => {
  if (e && e.code === 'EADDRINUSE') {
    console.error(`[nexus] port ${PORT} is already in use. Try: node server.js 8788`);
  } else {
    console.error('[nexus] server error:', e && e.message ? e.message : e);
  }
  process.exit(1);
});

server.listen(PORT, '127.0.0.1', () => {
  console.log('');
  console.log('  NEXUS // LIVE MONITOR');
  console.log(`  → http://127.0.0.1:${PORT}/`);
  console.log('  built-in demo data is generated in the browser; edit CONFIG at the top of index.html to connect real data');
  console.log('');
});
