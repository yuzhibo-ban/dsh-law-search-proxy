/**
 * lib/upstreams.js — 多上游池：选择、失败回退、模型聚合
 *
 * 设计要点：
 *   - 上游按 weight 降序排列，请求失败（网络错误 / 5xx / 429）自动切下一个
 *   - 4xx（如 400）保留"自动降级重试一次"的能力：先原样重试一次，仍失败才切换上游
 *   - 全程不写任何配置文件，只读探测
 */

'use strict';

const http = require('http');
const https = require('https');
const { URL } = require('url');

const state = {
  upstreams: [],
  // 每个上游的运行时健康度：index -> { ok, fail, lastErr, lastOkAt, models }
  health: new Map(),
};

function init(list) {
  state.upstreams = Array.isArray(list) ? list.slice() : [];
  for (let i = 0; i < state.upstreams.length; i += 1) {
    if (!state.health.has(i)) state.health.set(i, { ok: 0, fail: 0, lastErr: '', lastOkAt: 0, models: null });
  }
  return state.upstreams;
}

function all() { return state.upstreams; }
function count() { return state.upstreams.length; }

function markOk(i) {
  const h = state.health.get(i) || {};
  h.ok = (h.ok || 0) + 1;
  h.lastOkAt = Date.now();
  h.lastErr = '';
  state.health.set(i, h);
}
function markFail(i, err) {
  const h = state.health.get(i) || {};
  h.fail = (h.fail || 0) + 1;
  h.lastErr = String(err || '').slice(0, 200);
  state.health.set(i, h);
}

/** 按 URL/host 定位上游下标（主链路单上游转发时也能量化健康度，供 /health 使用） */
function indexOfUrl(urlLike) {
  const target = String(urlLike || '');
  if (!target) return 0;
  let host = '';
  try { host = new URL(target).host; } catch (e) { host = ''; }
  const list = state.upstreams;
  for (let i = 0; i < list.length; i += 1) {
    const base = String((list[i] && list[i].baseUrl) || '');
    if (!base) continue;
    if (base === target || (host && base.indexOf(host) !== -1)) return i;
  }
  return 0;
}

/** 记录一次主链路转发的成功/失败（外部工具使用，避免健康度恒为 0） */
function report(urlLike, ok, err) {
  const i = indexOfUrl(urlLike);
  if (ok) markOk(i); else markFail(i, err);
  return i;
}

/** 探活摘要（供 /health 使用，不含任何密钥） */
function summary() {
  return state.upstreams.map((u, i) => {
    const h = state.health.get(i) || {};
    return {
      name: u.name,
      baseUrl: u.baseUrl,
      model: u.model || null,
      weight: u.weight,
      ok: h.ok || 0,
      fail: h.fail || 0,
      lastOkAt: h.lastOkAt || 0,
      lastErr: h.lastErr || '',
      hasKey: !!u.apiKey,
    };
  });
}

function redactUrl(u) {
  try {
    const p = new URL(u);
    p.username = '';
    p.password = '';
    return p.toString();
  } catch (e) { return String(u); }
}

function requestOnce(target, payload, opts) {
  const o = opts || {};
  const url = new URL(target.chatUrl || target.baseUrl + '/chat/completions');
  const isHttps = url.protocol === 'https:';
  const lib = isHttps ? https : http;

  const bodyStr = typeof payload === 'string' ? payload : JSON.stringify(payload);
  const headers = Object.assign({
    'content-type': 'application/json',
    'content-length': Buffer.byteLength(bodyStr),
  }, o.headers || {});

  const key = target.apiKey || '';
  if (key) headers.authorization = 'Bearer ' + key;

  return new Promise((resolve) => {
    const req = lib.request(url, { method: 'POST', headers }, (res) => {
      const chunks = [];
      res.on('data', (d) => chunks.push(d));
      res.on('end', () => {
        resolve({
          status: res.statusCode || 0,
          headers: res.headers,
          body: Buffer.concat(chunks),
        });
      });
    });
    req.setTimeout(Number(o.timeoutMs) || 180000, () => {
      req.destroy(new Error('upstream timeout'));
    });
    req.on('error', (e) => resolve({ status: 0, error: e.message, body: Buffer.alloc(0) }));
    req.end(bodyStr);
  });
}

function isRetryableStatus(s) {
  return s === 0 || s === 408 || s === 425 || s === 429 || (s >= 500 && s <= 599);
}

/**
 * 带回退的聊天转发。
 * @param {object} payload        OpenAI 兼容请求体
 * @param {object} opts           { headers, timeoutMs, onAttempt }
 * @returns {Promise<{status, body, upstream, attempts}>}
 */
async function chat(payload, opts) {
  const o = opts || {};
  const errors = [];
  const total = state.upstreams.length;
  if (!total) return { status: 503, error: 'no_upstream_configured', attempts: [] };

  for (let i = 0; i < total; i += 1) {
    const target = state.upstreams[i];
    // 每个上游最多 2 次：首次 + 400 类降级重试 1 次
    for (let attempt = 0; attempt < 2; attempt += 1) {
      if (typeof o.onAttempt === 'function') {
        try { o.onAttempt({ index: i, name: target.name, attempt }); } catch (e) { /* noop */ }
      }
      const res = await requestOnce(target, payload, o);
      const st = res.status || 0;

      if (st === 200) {
        markOk(i);
        return { status: 200, body: res.body, upstream: target, attempts: errors.concat([{ name: target.name, status: 200 }]) };
      }

      errors.push({ name: target.name, status: st, error: res.error || '' });
      markFail(i, res.error || ('http_' + st));

      // 非可重试（如 401 认证失败）：直接换下一个上游
      if (!isRetryableStatus(st) && st !== 400) break;
      if (st === 400 && attempt === 0) continue;   // 400 → 原样重试一次
      break;
    }
  }

  const last = errors[errors.length - 1] || {};
  return { status: last.status || 502, error: last.error || 'all_upstreams_failed', attempts: errors };
}

/** GET {baseUrl}/models —— 只读探测，失败不写状态 */
function probeModels(target, timeoutMs) {
  const url = new URL(String(target.baseUrl).replace(/\/+$/, '') + '/models');
  const isHttps = url.protocol === 'https:';
  const lib = isHttps ? https : http;
  const headers = { accept: 'application/json' };
  if (target.apiKey) headers.authorization = 'Bearer ' + target.apiKey;

  return new Promise((resolve) => {
    const req = lib.request(url, { method: 'GET', headers }, (res) => {
      const chunks = [];
      res.on('data', (d) => chunks.push(d));
      res.on('end', () => {
        const text = Buffer.concat(chunks).toString('utf8');
        let models = [];
        if ((res.statusCode || 0) === 200) {
          try {
            const j = JSON.parse(text);
            const arr = Array.isArray(j) ? j : (j.data || j.models || []);
            models = arr.map((m) => (typeof m === 'string' ? { id: m } : { id: m.id || m.name || '', owned_by: m.owned_by || '' }))
              .filter((m) => m.id);
          } catch (e) { /* 非 JSON，视为不可解析 */ }
        }
        resolve({ status: res.statusCode || 0, models, raw_head: text.slice(0, 200) });
      });
    });
    req.setTimeout(Number(timeoutMs) || 6000, () => req.destroy(new Error('models probe timeout')));
    req.on('error', (e) => resolve({ status: 0, models: [], error: e.message }));
    req.end();
  });
}

/** 聚合所有上游的模型列表（并发，失败降级为标记而非报错） */
async function listModels(timeoutMs) {
  const results = await Promise.all(state.upstreams.map((u) => probeModels(u, timeoutMs)));
  const merged = new Map();
  const sources = [];

  results.forEach((r, i) => {
    const u = state.upstreams[i];
    if (r.models && r.models.length) {
      state.health.set(i, Object.assign(state.health.get(i) || {}, { models: r.models.map((m) => m.id) }));
    }
    sources.push({
      upstream: u.name,
      baseUrl: u.baseUrl,
      status: r.status || 0,
      count: (r.models || []).length,
      degraded: !(r.models && r.models.length),
      error: r.error || (r.models && r.models.length ? '' : 'unavailable'),
    });
    for (const m of (r.models || [])) {
      const prev = merged.get(m.id);
      if (prev) { if (!prev.upstreams.includes(u.name)) prev.upstreams.push(u.name); }
      else merged.set(m.id, { id: m.id, object: 'model', owned_by: m.owned_by || '', upstreams: [u.name] });
    }
  });

  const degraded = sources.every((s) => s.degraded);
  return { object: 'list', data: Array.from(merged.values()), sources, degraded };
}

module.exports = { init, all, count, summary, chat, listModels, redactUrl, state, markOk, markFail, indexOfUrl, report };
