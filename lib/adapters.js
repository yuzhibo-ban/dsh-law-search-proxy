/**
 * lib/adapters.js — 检索数据源插件化
 *
 * 统一接口：
 *   search(query, opts) -> Promise<Array<{ title, snippet, url, confidence, source }>>
 *
 * 内置适配器：
 *   - generic-web : 通用网页搜索（默认走 Bing/360 的 HTML 结果页，零 key；也可配置 SEARCH_PROVIDER=api 走 JSON API）
 *   - statute     : 法条库（endpoint 可配置；未配置时自动降级，不报错）
 *
 * 注册扩展：
 *   register('my-source', { search })
 */

'use strict';

const https = require('https');
const http = require('http');
const { URL } = require('url');

const registry = new Map();
const state = { lastProvider: '', degradedSources: new Set(), calls: 0, errors: 0 };

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

function register(name, adapter) {
  if (!name || !adapter || typeof adapter.search !== 'function') {
    throw new Error('适配器必须提供 search(query, opts) 方法');
  }
  registry.set(String(name), adapter);
  return registry.size;
}

function listAdapters() {
  return Array.from(registry.keys()).map((n) => ({ name: n, enabled: !state.degradedSources.has(n) }));
}

function httpGet(urlStr, opts) {
  const o = opts || {};
  const url = new URL(urlStr);
  const lib = url.protocol === 'https:' ? https : http;
  const headers = Object.assign({
    'user-agent': UA,
    accept: 'text/html,application/json;q=0.9,*/*;q=0.8',
    'accept-language': 'zh-CN,zh;q=0.9,en;q=0.8',
  }, o.headers || {});

  return new Promise((resolve) => {
    const req = lib.request(url, { method: 'GET', headers }, (res) => {
      const chunks = [];
      res.on('data', (d) => chunks.push(d));
      res.on('end', () => resolve({ status: res.statusCode || 0, text: Buffer.concat(chunks).toString('utf8') }));
    });
    req.setTimeout(Number(o.timeoutMs) || 8000, () => req.destroy(new Error('search timeout')));
    req.on('error', (e) => resolve({ status: 0, text: '', error: e.message }));
    req.end();
  });
}

function stripTags(s) {
  return String(s || '').replace(/<[^>]+>/g, '').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&nbsp;/g, ' ').replace(/\s+/g, ' ').trim();
}

function confidenceOf(title, snippet, query, authoritative) {
  const q = String(query || '');
  const terms = q.split(/[\s,，、]+/).filter((t) => t.length >= 2).slice(0, 6);
  const hay = (title + ' ' + snippet).toLowerCase();
  let hit = 0;
  for (const t of terms) if (hay.includes(t.toLowerCase())) hit += 1;
  let score = terms.length ? hit / terms.length : 0.5;
  if (authoritative) score = Math.min(1, score + 0.3);
  return Math.round(score * 100) / 100;
}

// ── 通用网页搜索（HTML 结果页解析，零依赖）───────────────────────────────
const genericWeb = {
  name: 'generic-web',
  async search(query, opts) {
    const o = opts || {};
    const topN = Math.max(1, Math.min(10, Number(o.topN) || 5));
    const engine = String(process.env.SEARCH_ENGINE || 'bing').toLowerCase();
    const base = engine === '360' ? 'https://www.so.com/s?q=' : 'https://www.bing.com/search?q=';
    const url = base + encodeURIComponent(query);
    const res = await httpGet(url, { timeoutMs: Number(process.env.FETCH_TIMEOUT_MS) || 8000 });
    state.calls += 1;
    if (!res.text) { state.errors += 1; return []; }

    const out = [];
    const html = res.text;
    // Bing: <li class="b_algo"> ... <h2><a href="...">title</a></h2> ... <p>snippet</p>
    const blocks = html.split(/<li class="b_algo"/i).slice(1);
    if (blocks.length) {
      for (const b of blocks.slice(0, topN)) {
        const mLink = b.match(/<h2[^>]*>[\s\S]*?<a[^>]+href="([^"]+)"[^>]*>([\s\S]*?)<\/a>/i);
        if (!mLink) continue;
        const mSnip = b.match(/<p[^>]*>([\s\S]*?)<\/p>/i);
        out.push({
          title: stripTags(mLink[2]),
          snippet: stripTags(mSnip ? mSnip[1] : '').slice(0, Number(process.env.SLICE_MAX_CHARS) || 500),
          url: mLink[1],
          confidence: 0,
          source: 'web:' + engine,
        });
      }
    }
    if (!out.length) {
      // 360 / 通用兜底：抓 <a> + 邻近文本
      const re = /<a[^>]+href="(https?:\/\/[^"]+)"[^>]*>([\s\S]{4,120}?)<\/a>/gi;
      let m;
      while ((m = re.exec(html)) && out.length < topN) {
        const title = stripTags(m[2]);
        if (!title || title.length < 4) continue;
        if (/bing\.com|microsoft\.com|so\.com/i.test(m[1])) continue;
        out.push({ title, snippet: '', url: m[1], confidence: 0, source: 'web:' + engine });
      }
    }
    return out.map((r) => Object.assign(r, { confidence: confidenceOf(r.title, r.snippet, query, false) }));
  },
};

// ── 法条库适配器（endpoint 可配置；未配置即降级）──────────────────────────
const statute = {
  name: 'statute',
  enabled() {
    return !!String(process.env.STATUTE_API_ENDPOINT || '').trim();
  },
  async search(query, opts) {
    const endpoint = String(process.env.STATUTE_API_ENDPOINT || '').trim();
    if (!endpoint) { state.degradedSources.add('statute'); return []; }
    const o = opts || {};
    const topN = Math.max(1, Math.min(10, Number(o.topN) || 5));
    const key = String(process.env.STATUTE_API_KEY || '').trim();
    const sep = endpoint.includes('?') ? '&' : '?';
    const url = endpoint + sep + 'q=' + encodeURIComponent(query) + '&limit=' + topN;
    const headers = key ? { authorization: 'Bearer ' + key } : {};
    const res = await httpGet(url, { timeoutMs: Number(process.env.FETCH_TIMEOUT_MS) || 8000, headers });
    if (res.status !== 200 || !res.text) { state.degradedSources.add('statute'); return []; }
    let arr = [];
    try {
      const j = JSON.parse(res.text);
      arr = Array.isArray(j) ? j : (j.data || j.results || j.items || []);
    } catch (e) { state.degradedSources.add('statute'); return []; }
    return arr.slice(0, topN).map((it) => ({
      title: String(it.title || it.name || it.law || ''),
      snippet: String(it.snippet || it.content || it.text || '').slice(0, Number(process.env.SLICE_MAX_CHARS) || 500),
      url: String(it.url || it.link || ''),
      confidence: confidenceOf(String(it.title || ''), String(it.snippet || it.content || ''), query, true),
      source: 'statute',
    }));
  },
};

/**
 * 聚合检索：按 SEARCH_PROVIDER 顺序调用，合并去重。
 * 未配置的源自动跳过并标记 degraded，绝不抛错。
 */
async function search(query, opts) {
  const o = opts || {};
  const provider = String(o.provider || process.env.SEARCH_PROVIDER || 'generic-web,statute');
  state.lastProvider = provider;
  const names = provider.split(',').map((s) => s.trim()).filter(Boolean);
  const merged = [];
  const seen = new Set();
  const used = [];

  for (const name of names) {
    const ad = registry.get(name);
    if (!ad) continue;
    if (typeof ad.enabled === 'function' && !ad.enabled()) {
      state.degradedSources.add(name);
      used.push({ name, count: 0, degraded: true, reason: 'not_configured' });
      continue;
    }
    let rows = [];
    try {
      rows = await ad.search(query, o);
    } catch (e) {
      state.errors += 1;
      state.degradedSources.add(name);
      used.push({ name, count: 0, degraded: true, reason: e.message });
      continue;
    }
    state.degradedSources.delete(name);
    let added = 0;
    for (const r of (rows || [])) {
      const k = (r.url || r.title || '').toLowerCase();
      if (!k || seen.has(k)) continue;
      seen.add(k);
      merged.push(r);
      added += 1;
    }
    used.push({ name, count: added, degraded: false });
  }

  const minConf = Number(process.env.REJECT_LOW_CONFIDENCE);
  const filtered = Number.isFinite(minConf) && minConf > 0
    ? merged.filter((r) => Number(r.confidence) >= minConf)
    : merged;

  return { results: filtered.slice(0, Number(o.topN) || 10), sources: used, degraded: used.length > 0 && used.every((u) => u.degraded) };
}

function diagnostics() {
  return {
    provider: String(process.env.SEARCH_PROVIDER || 'generic-web,statute'),
    adapters: listAdapters(),
    statuteConfigured: !!String(process.env.STATUTE_API_ENDPOINT || '').trim(),
    degraded: Array.from(state.degradedSources),
    calls: state.calls,
    errors: state.errors,
  };
}

register('generic-web', genericWeb);
register('statute', statute);

module.exports = { register, search, listAdapters, diagnostics, registry };
