#!/usr/bin/env node
// scripts/verify.js — 一键自检：/health、/v1/models、最小 chat 请求
// 用法：
//   npm run verify              检查已在运行的实例（端口取 .env 的 PORT）
//   npm run verify -- --mock    自动拉起 mock 上游 + 临时实例（默认端口 18799），跑完退出
// 说明：全程只打印脱敏信息，不输出任何真实 Key。
'use strict';

const fs = require('fs');
const path = require('path');
const http = require('http');
const { spawn } = require('child_process');

const ROOT = path.resolve(__dirname, '..');
const USE_MOCK = process.argv.includes('--mock');
const MOCK_PORT = 18798;
const MOCK_PROXY_PORT = 18799;

function parseEnv(file) {
  const out = {};
  if (!fs.existsSync(file)) return out;
  for (const line of fs.readFileSync(file, 'utf8').split(/\r?\n/)) {
    if (!line || /^\s*#/.test(line)) continue;
    const m = line.match(/^\s*([A-Za-z0-9_]+)\s*=\s*(.*)$/);
    if (m) out[m[1]] = m[2].trim().replace(/^["']|["']$/g, '');
  }
  return out;
}

const env = parseEnv(path.join(ROOT, '.env'));
const PORT = USE_MOCK ? MOCK_PROXY_PORT : (env.PORT || '8080');
const HOST = '127.0.0.1';
const MODEL = env.UPSTREAM_MODEL || 'mock-model-a';

function maskKey(k) {
  const s = String(k || '');
  if (!s) return '(未设置)';
  if (s.length <= 8) return '****';
  return s.slice(0, 4) + '****' + s.slice(-2);
}

function req(method, urlPath, body, timeoutMs) {
  return new Promise((resolve) => {
    const data = body ? JSON.stringify(body) : null;
    const r = http.request({
      host: HOST, port: PORT, path: urlPath, method,
      headers: Object.assign(
        { 'content-type': 'application/json' },
        data ? { 'content-length': Buffer.byteLength(data) } : {},
        { authorization: 'Bearer sk-verify-placeholder' },
      ),
      timeout: timeoutMs || 15000,
    }, (res) => {
      let buf = '';
      res.on('data', (c) => { buf += c; });
      res.on('end', () => {
        let parsed = null;
        try { parsed = JSON.parse(buf); } catch (e) { parsed = null; }
        resolve({ status: res.statusCode, raw: buf, json: parsed });
      });
    });
    r.on('error', (e) => resolve({ status: 0, raw: '', error: e && (e.code || e.message) }));
    r.on('timeout', () => { r.destroy(new Error('timeout')); });
    if (data) r.write(data);
    r.end();
  });
}

function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }

async function waitReady(maxMs) {
  const t0 = Date.now();
  while (Date.now() - t0 < maxMs) {
    const r = await req('GET', '/health', null, 3000);
    if (r.status === 200) return true;
    await sleep(400);
  }
  return false;
}

function startMockUpstream() {
  return new Promise((resolve) => {
    const srv = http.createServer((rq, rs) => {
      let buf = '';
      rq.on('data', (c) => { buf += c; });
      rq.on('end', () => {
        if (rq.method === 'GET' && rq.url.indexOf('/models') === 0) {
          rs.writeHead(200, { 'content-type': 'application/json' });
          rs.end(JSON.stringify({ object: 'list', data: [{ id: 'mock-model-a', object: 'model' }] }));
          return;
        }
        if (rq.method === 'POST' && rq.url.indexOf('/chat/completions') !== -1) {
          rs.writeHead(200, { 'content-type': 'application/json' });
          rs.end(JSON.stringify({
            id: 'chatcmpl-verify', object: 'chat.completion', created: Math.floor(Date.now() / 1000),
            model: 'mock-model-a',
            choices: [{ index: 0, message: { role: 'assistant', content: 'VERIFY_OK' }, finish_reason: 'stop' }],
            usage: { prompt_tokens: 2, completion_tokens: 2, total_tokens: 4 },
          }));
          return;
        }
        rs.writeHead(404, { 'content-type': 'application/json' });
        rs.end('{"error":"not_found"}');
      });
    });
    srv.listen(MOCK_PORT, '127.0.0.1', () => resolve(srv));
  });
}

(async () => {
  const results = [];
  const add = (name, ok, detail) => {
    results.push({ name, ok: !!ok, detail: String(detail || '') });
    console.log((ok ? 'PASS' : 'FAIL') + '  ' + name + (detail ? '  —  ' + detail : ''));
  };

  console.log('=== DSH Search Proxy 自检 ===');
  console.log('目标: http://' + HOST + ':' + PORT + '   模式: ' + (USE_MOCK ? 'mock' : '直连已运行实例'));
  console.log('上游 Key（脱敏）: ' + maskKey(env.UPSTREAM_API_KEY));
  console.log('');

  let mockSrv = null;
  let child = null;

  if (USE_MOCK) {
    mockSrv = await startMockUpstream();
    child = spawn(process.execPath, [path.join(ROOT, 'dsh-search-proxy.js')], {
      cwd: ROOT,
      env: Object.assign({}, process.env, {
        HOST, PORT: String(MOCK_PROXY_PORT),
        UPSTREAM_BASE_URL: 'http://127.0.0.1:' + MOCK_PORT + '/v1',
        UPSTREAM_API_KEY: 'sk-verify-placeholder',
        UPSTREAM_MODEL: 'mock-model-a',
        DATA_DIR: path.join(ROOT, '.verify-data'),
        LOG_DIR: path.join(ROOT, '.verify-logs'),
        TOOL_MODE: 'docs',
      }),
      stdio: 'ignore',
    });
    const ok = await waitReady(20000);
    if (!ok) {
      add('临时实例启动', false, '20s 内 /health 未就绪');
      try { child.kill(); } catch (e) { }
      try { mockSrv.close(); } catch (e) { }
      process.exit(1);
    }
    add('临时实例启动', true, '端口 ' + MOCK_PROXY_PORT);
  }

  // 1) /health
  const h = await req('GET', '/health');
  const hj = h.json || {};
  add('/health 200', h.status === 200, 'status=' + h.status);
  add('/health.version 存在', !!(hj.version), String(hj.version || ''));
  const upInfo = hj.upstream || {};
  add('/health.upstream 标记存在', upInfo && typeof upInfo.defaultLocal !== 'undefined',
    'defaultLocal=' + upInfo.defaultLocal + ' origin=' + (upInfo.origin || '-'));
  const ups = Array.isArray(hj.upstreams) ? hj.upstreams[0] : null;
  add('/health.upstreams 有健康字段', !!(ups && typeof ups.ok !== 'undefined'),
    ups ? ('name=' + ups.name + ' ok=' + ups.ok + ' fail=' + ups.fail) : '无 upstreams');

  // 2) /v1/models
  const m = await req('GET', '/v1/models');
  const mj = m.json || {};
  add('/v1/models 200', m.status === 200, 'status=' + m.status);
  add('/v1/models 返回模型数组', !!(mj && Array.isArray(mj.data)), 'data.length=' + ((mj && mj.data && mj.data.length) || 0));

  // 3) 最小 chat
  const c = await req('POST', '/v1/chat/completions', {
    model: MODEL,
    messages: [{ role: 'user', content: '你好' }],
    stream: false,
  }, 30000);
  const cj = c.json || {};
  const content = cj && cj.choices && cj.choices[0] && cj.choices[0].message && cj.choices[0].message.content;
  add('POST /v1/chat/completions 200', c.status === 200, 'status=' + c.status);
  add('返回 choices[0].message.content', !!(content), content ? String(content).slice(0, 60) : (c.raw || '').slice(0, 120));

  // 4) chat 之后复检：主链路转发应计入上游健康度（不再恒为 0）
  const h2 = await req('GET', '/health');
  const ups2 = (h2.json && Array.isArray(h2.json.upstreams)) ? h2.json.upstreams[0] : null;
  const counted = !!(ups2 && ((ups2.ok || 0) + (ups2.fail || 0) > 0));
  add('/health.upstreams 已累计转发结果', counted,
    ups2 ? ('name=' + ups2.name + ' ok=' + ups2.ok + ' fail=' + ups2.fail + ' lastErr=' + (ups2.lastErr || '-')) : '无 upstreams');

  if (USE_MOCK) {
    try { child.kill(); } catch (e) { }
    try { mockSrv.close(); } catch (e) { }
    console.log('');
    console.log('临时实例已停止。临时数据目录 .verify-data / .verify-logs 保留，可手动删除。');
  }

  const failed = results.filter((r) => !r.ok);
  console.log('');
  console.log('结果: ' + (results.length - failed.length) + ' PASS / ' + failed.length + ' FAIL');
  console.log(failed.length ? '结论: FAIL' : '结论: PASS');
  process.exit(failed.length ? 1 : 0);
})().catch((e) => {
  console.error('verify 异常: ' + ((e && e.message) || e));
  process.exit(1);
});
