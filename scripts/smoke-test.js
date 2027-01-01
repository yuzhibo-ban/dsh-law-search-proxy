#!/usr/bin/env node
/**
 * smoke-test.js — 通用版最小冒烟测试（无外部依赖、无网络、可在 CI 运行）
 *
 * 覆盖：
 *  1. 语法检查（node --check 各模块）
 *  2. 启动校验：非法端口 → 明确报错退出（非静默空跑）
 *  3. 正常启动：GET /health 200 且 JSON 结构完整
 *  4. GET /v1/models：上游不可达时返回 degraded=true 而非 500
 *  5. 工具策略：lean 剥离 tools / docs 白名单保留
 *  6. 日志脱敏：写入日志的内容不含 data URI / 长 Base64
 *
 * 用法：node scripts/smoke-test.js
 */
'use strict';

const { spawn, spawnSync } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');
const http = require('http');

const ROOT = path.resolve(__dirname, '..');
const PORT = Number(process.env.SMOKE_PORT || 18811);
const MOCK_PORT = PORT + 1;

let failures = 0;
function ok(name, cond, extra) {
  console.log(`${cond ? 'PASS' : 'FAIL'}  ${name}${extra ? '  — ' + extra : ''}`);
  if (!cond) failures += 1;
}

// ── 1. 语法检查 ───────────────────────────────────────────────────────────
const syntaxTargets = ['dsh-search-proxy.js', 'lib/env.js', 'lib/strategies.js', 'lib/upstreams.js', 'lib/adapters.js', 'lib/guiding-cases-offline.js', 'scripts/scan-secrets.js', 'scripts/build-guiding-cases-db.js', 'scripts/fill-guiding-cases-missing.js', 'scripts/build-spp-guiding-cases-db.js', 'scripts/fix-spp-titles.js', 'scripts/fill-spp-missing.js'];
for (const t of syntaxTargets) {
  const r = spawnSync(process.execPath, ['--check', path.join(ROOT, t)], { encoding: 'utf8' });
  ok('node --check ' + t, r.status === 0, (r.stderr || '').split('\n')[0]);
}

// ── 2. 启动校验：非法端口 ─────────────────────────────────────────────────
{
  const r = spawnSync(process.execPath, [path.join(ROOT, 'dsh-search-proxy.js')], {
    encoding: 'utf8',
    timeout: 20000,
    env: Object.assign({}, process.env, { PORT: '99999', UPSTREAMS: '', DATA_DIR: fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-smoke-')) }),
  });
  const out = (r.stdout || '') + (r.stderr || '');
  ok('非法端口触发启动校验并退出', /启动配置校验失败|FATAL/.test(out), r.status === 0 ? 'exit=0' : 'exit=' + r.status);
}

// ── 3/4/5. 正常启动 + 接口 + 策略 ─────────────────────────────────────────
function request(port, pathName, options) {
  return new Promise((resolve) => {
    const req = http.request({ host: '127.0.0.1', port, path: pathName, method: (options && options.method) || 'GET', headers: (options && options.headers) || {} }, (res) => {
      const chunks = [];
      res.on('data', (d) => chunks.push(d));
      res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString('utf8') }));
    });
    req.on('error', (e) => resolve({ status: 0, body: '', error: e.message }));
    if (options && options.body) req.write(options.body);
    req.end();
  });
}

function startMock(port, received) {
  return http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (d) => chunks.push(d));
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      let parsed = null;
      try { parsed = JSON.parse(raw); } catch (e) { /* ignore */ }
      received.push({ url: req.url, raw, tools: parsed && parsed.tools ? parsed.tools.map((t) => (t.function && t.function.name) || t.name) : null });
      if (/\/models/.test(req.url)) {
        res.writeHead(200, { 'content-type': 'application/json' });
        return res.end(JSON.stringify({ object: 'list', data: [{ id: 'smoke-model' }] }));
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ id: 'x', object: 'chat.completion', choices: [{ index: 0, message: { role: 'assistant', content: 'SMOKE' }, finish_reason: 'stop' }] }));
    });
  }).listen(port, '127.0.0.1');
}

function startProxy(mode, extraEnv) {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-smoke-'));
  const env = Object.assign({}, process.env, {
    PORT: String(PORT),
    HOST: '127.0.0.1',
    DATA_DIR: dataDir,
    LOG_DIR: path.join(dataDir, 'logs'),
    UPSTREAM_BASE_URL: 'http://127.0.0.1:' + MOCK_PORT + '/v1',
    UPSTREAM_API_KEY: 'sk-fake-smoke-key',
    TOOL_MODE: mode,
  }, extraEnv || {});
  const child = spawn(process.execPath, [path.join(ROOT, 'dsh-search-proxy.js')], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  let stderr = '';
  child.stderr.on('data', (d) => { stderr += String(d); });
  return { child, dataDir, getStderr: () => stderr };
}

async function waitHealth(tries) {
  for (let i = 0; i < (tries || 40); i += 1) {
    const r = await request(PORT, '/health');
    if (r.status === 200) return r;
    await new Promise((res) => setTimeout(res, 250));
  }
  return { status: 0, body: '' };
}

(async () => {
  const received = [];
  const mock = startMock(MOCK_PORT, received);

  // docs 模式
  let ctx = startProxy('docs');
  let health = await waitHealth();
  ok('GET /health 返回 200', health.status === 200);
  let parsedHealth = null;
  try { parsedHealth = JSON.parse(health.body); } catch (e) { /* ignore */ }
  ok('/health 为 JSON 且含 status/uptime/version/upstreams/cache', !!parsedHealth && ['status', 'uptime', 'version', 'upstreams', 'cache'].every((k) => k in parsedHealth));
  ok('/health.strategy 反映 docs 白名单', !!parsedHealth && parsedHealth.strategy && parsedHealth.strategy.toolMode === 'whitelist');

  const models = await request(PORT, '/v1/models');
  ok('GET /v1/models 返回 200', models.status === 200);
  let parsedModels = null;
  try { parsedModels = JSON.parse(models.body); } catch (e) { /* ignore */ }
  ok('/v1/models 聚合到上游模型', !!parsedModels && Array.isArray(parsedModels.data) && parsedModels.data.length >= 1);

  received.length = 0;
  const docsPayload = JSON.stringify({
    model: 'smoke',
    messages: [{ role: 'user', content: '整理文档' }],
    tools: [{ type: 'function', function: { name: 'run_python' } }, { type: 'function', function: { name: 'evil_tool' } }],
  });
  const docsChat = await request(PORT, '/v1/chat/completions', { method: 'POST', headers: { 'content-type': 'application/json' }, body: docsPayload });
  ok('docs 模式对话返回 200', docsChat.status === 200, 'status=' + docsChat.status);
  const docsUp = received.filter((r) => /chat\/completions/.test(r.url)).pop();
  ok('docs 模式仅放行白名单工具（evil_tool 被剥离）', !!docsUp && Array.isArray(docsUp.tools) && docsUp.tools.includes('run_python') && !docsUp.tools.includes('evil_tool'), docsUp ? JSON.stringify(docsUp.tools) : 'no upstream hit');

  // 脱敏：发含 data URI / 长 Base64 的请求，检查日志
  const b64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8AAAwAB/AF+AvXwAAAAAElFTkSuQmCC';
  await request(PORT, '/v1/chat/completions', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ model: 'smoke', messages: [{ role: 'user', content: 'data:image/png;base64,' + b64 }] }),
  });
  await new Promise((res) => setTimeout(res, 400));
  let logText = '';
  const logDir = path.join(ctx.dataDir, 'logs');
  try {
    for (const f of fs.readdirSync(logDir)) {
      const p = path.join(logDir, f);
      if (fs.statSync(p).isFile()) logText += fs.readFileSync(p, 'utf8');
    }
  } catch (e) { /* 无日志目录时跳过内容判断 */ }
  ok('日志脱敏：无 Base64/data URI 落盘', !logText.includes(b64) && !/data:image\/png;base64/.test(logText));
  ctx.child.kill();

  // lean 模式
  await new Promise((res) => setTimeout(res, 400));
  ctx = startProxy('lean');
  health = await waitHealth();
  ok('lean 模式 /health 200', health.status === 200);
  try { parsedHealth = JSON.parse(health.body); } catch (e) { parsedHealth = null; }
  ok('lean 策略为 strip 且上限为 0', !!parsedHealth && parsedHealth.strategy && parsedHealth.strategy.toolMode === 'strip' && parsedHealth.strategy.maxRounds === 0);

  received.length = 0;
  await request(PORT, '/v1/chat/completions', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ model: 'smoke', messages: [{ role: 'user', content: '整理文档' }], tools: [{ type: 'function', function: { name: 'run_python' } }] }),
  });
  const leanUp = received.filter((r) => /chat\/completions/.test(r.url)).pop();
  ok('lean 模式剥离全部工具', !!leanUp && leanUp.tools === null, leanUp ? JSON.stringify(leanUp.tools) : 'no upstream hit');
  ctx.child.kill();

  // 上游不可达 → /v1/models 应降级而非崩溃
  await new Promise((res) => setTimeout(res, 400));
  ctx = startProxy('docs', { UPSTREAM_BASE_URL: 'http://127.0.0.1:' + (MOCK_PORT + 7) + '/v1' });
  health = await waitHealth();
  ok('上游不可达时仍可启动 /health', health.status === 200);
  const deadModels = await request(PORT, '/v1/models');
  let deadParsed = null;
  try { deadParsed = JSON.parse(deadModels.body); } catch (e) { /* ignore */ }
  ok('/v1/models 上游不可达时返回 degraded=true', deadModels.status === 200 && !!deadParsed && deadParsed.degraded === true);
  ctx.child.kill();

  mock.close();
  await new Promise((res) => setTimeout(res, 300));

  console.log('\n' + (failures ? `FAILED: ${failures} 项未通过` : 'ALL CHECKS PASSED'));
  process.exit(failures ? 1 : 0);
})();
