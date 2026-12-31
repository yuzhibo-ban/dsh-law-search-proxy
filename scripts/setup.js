// scripts/setup.js — 交互式生成 / 更新 .env
// 用法：npm run setup
// 设计：只问必要项；全部可直接回车走默认值；已存在的 .env 会被读取并保留未修改的键。
'use strict';

const fs = require('fs');
const path = require('path');
const readline = require('readline');

const ROOT = path.resolve(__dirname, '..');
const ENV_PATH = path.join(ROOT, '.env');

function parseEnv(text) {
  const out = {};
  for (const line of String(text || '').split(/\r?\n/)) {
    if (!line || /^\s*#/.test(line)) continue;
    const m = line.match(/^\s*([A-Za-z0-9_]+)\s*=\s*(.*)$/);
    if (m) out[m[1]] = m[2].trim().replace(/^["']|["']$/g, '');
  }
  return out;
}

function maskKey(k) {
  const s = String(k || '');
  if (!s) return '';
  if (s.length <= 8) return '****';
  return s.slice(0, 4) + '****' + s.slice(-2);
}

const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
function ask(question, def) {
  return new Promise((resolve) => {
    const suffix = def ? ' [' + def + ']' : '';
    rl.question(question + suffix + ': ', (a) => resolve(String(a || '').trim() || def || ''));
  });
}

(async () => {
  const exists = fs.existsSync(ENV_PATH);
  const cur = exists ? parseEnv(fs.readFileSync(ENV_PATH, 'utf8')) : {};

  console.log('');
  console.log('=== DSH Search Proxy 通用版 · 配置向导 ===');
  console.log(exists ? '检测到已有 .env，将基于它更新（直接回车=保留原值）' : '未检测到 .env，将新建（直接回车=使用默认值）');
  console.log('高级项可以一路回车跳过。' + '\n');

  const host = await ask('监听地址（本机 127.0.0.1 / 容器 0.0.0.0）', cur.HOST || '127.0.0.1');
  const port = await ask('端口', cur.PORT || '8080');
  console.log('');
  console.log('上游：任意 OpenAI 兼容服务。留空则使用本地 http://127.0.0.1:11434/v1（Ollama）');
  const base = await ask('上游 Base URL（例 https://api.deepseek.com/v1）', cur.UPSTREAM_BASE_URL || '');
  const keyHint = cur.UPSTREAM_API_KEY ? '保留 ' + maskKey(cur.UPSTREAM_API_KEY) + '，回车不修改' : '留空则透传客户端自带 Key';
  const keyIn = await ask('上游 API Key（' + keyHint + '）', '');
  const apiKey = keyIn || cur.UPSTREAM_API_KEY || '';
  const model = await ask('默认模型名（可留空，交给上游决定）', cur.UPSTREAM_MODEL || '');
  console.log('');
  const toolMode = await ask('工具策略 lean / docs / passthrough', cur.TOOL_MODE || 'docs');
  const statute = await ask('法条库 API 地址（可留空，未配置自动降级为通用网页检索）', cur.STATUTE_API_ENDPOINT || '');
  const statuteKey = await ask('法条库 API Key（可留空）', cur.STATUTE_API_KEY ? maskKey(cur.STATUTE_API_KEY) : '');
  console.log('');
  const dataDir = await ask('数据目录', cur.DATA_DIR || './data');
  const logDir = await ask('日志目录', cur.LOG_DIR || './logs');
  const logLevel = await ask('日志级别 debug / info / warn / error', cur.LOG_LEVEL || 'info');

  const merged = Object.assign({}, cur, {
    HOST: host,
    PORT: port,
    UPSTREAM_BASE_URL: base,
    UPSTREAM_API_KEY: apiKey,
    UPSTREAM_MODEL: model,
    TOOL_MODE: toolMode,
    STATUTE_API_ENDPOINT: statute,
    STATUTE_API_KEY: statuteKey || cur.STATUTE_API_KEY || '',
    DATA_DIR: dataDir,
    LOG_DIR: logDir,
    LOG_LEVEL: logLevel,
  });

  const order = [
    'HOST', 'PORT', 'UPSTREAM_BASE_URL', 'UPSTREAM_API_KEY', 'UPSTREAM_MODEL',
    'TOOL_MODE', 'STATUTE_API_ENDPOINT', 'STATUTE_API_KEY',
    'DATA_DIR', 'LOG_DIR', 'LOG_LEVEL',
  ];
  const lines = [
    '# 由 npm run setup 生成（' + new Date().toISOString() + '）',
    '# 本文件包含密钥，已在 .gitignore 中排除，请勿提交',
  ];
  for (const k of order) {
    if (merged[k] === undefined) continue;
    lines.push(k + '=' + merged[k]);
  }
  for (const k of Object.keys(merged)) {
    if (order.includes(k)) continue;
    lines.push(k + '=' + merged[k]);
  }

  fs.writeFileSync(ENV_PATH, lines.join('\n') + '\n', 'utf8');
  rl.close();

  console.log('');
  console.log('已写入 ' + ENV_PATH);
  console.log('上游: ' + (merged.UPSTREAM_BASE_URL || 'http://127.0.0.1:11434/v1  (本地默认)'));
  console.log('Key : ' + (merged.UPSTREAM_API_KEY ? maskKey(merged.UPSTREAM_API_KEY) : '(未设置，透传客户端 Key)'));
  console.log('');
  console.log('下一步:');
  console.log('  1) 启动   npm start        (Windows 也可双击 start.bat)');
  console.log('  2) 自检   npm run verify');
  console.log('  3) 客户端 Base URL: http://' + (host === '0.0.0.0' ? '127.0.0.1' : host) + ':' + port + '/v1');
  console.log('');
})().catch((e) => {
  console.error('setup 失败: ' + ((e && e.message) || e));
  process.exitCode = 1;
});
