#!/usr/bin/env node
// scripts/client-config.js — 输出各客户端的占位配置（不读取、不打印任何真实 Key）
// 用法：
//   node scripts/client-config.js                    列出全部客户端
//   node scripts/client-config.js --client=cherry-studio
//   node scripts/client-config.js --client=chatbox
//   node scripts/client-config.js --client=openwebui
//   node scripts/client-config.js --client=dsh
'use strict';

const fs = require('fs');
const path = require('path');

const ROOT = path.resolve(__dirname, '..');

function parseEnv(text) {
  const out = {};
  for (const line of String(text || '').split(/\r?\n/)) {
    if (!line || /^\s*#/.test(line)) continue;
    const m = line.match(/^\s*([A-Za-z0-9_]+)\s*=\s*(.*)$/);
    if (m) out[m[1]] = m[2].trim().replace(/^["']|["']$/g, '');
  }
  return out;
}

const env = parseEnv(fs.existsSync(path.join(ROOT, '.env')) ? fs.readFileSync(path.join(ROOT, '.env'), 'utf8') : '');
const host = (env.HOST && env.HOST !== '0.0.0.0') ? env.HOST : '127.0.0.1';
const port = env.PORT || process.env.PORT || '8080';
const baseUrl = 'http://' + host + ':' + port + '/v1';
const model = env.UPSTREAM_MODEL || 'YOUR_MODEL_NAME';

const arg = process.argv.slice(2).find((a) => a.startsWith('--client='));
const client = arg ? arg.split('=')[1].trim() : '';

const blocks = {
  'cherry-studio': [
    '【Cherry Studio】',
    '设置 → 模型服务 → 添加提供商（类型选 OpenAI）',
    '  API 地址 (Base URL): ' + baseUrl,
    '  API 密钥           : YOUR_API_KEY   （填任意占位即可，本代理会透传）',
    '  模型               : ' + model,
    '然后在该提供商下点「管理」手动添加模型 ID。',
  ],
  chatbox: [
    '【Chatbox】',
    '设置 → 模型 → 添加自定义模型（OpenAI API 兼容）',
    '  API Host : ' + baseUrl,
    '  API Key  : YOUR_API_KEY',
    '  模型     : ' + model,
  ],
  openwebui: [
    '【Open WebUI】',
    '设置 → 连接 → OpenAI API',
    '  API URL   : ' + baseUrl,
    '  API Key   : YOUR_API_KEY',
    '（也可用环境变量：OPENAI_API_BASE_URL=' + baseUrl + ' OPENAI_API_KEY=YOUR_API_KEY）',
  ],
  dsh: [
    '【DSH（DeepSeek Helper 类客户端）】',
    '设置 → 自定义模型 / 代理',
    '  baseURL : ' + baseUrl,
    '  apiKey  : YOUR_API_KEY',
    '  model   : ' + model,
    '提示：只需把 baseURL 指向本代理，其余保持客户端默认。',
  ],
  curl: [
    '【curl 冒烟测试】',
    'curl -s ' + 'http://' + host + ':' + port + '/health',
    "curl -s http://" + host + ':' + port + '/v1/chat/completions \\',
    '  -H "Content-Type: application/json" \\',
    '  -H "Authorization: Bearer YOUR_API_KEY" \\',
    '  -d \'{"model":"' + model + '","messages":[{"role":"user","content":"你好"}]}\'',
  ],
};

if (client) {
  if (!blocks[client]) {
    console.error('未知客户端: ' + client);
    console.error('可选: ' + Object.keys(blocks).join(' / '));
    process.exit(1);
  }
  console.log(blocks[client].join('\n'));
  process.exit(0);
}

console.log('当前代理地址: ' + baseUrl);
console.log('当前模型占位: ' + model + '（取 .env 的 UPSTREAM_MODEL，未设置时请填你上游的真实模型名）');
console.log('');
for (const k of Object.keys(blocks)) {
  console.log(blocks[k].join('\n'));
  console.log('');
}
