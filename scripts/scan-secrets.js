#!/usr/bin/env node
/**
 * scan-secrets.js — 提交前敏感信息扫描（只读，零网络）
 * 退出码：0 = 未发现高危项；1 = 发现疑似真实密钥/个人数据（必须停止提交）
 *
 * 用法：
 *   node scripts/scan-secrets.js                # 扫描当前目录
 *   node scripts/scan-secrets.js --root . --allow-test-keys
 */
'use strict';

const fs = require('fs');
const path = require('path');

const argv = process.argv.slice(2);
const rootArgIdx = argv.indexOf('--root');
const ROOT = path.resolve(rootArgIdx >= 0 ? argv[rootArgIdx + 1] : process.cwd());

const SKIP_DIRS = new Set(['.git', 'node_modules', 'data', 'logs', 'temp', 'dist', 'coverage']);
const SKIP_EXT = new Set(['.png', '.jpg', '.jpeg', '.gif', '.webp', '.ico', '.zip', '.gz', '.pdf', '.woff', '.woff2']);

// 高危：看起来像真实密钥的模式
const HIGH_RISK = [
  { name: 'OpenAI 风格密钥', re: /\bsk-[A-Za-z0-9]{20,}\b/g },
  { name: '智谱 API Key（id.secret）', re: /\b[0-9a-f]{32}\.[A-Za-z0-9]{16,}\b/g },
  { name: '阿里云 AccessKey', re: /\bLTAI[A-Za-z0-9]{12,}\b/g },
  { name: 'AWS Access Key', re: /\bAKIA[0-9A-Z]{16}\b/g },
  { name: 'GitHub Token', re: /\bgh[pousr]_[A-Za-z0-9]{36,}\b/g },
  { name: '私钥块', re: /-----BEGIN (?:RSA |EC |OPENSSH |PGP )?PRIVATE KEY-----/g },
  { name: 'JWT', re: /\beyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{10,}\b/g },
];

// 中危：个人路径与敏感文件名
const MEDIUM_RISK = [
  { name: 'Windows 个人绝对路径', re: /C:\\Users\\[A-Za-z0-9._-]+\\/g },
  { name: 'macOS/Linux 家目录绝对路径', re: /\/Users\/[A-Za-z0-9._-]+\//g },
  { name: '疑似 .dsh 凭据引用', re: /\.credentials\.ya?ml/g },
];

// 测试夹具白名单：命中这些上下文里的 key 视为假密钥
const FIXTURE_HINTS = [/fake/i, /dummy/i, /example/i, /mock/i, /placeholder/i, /test[-_]?key/i, /not-real/i, /xxxx/i];

function walk(dir, out) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.name.startsWith('.git') && entry.name !== '.gitignore') continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      if (SKIP_DIRS.has(entry.name)) continue;
      walk(full, out);
      continue;
    }
    if (!entry.isFile()) continue;
    if (SKIP_EXT.has(path.extname(entry.name).toLowerCase())) continue;
    const rel = path.relative(ROOT, full);
    if (rel === path.join('scripts', 'scan-secrets.js')) continue; // 自身模式定义
    out.push(full);
  }
  return out;
}

function isFixture(line) {
  return FIXTURE_HINTS.some((re) => re.test(line));
}

const files = walk(ROOT, []);
const high = [];
const medium = [];

for (const file of files) {
  let text;
  try {
    const st = fs.statSync(file);
    if (st.size > 2 * 1024 * 1024) continue;
    text = fs.readFileSync(file, 'utf8');
  } catch (e) { continue; }
  const lines = text.split(/\r?\n/);
  lines.forEach((line, i) => {
    for (const rule of HIGH_RISK) {
      rule.re.lastIndex = 0;
      const m = rule.re.exec(line);
      if (!m) continue;
      if (isFixture(line)) continue;
      high.push({ file: path.relative(ROOT, file), line: i + 1, rule: rule.name, sample: m[0].slice(0, 12) + '…' });
    }
    for (const rule of MEDIUM_RISK) {
      rule.re.lastIndex = 0;
      const m = rule.re.exec(line);
      if (!m) continue;
      medium.push({ file: path.relative(ROOT, file), line: i + 1, rule: rule.name, sample: m[0] });
    }
  });
}

console.log('扫描根目录：' + ROOT);
console.log('扫描文件数：' + files.length);

if (high.length) {
  console.log('\n[高危] 发现疑似真实密钥（必须移除后才能提交）：');
  for (const h of high) console.log(`  - ${h.file}:${h.line} [${h.rule}] ${h.sample}`);
} else {
  console.log('\n[高危] 未发现疑似真实密钥。');
}

if (medium.length) {
  console.log('\n[提示] 发现个人路径/敏感文件名引用（建议确认是否必要）：');
  for (const m of medium.slice(0, 40)) console.log(`  - ${m.file}:${m.line} [${m.rule}] ${m.sample}`);
} else {
  console.log('[提示] 未发现个人路径引用。');
}

process.exit(high.length ? 1 : 0);
