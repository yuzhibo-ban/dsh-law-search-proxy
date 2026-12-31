/**
 * lib/env.js — 通用版配置装载器（零依赖）
 *
 * 职责：
 *   1) 加载 .env（若存在），只填充当前进程尚未设置的键（环境变量优先级最高）
 *   2) 加载 config.json，按键映射表转成对应环境变量（仍不覆盖已有环境变量）
 *   3) 暴露 get()/all() 给需要结构化读取的模块（策略、多上游）
 *   4) 启动校验：缺失必填项时给出明确错误并退出（不静默空跑）
 *
 * 优先级：真实环境变量 > .env > config.json > 代码内默认值
 */

'use strict';

const fs = require('fs');
const path = require('path');
const os = require('os');

const ROOT = path.resolve(__dirname, '..');

// ── 路径解析：相对路径一律相对项目根，支持 ~ ──────────────────────────────
function resolvePath(p, dflt) {
  const raw = (p === undefined || p === null || p === '') ? dflt : String(p);
  if (!raw) return raw;
  let s = raw.trim();
  if (s === '~') return os.homedir();
  if (s.startsWith('~/') || s.startsWith('~\\')) return path.join(os.homedir(), s.slice(2));
  return path.isAbsolute(s) ? path.normalize(s) : path.resolve(ROOT, s);
}

// ── .env 解析（支持引号、注释、export 前缀）──────────────────────────────
function parseDotEnv(text) {
  const out = {};
  for (const line0 of String(text || '').split(/\r?\n/)) {
    const line = line0.trim();
    if (!line || line.startsWith('#') || line.startsWith(';')) continue;
    const eq = line.indexOf('=');
    if (eq <= 0) continue;
    let k = line.slice(0, eq).trim().replace(/^export\s+/i, '');
    let v = line.slice(eq + 1).trim();
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(k)) continue;
    if ((v.startsWith('"') && v.endsWith('"')) || (v.startsWith("'") && v.endsWith("'"))) {
      v = v.slice(1, -1);
    }
    v = v.replace(/\\n/g, '\n');
    out[k] = v;
  }
  return out;
}

function loadDotEnv(file) {
  if (!file || !fs.existsSync(file)) return { loaded: false, file, count: 0 };
  let text = '';
  try { text = fs.readFileSync(file, 'utf8'); } catch (e) { return { loaded: false, file, count: 0, error: e.message }; }
  const kv = parseDotEnv(text);
  let n = 0;
  for (const [k, v] of Object.entries(kv)) {
    if (process.env[k] === undefined) { process.env[k] = v; n += 1; }
  }
  return { loaded: true, file, count: n };
}

// ── config.json → 环境变量键映射 ─────────────────────────────────────────
// 只做别名转换；未列出的键原样大写后写入（camelCase → UPPER_SNAKE）
const KEY_ALIAS = {
  port: 'PROXY_PORT',
  host: 'PROXY_HOST',
  upstreamBaseUrl: 'UPSTREAM_BASE',
  upstreamBase: 'UPSTREAM_BASE',
  upstreamUrl: 'UPSTREAM_URL',
  upstreamApiKey: 'UPSTREAM_API_KEY',
  searchProvider: 'SEARCH_PROVIDER',
  statuteEndpoint: 'STATUTE_API_ENDPOINT',
  dataDir: 'DATA_DIR',
  logDir: 'LOG_DIR',
  logLevel: 'LOG_LEVEL',
  toolMode: 'TOOL_MODE',
  strategyFile: 'STRATEGY_FILE',
  maxRounds: 'TOOL_GATE_MAX_ROUNDS',
  maxTools: 'TOOL_GATE_MAX_TOOLS',
  fetchTimeoutMs: 'FETCH_TIMEOUT_MS',
  sliceMaxChars: 'SLICE_MAX_CHARS',
  sliceTitleCheck: 'SLICE_TITLE_CHECK',
  rejectLowConfidence: 'REJECT_LOW_CONFIDENCE',
  searchTopN: 'MAX_RESULTS',
  guardDirective: 'GUARD_DIRECTIVE_ON',
  upstreams: 'UPSTREAMS',
};

function camelToSnake(s) {
  return String(s).replace(/([a-z0-9])([A-Z])/g, '$1_$2').toUpperCase();
}

function flattenConfig(obj, prefix, acc) {
  const out = acc || {};
  if (!obj || typeof obj !== 'object' || Array.isArray(obj)) return out;
  for (const [k, v] of Object.entries(obj)) {
    const full = prefix ? prefix + '.' + k : k;
    if (v && typeof v === 'object' && !Array.isArray(v)) {
      flattenConfig(v, full, out);
    } else {
      out[full] = v;
    }
  }
  return out;
}

function applyConfigJson(cfgObj) {
  const flat = flattenConfig(cfgObj, '', {});
  const applied = [];
  for (const [dotted, value] of Object.entries(flat)) {
    const last = dotted.split('.').pop();
    const alias = KEY_ALIAS[dotted] || KEY_ALIAS[last] || camelToSnake(last);
    if (process.env[alias] !== undefined) continue;   // 环境变量优先
    let v;
    if (typeof value === 'string') v = value;
    else if (typeof value === 'number' || typeof value === 'boolean') v = String(value);
    else if (Array.isArray(value)) v = JSON.stringify(value);
    else v = String(value);
    if (v === '') continue;
    process.env[alias] = v;
    applied.push(alias);
  }
  return applied;
}

function applyAliases() {
  // 通用键 → 主程序实际读取的键（仅当目标键未被显式设置时）
  const pairs = [
    ['MAX_ROUNDS', 'TOOL_GATE_MAX_ROUNDS'],
    ['MAX_TOOLS', 'TOOL_GATE_MAX_TOOLS'],
    ['UPSTREAM_BASE_URL', 'UPSTREAM_BASE'],
    ['UPSTREAM_BASE_URL', 'UPSTREAM_URL'],
    ['HOST', 'PROXY_HOST'],
  ];
  const done = [];
  for (const [from, to] of pairs) {
    if (process.env[from] !== undefined && process.env[to] === undefined && process.env[from] !== '') {
      process.env[to] = process.env[from];
      done.push(`${from}→${to}`);
    }
  }
  return done;
}

// ── 必填校验 ─────────────────────────────────────────────────────────────
class ConfigError extends Error {}

function validate(conf) {
  const errors = [];
  const warnings = [];

  const port = Number(conf.port);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    errors.push(`端口非法：${conf.port}（期望 1-65535 的整数，来源 PORT / config.json.port）`);
  }

  const ups = conf.upstreams;
  if (!ups.length) {
    errors.push('未配置任何上游：请设置 UPSTREAM_BASE_URL（或 UPSTREAM_URL / UPSTREAMS），例如 https://api.example.com/v1');
  }
  for (const u of ups) {
    if (!u.baseUrl) { errors.push('上游缺少 baseUrl'); continue; }
    if (!/^https?:\/\//i.test(u.baseUrl)) errors.push(`上游地址协议非法：${u.baseUrl}（需 http:// 或 https://）`);
  }

  if (!conf.upstreamApiKey) {
    warnings.push('未设置 UPSTREAM_API_KEY：将以透传客户端 Authorization 的方式访问上游');
  }
  if (conf.toolMode && !['lean', 'docs', 'custom', 'off'].includes(conf.toolMode)) {
    warnings.push(`TOOL_MODE=${conf.toolMode} 非内置值，将按 custom 处理`);
  }

  return { errors, warnings };
}

// ── 上游列表解析 ─────────────────────────────────────────────────────────
function buildUpstream(baseUrl, model, apiKey, weight) {
  let u = String(baseUrl || '').trim();
  if (!u) return null;
  // 补全 /chat/completions
  if (!/\/chat\/completions\/?$/i.test(u)) u = u.replace(/\/+$/, '') + '/chat/completions';
  let parsed;
  try { parsed = new URL(u); } catch (e) { return null; }
  const base = u.replace(/\/chat\/completions\/?$/i, '');
  return {
    name: parsed.host,
    baseUrl: base,
    chatUrl: u,
    model: String(model || '').trim(),
    apiKey: String(apiKey || '').trim(),
    weight: Number(weight) > 0 ? Number(weight) : 1,
  };
}

function parseUpstreams(env) {
  const list = [];

  // 1) UPSTREAMS：JSON 数组（推荐用于多上游）
  const rawList = env.UPSTREAMS;
  if (rawList) {
    let arr = null;
    try { arr = JSON.parse(rawList); } catch (e) {
      throw new ConfigError('UPSTREAMS 不是合法 JSON：' + e.message);
    }
    if (!Array.isArray(arr)) throw new ConfigError('UPSTREAMS 必须是 JSON 数组');
    for (const item of arr) {
      if (!item || typeof item !== 'object') continue;
      const u = buildUpstream(item.baseUrl || item.base_url || item.url, item.model, item.apiKey || item.api_key, item.weight || item.priority);
      if (u) { if (item.name) u.name = String(item.name); list.push(u); }
    }
  }

  // 2) 单上游：UPSTREAM_BASE / UPSTREAM_URL / UPSTREAM_BASE_URL
  if (!list.length) {
    const single = env.UPSTREAM_BASE_URL || env.UPSTREAM_BASE || env.UPSTREAM_URL || '';
    const u = buildUpstream(single, env.UPSTREAM_MODEL, env.UPSTREAM_API_KEY);
    if (u) list.push(u);
  }

  // 3) 兜底默认上游：本地 OpenAI 兼容服务（默认 http://127.0.0.1:11434/v1）
  //    保证"完全不配置也能以最小功能启动"，且不需要任何密钥
  if (!list.length) {
    const dflt = env.DEFAULT_UPSTREAM_URL || 'http://127.0.0.1:11434/v1';
    const u = buildUpstream(dflt, env.UPSTREAM_MODEL, env.UPSTREAM_API_KEY);
    if (u) { u.name = u.name + '(default)'; list.push(u); }
  }

  // 按权重降序，稳定顺序
  list.sort((a, b) => b.weight - a.weight);
  return list;
}

// ── 主流程 ───────────────────────────────────────────────────────────────
const state = {
  loaded: false,
  envFile: null,
  configFile: null,
  applied: [],
  conf: null,
  errors: [],
  warnings: [],
};

function load(opts) {
  const o = opts || {};
  const envFile = resolvePath(process.env.ENV_FILE, path.join(ROOT, '.env'));
  const cfgFile = resolvePath(process.env.CONFIG_FILE, path.join(ROOT, 'config.json'));

  const dotenv = loadDotEnv(envFile);
  state.envFile = dotenv.loaded ? envFile : null;

  let cfgObj = {};
  if (fs.existsSync(cfgFile)) {
    try {
      cfgObj = JSON.parse(fs.readFileSync(cfgFile, 'utf8'));
      state.configFile = cfgFile;
    } catch (e) {
      throw new ConfigError(`config.json 解析失败（${cfgFile}）：${e.message}`);
    }
  }
  state.applied = applyConfigJson(cfgObj);
  state.applied = state.applied.concat(applyAliases());

  const env = process.env;

  const conf = {
    root: ROOT,
    port: Number(env.PROXY_PORT || env.PORT || 8080),
    host: String(env.PROXY_HOST || env.HOST || '127.0.0.1'),
    dataDir: resolvePath(env.DATA_DIR, path.join(ROOT, 'data')),
    logDir: resolvePath(env.LOG_DIR, path.join(ROOT, 'logs')),
    logLevel: String(env.LOG_LEVEL || 'info').toLowerCase(),
    toolMode: String(env.TOOL_MODE || 'docs').toLowerCase(),
    strategyFile: resolvePath(env.STRATEGY_FILE, path.join(ROOT, 'strategies.json')),
    upstreamApiKey: String(env.UPSTREAM_API_KEY || '').trim(),
    upstreams: parseUpstreams(env),
    version: String(env.PROXY_VERSION || '1.0.1-generic'),
    startedAt: Date.now(),
  };

  const v = validate(conf);
  conf.errors = v.errors;
  conf.warnings = v.warnings;
  state.conf = conf;
  state.errors = v.errors;
  state.warnings = v.warnings;
  state.loaded = true;

  if (o.exitOnError !== false && v.errors.length) {
    console.error('[config] 启动配置校验失败，已退出：');
    for (const e of v.errors) console.error('  - ' + e);
    console.error('[config] 请参考 .env.example 配置后重试。');
    process.exit(2);
  }

  return conf;
}

function get() {
  if (!state.loaded) load();
  return state.conf;
}

function all() { return get(); }
function isValid() { return state.loaded ? state.errors.length === 0 : false; }
function info() {
  return {
    envFile: state.envFile,
    configFile: state.configFile,
    appliedKeys: state.applied,
    errors: state.errors,
    warnings: state.warnings,
  };
}

module.exports = { load, get, all, isValid, info, resolvePath, parseDotEnv, ConfigError, ROOT };
