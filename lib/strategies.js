/**
 * lib/strategies.js — 工具策略（Lean / Docs / 自定义）外置装载器
 *
 * 策略来源优先级：
 *   1) STRATEGY_FILE 指定的 JSON（或项目根 strategies.json）
 *   2) 内置默认（本文件 DEFAULT_STRATEGIES）
 *
 * 策略结构：
 *   {
 *     "name": "docs",
 *     "toolMode": "whitelist",            // strip | whitelist | passthrough
 *     "allowedTools": ["run_python",...], // whitelist 模式下的白名单（空数组 = 全放行）
 *     "deniedTools": [],                  // 黑名单，优先级高于白名单
 *     "maxRounds": 20,
 *     "maxTools": 40,
 *     "keywordGate": true,                // 是否保留关键词门控
 *     "persona": "..."                    // 注入的系统指令（可为空）
 *   }
 */

'use strict';

const fs = require('fs');
const path = require('path');

const DEFAULT_STRATEGIES = {
  lean: {
    name: 'lean',
    toolMode: 'strip',
    allowedTools: [],
    deniedTools: [],
    maxRounds: 0,
    maxTools: 0,
    keywordGate: false,
    persona: '【最高指令】你没有任何外部工具，禁止调用任何工具，所有的信息完全依赖当前提供的参考资料。',
  },
  docs: {
    name: 'docs',
    toolMode: 'whitelist',
    allowedTools: ['run_python', 'tool-fs', 'tool-pwsh', 'load_workspace_dependencies'],
    deniedTools: [],
    maxRounds: 20,
    maxTools: 40,
    keywordGate: false,
    persona: '',
  },
};

let cache = null;

function normalizeOne(raw, fallback) {
  const base = fallback || {};
  const s = raw && typeof raw === 'object' ? raw : {};
  const mode = String(s.toolMode || base.toolMode || 'strip').toLowerCase();
  const allowed = Array.isArray(s.allowedTools) ? s.allowedTools.map(String) : (base.allowedTools || []);
  return {
    name: String(s.name || base.name || 'custom'),
    toolMode: ['strip', 'whitelist', 'passthrough'].includes(mode) ? mode : 'strip',
    allowedTools: allowed,
    deniedTools: Array.isArray(s.deniedTools) ? s.deniedTools.map(String) : (base.deniedTools || []),
    maxRounds: Number.isFinite(Number(s.maxRounds)) ? Number(s.maxRounds) : (base.maxRounds ?? 20),
    maxTools: Number.isFinite(Number(s.maxTools)) ? Number(s.maxTools) : (base.maxTools ?? 40),
    keywordGate: s.keywordGate === undefined ? (base.keywordGate ?? true) : !!s.keywordGate,
    persona: s.persona === undefined ? (base.persona || '') : String(s.persona),
  };
}

function load() {
  if (cache) return cache;

  const file = process.env.STRATEGY_FILE
    ? path.resolve(process.env.STRATEGY_FILE)
    : path.join(path.resolve(__dirname, '..'), 'strategies.json');

  const strategies = {};
  let source = 'builtin';
  let fileStrategies = null;

  if (file && fs.existsSync(file)) {
    try {
      const parsed = JSON.parse(fs.readFileSync(file, 'utf8'));
      fileStrategies = Array.isArray(parsed) ? parsed : (parsed && parsed.strategies) || parsed;
      source = file;
    } catch (e) {
      console.error('[strategies] 策略文件解析失败，回退内置默认：' + e.message);
      fileStrategies = null;
      source = 'builtin(after error)';
    }
  }

  // 内置先入
  for (const [k, v] of Object.entries(DEFAULT_STRATEGIES)) strategies[k] = normalizeOne(v, null);

  // 文件覆盖 / 新增
  if (fileStrategies && typeof fileStrategies === 'object') {
    if (Array.isArray(fileStrategies)) {
      for (const item of fileStrategies) {
        if (!item || !item.name) continue;
        strategies[String(item.name)] = normalizeOne(item, strategies[String(item.name)]);
      }
    } else {
      for (const [k, v] of Object.entries(fileStrategies)) {
        if (!v || typeof v !== 'object') continue;
        strategies[k] = normalizeOne(Object.assign({ name: k }, v), strategies[k]);
      }
    }
  }

  cache = { strategies, source, file };
  return cache;
}

/** 按名称取策略；不存在则回落 docs 再回落 lean */
function get(name) {
  const c = load();
  const key = String(name || '').toLowerCase();
  if (c.strategies[key]) return c.strategies[key];
  if (c.strategies.docs) return c.strategies.docs;
  return c.strategies.lean;
}

/** 依据工具模式（TOOL_MODE）解析当前生效策略 */
function active() {
  const mode = String(process.env.TOOL_MODE || 'docs').toLowerCase();
  const c = load();
  const strat = c.strategies[mode] || normalizeOne({ name: mode }, { toolMode: 'strip' });
  // 环境变量可覆盖策略内的上限
  const mr = Number(process.env.TOOL_GATE_MAX_ROUNDS);
  const mt = Number(process.env.TOOL_GATE_MAX_TOOLS);
  if (Number.isFinite(mr) && mr >= 0) strat.maxRounds = mr;
  if (Number.isFinite(mt) && mt >= 0) strat.maxTools = mt;
  return strat;
}

function list() {
  const c = load();
  return { source: c.source, file: c.file, names: Object.keys(c.strategies), strategies: c.strategies };
}

/**
 * 依据策略裁剪请求体中的 tools。
 * 返回 { stripped, kept, dropped, mode }
 */
function applyToolPolicy(body, strat) {
  const s = strat || active();
  const out = { mode: s.toolMode, stripped: 0, kept: 0, dropped: [] };
  if (!body || !Array.isArray(body.tools)) return Object.assign(out, { noTools: true });

  if (s.toolMode === 'strip') {
    out.stripped = body.tools.length;
    delete body.tools;
    delete body.tool_choice;
    delete body.parallel_tool_calls;
    delete body.functions;
    delete body.function_call;
    return out;
  }

  const allowed = s.allowedTools || [];
  const denied = s.deniedTools || [];
  const nameOf = (t) => (t && ((t.function && t.function.name) || t.name)) || '';

  let tools = body.tools;
  if (s.toolMode === 'whitelist' && allowed.length) {
    tools = tools.filter((t) => allowed.includes(nameOf(t)));
  }
  if (denied.length) {
    tools = tools.filter((t) => !denied.includes(nameOf(t)));
  }
  const maxTools = Number(s.maxTools) || 0;
  if (maxTools > 0 && tools.length > maxTools) tools = tools.slice(0, maxTools);

  out.kept = tools.length;
  out.stripped = body.tools.length - tools.length;
  out.dropped = body.tools.map(nameOf).filter((n) => !tools.some((t) => nameOf(t) === n));
  body.tools = tools;
  if (!tools.length) {
    delete body.tools;
    delete body.tool_choice;
  }
  return out;
}

module.exports = { get, active, list, applyToolPolicy, DEFAULT_STRATEGIES, load };
