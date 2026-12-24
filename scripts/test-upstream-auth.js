// 上游鉴权自测：用「真实 DSH 请求拦截到的 authorization」直连 上游网关，验证 Key 有效性并量出网关侧基线耗时
// 用法：
//   node test-upstream-auth.js                # 用 logs\last-auth.txt（代理拦截到的真实 DSH 请求头）
//   node test-upstream-auth.js "Bearer sk-x"  # 指定 authorization
//   node test-upstream-auth.js --keep         # 测完保留捕获文件（默认测完即删，避免真实 Key 落盘留存）
const fs = require('fs');
const path = require('path');
const https = require('https');

const DIR = __dirname;
const PROXY = path.join(DIR, 'dsh-search-proxy.js');
const CAP = path.join(DIR, 'logs', 'last-auth.txt');

// 与 dsh-search-proxy.js 中抽离出的 resolveClientAuth 保持同一优先级：客户端请求头 > credentials 兜底 > 无
function authFromCredentialsFile() {
  const f = path.join(process.env.USERPROFILE || process.env.HOME || '%USERPROFILE%', '.dsh/.credentials.yaml');
  try {
    const raw = fs.readFileSync(f, 'utf8');
    const m = raw.match(/^\s*(?:UPSTREAM_API_KEY|DEEPSEEK_API_KEY|OPENAI_API_KEY)\s*:\s*['"]?([^'"\r\n]+)['"]?\s*$/m);
    if (!m) return '';
    const v = m[1].trim();
    return v ? (/^bearer\s/i.test(v) ? v : `Bearer ${v}`) : '';
  } catch { return ''; }
}
function resolveClientAuth(headers) {
  const h = headers || {};
  const direct = h.authorization || h.Authorization;
  if (direct && String(direct).trim()) return { auth: String(direct).trim(), src: 'client_header' };
  const fb = authFromCredentialsFile();
  if (fb) return { auth: fb, src: 'credentials_fallback' };
  return { auth: '', src: 'none' };
}

const args = process.argv.slice(2);
const KEEP = args.includes('--keep');
const argvAuth = args.find((a) => !a.startsWith('--'));

let picked;
let capUsed = false;
if (argvAuth) {
  picked = { auth: argvAuth.trim(), src: 'argv' };
} else if (fs.existsSync(CAP)) {
  const raw = fs.readFileSync(CAP, 'utf8').trim();
  picked = resolveClientAuth({ authorization: raw });
  capUsed = !!raw;
  if (!picked.auth) picked = { auth: '', src: 'capture_empty' };
} else {
  picked = { auth: '', src: 'capture_missing' };
}

if (!picked.auth) {
  console.log(JSON.stringify({ ok: false, err: 'no_auth', src: picked.src, hint: '先在 DSH 里发一句真实对话，让代理拦到 authorization；或直接传入 Bearer sk-xxx' }, null, 2));
  process.exit(1);
}

const UPSTREAM = 'https://api.example-upstream.com/compatible-mode/v1/chat/completions';
const MODEL = 'deepseek-v4.1-flash-1017';
const body = JSON.stringify({
  model: MODEL,
  stream: true,
  max_tokens: 24,
  messages: [
    { role: 'system', content: '只回一个字：好' },
    { role: 'user', content: '连通性测试' },
  ],
});

const t0 = Date.now();
let ttfb = 0;
let chunkCount = 0;
let textChars = 0;

const req = https.request(UPSTREAM, {
  method: 'POST',
  headers: {
    'content-type': 'application/json',
    accept: 'text/event-stream',
    'accept-encoding': 'identity',
    authorization: picked.auth,
    'content-length': Buffer.byteLength(body),
  },
}, (res) => {
  ttfb = Date.now() - t0;
  res.on('data', (c) => {
    chunkCount += 1;
    textChars += c.length;
  });
  res.on('end', () => {
    const total = Date.now() - t0;
    console.log(JSON.stringify({
      ok: res.statusCode === 200,
      status: res.statusCode,
      auth_src: picked.src,
      auth_fp: picked.auth.replace(/^Bearer\s+/i, '').replace(/^(.{6}).*(.{4})$/, '$1****$2'),
      ttfb_ms: ttfb,
      total_ms: total,
      chunks: chunkCount,
      bytes: textChars,
    }, null, 2));
    if (capUsed && !KEEP) {
      try { fs.unlinkSync(CAP); console.log('已清理 logs\\last-auth.txt（真实 Key 不落盘）'); } catch { }
    }
  });
});
req.on('error', (e) => {
  console.log(JSON.stringify({ ok: false, err: String((e && e.message) || e), status: 0 }, null, 2));
  if (capUsed && !KEEP) { try { fs.unlinkSync(CAP); } catch { } }
});
req.setTimeout(60000, () => req.destroy(new Error('timeout 60s')));
req.end(body);
