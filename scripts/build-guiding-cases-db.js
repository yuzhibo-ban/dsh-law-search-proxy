#!/usr/bin/env node
// 构建指导性案例离线库（2027-01-01）
// 数据源：最高人民法院官网「权威发布 > 指导性案例」列表 https://www.court.gov.cn/fabu/gengduo/151.html（公开、无需登录）
// 输出：data/guiding-cases.db（SQLite，node:sqlite 可读）
// 用法：node scripts/build-guiding-cases-db.js [输出路径] [--force]   （需 Node.js >= 22.5，内置 node:sqlite）
// 说明：礼貌抓取——串行请求、约 350ms 间隔、失败重试 2 次；只取最高法指导性案例（指导性案例1号~最新）。
const fs = require('fs');
const path = require('path');
let DatabaseSync;
try { ({ DatabaseSync } = require('node:sqlite')); } catch (e) {
  console.error('需要 Node.js >= 22.5（内置 node:sqlite）。当前：' + process.version);
  process.exit(1);
}

const outPath = process.argv.find((a) => !a.startsWith('--') && a !== process.argv[0] && a !== process.argv[1]) || path.join(__dirname, '..', 'data', 'guiding-cases.db');
const FORCE = process.argv.includes('--force');
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36';
const BASE = 'https://www.court.gov.cn';
const LIST = (p) => `${BASE}/fabu/gengduo/151${p > 1 ? '_' + p : ''}.html`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function get(url, tries = 3) {
  let lastErr = null;
  for (let i = 0; i < tries; i++) {
    try {
      const r = await fetch(url, { headers: { 'user-agent': UA, accept: 'text/html,application/xhtml+xml' }, signal: AbortSignal.timeout ? AbortSignal.timeout(25000) : undefined });
      if (!r.ok) throw new Error('http_' + r.status);
      return await r.text();
    } catch (e) { lastErr = e; await sleep(1200); }
  }
  throw lastErr || new Error('fetch_fail');
}

function stripHtml(html) {
  return html
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'")
    .replace(/\s+/g, ' ').trim();
}

function parseDetail(html, no, listTitle) {
  let text = stripHtml(html);
  // 起点：发布时间之后的 “指导性案例N号 ……” 正文标题（避免取到面包屑/标题栏）
  let start = -1;
  const pubIdx = text.indexOf('发布时间');
  const re = new RegExp(`指导性?案例\\s*${no}\\s*号`);
  if (pubIdx >= 0) { const m = re.exec(text.slice(pubIdx)); if (m) start = pubIdx + m.index; }
  if (start < 0) { const m = re.exec(text); if (m) start = m.index; }
  if (start < 0) return null;
  let end = text.length;
  for (const k of ['责任编辑', '版权所有', '中华人民共和国最高人民法院 版权所有']) { const j = text.indexOf(k, start); if (j > start && j < end) end = j; }
  const content = text.slice(start, end).replace(/\s+/g, ' ').trim();
  const dateM = text.match(/发布时间[：:]\s*(\d{4}-\d{2}-\d{2})/);
  const publishDate = dateM ? dateM[1] : '';
  // 关键词 / 裁判要点（部分新案例为“调解指引”，一并归入要点）
  let keywords = '', keyPoints = '';
  const km = content.match(/关键词\s*([\s\S]*?)(?=裁判要点|调解指引|相关法条|基本案情|裁判结果)/);
  if (km) keywords = km[1].trim();
  const pm = content.match(/(?:裁判要点|调解指引)\s*([\s\S]*?)(?=相关法条|基本案情|裁判结果|调解经过|裁判理由)/);
  if (pm) keyPoints = pm[1].trim();
  // 标题：取正文首行（指导性案例N号 案名）
  const tm = content.match(new RegExp(`^(指导性?案例\\s*${no}\\s*号[\\s\\S]*?)\\s*[（(]`));
  const title = (tm ? tm[1] : (listTitle || '')).trim();
  return { case_no: no, title, publish_date: publishDate, keywords, key_points: keyPoints, content };
}

(async () => {
  fs.mkdirSync(path.dirname(outPath), { recursive: true });
  const db = new DatabaseSync(outPath);
  db.exec(`CREATE TABLE IF NOT EXISTS cases(
    case_no INTEGER PRIMARY KEY, title TEXT, publish_date TEXT, keywords TEXT, key_points TEXT, content TEXT, url TEXT, fetched_at TEXT
  );`);
  const have = new Set(db.prepare('select case_no from cases').all().map((r) => r.case_no));

  // 1) 列表页
  const map = new Map();
  for (let p = 1; p <= 20; p++) {
    let html;
    try { html = await get(LIST(p)); } catch (e) { console.log('list fail', p, e.message); break; }
    const re = /<li>([\s\S]*?)<\/li>/g;
    let m, added = 0;
    while ((m = re.exec(html)) !== null) {
      const block = m[1];
      const am = block.match(/<a[^>]*href="([^"]+)"[^>]*>([\s\S]*?)<\/a>/i);
      if (!am) continue;
      const title = am[2].replace(/<[^>]+>/g, '').replace(/\s+/g, ' ').trim();
      const nm = title.match(/^指导性?案例\s*(\d+)\s*号/);
      if (!nm) continue;
      const dm = block.match(/<i[^>]*class="date"[^>]*>\s*(\d{4}-\d{2}-\d{2})\s*<\/i>/i);
      const no = Number(nm[1]);
      if (!map.has(no)) { map.set(no, { no, href: am[1], title, date: dm ? dm[1] : '' }); added++; }
    }
    console.log(`list page ${p}: +${added}, total ${map.size}`);
    if (added === 0) break;
    await sleep(300);
  }
  const nums = [...map.keys()].sort((a, b) => a - b);
  console.log('case numbers:', nums.length, 'range', nums[0], '-', nums[nums.length - 1]);

  // 2) 详情页
  const ins = db.prepare('insert or replace into cases(case_no,title,publish_date,keywords,key_points,content,url,fetched_at) values(?,?,?,?,?,?,?,?)');
  let done = 0, fail = 0, skipped = 0;
  for (const no of nums) {
    if (!FORCE && have.has(no)) { skipped++; continue; }
    const it = map.get(no);
    const url = /^https?:/.test(it.href) ? it.href : BASE + it.href;
    try {
      const html = await get(url);
      const d = parseDetail(html, no, it.title);
      if (!d || d.content.length < 80) { console.log('parse-empty', no, url); fail++; continue; }
      d.publish_date = d.publish_date || it.date || '';
      ins.run(no, d.title || it.title, d.publish_date, d.keywords, d.key_points, d.content, url, new Date().toISOString());
      done++;
    } catch (e) { fail++; console.log('fail', no, e.message); }
    if (done % 15 === 0 && done) console.log(`progress: done=${done} fail=${fail} last=${no}`);
    await sleep(350);
  }
  const total = db.prepare('select count(*) c from cases').get().c;
  const mx = db.prepare('select max(case_no) m from cases').get().m;
  const missing = [];
  for (let i = 1; i <= mx; i++) if (!db.prepare('select 1 from cases where case_no=?').get(i)) missing.push(i);
  const avgLen = Math.round(db.prepare('select avg(length(content)) a from cases').get().a || 0);
  console.log(`DONE total=${total} max=${mx} new=${done} skipped=${skipped} fail=${fail} avgLen=${avgLen} missing=${missing.length}${missing.length ? ' -> ' + missing.slice(0, 20).join(',') : ''}`);
  console.log('size MB:', (fs.statSync(outPath).size / 1048576).toFixed(2));
  db.close();
})().catch((e) => { console.error('FATAL', e); process.exit(1); });
