#!/usr/bin/env node
// 补齐指导性案例 1–69 号（旧版官网路径不在「权威发布>指导性案例」列表中）
// 用最高法官网站内搜索 /search.html?content=指导案例N号 找到详情页，再按同一套规则解析入库。
// 用法：node scripts/fill-guiding-cases-missing.js   （需 Node.js >= 22.5，内置 node:sqlite）
const fs = require('fs');
const path = require('path');
let DatabaseSync;
try { ({ DatabaseSync } = require('node:sqlite')); } catch (e) {
  console.error('需要 Node.js >= 22.5（内置 node:sqlite）。当前：' + process.version);
  process.exit(1);
}
const outPath = process.argv[2] || path.join(__dirname, '..', 'data', 'guiding-cases.db');
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36';
const BASE = 'https://www.court.gov.cn';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function get(url, tries = 3) {
  let lastErr = null;
  for (let i = 0; i < tries; i++) {
    try {
      const r = await fetch(url, { headers: { 'user-agent': UA, accept: 'text/html' }, signal: AbortSignal.timeout ? AbortSignal.timeout(20000) : undefined });
      if (!r.ok) throw new Error('http_' + r.status);
      return await r.text();
    } catch (e) { lastErr = e; await sleep(900); }
  }
  throw lastErr || new Error('fail');
}
function stripHtml(html) {
  return html.replace(/<script[\s\S]*?<\/script>/gi, ' ').replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<[^>]+>/g, ' ').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/\s+/g, ' ').trim();
}
function parseDetail(html, no, listTitle) {
  const text = stripHtml(html);
  let start = -1;
  const pubIdx = text.indexOf('发布时间');
  const re = new RegExp(`指导性?案例\\s*${no}\\s*号`);
  if (pubIdx >= 0) { const m = re.exec(text.slice(pubIdx)); if (m) start = pubIdx + m.index; }
  if (start < 0) { const m = re.exec(text); if (m) start = m.index; }
  if (start < 0) return null;
  let end = text.length;
  for (const k of ['责任编辑', '版权所有']) { const j = text.indexOf(k, start); if (j > start && j < end) end = j; }
  const content = text.slice(start, end).trim();
  const dateM = text.match(/发布时间[：:]\s*(\d{4}-\d{2}-\d{2})/);
  let keywords = '', keyPoints = '';
  const km = content.match(/关键词\s*([\s\S]*?)(?=裁判要点|调解指引|相关法条|基本案情|裁判结果)/);
  if (km) keywords = km[1].trim();
  const pm = content.match(/(?:裁判要点|调解指引)\s*([\s\S]*?)(?=相关法条|基本案情|裁判结果|调解经过|裁判理由)/);
  if (pm) keyPoints = pm[1].trim();
  return { title: listTitle || '', publish_date: dateM ? dateM[1] : '', keywords, key_points: keyPoints, content };
}

(async () => {
  const db = new DatabaseSync(outPath);
  const cols = new Set(db.prepare('pragma table_info(cases)').all().map((c) => c.name));
  const HAS_SRC = cols.has('source');
  const max = HAS_SRC
    ? (db.prepare("select max(case_no) m from cases where source='spc'").get().m || 291)
    : (db.prepare('select max(case_no) m from cases').get().m || 291);
  const have = new Set((HAS_SRC ? db.prepare("select case_no from cases where source='spc'").all() : db.prepare('select case_no from cases').all()).map((r) => r.case_no));
  const missing = [];
  for (let i = 1; i <= max; i++) if (!have.has(i)) missing.push(i);
  console.log('missing before:', missing.length, missing.slice(0, 10).join(','));
  const ins = HAS_SRC
    ? db.prepare("insert or replace into cases(source,case_no,title,publish_date,keywords,key_points,content,url,fetched_at) values('spc',?,?,?,?,?,?,?,?)")
    : db.prepare('insert or replace into cases(case_no,title,publish_date,keywords,key_points,content,url,fetched_at) values(?,?,?,?,?,?,?,?)');
  let filled = 0, failed = [];
  for (const no of missing) {
    let found = null;
    for (const q of [`指导案例${no}号`, `指导性案例${no}号`]) {
      try {
        const html = await get(`${BASE}/search.html?content=${encodeURIComponent(q)}`);
        const re = /<a[^>]+href="([^"]+)"[^>]*>([\s\S]*?)<\/a>/gi;
        let m;
        while ((m = re.exec(html)) !== null) {
          const title = m[2].replace(/<[^>]+>/g, '').replace(/\s+/g, ' ').trim();
          const tm = title.match(new RegExp(`^指导性?案例\\s*${no}\\s*号[：:]?`));
          if (tm) { found = { href: m[1], title }; break; }
        }
      } catch (e) { /* next */ }
      if (found) break;
      await sleep(250);
    }
    if (!found) { failed.push(no); console.log('not found', no); continue; }
    try {
      const url = /^https?:/.test(found.href) ? found.href : BASE + found.href;
      const html = await get(url);
      const d = parseDetail(html, no, found.title);
      if (!d || d.content.length < 80) { failed.push(no); console.log('parse fail', no, url); continue; }
      ins.run(no, d.title, d.publish_date, d.keywords, d.key_points, d.content, url, new Date().toISOString());
      filled++;
      if (filled % 10 === 0) console.log('filled', filled, 'last', no);
    } catch (e) { failed.push(no); console.log('detail fail', no, e.message); }
    await sleep(350);
  }
  const total = db.prepare('select count(*) c from cases').get().c;
  console.log(`FILL DONE total=${total} filled=${filled} failed=${failed.length}${failed.length ? ' -> ' + failed.slice(0, 20).join(',') : ''}`);
  db.close();
})().catch((e) => { console.error('FATAL', e); process.exit(1); });
