// 指导性案例离线库（可选组件）
// 数据：data/guiding-cases.db（source='spc' 最高法指导性案例 1–291号；source='spp' 最高检指导性案例 检例第1–261号）
// 构建：node scripts/build-guiding-cases-db.js → scripts/fill-guiding-cases-missing.js
//       → scripts/build-spp-guiding-cases-db.js → scripts/fix-spp-titles.js → scripts/fill-spp-missing.js
// 用途：查询含「指导案例 / 指导性案例 / 检例」时本地命中（按编号或关键词），避免走慢速网页检索；只读、无网络。
// 运行条件：Node.js >= 22.5（内置 node:sqlite）。低版本或缺库文件时自动禁用，不影响主链路。
const path = require('path');
const fs = require('fs');

function resolveDbFile() {
  if (process.env.OFFLINE_GUIDING_DB) return process.env.OFFLINE_GUIDING_DB;
  const cands = [
    path.join(__dirname, '..', 'data', 'guiding-cases.db'),
    path.join(process.cwd(), 'data', 'guiding-cases.db'),
  ];
  if (process.env.DATA_DIR) cands.push(path.join(process.env.DATA_DIR, 'guiding-cases.db'));
  for (const f of cands) { try { if (fs.existsSync(f)) return f; } catch (e) { /* next */ } }
  return cands[0];
}

const DB_FILE = resolveDbFile();
let db = null;
let initFailed = false;
let cache = null;

function openDb() {
  if (db || initFailed) return db;
  try {
    if (!fs.existsSync(DB_FILE)) { initFailed = true; return null; }
    const { DatabaseSync } = require('node:sqlite');
    db = new DatabaseSync(DB_FILE, { readOnly: true });
    return db;
  } catch (e) { initFailed = true; return null; }
}

function getByNo(source, no) {
  const d = openDb();
  if (!d) return null;
  try {
    return d.prepare('select source,case_no,title,publish_date,keywords,key_points,content from cases where source = ? and case_no = ?').get(source, Number(no)) || null;
  } catch (e) { return null; }
}

function loadAll() {
  if (cache) return cache;
  const d = openDb();
  if (!d) { cache = []; return cache; }
  try {
    cache = d.prepare('select source,case_no,title,publish_date,keywords,key_points,content from cases order by source, case_no').all();
  } catch (e) { cache = []; }
  return cache;
}

function countAll() {
  const d = openDb();
  if (!d) return 0;
  try { return d.prepare('select count(*) c from cases').get().c; } catch (e) { return 0; }
}

function detectCaseNo(text) {
  const s = String(text || '');
  if (!/指导性?案例|检例/.test(s)) return 0;
  let m = s.match(/检例\s*第?\s*(\d{1,4})\s*号?/);
  if (m) return Number(m[1]);
  m = s.match(/(?:指导性?案例)[^\d]{0,6}第?\s*(\d{1,4})\s*号?/);
  if (m) return Number(m[1]);
  m = s.match(/第?\s*(\d{1,4})\s*号[^。，,]{0,4}(?:指导性?案例|检例)/);
  if (m) return Number(m[1]);
  return 0;
}

function detectSource(text) {
  const s = String(text || '');
  if (/检例/.test(s) || /最高检|人民检察院/.test(s)) return 'spp';
  return 'spc';
}

// 简易中文检索：去话术/虚词后切 2-3 字 gram，按 关键词/标题/要旨/正文 加权计数
function grams(text) {
  const s = String(text || '')
    .replace(/指导性?案例/g, ' ').replace(/检例/g, ' ').replace(/第?\s*\d{1,4}\s*号/g, ' ')
    .replace(/裁判要点|裁判要旨|基本案情|裁判理由|相关法条|指导意义|关键|关键词|要旨|请问|帮我|一下|怎么|如何|什么|哪些|有没有|关于|以及|的是|这个|那个|相关|内容|情况|问题|最高法|最高检|最高人民法院|最高人民检察院/g, ' ')
    .replace(/[^\u4e00-\u9fa5A-Za-z0-9]+/g, ' ').trim();
  const out = new Set();
  for (const seg of s.split(/\s+/).filter(Boolean)) {
    if (/^[A-Za-z0-9]+$/.test(seg)) { if (seg.length >= 2) out.add(seg.toLowerCase()); continue; }
    if (seg.length <= 3) out.add(seg);
    for (let n = 2; n <= 3; n++) for (let i = 0; i + n <= seg.length; i++) out.add(seg.slice(i, i + n));
  }
  return [...out].filter((t) => t.length >= 2 && !/^\d+$/.test(t)).slice(0, 40);
}

function countOcc(hay, needle, cap) {
  if (!hay || !needle) return 0;
  let n = 0, i = 0;
  while (n < cap) { const j = hay.indexOf(needle, i); if (j < 0) break; n++; i = j + needle.length; }
  return n;
}

function searchByText(text, limit) {
  const rows = loadAll();
  if (!rows.length) return [];
  const toks = grams(text);
  if (!toks.length) return [];
  const scored = [];
  for (const r of rows) {
    let sc = 0;
    for (const t of toks) {
      sc += countOcc(r.keywords || '', t, 2) * 8;
      sc += countOcc(r.title || '', t, 2) * 5;
      sc += countOcc(r.key_points || '', t, 2) * 3;
      sc += countOcc(r.content || '', t, 2) * 1;
    }
    if (sc > 0) scored.push({ r, sc });
  }
  scored.sort((a, b) => b.sc - a.sc);
  const mx = scored.length ? scored[0].sc : 1;
  return scored.filter((x) => x.sc >= Math.max(6, mx * 0.25)).slice(0, limit || 3);
}

function toItem(r) {
  const rawTitle = String(r.title || '');
  const name = rawTitle.replace(/^(?:指导性?案例\s*\d+\s*号[：:\s]*|检例第\s*\d+\s*号[：:\s]*)/, '').replace(/[（(][^）)]*[）)]\s*$/, '').trim();
  const kp = String(r.key_points || '').replace(/\s+/g, ' ').trim();
  const kw = String(r.keywords || '').replace(/\s+/g, ' ').trim();
  let excerpt = '';
  if (kp) excerpt += r.source === 'spp' ? `【要旨】${kp}` : `【裁判要点】${kp}`;
  if (!excerpt) excerpt = String(r.content || '').replace(/\s+/g, ' ').trim();
  excerpt = excerpt.replace(/\s+/g, ' ').trim().slice(0, 500);
  const isSpp = r.source === 'spp';
  const url = isSpp
    ? 'https://www.spp.gov.cn/spp/jczdal/index.shtml'
    : 'https://www.court.gov.cn/fabu/gengduo/151.html';
  return {
    url,
    title: isSpp ? `检例第${r.case_no}号：${name}` : `指导性案例${r.case_no}号：${name}`,
    snippet: `${isSpp ? '最高人民检察院指导性案例（检例）' : '最高人民法院指导性案例'}｜发布 ${r.publish_date || '—'}${kw ? '｜关键词 ' + kw.slice(0, 60) : ''}`,
    excerpt,
    official: isSpp ? 'local_guiding_spp' : 'local_guiding_spc',
    unknown: false,
    offline: true,
    case_no: r.case_no,
    source: r.source,
  };
}

// 主入口：返回 { items, score, via, source } 或 null
function lookup(text, altText) {
  const s = `${text || ''} ${altText || ''}`;
  if (!/指导性?案例|检例/.test(s)) return null;
  const no = detectCaseNo(text) || detectCaseNo(altText || '');
  if (no) {
    const src = detectSource(s);
    let r = getByNo(src, no);
    if (!r) r = getByNo(src === 'spp' ? 'spc' : 'spp', no);
    if (r) return { items: [toItem(r)], score: 999, via: 'case_no', source: r.source };
  }
  const hits = searchByText(s, 3);
  if (!hits.length) return null;
  return { items: hits.map((h) => toItem(h.r)), score: hits[0].sc, via: 'keywords', source: hits[0].r.source };
}

module.exports = { lookup, getByNo, countAll, detectCaseNo, detectSource, DB_FILE };
