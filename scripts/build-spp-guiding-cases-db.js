#!/usr/bin/env node
// 抓取最高人民检察院官网「工作信息 > 指导性案例」公开批次页，解析 检例第N号 入库
// 数据源：https://www.spp.gov.cn/spp/jczdal/index.shtml（及 index_1.shtml ...）
// 输出：追加写入 data/guiding-cases.db（source='spp'）
// 用法：node scripts/build-spp-guiding-cases-db.js [--force]   （需 Node.js >= 22.5，内置 node:sqlite）
const fs = require('fs');
const path = require('path');
let DatabaseSync;
try { ({ DatabaseSync } = require('node:sqlite')); } catch (e) {
  console.error('需要 Node.js >= 22.5（内置 node:sqlite）。当前：' + process.version);
  process.exit(1);
}

const outPath = path.join(__dirname, '..', 'data', 'guiding-cases.db');
const FORCE = process.argv.includes('--force');
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36';
const BASE = 'https://www.spp.gov.cn';
const LIST = (i) => `${BASE}/spp/jczdal/index${i === 0 ? '' : '_' + i}.shtml`;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function get(url, tries = 3) {
  let lastErr = null;
  for (let i = 0; i < tries; i++) {
    try {
      const r = await fetch(url, { headers: { 'user-agent': UA, accept: 'text/html' }, signal: AbortSignal.timeout ? AbortSignal.timeout(20000) : undefined });
      if (!r.ok) throw new Error('http_' + r.status);
      return await r.text();
    } catch (e) { lastErr = e; await sleep(1000); }
  }
  throw lastErr || new Error('fail');
}
function stripHtml(html) {
  return html.replace(/<script[\s\S]*?<\/script>/gi, ' ').replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<[^>]+>/g, ' ').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/&ldquo;/g, '“').replace(/&rdquo;/g, '”')
    .replace(/&#\d+;/g, ' ').replace(/\s+/g, ' ').trim();
}
function clean(s) { return String(s || '').replace(/\s+/g, ' ').trim(); }

(async () => {
  // 1) 迁移表结构（如还是旧版单主键）
  const db = new DatabaseSync(outPath);
  const hasTable = !!db.prepare("select 1 from sqlite_master where type='table' and name='cases'").get();
  const cols = db.prepare("pragma table_info(cases)").all().map((c) => c.name);
  if (!hasTable) {
    db.exec(`CREATE TABLE cases(source TEXT NOT NULL, case_no INTEGER NOT NULL, title TEXT, publish_date TEXT, keywords TEXT, key_points TEXT, content TEXT, url TEXT, fetched_at TEXT, PRIMARY KEY(source, case_no))`);
    console.log('fresh schema (source, case_no) created');
  } else if (!cols.includes('source')) {
    db.exec('BEGIN');
    db.exec('ALTER TABLE cases RENAME TO cases_old');
    db.exec(`CREATE TABLE cases(source TEXT NOT NULL, case_no INTEGER NOT NULL, title TEXT, publish_date TEXT, keywords TEXT, key_points TEXT, content TEXT, url TEXT, fetched_at TEXT, PRIMARY KEY(source, case_no))`);
    db.exec("INSERT INTO cases SELECT 'spc', case_no, title, publish_date, keywords, key_points, content, url, fetched_at FROM cases_old");
    db.exec('DROP TABLE cases_old');
    db.exec('COMMIT');
    console.log('schema migrated to (source, case_no)');
  }
  const have = new Set(db.prepare("select case_no from cases where source='spp'").all().map((r) => r.case_no));

  // 2) 列表页收集批次链接
  const batches = new Map();
  for (let i = 0; i <= 8; i++) {
    if (i === 1) continue; // 该站 index_1.shtml 是跳转/占位页，实际列表从 index_2 开始
    let html;
    try { html = await get(LIST(i)); } catch (e) { console.log('list fail', i, e.message); break; }
    let added = 0;
    const re = /<a[^>]+href="([^"]*\/jczdal\/[^"]*\.shtml)"[^>]*>([\s\S]*?)<\/a>/gi;
    let m;
    while ((m = re.exec(html)) !== null) {
      const title = clean(m[2].replace(/<[^>]+>/g, ''));
      if (!/指导性案例/.test(title)) continue;
      if (/index\.shtml$/.test(m[1])) continue;
      if (!batches.has(m[1])) { batches.set(m[1], title); added++; }
    }
    console.log(`list page ${i}: +${added}, total ${batches.size}`);
    if (added === 0) break;
    await sleep(300);
  }

  // 3) 批次详情页解析
  const ins = db.prepare('insert or replace into cases(source,case_no,title,publish_date,keywords,key_points,content,url,fetched_at) values(?,?,?,?,?,?,?,?,?)');
  let added = 0, fail = 0, totalCases = 0;
  for (const [href, batchTitle] of batches) {
    const url = /^https?:/.test(href) ? href : BASE + href;
    let html;
    try { html = await get(url); } catch (e) { fail++; console.log('batch fail', batchTitle, e.message); continue; }
    const text = stripHtml(html);
    const dateM = text.match(/时间[：:]\s*(\d{4}-\d{2}-\d{2})/);
    const publish = dateM ? dateM[1] : '';
    // 切分：以“检例第N号”为界（部分页面写作“检例第 N 号”）
    const spots = [];
    const re = /检例第\s*(\d+)\s*号/g;
    let m;
    while ((m = re.exec(text)) !== null) spots.push({ no: Number(m[1]), idx: m.index, end: re.lastIndex });
    if (!spots.length) { console.log('no cases in', batchTitle, url); continue; }
    for (let k = 0; k < spots.length; k++) {
      const no = spots[k].no;
      const segEnd = k + 1 < spots.length ? spots[k + 1].idx : text.length;
      const seg = text.slice(spots[k].idx, segEnd).trim();
      if (seg.length < 60) continue;
      totalCases++;
      if (!FORCE && have.has(no)) continue;
      // 标题：检例第N号 之后到 关键词 之前
      let titleRaw = seg.replace(/^检例第\s*\d+\s*号/, '').trim();
      const kwi = titleRaw.indexOf('关键词');
      let name = (kwi > 0 ? titleRaw.slice(0, kwi) : titleRaw).replace(/[（(][^）)]*[）)]\s*$/, '').trim();
      // 去掉可能残留的批次/日期前缀噪声
      name = clean(name.replace(/^[：:·\s]+/, '')).slice(0, 80);
      if (!name) name = batchTitle;
      const kwM = seg.match(/关键词\s*([\s\S]*?)(?=要旨|裁判要旨|基本案情|检察机关|指导意义|相关规定)/);
      const kpM = seg.match(/(?:要旨|裁判要旨)\s*([\s\S]*?)(?=基本案情|检察机关|指导意义|相关规定)/);
      const keywords = kwM ? clean(kwM[1]) : '';
      const keyPoints = kpM ? clean(kpM[1]) : '';
      const title = `检例第${no}号：${name}`;
      ins.run('spp', no, title, publish, keywords, keyPoints, clean(seg), url, new Date().toISOString());
      added++;
    }
    if (added % 20 === 0 && added) console.log('progress added', added, 'last batch', batchTitle);
    await sleep(300);
  }
  const c = db.prepare("select count(*) c, max(case_no) m from cases where source='spp'").get();
  const miss = [];
  for (let i = 1; i <= (c.m || 0); i++) if (!db.prepare("select 1 from cases where source='spp' and case_no=?").get(i)) miss.push(i);
  console.log(`SPP DONE total=${c.c} max=${c.m} added=${added} failBatches=${fail} parsedSegments=${totalCases} missing=${miss.length}${miss.length ? ' -> ' + miss.slice(0, 20).join(',') : ''}`);
  console.log('db size MB:', (fs.statSync(outPath).size / 1048576).toFixed(2));
  db.close();
})().catch((e) => { console.error('FATAL', e); process.exit(1); });
