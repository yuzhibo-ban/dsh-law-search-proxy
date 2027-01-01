#!/usr/bin/env node
// 补齐最高检指导性案例中未出现在批次列表页的 11 件（检例第57–59、81–84、90–93号）
// 来源：最高检官网发布会页，以及上海市检察院、嘉兴市检察院官网公开转载页（均为公开、无需登录）
// 用法：node scripts/fill-spp-missing.js   （需 Node.js >= 22.5，内置 node:sqlite）
'use strict';

const path = require('path');
let DatabaseSync;
try { ({ DatabaseSync } = require('node:sqlite')); } catch (e) {
  console.error('需要 Node.js >= 22.5（内置 node:sqlite）。当前：' + process.version);
  process.exit(1);
}

const DB = process.env.OFFLINE_GUIDING_DB || path.join(__dirname, '..', 'data', 'guiding-cases.db');
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36';

// 官方案名（用于标题与正文首行）
const TITLES = {
  57: '某实业公司诉某市住房和城乡建设局征收补偿认定纠纷抗诉案',
  58: '浙江省某市国土资源局申请强制执行杜某非法占地处罚决定监督案',
  59: '湖北省某县水利局申请强制执行肖某河道违法建设处罚决定监督案',
  81: '无锡F警用器材公司虚开增值税专用发票案',
  82: '钱某故意伤害案',
  83: '琚某忠盗窃案',
  84: '林某彬等人组织、领导、参加黑社会性质组织案',
  90: '许某某、包某某串通投标立案监督案',
  91: '温某某合同诈骗立案监督案',
  92: '上海甲建筑装饰有限公司、吕某拒不执行判决立案监督案',
  93: '丁某某、林某某等人假冒注册商标立案监督案',
};

const PAGES = [
  { u: 'https://www.spp.gov.cn/spp/zdgz/201909/t20190925_432908.shtml', d: '2019-09-25' },
  { u: 'https://www.sh.jcy.gov.cn/efjc/jcdt/tzgg/71940.jhtml', d: '2020-11-24' },
  { u: 'https://www.jiaxing.jcy.gov.cn/pinghu/contents/633/1433.html', d: '2020-12-21' },
];

const clean = (s) => String(s || '').replace(/\s+/g, ' ').trim();
function stripHtml(html) {
  return String(html || '')
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/&ldquo;/g, '“').replace(/&rdquo;/g, '”')
    .replace(/\s+/g, ' ').trim();
}

(async () => {
  const db = new DatabaseSync(DB);
  const hasTable = !!db.prepare("select 1 from sqlite_master where type='table' and name='cases'").get();
  if (!hasTable) { console.error('未找到 cases 表，请先运行 scripts/build-guiding-cases-db.js'); process.exit(1); }
  const cols = new Set(db.prepare('pragma table_info(cases)').all().map((c) => c.name));
  if (!cols.has('source')) { console.error('表结构缺少 source 列，请先运行 scripts/build-spp-guiding-cases-db.js'); process.exit(1); }

  const ins = db.prepare('insert or replace into cases(source,case_no,title,publish_date,keywords,key_points,content,url,fetched_at) values(?,?,?,?,?,?,?,?,?)');
  let filled = 0;
  const failed = [];
  for (const page of PAGES) {
    let html;
    try {
      const r = await fetch(page.u, { headers: { 'user-agent': UA }, signal: AbortSignal.timeout ? AbortSignal.timeout(20000) : undefined });
      if (!r.ok) throw new Error('http_' + r.status);
      html = await r.text();
    } catch (e) { console.log('fetch fail', page.u, e.message); continue; }
    const text = stripHtml(html);
    const re = /检例第\s*(\d+)\s*号/g;
    const spots = [];
    let m;
    while ((m = re.exec(text)) !== null) spots.push({ no: Number(m[1]), idx: m.index });
    for (let k = 0; k < spots.length; k++) {
      const no = spots[k].no;
      if (!TITLES[no]) continue; // 只补这 11 件，其余编号以批次页为准
      const next = spots.slice(k + 1).find((x) => x.idx > spots[k].idx);
      const seg = text.slice(spots[k].idx, next ? next.idx : text.length)
        .replace(/^检例第\s*\d+\s*号\s*[）)]?\s*/, '').trim();
      if (seg.length < 80) { failed.push(no); continue; }
      const kwM = seg.match(/关键词\s*([^【\s][\s\S]*?)(?=【?要旨|【?基本案情|【?检察机关|【?指导意义|【?相关规定)/);
      const kpM = seg.match(/【?要旨】?\s*([\s\S]*?)(?=【?基本案情|【?检察机关|【?指导意义|【?相关规定)/);
      const kw = clean((kwM && kwM[1] || '').replace(/^】/, ''));
      const kp = clean((kpM && kpM[1] || '').replace(/^】/, ''));
      ins.run('spp', no, `检例第${no}号：${TITLES[no]}`, page.d, kw, kp, clean(`${TITLES[no]} ${seg}`), page.u, new Date().toISOString());
      filled++;
    }
  }

  const c = db.prepare("select count(*) c, max(case_no) m from cases where source='spp'").get();
  const missing = [];
  for (let i = 1; i <= (c.m || 0); i++) if (!db.prepare("select 1 from cases where source='spp' and case_no=?").get(i)) missing.push(i);
  console.log(`SPP FILL DONE filled=${filled} failed=${failed.length}${failed.length ? ' -> ' + failed.join(',') : ''} | spp total=${c.c} max=${c.m} missing=${missing.length}${missing.length ? ' -> ' + missing.join(',') : ''}`);
  db.close();
})().catch((e) => { console.error('FATAL', e); process.exit(1); });
