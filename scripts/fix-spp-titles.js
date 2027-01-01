#!/usr/bin/env node
// 修正最高检指导性案例（source='spp'）标题与正文前缀：
// 旧批次页格式为「案名 （检例第N号） 【要旨】...」，初次抓取按“检例第N号在前”解析导致标题错位；此脚本按页面原文重取案名。
const path = require('path');
let DatabaseSync;
try { ({ DatabaseSync } = require('node:sqlite')); } catch (e) {
  console.error('需要 Node.js >= 22.5（内置 node:sqlite）。当前：' + process.version);
  process.exit(1);
}
const DB = path.join(__dirname, '..', 'data', 'guiding-cases.db');
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const clean = (s) => String(s || '').replace(/\s+/g, ' ').trim();

const FALLBACK = {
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

(async () => {
  const db = new DatabaseSync(DB);
  const urls = db.prepare("select distinct url from cases where source='spp' and url is not null and url<>''").all().map((r) => r.url);
  const up = db.prepare("update cases set title=?, content=?, keywords=CASE WHEN ?<>'' THEN ? ELSE keywords END, key_points=CASE WHEN ?<>'' THEN ? ELSE key_points END where source='spp' and case_no=?");
  let fixed = 0, missingTitle = [];
  for (const u of urls) {
    let html;
    try {
      const r = await fetch(u, { headers: { 'user-agent': UA }, signal: AbortSignal.timeout(20000) });
      if (!r.ok) throw new Error('http_' + r.status);
      html = await r.text();
    } catch (e) { console.log('fetch fail', u, e.message); continue; }
    const text = html.replace(/<script[\s\S]*?<\/script>/gi, ' ').replace(/<style[\s\S]*?<\/style>/gi, ' ')
      .replace(/<[^>]+>/g, ' ').replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/\s+/g, ' ').trim();
    const spots = [];
    const re = /检例第\s*(\d+)\s*号/g;
    let m;
    while ((m = re.exec(text)) !== null) spots.push({ no: Number(m[1]), idx: m.index });
    for (let k = 0; k < spots.length; k++) {
      const no = spots[k].no;
      const before = text.slice(Math.max(0, spots[k].idx - 90), spots[k].idx);
      let name = '';
      const bm = before.match(/([^\s。；;，,【】]{2,50}?案)\s*(?:[（(]\s*)?$/);
      if (bm) name = clean(bm[1]);
      if (!name || name.length < 3) name = FALLBACK[no] || '';
      if (!name) { missingTitle.push(no); name = '最高人民检察院指导性案例'; }
      const nextIdx = k + 1 < spots.length ? spots[k + 1].idx : text.length;
      const seg = text.slice(spots[k].idx, nextIdx).replace(/^检例第\s*\d+\s*号\s*[）)]?\s*/, '').trim();
      const kwM = text.slice(Math.max(0, spots[k].idx - 4), nextIdx).match(/【?关键词】?\s*([\s\S]*?)(?=【?要旨|【?基本案情|【?检察机关|【?指导意义|【?相关规定)/);
      const kpM = seg.match(/【?要旨】?\s*([\s\S]*?)(?=【?基本案情|【?检察机关|【?指导意义|【?相关规定)/);
      const kw = kwM ? clean(kwM[1].replace(/^】/, '')) : '';
      const kp = kpM ? clean(kpM[1].replace(/^】/, '')) : '';
      up.run(`检例第${no}号：${name}`, clean(`${name} ${seg}`), kw, kw, kp, kp, no);
      fixed++;
    }
    await sleep(300);
  }
  const bad = db.prepare("select count(*) c from cases where source='spp' and (title like '%）%' or title like '%【%' or length(title)<9)").get().c;
  console.log(`FIXED=${fixed} pages=${urls.length} badTitlesLeft=${bad} noTitleFallback=${missingTitle.join(',') || 'none'}`);
  db.close();
})().catch((e) => { console.error('FATAL', e); process.exit(1); });
