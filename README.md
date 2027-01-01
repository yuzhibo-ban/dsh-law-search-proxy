# NEXUS // LIVE MONITOR

> 一个单文件、零依赖、科幻终端风的**实时监控大屏**：三视图切换、悬停示波器、请求详情弹层、启动过场动画。
> 打开即用（内置合成演示数据），也可接任意 JSON / SSE 后端。

**版本 1.1.0** · 最近更新 **2027-01-01** · 状态：**持续维护中** · 更新记录见 [CHANGELOG.md](CHANGELOG.md)

![overview](docs/overview.png)

## 亮点

- **单文件面板**：`index.html` 即整个应用（内联 CSS/JS，无 CDN、无外链字体、无图片依赖，离线可用）。
- **真正的交互**：
  - 顶栏 **总览 / 通道 / 核验** 三个视图切换（写入 URL hash：`#overview` `#channels` `#verify`，可分享/刷新保持）
  - 延迟示波器**悬停**显示「第 N 次 · xxx ms」；峰值 / 均值常显
  - 实时请求列表**点击任意一行**弹出详情层（时间、通道、耗时、Token、引用审计、状态等），`Esc` 或点遮罩关闭
  - 可点击 KPI 跳转到对应视图；`⛶ 全屏`、`重播过场`、可选 `音效`（WebAudio 合成，默认关）
- **启动过场**：约 3 秒的自检动画（旋转环 + 百分比 + 终端自检行 + 标题弹入），任意键 / 点击可跳过；同一标签页只播一次（`?intro=1` 强制、`?intro=0` 跳过）。
- **开箱即用的演示数据**：没有后端时自动启用**客户端合成数据**（每 3 秒生成一条新请求），页脚明确标注「内置演示数据（合成 · 非真实业务）」。
- **可接真实后端**：`CONFIG.apiUrl`（轮询 JSON）+ `CONFIG.streamUrl`（SSE 实时事件）两项配置；字段结构见下文。
- **轻量**：待机约 0.25% 单核、JS 堆约 1 MB、DOM 约 1.9k 节点；数据不变不重建 DOM；后台标签页暂停动画与轮询；尊重 `prefers-reduced-motion`。
- **响应式**：1366×768 及以上的总览/通道/核验三视图均一屏放下，无横向滚动；窄屏自动折列。

| 通道视图 | 核验视图 |
| --- | --- |
| ![channels](docs/channels.png) | ![verify](docs/verify.png) |

![intro](docs/intro.png)

## 快速开始

**方式 A：直接双击 `index.html`**（离线演示，`file://` 下自动使用内置演示数据）

**方式 B：本地静态服务器（推荐）**

```bash
node server.js            # → http://127.0.0.1:8787
node server.js 9000       # 自定义端口
```

`server.js` 只做静态托管 + `/health`；`/api/*` 返回 `503 {"demo":true}` 让页面回退演示数据（不会出现报错刷屏）。
部署到 GitHub Pages / 任意静态托管同样可用（纯静态，自动演示）。

**像原生应用一样弹出（无地址栏，可选）**：

```powershell
# Windows：先 node server.js，再以应用窗口打开
msedge --app=http://127.0.0.1:8787/ --window-size=1440,900
# 或 Chrome：
chrome --app=http://127.0.0.1:8787/ --window-size=1440,900
```

## 接入自己的数据

编辑 `index.html` 最顶部的 `CONFIG`（或在本文件前设置 `window.NEXUS_CONFIG` 覆盖）：

```js
var CFG = {
  brand: 'NEXUS // LIVE',              // 左上角标题
  tag: 'LIVE',                         // 标题下小标签
  subtitle: '检索增强网关 · 实时态势',   // 副标题
  apiUrl: '/api/showcase-data',        // 轮询接口（JSON，结构见下）
  streamUrl: '/api/stream',            // SSE 实时流（可选；不需要可设为 ''）
  pollMs: 5000,                        // 轮询间隔
  labels: { domain: '专项命中' },       // 第 5 张 KPI / 信号标签（可按领域改名）
  // 通道名与颜色（可追加/覆盖）
  channels: { vector_db: ['向量检索', '#00e5ff'] },
  // 能力模块：[caps 里的键, 名称, 说明]
  modules: [
    ['npc', '官方数据源', 'API · 直连'],
    ['localdb', '本地库兜底', 'SQLite / 本地索引']
  ]
};
```

接口不可用（404 / 503 / 断网 / `file://`）时自动切换到内置演示数据，页脚会显示「内置演示数据」。

### 轮询接口 `apiUrl`（GET，JSON）

```jsonc
{
  "ts": 1798785470328,
  "system": { "pid": 4821, "uptimeS": 3600, "rssMB": 42, "node": "v22", "port": 8787,
              "configReloads": 0, "upstream": "https://api.example.com", "logLevel": "info" },
  "today": {
    "requests": 137, "injected": 112, "avgMs": 842, "p50": 612, "p95": 2810, "directPct": 59,
    "tokens": { "prompt": 86420, "completion": 18930, "cached": 51230 },
    "audit": { "rows": 22, "refs": 31, "bad": 0, "cites": 14, "miss": 0 },
    "jp": 19, "guide": 11, "fuse": 16
  },
  "channels": { "npc_api": 47, "vector_db": 38, "local_guiding": 24, "bing-expanded": 16, "local_db": 9 },
  "caps": { "npc": 47, "localdb": 9, "guiding": 24, "jp": 2, "web": 16, "fuse": 16, "audit": 22, "local": 10 },
  "assets": {
    "statutes": 12840, "guiding": 486, "jpLaws": 3120,
    "graph": { "cases_with_refs": 402, "refs_total": 812, "distinct_articles": 540 },
    "eval": { "pass": 21, "total": 21, "avgMs": 610, "regressions": 0 }
  },
  "recent": [
    { "ts": "2027-01-01T07:15:35.000Z", "q": "合同违约金怎么计算", "ch": "npc_api", "dur": 230,
      "inj": true, "pt": 448, "ct": 120, "ar": 1, "ab": 0, "fuse": false, "jp": false, "status": 200 }
  ],
  "audits": [
    { "ts": "2027-01-01T07:15:02.000Z", "q": "合同违约金怎么计算", "items": 3, "refs": [1], "bad": [],
      "cites": [ { "ok": true, "kind": "statute", "name": "示例规范", "article": 12 } ] }
  ]
}
```

字段说明：

| 字段 | 含义 |
| --- | --- |
| `today.requests / injected / avgMs / p50 / p95 / directPct` | 今日请求数、注入参考次数、平均/P50/P95 耗时、直答率（%） |
| `today.tokens.{prompt,completion,cached}` | Token 消耗与缓存命中 |
| `today.audit.{rows,refs,bad,cites,miss}` | 引用审计：审计条数、引用次数、越界、已核验、未收录 |
| `today.jp / guide / fuse` | 第 5 张 KPI 的「专项命中」及副行「知识命中 / 融合」计数（按你的领域语义即可） |
| `channels` | 通道分布（键为通道名，值为次数）；`CFG.channels` 可改显示名与颜色，未登记的键自动用灰色显示 |
| `caps` | 能力模块命中计数（键与 `CFG.modules` 对应） |
| `assets` | 数据资产卡片（文档数、案例数、法规数、图谱统计、评测结果） |
| `recent[]` | 最近请求（最多取前 8 条展示）：`q` 问题、`ch` 通道、`dur` 耗时 ms、`pt/ct` Token、`ar/ab` 引用/越界、`inj` 是否注入、`fuse/jp` 信号 |
| `audits[]` | 最近引用核验记录：`refs` 引用的 `[n]` 编号、`bad` 越界编号、`cites` 核验结果（`kind: guiding` 显示为「名称N号」，其余显示「名称第N条」） |

### SSE 实时流 `streamUrl`（可选）

每条消息一行 `data: <JSON>\n\n`，新请求到达时插入列表首行并推入波形（带去重）：

```json
data: {"ts":"2027-01-01T07:15:40.000Z","user_head":"合同违约金怎么计算","channel":"vector_db","duration_ms":230,"injected":true,"prompt_tokens":448,"completion_tokens":120,"audit_refs":1,"audit_refs_bad":0,"status":200}
```

没有 SSE 时只靠轮询也能工作；没有后端时自动用内置演示数据。

## 行为细节

- **过场**：首次打开自动播放约 3 秒；点任意处 / 按任意键跳过；右上 `重播过场` 可重播。同一标签页刷新不重播（`sessionStorage`）；`?intro=1` 强制、`?intro=0` 跳过。
- **视图切换**：`#overview`（6 KPI + 延迟示波器 + 实时请求）、`#channels`（雷达 + 通道图例 + 能力模块）、`#verify`（引用核验 + 链路 + 资产/系统信息）。
- **演示模式**：页脚会显示「内置演示数据（合成 · 非真实业务）」。
- **省资源**：数据未变不重建对应 DOM；雷达扫描/示波器不会因轮询重置；`document.hidden` 时暂停字符雨、打字与轮询；`prefers-reduced-motion` 下关闭字符雨与装饰动画。自检行播完一轮即停。
- **浏览器**：Chrome / Edge / Firefox / Safari 现代版本（用到 `color-mix()`、CSS 嵌套外的常规特性；建议近两年版本）。

## 文件结构

```
index.html    单文件监控面板（CONFIG 在脚本顶部）
server.js     零依赖静态服务器（缺省端口 8787）
docs/         截图（overview / channels / verify / intro）
package.json  仅用于 `npm start`
LICENSE       MIT
```

## 说明与边界

- 本仓库只包含**通用监控面板**本身：无任何私有业务数据、账号信息或埋点；演示数据全部由浏览器在本地合成，不发起外部请求。
- `assets` / `jp` 等字段名沿用了一套通用检索网关的语义，可按 `CONFIG.labels`、`CONFIG.modules` 改文案；如需不同指标口径，改 `renderKpis` 里六张卡的取值即可（均为纯函数）。
- 没有内置登录/鉴权：如需公网部署，请把 `apiUrl` 放在你自己的鉴权网关之后。
- 已知取舍：单文件 ~72 KB（未压缩）便于分发；背景字符雨按 0.5 倍分辨率、约 16fps 绘制以省资源。

## 维护状态与更新记录

本项目**持续维护中**，后续改进会以新版本提交并更新 [CHANGELOG.md](CHANGELOG.md) 与 Git 标签。

| 版本 | 日期 | 主要内容 |
| --- | --- | --- |
| **v1.1.0** | 2027-01-01 | 版本标识与维护文档：页脚显示版本、新增 `CHANGELOG.md`、README 维护状态/路线图 |
| **v1.0.0** | 2027-01-01 | 首个公开版本：单文件面板、三视图、交互（示波器悬停 / 详情弹层 / KPI 跳转 / 全屏 / 音效）、启动过场、内置演示数据、JSON+SSE 后端契约、静态服务器 |

- 版本号位于 `package.json` 与 `index.html` 的 `CFG.version`（页脚可见）。
- Git 标签：`nexus-v1.0.0`、`nexus-v1.1.0`。
- 分支：本面板位于仓库 `yuzhibo-ban/dsh-law-search-proxy` 的 **`nexus-live-monitor`** 分支，与主项目其他分支互不影响。

### 路线图（计划中，可能调整）

- [ ] 更多后端适配示例（Node / Python 最小实现，含 `/api/showcase-data` 与 `/api/stream` 样例）
- [ ] 配置化布局与主题（通过 `CONFIG` 切换强调色 / 密度）
- [ ] 多语言界面（中 / 英）
- [ ] 更多数据自检与异常提示（接口超时、字段缺失的可视化提示）

> 有建议或问题欢迎在仓库开 Issue 交流；更新日志会持续记录每一次可见改动。

## License

[MIT](LICENSE)
