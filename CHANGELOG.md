# Changelog

本项目的所有重要更新记录在此。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [1.1.0] - 2027-01-01

**维护更新：可追溯的版本标识 + 维护状态与更新记录。**

### Added

- `CHANGELOG.md`：公开的更新日志，记录每个版本的变更。
- 页面页脚显示运行版本（`v1.1.0`，由 `CFG.version` 控制，可在 `CONFIG` 中覆盖）。
- README 新增「维护状态与更新记录」「路线图」章节，明确项目处于持续维护状态。

### Changed

- `package.json` 版本升至 `1.1.0`。
- README 顶部补充版本与最近更新日期标识，并与 `CHANGELOG.md` 互相链接。

### Notes

- 本版本不改变监控面板的功能与数据契约：`CONFIG`、`/api/showcase-data`（JSON）、`/api/stream`（SSE）与 v1.0.0 完全兼容。
- 无后端时仍自动使用浏览器本地合成的演示数据；`node server.js` 用法不变。

## [1.0.0] - 2027-01-01

**首个公开版本：单文件科幻终端风实时监控面板。**

### Added

- **单文件面板** `index.html`（内联 CSS/JS，零依赖、无 CDN、无外链资源，离线可用）。
- **三个可切换视图**：总览 `#overview`、通道 `#channels`、核验 `#verify`，写入 URL hash，刷新/分享保持。
- **交互**：
  - 延迟示波器悬停读数（第 N 次 · xxx ms），峰值 / 均值常显；
  - 实时请求行点击弹出详情层（通道、耗时、Token、引用审计、状态、信号），`Esc` / 遮罩关闭；
  - 可点击 KPI 跳转到对应视图；
  - `⛶ 全屏`、`重播过场`、可选 `音效`（WebAudio 合成，默认关）。
- **启动过场**：约 3 秒自检动画（旋转核心 + 百分比 + 终端自检行 + 标题弹入），点击 / 任意键跳过；`?intro=1` 强制、`?intro=0` 跳过；同标签页只播一次。
- **开箱即用的演示数据**：无后端（`file://` 或接口不可用）时自动用客户端合成数据，页脚明确标注「内置演示数据（合成 · 非真实业务）」。
- **可接任意后端**：`CONFIG.apiUrl`（轮询 JSON）+ `CONFIG.streamUrl`（SSE），字段契约见 README；通道名/颜色/能力模块/KPI 标签均可通过 `CONFIG` 定制。
- **性能与可访问性**：数据未变不重建 DOM；字符雨 0.5 倍分辨率约 16fps；后台标签页暂停动画与轮询；尊重 `prefers-reduced-motion`；自检行播完即停。
- **响应式**：1366×768 及以上三视图均一屏放下，无横向滚动。
- **零依赖静态服务器** `server.js`（`node server.js` → `http://127.0.0.1:8787`，`/api/*` 返回 503 让页面自动回退演示数据；拦截目录穿越）。
- 截图 `docs/overview.png`、`channels.png`、`verify.png`、`intro.png`；MIT 许可证。

[1.1.0]: https://github.com/yuzhibo-ban/dsh-law-search-proxy/compare/nexus-v1.0.0...nexus-v1.1.0
[1.0.0]: https://github.com/yuzhibo-ban/dsh-law-search-proxy/releases/tag/nexus-v1.0.0
