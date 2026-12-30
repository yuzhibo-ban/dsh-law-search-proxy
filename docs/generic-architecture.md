# Generic Edition · 架构与请求生命周期

本文描述 `generic-v1` 分支的实现结构。个人版（`main`）与本结构不兼容，请勿混用。

## 1. 组件分层

```
┌─────────────────────────────────────────────────────────────┐
│ 客户端（任意 OpenAI 兼容 UI / SDK）                          │
└───────────────────────────┬─────────────────────────────────┘
                            │ POST /v1/chat/completions
┌───────────────────────────▼─────────────────────────────────┐
│ dsh-search-proxy.js（单文件主服务）                          │
│                                                             │
│  ① 鉴权解析  resolveClientAuth(req)                          │
│     headers.authorization > UPSTREAM_API_KEY > (可选)凭据文件 │
│  ② 策略解析  lib/strategies.js → active()                    │
│  ③ 检索注入  lib/adapters.js → search(query) → 切片拼入上下文 │
│  ④ 工具门控  applyToolPolicy() / 轮次熔断                     │
│  ⑤ 转发      lib/upstreams.js → chat()                      │
│  ⑥ 日志脱敏  白名单字段 + 截断 + 剥离 data URI/Base64         │
└───────────────────────────┬─────────────────────────────────┘
                            │
        ┌───────────────────┼───────────────────┐
        ▼                   ▼                   ▼
   upstream(A)         upstream(B)          ...
   OpenAI 兼容          OpenAI 兼容
```

四个外挂模块通过 `lib/*.js` 以 CommonJS 方式 `require` 进主服务，主服务启动时只做一次初始化（`UPSTREAMS_LIB.init()`、`STRATEGIES_LIB.active()`），后续请求全部读内存态，避免每请求重复解析配置。

## 2. 配置装载（`lib/env.js`）

```
真实环境变量 → .env → config.json → 内置默认值
                 │         │
                 └─ 别名迁移 ┘
```

- `.env` 解析器支持：`#` 注释、`KEY=value`、`export KEY=value`、单/双引号包裹、值内含 `=`。
- `config.json` 的 camelCase 键（`upstreamBaseUrl`）自动映射成 `UPPER_SNAKE`（`UPSTREAM_BASE_URL`）。
- 别名迁移保证旧配置可用：`MAX_ROUNDS → TOOL_GATE_MAX_ROUNDS`、`MAX_TOOLS → TOOL_GATE_MAX_TOOLS`、`UPSTREAM_BASE_URL → UPSTREAM_BASE / UPSTREAM_URL`、`HOST → PROXY_HOST`。
- **启动校验**（失败即 `process.exit(2)`）：
  - `port` 必须是 1–65535 的整数；
  - 至少存在一个上游；
  - 每个上游 `baseUrl` 必须以 `http://` 或 `https://` 开头；
  - `UPSTREAMS` 必须是合法 JSON 数组。
- **零配置可启动**：未提供任何上游时，兜底 `http://127.0.0.1:11434/v1`（Ollama 默认地址，无需密钥）。

## 3. 策略（`lib/strategies.js`）

`applyToolPolicy(payload, strategy)` 返回 `{ mode, stripped, kept, dropped }`：

| mode | 处理 |
| --- | --- |
| `strip` | 删除 `tools`、`tool_choice`、`parallel_tool_calls`；模型只能纯文本回答 |
| `whitelist` | 保留 `allowedTools` 命中项，其余移除；全部被移除时等同 `strip` |
| `passthrough` | 不改动工具字段，仅保留熔断 |

熔断逻辑保留个人版行为：统计 `tool_calls` 与 `role === 'tool'` 消息数取较大者，达到 `maxRounds` 或提出工具数达到 `maxTools` 后，注入"不得再调用工具，直接给结论"的指令，`persona` 一并拼在系统侧。`maxRounds = 0` 表示第一轮即禁工具（等价 lean）。

策略来源：`strategies.json`（`STRATEGY_FILE` 可改），内置 `lean / docs / passthrough`，用户新增条目即可用 `TOOL_MODE=<name>` 启用。

## 4. 多上游（`lib/upstreams.js`）

- 初始化：按 `weight` 降序排序，权重相同时保持声明顺序（稳定）。
- 选路：`chat()` 依次尝试，成功即返回 `{ status, body, upstream, attempts }`。
- 回退条件：连接错误、5xx、超时；连续失败达 `UPSTREAM_MAX_FAIL` 后该上游进入冷却，`UPSTREAM_HEALTH_INTERVAL_MS` 后后台探活恢复。
- `400` 特例：上游明确拒绝请求体（多为不支持的字段或工具格式）时，剥离工具与可疑字段后**降级重试一次**，仍失败才向上返回。
- `GET /v1/models`：对各上游并发探测 `/models`，聚合成标准 `{ object: 'list', data: [...] }`；全部失败时返回 `{ data: [], degraded: true, errors: [...] }`（200，不 500），只读不写配置。

## 5. 检索适配器（`lib/adapters.js`）

```
search(query, opts) → [{ title, snippet, url, confidence, source }]
```

| 适配器 | 实现 | 降级行为 |
| --- | --- | --- |
| `generic-web` | 请求 Bing / 360 结果页并解析标题、摘要、链接 | 解析失败返回空数组，不抛错 |
| `statute` | 请求 `STATUTE_API_ENDPOINT`；未配置时用 `STATUTE_SITE` 走 `site:` 限定检索 | **未配置 endpoint 且无 site 时自动跳过**，`/health.degraded` 标记 `statute:not-configured` |

注入规则：

- 单条切片超过 `SLICE_MAX_CHARS` 截断；
- `SLICE_TITLE_CHECK=1` 时校验标题与正文关键词重合度，不达阈值的结果直接拒收（防"标题党"污染上下文）；
- `REJECT_LOW_CONFIDENCE > 0` 时丢弃置信度低于阈值的条目；
- `GUARD_DIRECTIVE_ON=1` 时在系统侧注入"资料不足应明确说明，禁止编造"的指令。

`register(adapter)` 可挂载自定义适配器，`SEARCH_PROVIDER` 用逗号串控制启用顺序。

## 6. 监控端点（`/health`）

```json
{
  "status": "ok",
  "uptime": 123.4,
  "version": "1.0.0-generic",
  "upstreams": [{ "name": "primary", "baseUrl": "https://…", "ok": true, "fail": 0, "lastOkAt": "…", "hasKey": true }],
  "cache": { "entries": 0, "hits": 0, "misses": 0 },
  "strategy": { "name": "docs", "toolMode": "whitelist", "maxRounds": 20, "maxTools": 40 },
  "config": { "port": 8080, "host": "127.0.0.1", "dataDir": "…", "logDir": "…", "logLevel": "info", "statuteConfigured": false },
  "degraded": []
}
```

原纯文本版本保留在 `/health/detail`，供旧脚本与人工排障使用。

## 7. 日志与脱敏

- 落盘：`${LOG_DIR}/proxy-YYYY-MM-DD.jsonl`，按天切分。
- 白名单字段：`method / path / status / durationMs / upstream / model / toolMode / rounds / tools`；请求体只记摘要统计（字符数、消息条数），不记原文。
- 剥离：`data:` URI、长度超过阈值的 Base64 段、超长 URL。
- 截断：单字段 > 2000 字符截断；`messages` 视图仅保留首尾各 6 条。
- 抓包视图：额外移除 `image_url / video_url / input_audio / file_data`。

## 8. 与个人版的差异清单

| 维度 | `main`（个人版） | `generic-v1`（通用版） |
| --- | --- | --- |
| 端口 | 固定 8799 | `PORT`，默认 8080 |
| 上游 | 单一固定地址 + 智谱检索 | 多上游池 + 权重 + 回退 |
| 配置 | `config/proxy-settings.json` | 环境变量 / `.env` / `config.json` 三级 |
| 预设 | 硬编码 lean / docs | 策略 JSON，可自定义 |
| 法条库 | 固定 endpoint | 可配置，未配置自动降级 |
| 凭据 | 读本机 `.dsh/.credentials.yaml` | 默认不读，需 `ALLOW_DSH_CREDENTIALS=1` |
| `/health` | 纯文本 | JSON（文本版移至 `/health/detail`） |
| 部署 | Windows 计划任务 + VBS | node / npm / Docker / systemd |
