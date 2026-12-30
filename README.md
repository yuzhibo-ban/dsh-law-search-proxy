# DSH Search Proxy · Generic Edition

> **⚠️ 分支说明（先读这一段）**
>
> | 分支 / 产物 | 定位 | 建议 |
> | --- | --- | --- |
> | `main` | **个人生产定制版**：作者本机 DSH 桌面端在用，含本地路径假设、个人预设、私有法条库地址 | ❌ 不推荐直接复用 |
> | `generic-v1` / Releases（`v1.0.0-generic`） | **通用版**：零硬编码、全配置外置、按 `.env.example` 填完即可运行 | ✅ 推荐使用 |
>
> 两条分支的代码完全隔离，互不影响。通用版功能只在这里维护。

一个夹在「聊天客户端」与「OpenAI 兼容模型服务」之间的**可编程反向代理**。它在请求转发链路上做三件事：

1. **工具门控**：按策略剥离 / 白名单放行 `tools`，并在轮次或工具数超限时把会话收敛为纯文本回答；
2. **检索注入**：按插件化的检索适配器先取外部资料，把切片拼进上下文，附带"资料不足应拒答"的防幻觉指令（可关）；
3. **多上游与降级**：可配置多个 OpenAI 兼容上游，失败自动回退，`400` 自动降级重试一次。

单文件服务端（`dsh-search-proxy.js`）+ 4 个外挂模块（`lib/`），**零第三方运行时依赖**，Node.js ≥ 18 即可。

---

## Quick Start（5 分钟跑起来）

```bash
git clone -b generic-v1 https://github.com/yuzhibo-ban/dsh-law-search-proxy.git
cd dsh-law-search-proxy

cp .env.example .env      # 修改 PORT / UPSTREAM_BASE_URL / UPSTREAM_API_KEY
node dsh-search-proxy.js  # 或 npm start

curl http://127.0.0.1:8080/health
```

把客户端的 Base URL 指向 `http://127.0.0.1:8080/v1` 即可。代理对外暴露与 OpenAI 一致的：

| 接口 | 说明 |
| --- | --- |
| `POST /v1/chat/completions` | 主链路：检索注入 → 工具门控 → 转发上游 |
| `GET /v1/models` | 聚合各上游可用模型（只读探测，不写配置） |
| `GET /health` | JSON 健康信息：`status / uptime / version / upstreams / cache / strategy / config` |
| `GET /health/detail` | 原文本版诊断详情（兼容旧脚本） |
| `GET /dashboard` | 内置只读仪表盘 |

**最小可启动条件**：什么都不配，默认监听 `127.0.0.1:8080`、上游兜底为本地 `http://127.0.0.1:11434/v1`（Ollama 默认端口），零密钥可起。

---

## 配置

### 三级优先级

```
真实环境变量  >  .env 文件  >  config.json  >  内置默认值
```

- `.env`：由 `lib/env.js` 解析（支持 `#` 注释、`KEY=value`、引号包裹、`export` 前缀）。
- `config.json`：与 `.env` 等价的另一种写法，键名用 camelCase（`upstreamBaseUrl`），加载时扁平化为 `UPSTREAM_BASE_URL`。路径由 `CONFIG_FILE` 指定，默认 `./config.json`。
- 任一必填项非法，进程**直接报错退出**，不会静默空跑：

```text
[config] 启动配置校验失败，已退出：
  - 端口非法：99999（期望 1-65535 的整数，来源 PORT / config.json.port）
[config] 请参考 .env.example 配置后重试。
```

### 关键变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PORT` / `HOST` | `8080` / `127.0.0.1` | 监听地址；容器内需 `0.0.0.0` |
| `UPSTREAM_BASE_URL` | `http://127.0.0.1:11434/v1` | 单上游地址，`/chat/completions` 自动补全；`http` 与 `https` 均支持 |
| `UPSTREAM_API_KEY` | 空 | 上游密钥；留空则透传客户端 `Authorization` |
| `UPSTREAMS` | 空 | 多上游 JSON 数组（见下） |
| `SEARCH_PROVIDER` | `generic-web,statute` | 逗号分隔的检索适配器链 |
| `STATUTE_API_ENDPOINT` | 空 | 法条库接口；**留空即自动降级为纯通用搜索**，不报错 |
| `DATA_DIR` / `LOG_DIR` | `./data` / `${DATA_DIR}/logs` | 数据与日志目录，可指向任意路径 |
| `LOG_LEVEL` | `info` | `debug / info / warn / error` |
| `TOOL_MODE` | `docs` | `lean / docs / passthrough / 自定义策略名` |
| `MAX_ROUNDS` / `MAX_TOOLS` | `20` / `40` | 轮次与工具数熔断上限（覆盖策略内设置） |
| `FETCH_TIMEOUT_MS` | `8000` | 单次外部抓取超时 |
| `SLICE_MAX_CHARS` | `500` | 检索切片最大字符数 |
| `SLICE_TITLE_CHECK` | `1` | 标题—正文一致性校验开关 |
| `REJECT_LOW_CONFIDENCE` | `0` | 低于该置信度的检索结果丢弃（0 = 不过滤） |
| `GUARD_DIRECTIVE_ON` | `1` | 是否注入"资料不足应拒答"防幻觉指令 |

### 多上游

```bash
UPSTREAMS='[{"name":"primary","baseUrl":"https://a.example.com/v1","apiKey":"sk-a","weight":10},
            {"name":"backup","baseUrl":"https://b.example.com/v1","apiKey":"sk-b","weight":1}]'
UPSTREAM_HEALTH_INTERVAL_MS=30000   # 探活间隔
UPSTREAM_MAX_FAIL=2                 # 连续失败多少次触发回退
```

选择规则：按 `weight` 降序优先，连续失败达阈值自动切下一个；上游返回 `400` 时自动降级重试一次（去掉工具/多余字段的简化请求）。`/health.upstreams` 会给出每个上游的 `ok / fail / lastOkAt / lastErr / hasKey`。

---

## 工具策略（Strategy）

策略就是一份 JSON，放在 `strategies.json`（或 `STRATEGY_FILE` 指定的文件）。内置三份：

```json
{
  "name": "lean",
  "toolMode": "strip",
  "allowedTools": [],
  "maxRounds": 0,
  "maxTools": 0,
  "persona": "禁止调用任何工具，仅以纯文本回答。"
}
```

```json
{
  "name": "docs",
  "toolMode": "whitelist",
  "allowedTools": ["run_python", "tool-fs", "tool-pwsh", "load_workspace_dependencies"],
  "maxRounds": 20,
  "maxTools": 40,
  "persona": "可调用白名单工具完成文档类任务。"
}
```

| `toolMode` | 行为 |
| --- | --- |
| `strip` | 从请求中移除全部 `tools` / `tool_choice`，模型只能纯文本回答 |
| `whitelist` | 仅保留 `allowedTools` 中的工具，其余剥离 |
| `passthrough` | 原样放行，仅保留轮次/工具数熔断 |

- 熔断：`maxRounds` / `maxTools` 超限后注入"不得再调用工具，直接给出结论"的指令（`persona` 会一并拼入）；
- 新增策略：在 `strategies.json` 里加一条，然后 `TOOL_MODE=你的策略名`；
- 覆盖：环境变量 `MAX_ROUNDS` / `MAX_TOOLS` 优先级高于策略内数值。

---

## 检索适配器

统一接口（`lib/adapters.js`）：

```js
adapter.search(query, opts) -> [{ title, snippet, url, confidence, source }]
```

| 适配器 | 是否需要密钥 | 说明 |
| --- | --- | --- |
| `generic-web` | 否 | 内置通用网页搜索（Bing / 360 HTML 结果页解析），`SEARCH_ENGINE` 切换 |
| `statute` | 视部署 | 法条库适配器，`STATUTE_API_ENDPOINT` 可配置；**未配置时自动跳过并标记降级**，不影响主链路 |

扩展方式：

```js
const adapters = require('./lib/adapters');
adapters.register({
  name: 'my-corpus',
  enabled: true,
  async search(query, opts) {
    return [{ title: '...', snippet: '...', url: '...', confidence: 0.8, source: 'my-corpus' }];
  },
});
```

切片长度 `SLICE_MAX_CHARS`、标题—正文一致性阈值 `SLICE_TITLE_CHECK`、低置信度拒收 `REJECT_LOW_CONFIDENCE`、防幻觉指令开关 `GUARD_DIRECTIVE_ON` 全部可配置。

---

## 部署

### 直接运行

```bash
node dsh-search-proxy.js
npm start                # 等价
```

### Docker

```bash
cp .env.example .env
docker compose up -d --build
curl http://127.0.0.1:8080/health
```

`docker-compose.yml` 默认把宿主端口绑定在 `127.0.0.1`，不暴露到公网；数据与日志分别挂载 `./data`、`./logs`。

### systemd

```bash
sudo cp deploy/systemd/dsh-search-proxy.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now dsh-search-proxy
journalctl -u dsh-search-proxy -f
```

示例单元已包含 `ProtectSystem=strict`、`NoNewPrivileges`、独立用户等加固项，按实际路径（`/opt/dsh-search-proxy`）与用户（`dshproxy`）调整。

---

## 排错 FAQ

**Q1. 启动即退出，提示"启动配置校验失败"？**
按提示逐条修正。最常见：`PORT` 不是 1–65535 的整数；上游地址缺少 `http://` 或 `https://`；`UPSTREAMS` 不是合法 JSON 数组。

**Q2. `/health` 返回 200 但 `upstreams[].ok=0`、`lastErr` 有值？**
代理自身是健康的，问题在上游连通性：检查 `UPSTREAM_BASE_URL` 是否可达、`UPSTREAM_API_KEY` 是否有效、容器内是否需把 `127.0.0.1` 换成宿主地址（`host.docker.internal`）。

**Q3. `/v1/models` 返回 `{"data":[],"degraded":true}`？**
上游未实现 `/models` 或探测失败。属正常降级：把 `UPSTREAM_MODEL` 显式写上即可，`/v1/chat/completions` 不受影响。

**Q4. 客户端报"模型不支持 tools"或工具调用没生效？**
先看 `/health.strategy.toolMode`：`lean` 会剥离全部工具，`whitelist` 只放行白名单。把你的工具名加入 `allowedTools` 或改用 `TOOL_MODE=passthrough`。

**Q5. 明明配置了工具，第二轮就不让调了？**
触发熔断：`MAX_ROUNDS` / `MAX_TOOLS` 到顶后会强制纯文本收敛。按需调大这两个值。

**Q6. 检索没有注入，日志里 `degraded` 非空？**
`statute` 适配器未配置 `STATUTE_API_ENDPOINT` 时会自动降级，只用 `generic-web`。若连通用搜索也失败，检查出网与 `FETCH_TIMEOUT_MS`。

**Q7. 日志在哪？**
`${LOG_DIR}/proxy-YYYY-MM-DD.jsonl`，按天切分。`/health` 不落盘，可随时轮询。

---

## 安全说明

- **鉴权不落盘**：代理不读取任何本地凭据文件。优先透传客户端 `Authorization`；未带时回落到你配置的 `UPSTREAM_API_KEY`。早期版本读取 `.dsh/.credentials.yaml` 的行为已移除，需显式设置 `ALLOW_DSH_CREDENTIALS=1` 才会启用。
- **日志脱敏**：日志按白名单字段落盘，`data:` URI、超长 Base64、长 URL 会被剥离或截断；抓包视图额外剥离 `image_url / video_url / input_audio / file_data`，`messages` 仅保留首尾各 6 条，单字段超过 2000 字符截断。
- **仓库卫生**：`.gitignore` 覆盖 `.env`、`.credentials.yaml`、`job-intel.json`、`npc-cache.json`、`logs/`、`data/`、`node_modules/`、`*.bak`；提交前执行 `npm run scan:secrets`（正则扫描真实密钥特征，命中即退出码 1）。
- **网络暴露**：默认只监听 `127.0.0.1`。需要跨机访问时请自行加反向代理与鉴权，本代理本身不做多租户隔离。
- **数据来源**：检索内容来自外部网页/你的法条库，代理会注入"资料不足应拒答"的指令降低幻觉，但不做事实核查保证。

---

## 目录结构

```
.
├── dsh-search-proxy.js          # 主服务（单文件，HTTP 代理 + 门控 + 注入）
├── lib/
│   ├── env.js                   # 配置装载：环境变量 > .env > config.json > 默认值 + 启动校验
│   ├── strategies.js            # 策略装载与应用（strip / whitelist / passthrough）
│   ├── upstreams.js             # 多上游池：权重选择、探活、失败回退、400 降级重试
│   └── adapters.js              # 检索适配器：generic-web / statute / 自定义
├── strategies.json              # 内置 lean / docs / passthrough 策略
├── config.example.json          # config.json 示例
├── .env.example                 # 环境变量示例（全部可留空）
├── deploy/systemd/              # systemd 单元示例
├── scripts/
│   ├── smoke-test.js            # 冒烟测试（20 项断言，无外网依赖）
│   └── scan-secrets.js          # 提交前敏感信息扫描
├── docs/generic-architecture.md # 架构与请求生命周期
├── Dockerfile / docker-compose.yml
└── .github/workflows/ci.yml     # 语法检查 + 冒烟测试 + 密钥扫描
```

## 测试

```bash
npm run check          # 全部模块 node --check
npm run smoke          # 20 项冒烟断言（启动本地假上游，不访问外网）
npm run scan:secrets   # 敏感信息扫描
```

## License

MIT，见 [LICENSE](LICENSE)。

---

### 与个人版的关系

`main` 分支是作者本机生产使用的定制版，包含私有法条库地址、个人预设与本地路径假设，仅作留档，**不建议直接复用**。通用版（`generic-v1` 分支 / `v1.0.0-generic` Release）去掉了全部个人依赖，任何具备 OpenAI 兼容上游的人都能按 `.env.example` 跑起来。两条分支独立演化，本 README 只描述通用版。
