# DSH Search Proxy · Generic Edition

> **先读这一段：这个仓库有两个分支，用法完全不同**
>
> | 分支 / 产物 | 定位 | 建议 |
> | --- | --- | --- |
> | **`generic-v1`**（本分支，最新 `v1.1.0-generic`） | **通用版**：零硬编码、全配置外置，未配置上游时只连本机 Ollama，绝不隐式转发到任何第三方网关 | ✅ 想用就用这个 |
> | `main` | **个人生产定制版**：作者本机在用，含本地路径假设与个人预设 | ❌ 不推荐直接复用 |
>
> 两条分支代码完全隔离，互不影响。**本 README 只描述 `generic-v1`**。
>
> **仓库默认分支目前仍是 `main`**，所以打开仓库首页看到的是定制版说明。若希望首页直接展示通用版，请仓库所有者执行一次（网页操作，无需命令行）：
>
> `Settings` → `Branches` → `Default branch` → 选择 `generic-v1` → `Update`。
>
> 在此之前，请先用 `git clone -b generic-v1 ...` 或直接访问 `.../tree/generic-v1` 进入通用版。

一个夹在「聊天客户端」与「OpenAI 兼容模型服务」之间的**可编程反向代理**。它在请求转发链路上做三件事：

1. **工具门控**：按策略剥离 / 白名单放行 `tools`，并在轮次或工具数超限时把会话收敛为纯文本回答；
2. **检索注入**：按插件化的检索适配器先取外部资料，把切片拼进上下文，附带"资料不足应拒答"的防幻觉指令（可关）；
3. **多上游与降级**：可配置多个 OpenAI 兼容上游，失败自动回退，`400` 自动降级重试一次。

单文件服务端（`dsh-search-proxy.js`）+ 4 个外挂模块（`lib/`），**零第三方运行时依赖**，Node.js ≥ 18 即可。

---

## Quick Start

按你愿意投入的时间选一条路径。三条路径都会保留全部能力，没有"简化版"。

### 30 秒 · 先跑起来看一眼（零配置）

本项目**零第三方运行时依赖**，不需要 `npm install`。

```bash
git clone -b generic-v1 https://github.com/yuzhibo-ban/dsh-law-search-proxy.git
cd dsh-law-search-proxy
node dsh-search-proxy.js
```

启动横幅会明确告诉你它到底把请求发给谁：

```text
[proxy] listening http://127.0.0.1:8080/v1  ->  http://127.0.0.1:11434  (default-local)
[proxy] WARN 未配置 UPSTREAM_BASE_URL / UPSTREAM_URL：已回落到本地 http://127.0.0.1:11434
[proxy]      如需接入自己的 OpenAI 兼容上游，执行 npm run setup 或编辑 .env 后重启
```

**零配置时不会转发到任何第三方网关**——目标就是本机 Ollama。没装 Ollama 也能启动、能看 `/health`、能开 `/dashboard`，只是 `/v1/chat/completions` 会明确报错而不是偷偷换地方：

```json
{"error":{"message":"proxy: upstream unreachable (127.0.0.1:11434, ECONNREFUSED)",
          "type":"upstream_unreachable","upstream":"127.0.0.1:11434","reason":"ECONNREFUSED",
          "defaultLocal":true,"hint":"当前未配置上游，使用的是本地默认地址 http://127.0.0.1:11434。请设置 UPSTREAM_BASE_URL 与 UPSTREAM_API_KEY，或先启动本地 Ollama。"}}
```

### 5 分钟 · 接上你自己的模型（推荐）

```bash
npm run setup      # 交互式生成 .env：端口 / 上游 / Key / 模型 / Ollama / 法条库 / Docs 策略，高级项可一路回车
npm start          # 或 Windows 双击 start.bat，macOS/Linux 执行 bash start.sh
npm run verify     # 自检 /health + /v1/models + 一次最小 chat，输出 PASS/FAIL（可用 --mock 免上游）
```

不想交互就用模板，二选一：

| 模板 | 适用 | 你要改什么 |
| --- | --- | --- |
| `.env.minimal` | 只想跑通 | 6 行，填 `UPSTREAM_BASE_URL` / `UPSTREAM_API_KEY` / `UPSTREAM_MODEL` |
| `.env.full` | 想精细调优 | 全量注释版，含多上游、检索、日志、熔断参数 |

### 30 分钟 · 接客户端 + 容器化

先确认代理活着，再调一次真实对话：

```bash
curl http://127.0.0.1:8080/health

curl http://127.0.0.1:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -d '{"model":"YOUR_MODEL_NAME","messages":[{"role":"user","content":"你好，介绍一下你自己"}],"stream":false}'
```

`Authorization` 可以填任意占位值——代理优先透传客户端自带的 Key，只有客户端没带时才回落到 `.env` 里的 `UPSTREAM_API_KEY`。

各客户端的填法可以让脚本直接打印：

```bash
node scripts/client-config.js                        # 全部客户端
node scripts/client-config.js --client=cherry-studio # 单个
```

| 客户端 | 位置 | Base URL / API 地址 | 密钥 | 模型 |
| --- | --- | --- | --- | --- |
| Cherry Studio | 设置 → 模型服务 → 添加（类型选 OpenAI） | `http://127.0.0.1:8080/v1` | 任意占位 | 点「管理」手动添加模型 ID |
| Chatbox | 设置 → 模型 → 添加自定义模型（OpenAI 兼容） | `http://127.0.0.1:8080/v1` | 任意占位 | 上游真实模型名 |
| Open WebUI | 设置 → 连接 → OpenAI API | `http://127.0.0.1:8080/v1` | 任意占位 | 上游真实模型名 |
| DSH 类客户端 | 设置 → 自定义模型 / 代理 | `http://127.0.0.1:8080/v1` | 任意占位 | 上游真实模型名 |

容器化部署见下方[部署](#部署)。

代理对外暴露与 OpenAI 一致的：

| 接口 | 说明 |
| --- | --- |
| `POST /v1/chat/completions` | 主链路：检索注入 → 工具门控 → 转发上游 |
| `GET /v1/models` | 聚合各上游可用模型（只读探测，不写配置） |
| `GET /health` | JSON 健康信息：`status / uptime / version / upstreams / cache / strategy / config` |
| `GET /health/detail` | 原文本版诊断详情（兼容旧脚本） |
| `GET /dashboard` | 内置只读仪表盘 |

**最小可启动条件**：什么都不配即可启动——默认监听 `127.0.0.1:8080`，上游兜底为本地 `http://127.0.0.1:11434/v1`（Ollama 默认端口），零密钥可起。

关于"兜底上游"这件事，三处口径完全一致，可自行核对：

| 位置 | 零配置时的表现 |
| --- | --- |
| `.env.example` / `.env.minimal` | `UPSTREAM_BASE_URL=` 留空，注释写明"留空 = 本地 Ollama" |
| `GET /health` | `upstream.defaultLocal: true`、`upstream.configured: false`，附 `hint` 说明如何接入真实上游 |
| `POST /v1/chat/completions` | 502 且 `error.type = "upstream_unreachable"`，带 `upstream` 名与 `reason`（如 `ECONNREFUSED`） |

代码里不存在任何作者私有网关的硬编码兜底。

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
| `OFFLINE_GUIDING_CASES` | `1` | 离线指导性案例库开关（需 `data/guiding-cases.db` 与 Node 22.5+，缺库自动禁用） |
| `OFFLINE_GUIDING_DB` | 空 | 自定义离线案例库路径（留空用 `data/guiding-cases.db`） |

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

### 离线指导性案例库（可选，Node 22.5+）

可选组件：把**最高法指导性案例（第 1–291 号）**与**最高检指导性案例（检例第 1–261 号）**共 552 件落到本地 SQLite。命中时直接返回案号 / 裁判要点，不再走慢速网页检索；缺库或 Node < 22.5 时自动禁用，行为与未安装时完全一致。

```bash
npm run build:cases   # 抓取两高官网公开页面并构建 data/guiding-cases.db（串行 + 0.3s 间隔，约数分钟）
```

| 脚本 | 作用 |
| --- | --- |
| `scripts/build-guiding-cases-db.js` | 最高法官网「权威发布 > 指导性案例」列表（第 70 号起；新增批次可增量补抓） |
| `scripts/fill-guiding-cases-missing.js` | 官网站内搜索补齐旧路径的 1–69 号 |
| `scripts/build-spp-guiding-cases-db.js` | 最高检官网「指导性案例」批次页 → 检例；并把表迁为 `(source, case_no)` 复合主键 |
| `scripts/fix-spp-titles.js` | 按页面原文修正最高检旧批次的案名与正文前缀 |
| `scripts/fill-spp-missing.js` | 补齐批次页未列出的 11 件（检例第 57–59、81–84、90–93 号） |

行为说明：

- 仅当提问含「指导案例 / 指导性案例 / 检例」时查本地库：带编号直接按号命中（`检例` 查最高检、`指导案例` 查最高法，查不到时互相兜底）；不带编号按关键词打分返回前 3 条；
- 日志新增 `guiding_source / guiding_hit / guiding_count / guiding_score / guiding_via`，命中时 `channel=local_guiding`；
- 关闭：`OFFLINE_GUIDING_CASES=0`；自定义路径：`OFFLINE_GUIDING_DB=/path/to/guiding-cases.db`；
- 数据来自两高及省级检察院官网公开页面（无需登录、礼貌抓取）；未收录地方参考性案例、公报案例与裁判文书网全文；
- 数据库文件不入库（`.gitignore` 忽略 `data/`），需在本地运行上述脚本生成。

---

## 部署

### 直接运行

```bash
node dsh-search-proxy.js
npm start                # 等价
```

### Docker

**方式 A：compose（推荐）**

```bash
cp .env.example .env
docker compose up -d --build
curl http://127.0.0.1:8080/health
```

`docker-compose.yml` 的宿主端口通过 `${PORT:-8080}` 读取，改 `.env` 的 `PORT` 即可同时改容器内外端口；默认只绑定 `127.0.0.1`，不暴露到公网。

**方式 B：两行命令**

```bash
docker build -t dsh-search-proxy:generic .

docker run -d --name dsh-search-proxy \
  -p 127.0.0.1:${PORT:-8080}:${PORT:-8080} \
  -e PORT=${PORT:-8080} \
  -e HOST=0.0.0.0 \
  -e UPSTREAM_BASE_URL=https://api.example.com/v1 \
  -e UPSTREAM_API_KEY=YOUR_API_KEY \
  -e UPSTREAM_MODEL=YOUR_MODEL_NAME \
  -e TOOL_MODE=docs \
  -v "$PWD/data:/app/data" \
  -v "$PWD/logs:/app/logs" \
  dsh-search-proxy:generic

docker logs -f dsh-search-proxy
```

**数据目录权限（重要）**：镜像以非 root 的 `node` 用户（uid/gid `1000`）运行。挂载宿主目录前先建好并授权，否则会因无写权限导致日志/缓存写入失败：

```bash
mkdir -p data logs
sudo chown -R 1000:1000 data logs     # Linux 宿主机
# macOS / Windows Docker Desktop 的 bind mount 通常无需此步
```

**容器内访问宿主机上的 Ollama / 本机上游**：容器里的 `127.0.0.1` 指向容器自身，需改用 `host.docker.internal`：

```bash
-e UPSTREAM_BASE_URL=http://host.docker.internal:11434/v1
# Linux 还需：--add-host=host.docker.internal:host-gateway
```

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

补充两点便于定位：
- `upstreams[].ok / fail / lastOkAt / lastErr` 由**主链路真实转发结果**累加，只要发生过请求就会变化（不是恒为 0 的装饰字段）；
- 上游不可达时返回的 502 会带上游名与原因，例如 `proxy: upstream unreachable (api.example.com, ENOTFOUND)`，对应 `error.type = "upstream_unreachable"`；若 `defaultLocal: true`，说明你当前根本没配上游，走的是本机 Ollama 兜底。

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
│   ├── upstreams.js             # 多上游池：权重选择、探活、失败回退、400 降级重试、健康统计
│   ├── adapters.js              # 检索适配器：generic-web / statute / 自定义
│   ├── guiding-cases-offline.js # 离线指导性案例库查询（可选，需 data/guiding-cases.db）
├── strategies.json              # 内置 lean / docs / passthrough 策略
├── config.example.json          # config.json 示例
├── .env.example                 # 环境变量示例（全部可留空）
├── .env.minimal                 # 6 行极简模板（跑通优先）
├── .env.full                    # 全量注释模板（调优用）
├── start.bat / start.ps1        # Windows 启动器（检查 .env → 提示 setup → 启动并打印地址）
├── start.sh                     # macOS / Linux 启动器
├── deploy/systemd/              # systemd 单元示例
├── scripts/
│   ├── setup.js                 # 交互式生成 / 更新 .env
│   ├── verify.js                # 自检：/health + /v1/models + 最小 chat（--mock 可免上游）
│   ├── client-config.js         # 打印 Cherry Studio / Chatbox / Open WebUI / DSH 的占位配置
│   ├── smoke-test.js            # 冒烟测试（20 项断言，无外网依赖）
│   ├── build-guiding-cases-db.js / fill-guiding-cases-missing.js
│   ├── build-spp-guiding-cases-db.js / fix-spp-titles.js / fill-spp-missing.js
│   │                            # 离线指导性案例库构建脚本（npm run build:cases）
│   └── scan-secrets.js          # 提交前敏感信息扫描
├── docs/generic-architecture.md # 架构与请求生命周期
├── Dockerfile / docker-compose.yml
└── .github/workflows/ci.yml     # 语法检查 + 冒烟测试 + 密钥扫描 + 容器构建
```

## 测试

```bash
npm run check          # 全部模块 node --check（含 scripts/）
npm run smoke          # 20 项冒烟断言（启动本地假上游，不访问外网）
npm run verify         # 对已运行的实例自检 /health + /v1/models + 一次最小 chat，输出 PASS/FAIL
npm run verify:mock    # 无需真实上游：自动拉起 mock 上游 + 临时实例（18799）跑全链路
npm run scan:secrets   # 敏感信息扫描
npm run build:cases    # 可选：构建离线指导性案例库（需 Node 22.5+，访问两高官网）
```

`verify` 只打印占位/脱敏信息，不会把真实 Key 输出到终端或日志。

## License

MIT，见 [LICENSE](LICENSE)。

---

## 设计取舍与独创点

这几处不是"配置项堆砌"，而是踩过坑之后固化的行为，改配置就能关掉，但默认值得留着：

| 机制 | 解决什么问题 | 怎么关 / 怎么调 |
| --- | --- | --- |
| **Lean / Docs 双模分流** | 闲聊类请求不该背着一堆工具描述烧 token，也不该被模型拿去乱调工具 | `TOOL_MODE=lean` 全剥离、`docs` 白名单放行、`passthrough` 全放行 |
| **轮次 / 工具数熔断** | 模型在"查不到→再查"里无限循环，一次对话打几十个工具调用 | `MAX_ROUNDS` / `MAX_TOOLS`，到顶注入"直接给结论"指令 |
| **法条切片 + 标题一致性校验** | 检索到同名但不同条文的页面，拼进上下文后一本正经地引用错法条 | `SLICE_TITLE_CHECK=1`、`SLICE_MAX_CHARS` |
| **低置信度拒收 + 防幻觉指令** | 检索没命中时模型自由发挥 | `REJECT_LOW_CONFIDENCE`、`GUARD_DIRECTIVE_ON` |
| **查询指令词剥离** | 用户说"帮我查一下刑法第二百条"，整句拿去搜会命中"用""帮"这类噪声页 | `cleanQuery` 内置，无需配置 |
| **日志脱敏白名单** | 抓包日志把图片 Base64、长 URL、Key 全写进磁盘 | 内置，`LOG_LEVEL` 控制详略 |
| **多上游权重 + 失败回退 + 400 降级重试** | 单一上游挂掉即全站不可用；某些上游对 `tools` 字段直接 400 | `UPSTREAMS` + `UPSTREAM_MAX_FAIL`；400 自动重试一次简化请求 |
| **内置 doctor / `/health/detail`** | 出问题只能靠猜 | `node dsh-search-proxy.js --doctor` |

---

### 与个人版的关系

`main` 分支是作者本机生产使用的定制版，包含本地路径假设与个人预设，仅作留档，**不建议直接复用**。通用版（`generic-v1` 分支 / 最新 `v1.1.0-generic`）去掉了全部个人依赖，任何具备 OpenAI 兼容上游的人都能按 `.env.minimal` 或 `npm run setup` 跑起来。两条分支独立演化，本 README 只描述通用版。
