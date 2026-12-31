# DSH Law Search Proxy

> **本分支（`main`）是作者个人生产定制版，含本机路径与个人预设假设，不建议直接复用。**
> 想直接跑起来，请用通用版分支 [`generic-v1`](https://github.com/yuzhibo-ban/dsh-law-search-proxy/tree/generic-v1)，版本见 [Releases](https://github.com/yuzhibo-ban/dsh-law-search-proxy/releases)（最新 `v1.0.1-generic`）。

> 面向法学检索场景的 LLM 工具调用门控代理。把桌面端 AI 客户端的上游请求收拢到本地一层，按任务类型分流处理，并对日志与抓包做结构化脱敏。

<p align="left">
  <img alt="node" src="https://img.shields.io/badge/Node.js-%E2%89%A518-3c873a">
  <img alt="license" src="https://img.shields.io/badge/license-MIT-blue">
  <img alt="platform" src="https://img.shields.io/badge/platform-Windows%20%7C%20macOS%20%7C%20Linux-lightgrey">
</p>

法学检索类问答有两个相互冲突的需求：**查法条要快且不跑偏**，**写文书/做课件要能真正调工具**。多数客户端只有一套工具策略，结果是要么检索时被工具调用拖慢并幻觉，要么写文档时工具被裁掉只能输出文本。

本项目是一个单文件 Node.js 反向代理，夹在客户端与上游模型服务之间，用两条预设把这两件事拆开：检索走「剥离工具」通道，文档任务走「白名单放行工具」通道，并补充一条官方法律数据库检索通道作为事实锚点。

---

## 核心能力

| 能力 | 说明 |
| --- | --- |
| **按预设分流** | `preset-lean` 剥离全部工具（`tool_gate=0`），首字延迟显著降低；`preset-docs` 仅放行白名单工具，其余剥离 |
| **轮次熔断** | 文档预设下工具轮次上限 `TOOL_GATE_MAX_ROUNDS=20`、单轮工具数上限 `TOOL_GATE_MAX_TOOLS=40`；超限保留历史并改发纯文本收敛指令，避免无限调用 |
| **官方法律库检索** | 接入国家法律法规数据库检索接口，命中后按 500 字切片注入，并对「标题与正文不一致」的结果做拒收 |
| **联网搜索融合** | 可选的联网搜索通道（默认 `glm-4-flash` + `web_search`），补齐新规与地方性规定 |
| **本地改写降级** | 可选调用本机 Ollama 做查询改写，1500ms 超时，任何异常静默降级到云端，不阻塞主链路 |
| **日志脱敏** | 单字段截断 160 字符，剥离 data URI、超长 Base64、超长 URL；落盘仅保留白名单字段 |
| **抓包脱敏** | 剥离 `image_url` / `video_url` / `input_audio` / `file_data` 与 data URI，单字段超 2000 字符截断，`messages` 仅保留首尾各 6 条并记录 `messages_total` |
| **只读自检** | `--doctor` 一次跑完 17 项检查，输出 `PASS` / `PASS_WITH_WARN` / `FAIL` 与修复提示 |
| **可回退** | 提供「改回上游直连 + 停用代理」的回退路径，见 `docs/rollback-upstream-direct.md` |

---

## 架构

```
                        ┌──────────────────────────────────────────┐
   客户端请求            │        dsh-search-proxy.js               │
  ─────────────────────▶│  127.0.0.1:<proxyPort>                   │
   (OpenAI 兼容 /v1)     │                                          │
                        │  ① 预设识别  preset-lean / preset-docs    │
                        │  ② 工具门控  剥离 or 白名单放行           │
                        │  ③ 检索注入  官方法律库 / 联网搜索        │
                        │  ④ 查询改写  本地模型（可降级）           │
                        │  ⑤ 脱敏     日志 & 抓包                   │
                        └───────────────┬──────────────────────────┘
                                        │ 转发
                                        ▼
                          上游 OpenAI 兼容端点（自填）
```

请求生命周期：

1. 解析请求体，识别当前预设与是否携带扩展工具；
2. 按预设决定工具集合（`tool_gate`）与是否裁剪工具载荷；
3. 命中检索意图时，按别名表识别法名 → 官方库检索 → 切片注入；未命中走宽松识别兜底；
4. 可选本地改写，失败即降级；
5. 转发并流式回传，全过程按白名单字段写日志。

---

## 快速开始

### 环境要求

- Node.js ≥ 18（使用内置 `fetch`）
- 可选：Ollama（启用本地改写）、联网搜索 API Key（启用搜索融合）

### 安装

```bash
git clone https://github.com/zhangjingcheng-law/dsh-law-search-proxy.git
cd dsh-law-search-proxy
cp config/proxy-settings.example.json config/proxy-settings.json
# 编辑 config/proxy-settings.json，填入你的上游地址与 Key
```

### 配置凭据（推荐用环境变量）

```bash
# Linux / macOS
export UPSTREAM_URL="https://your-upstream.example.com/compatible-mode/v1/chat/completions"
export ZHIPU_API_KEY="your-key"

# Windows PowerShell
$env:UPSTREAM_URL="https://your-upstream.example.com/compatible-mode/v1/chat/completions"
$env:ZHIPU_API_KEY="your-key"
```

优先级：**环境变量 > 配置文件 > 内置默认**。配置项留空即回落到内置默认。

### 启动与自检

```bash
node src/dsh-search-proxy.js            # 启动代理
node src/dsh-search-proxy.js --doctor   # 只读体检（不改任何文件）
```

`--doctor` 输出示例：

```
PASS_WITH_WARN  16 通过 / 1 告警 / 0 失败 / 17ms
```

告警项会附带 `hint` 说明影响与修复建议（例如本机未安装 Ollama 时，本地改写自动降级直通，不影响检索与注入）。

### 接入客户端

把客户端的上游 `baseURL` 指向 `http://127.0.0.1:<proxyPort>/v1` 即可。

Windows 下可用 `scripts/start-proxy.vbs` 静默启动，`scripts/restart-proxy.ps1` 重启，`scripts/view-log.ps1` 查看日志。

---

## 配置项

`config/proxy-settings.json`（从 `config/proxy-settings.example.json` 复制）：

| 键 | 类型 | 默认 | 说明 |
| --- | --- | --- | --- |
| `proxyPort` | number | `8799` | 本地监听端口 |
| `upstreamBase` | string | 示例占位 | 上游 OpenAI 兼容端点基础地址，**必须自填** |
| `zhipuApiKey` | string | 空 | 联网搜索 Key，空则不启用 |
| `dataDir` | string | 空 | 数据目录，空则用默认用户目录 |
| `logLevel` | string | `info` | `off` / `quiet` / `info` |
| `useZhipuSearch` | boolean | `true` | 是否启用联网搜索融合 |

`config/npc-setting.example.json` 保存官方法律库检索通道的端点、节流与结果切片规则，可整体复制为 `npc-setting.json` 后按需调整。

`config/job-intel.example.json` 是可选的外挂情报库结构示例（`items` 数组 + 字段说明），留空即不启用。

---

## 目录结构

```
.
├── src/
│   └── dsh-search-proxy.js        # 主程序（单文件，无运行时依赖）
├── config/
│   ├── proxy-settings.example.json
│   ├── npc-setting.example.json
│   ├── job-intel.example.json
│   └── cordis.patch.example.yml   # 桌面端预设模板
├── scripts/
│   ├── pack-v3.js                 # 打包脚本
│   ├── restart-proxy.ps1
│   ├── start-proxy.vbs
│   ├── view-log.ps1
│   └── test-upstream-auth.js      # 上游鉴权连通性验证
├── docs/
│   ├── rollback-upstream-direct.md      # 回退直连操作手册
│   └── changelog.md
├── LICENSE
├── SECURITY.md
└── README.md
```

---

## 数据与隐私

本仓库**不包含**任何真实凭据、个人路径、运行日志、缓存与抓包数据：

- 所有 Key 一律通过环境变量或本地 `config/proxy-settings.json` 注入，仓库内文件为空值或占位符；
- 上游域名在样例中替换为 `your-upstream.example.com`；
- 绝对路径统一写作 `%USERPROFILE%` / 相对路径；
- `logs/`、`cache/`、`captures/`、`*.bak*`、`config/*.json`（真实配置）均已列入 `.gitignore`；
- 程序自身的日志与抓包也做结构化脱敏（见上文「核心能力」）。

若你在本地运行，注意 `logs/` 仍会写入磁盘，其中含查询长度、检索词与耗时等元信息，请勿直接提交到公开仓库。详见 [SECURITY.md](SECURITY.md)。

---

## 已知限制

- 官方法律库通道依赖第三方公开接口的可用性与字段结构，接口变更会导致检索降级为宽松识别；
- 检索切片固定 500 字，长条文需分段命中；
- 本地改写需自行部署 Ollama，未部署时静默降级，不报错；
- 仅验证过 Windows 桌面端主链路，其他平台未做完整回归。

---

## 免责声明

本项目仅做请求编排与检索增强，不提供法律意见。检索结果请以官方发布文本为准，涉及具体案件请咨询执业律师。

## License

[MIT](LICENSE)
