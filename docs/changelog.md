# Changelog — dsh-search-proxy

---

# 官方通道改造结案（2026-11-27）
**状态**：验收通过，进入 3 天观察期。
## 1. 配置文件
- 路径：`output\dsh-search-proxy\config\npc-setting.json`
- 核心参数：`ENABLE_NPC_API=true`、`NPC_TIMEOUT_MS=3000`、`NPC_THROTTLE_MS=500`、`NPC_TOP_N=3`、`NPC_SLICE_CHARS=500`。
## 2. 策略配置
- 路径：`%USERPROFILE%\.dsh\profiles\desktop\cordis.patch.yml`
- 规则：官方命中不走 Bing、防误召回、无缝降级等 5 条规则已写入 personaPrefix。
## 3. 回归基线（6条全量一致，零漂移）
| 查询词 | channel | 命中 | 切片字数 | 耗时 |
|---|---|---|---|---|
| 民诉法解释第93条 | npc_api | 1 | 114 | 1110ms |
| 数据安全法第5条 | npc_api | 1 | 96 | 1158ms |
| 个人信息保护法第13条 | npc_api | 1 | 103 | 1203ms |
| 民法典188条 | npc_api | 1 | 81 | 1133ms |
| 刑法第3条 | npc_api | 1 | 48 | 1120ms |
| 数据安全法第200条 | bing | 0 | — | 2483ms (no-body) |
## 4. 回滚预案
修改 `npc-setting.json` 中的 `ENABLE_NPC_API=false` 即可关闭官方通道。

---

*（内容由AI生成，仅供参考）*

## 2026-11-28 混合检索（Hybrid Search）架构上线

### 代码层（dsh-search-proxy.js）
- 触发：`detectHybrid()` 要求 query 同时命中法定名称（别名表/宽松识别）与意图词 `HYBRID_INTENT_RE`（影响/解读/实务/变化/要点/意义/区别/风险/适用/趋势等），返回 `{name, intent}` 并置 `hybrid_mode=1`。
- 并发：`runHybridSearch()` 经 `Promise.all` 同时发起官方库与联网搜索，整链预算 `HYBRID_CHAIN_BUDGET_MS=7000`，单请求超时 `HYBRID_REQ_TIMEOUT_MS=3000`；官方侧带条号走 `fetchNPCData`，仅法名+主题词走 `fetchNPCTopic`。
- Token 熔断：官方维持 `sliceArticle` 500 字上限（本用例实测 338 字）；网络侧 `HYBRID_BING_TOP_N=3`、每条摘要硬截 `HYBRID_BING_SNIPPET_CHARS=150`、正文抓取上限 `HYBRID_BING_BODY_CHARS=200` 且仅在首条为政务站点时抓一次；`buildHybridBlock()` 组装前总长超 `HYBRID_TOTAL_CHARS=2500` 时按排名倒序逐条砍 Bing 摘要（`hybrid_net_cut` 记被砍条数）。
- 注入格式：单块两段式，`【权威来源·最高优先级·必须遵守】`+`[官方·国家法律法规数据库]`，`【网络参考·需交叉验证·仅供参考】`+`[联网搜索·Bing]`/`[联网搜索·360]`。
- 网络侧引擎：本机 cn.bing.com 对“法名+主题词”查询持续返回无关页（词条/企查页），搜狗已对本机 IP 返回 `captcha`，故兜底源改为 360（`https://www.so.com/s`，按 `li.res-list` 分块解析，站内 AI 搜索页过滤）；`net_engine`/`so_used`/`so_kept`/`channel_note` 等字段落日志。
- 日志新增：`hybrid_mode/hybrid_law/hybrid_intent/hybrid_npc/hybrid_bing/hybrid_chars/hybrid_net_kept/hybrid_net_cut/hybrid_body_chars/hybrid_ms/channels/net_engine/bing_*/so_*/npc_topic_kw`。
- CLI：`--hybridtest "<query>"` 输出触发判定与完整注入块。

### 策略层（%USERPROFILE%\.dsh\profiles\desktop\cordis.patch.yml）
- `system-prompt.personaPrefix` 追加【混合检索资料使用规则】5 条：官方原文绝对优先、网络摘要与条文相悖须指出并纠正、回答两段式【官方规定】+【实务解析】、引用须带【来源：官方库】/【来源：网络资讯】、触发与降级说明。改动前备份至 `temp\cordis.patch.yml.bak-hybrid-20261128`，YAML 解析校验通过（15 块）。

### 验收（生产链路，代理已重启）
| 用例 | channel | 官方 | 网络 | 熔断 | 耗时 |
| --- | --- | --- | --- | --- | --- |
| 新公司法对注册资本有什么影响？ | hybrid_both | npc_hit=1，338 字 | so_kept=4，kept=3，块 871 字 | net_cut=0 | 1532ms |
| 民法典188条 | npc_api | npc_hit=1，81 字 | 未触发（hybrid_mode=0） | — | 1995ms |

---
# [2026-11-28] 终极结案：双模态架构（Hybrid Search RAG）上线
**状态**：全量验收通过，生产代理运行中（PID 19516）。
## 1. 架构重构：意图路由 (Intent Router)
代理层新增 `classifyRouting()`，根据 query 自动分流为三种模态：
- **legal**：命中法名/意图词。走官方库+网络并发，强制注入 `【官方规定】【实务解析】` 强格式。
- **chit_chat**：纯闲聊/写代码。绕过检索，原样透传大模型（channel=bypass）。
- **realtime**：天气/新闻/时间。轻量搜索注入 `[联网搜索结果·实时参考]`，不强制法律格式。
## 2. 核心防污染闸门
- **格式强约束**：仅当 `strict=1`（精准法名）或 `npc_hit=1`（抓到官方原文）时，才允许追加 `FORCE_FORMAT_TEXT` 及独立消息 `pushFormatMessage`。杜绝非法律问题被强行套用法律格式。
- **代码级清洗**：新增 `sanitizeNetText()`，彻底剥离 HTML/CSS/JS，修复了 360 搜索 `<em>` 高亮截断问题（`squeezeCJK`），拦截乱码注入。
- **长句映射**：`canonicalLawName()` 自动去除“新/修订”等后缀，解决自然语言长句查不到法条的 Bug。
## 3. 双模态验证基线
| 问题 | 路由模式 | 输出表现 |
|---|---|---|
| 新公司法对出资期限的影响 | legal | 完美两段式，带【来源】，且指出网络解读与法条冲突。 |
| 红烧肉怎么做 / 心情不好 | chit_chat | 无任何检索块，自然口语回答，无格式约束。 |
| 广州今天天气 | realtime | 轻量搜索，诚实回答时效性，不套法律格式。 |
## 4. 回滚与应急
- 代码备份：`dsh-search-proxy.js.bak-20261128-dualmode`
- 策略备份：`cordis.patch.yml.bak-20261128-dualmode`
- 关闭双模态：修改环境变量 `ROUTING_MODE=off`（或等效代码开关）。
*（内容由AI生成，仅供参考）*

## 2026-11-28 22:25 工具封印（转义 上游网关 tool schema）
- 新增 stripToolPayload()：转发前 delete body.tools / tool_choice / parallel_tool_calls / functions / function_call；
  并清洗历史 tool_calls 与 role:'tool'（改写为 user + 前缀标注），避免孤立工具消息被上游拒。
- 新增 NOTOOL_DIRECTIVE 最高指令，双路注入：注入块尾部（withNoTool）+ 独立 system 消息（插在首段 system/developer 之后）；
  NOTOOL_MSG_MODE=system|user|off，NOTOOL_STRIP=0 可关闭剥离，NOTOOL_CLEAN_HISTORY=0 可保留历史工具消息。
- 新增 --notooltest 自测：tools_in=1 -> tools_out=0，tool_calls/tool 角色清零，directive_index=1，allOk=true。
- 日志新增：tools_in / tools_chars / tools_out / tools_stripped / toolcalls_removed / toolmsgs_rewritten / notool_msg / notool_msg_index / msg_roles_out。
- 代理已重启，PID 17200，/health=ok；合成请求实测 tools_in=1 -> tools_out=0。
- 备份：dsh-search-proxy.js.bak-20261128-notool。

*（内容由AI生成，仅供参考）
