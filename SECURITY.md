# 安全策略

适用于 `generic-v1` 分支 / `v1.0.1-generic` 及后续 Release（通用版）。

## 报告问题

如发现凭据泄漏、脱敏绕过、注入风险或越权访问，请勿公开提 Issue，通过仓库所有者邮箱或 GitHub Security Advisory 私下联系维护者。确认后会在下个 Release 修复并在 Release Notes 中记录。

## 凭据处理

| 类别 | 约定 |
| --- | --- |
| 上游 API Key | 仅通过环境变量 `UPSTREAM_API_KEY` / `UPSTREAMS[].apiKey` / 本地 `.env` 注入；`.env.example` 与 `config.example.json` 只留空值或占位符 |
| 客户端鉴权 | 默认透传请求头 `Authorization`；代理自身不持有、不落盘任何客户端密钥 |
| 本机凭据文件 | 通用版**默认不读取** `~/.dsh/.credentials.yaml`；仅在显式设置 `ALLOW_DSH_CREDENTIALS=1` 时作为最后兜底 |
| 上游域名 | 文档与样例统一使用 `api.example.com`，不提交真实中转或商业通道地址 |
| 零配置行为 | 未设置 `UPSTREAM_BASE_URL` / `UPSTREAM_URL` / `UPSTREAMS` 时，兜底**只指向本机** `http://127.0.0.1:11434/v1`（Ollama）。代码中不存在任何指向作者私有网关的兜底；`/health` 会标记 `upstream.defaultLocal=true`，转发失败时返回 `upstream_unreachable` 而非静默改道 |

## 入库禁止清单

以下内容**不得**出现在仓库任何提交中，`.gitignore` 已覆盖，CI 中 `secret-scan` job 会拦截：

- `.env`、`.credentials.yaml`、`*.pem`、`*.key`、`id_rsa*`、`id_ed25519*`
- `job-intel.json`、`npc-cache.json`、`npc-setting.json`
- `logs/`、`data/`、`temp/`、`*.log`、`*.jsonl`
- `node_modules/`、`*.bak`、`*.bak-*`
- 个人绝对路径（`C:\Users\<name>\`、`/Users/<name>/`）

提交前本地自检：

```bash
npm run scan:secrets   # 命中真实密钥特征时退出码 1
```

## 日志脱敏

- 落盘位置：`${LOG_DIR}/proxy-YYYY-MM-DD.jsonl`，按天切分，不入库。
- 白名单字段：`method / path / status / durationMs / upstream / model / toolMode / rounds / tools`；请求体只记长度与条数，不记原文。
- 剥离与截断：`data:` URI、超长 Base64 段、超长 URL 被移除；单字段 > 2000 字符截断；`messages` 视图仅保留首尾各 6 条。
- 抓包视图额外剥离 `image_url / video_url / input_audio / file_data`。

即便如此，日志仍可能包含查询主题等业务信息，对外分享前请自行清理 `logs/`。

## 网络暴露

- 默认监听 `127.0.0.1:8080`，仅供本机客户端使用。
- 代理**不做多租户隔离**。若需跨机访问，请在前面加带鉴权的反向代理（Nginx / Caddy / Cloudflare Access）并启用 TLS，不要直接把端口开到公网。
- `Dockerfile` 与 `docker-compose.yml` 以非 root 用户运行，宿主机端口仅绑定回环。

## 依赖与供应链

- 运行时**零第三方依赖**，仅使用 Node.js 标准库（`http`、`https`、`fs`、`path`、`os`、`url`、`zlib` 等），无 `npm install` 步骤。
- CI 在 Node 18 / 20 / 22 三个版本上执行语法检查、冒烟测试、密钥扫描与容器健康检查。

## 凭据轮换建议

一旦怀疑某个 Key 曾出现在任何提交、截图、日志或备份中，视为已泄漏：

1. 立即在服务商侧吊销并重新签发；
2. 更新 `.env` / 环境变量并重启实例；
3. 若已推送到远端，删除文件无效——历史提交仍可取回，需重写历史或重建仓库。

## 支持范围

仅对 `generic-v1` 分支最新提交提供修复。`main` 分支为个人生产定制版，不在支持范围内。
