# 一键回退上游直连（出问题时的 3 分钟逃生通道）

> 场景：8799 代理异常（400 激增、注入错乱、超时变慢、工具门控误判）时，让 DSH 绕过代理、直接连上游，先恢复可用再排查。
> 回退过程不删任何文件，配置随时可再切回。

## 一、回退（2 处改动）

### 1. 把 DSH 的 baseURL 改回上游直连

文件：`%USERPROFILE%\.dsh\profiles\desktop\cordis.patch.yml`（第 16 行附近）

```yaml
# 回退前（走本地代理）
baseURL: http://127.0.0.1:8799/v1

# 回退后（直连上游）
baseURL: https://api.example-upstream.com/v1
```

### 2. 停掉常驻代理，避免它继续占用 8799 与写日志

```powershell
# 只杀命令行里确实含 dsh-search-proxy.js 的那个 node 进程（不要按时间批量杀 node）
$c = Get-NetTCPConnection -LocalPort 8799 -State Listen -ErrorAction SilentlyContinue
if ($c) {
  $pid8799 = ($c | Select-Object -First 1).OwningProcess
  $cmd = (Get-CimInstance Win32_Process -Filter "ProcessId=$pid8799").CommandLine
  if ($cmd -like '*dsh-search-proxy.js*') { Stop-Process -Id $pid8799 -Force }
}
# 顺带禁用开机自启（计划任务名 DSHSearchProxy）
Disable-ScheduledTask -TaskName 'DSHSearchProxy' -ErrorAction SilentlyContinue
```

改完重启 DSH 客户端即可生效。

## 二、验证回退成功

```powershell
# 1) 8799 不该再有人监听（应报无结果）
Get-NetTCPConnection -LocalPort 8799 -State Listen -ErrorAction SilentlyContinue

# 2) DSH 侧确认 baseURL 已直连
Select-String -Path '%USERPROFILE%\.dsh\profiles\desktop\cordis.patch.yml' -Pattern 'baseURL'
```

DSH 里发一句「民诉法解释93条」：能正常返回（不再有本地检索注入块）即为回退成功。

## 三、恢复代理（排查完切回来）

```powershell
# 1) baseURL 改回 http://127.0.0.1:8799/v1
# 2) 启用计划任务并按脚本安全重启
Enable-ScheduledTask -TaskName 'DSHSearchProxy'
& '<代理目录>\restart-proxy.ps1'
# 3) 一键体检
node '<代理目录>\dsh-search-proxy.js' --doctor
```

`--doctor` 期望结果：`doctor: PASS`（Ollama 未启动时为 `PASS_WITH_WARN`，不影响主链路）。

## 四、代理完全不可用时的最后手段

代理目录内保留历史版本备份，可直接回滚脚本本身：

```
dsh-search-proxy.js.bak-doctor-before     本次改动前（v3 改造中途）
dsh-search-proxy.js.bak-jobv1-20261217-160014
dsh-search-proxy.js.bak-nuke3-20261210
...
```

回滚脚本后同样按「恢复代理」三步重启 + `--doctor` 复核。
