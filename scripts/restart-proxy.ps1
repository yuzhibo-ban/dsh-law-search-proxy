<#
  DSH 搜索代理 · 精准重启脚本  v1.0（2026-12-08）
  ------------------------------------------------------------------
  安全铁律（用户明确指令，不得违反）：
    绝不按"启动时间"批量杀 node 进程。历史上按 StartTime 圈杀近两小时 node
    进程，误杀了非本代理的 PID 37664，属于危险运维习惯，永久禁止。

  本脚本只允许两种 PID 定位方式，并且交叉校验：
    ① 占用 8799 端口的真实 PID：Get-NetTCPConnection -LocalPort 8799 -State Listen
       失败时退回 netstat -ano | findstr :8799
    ② 进程命令行包含 dsh-search-proxy.js：Get-CimInstance Win32_Process 的 CommandLine
  校验规则：端口占用者的命令行若不含 dsh-search-proxy.js，立即中止，绝不强杀。

  用法（管理员 PowerShell）：
    powershell -ExecutionPolicy Bypass -File "YOUR_BACKUP_DIR\restart-proxy.ps1"
    powershell -ExecutionPolicy Bypass -File "YOUR_BACKUP_DIR\restart-proxy.ps1" -Port 8799 -ProxyDir "YOUR_PROXY_DIR\dsh-search-proxy"
    powershell -ExecutionPolicy Bypass -File "YOUR_BACKUP_DIR\restart-proxy.ps1" -DryRun     # 只报告，不动进程
#>

[CmdletBinding()]
param(
    [int]$Port = 8799,
    [string]$ProxyDir = '',
    [string]$TaskName = 'DSHSearchProxy',
    [int]$HealthTimeoutSec = 20,
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'

function Log-Ok   ($m) { Write-Host "[ OK ] $m" -ForegroundColor Green }
function Log-Info ($m) { Write-Host "[INFO] $m" -ForegroundColor Gray }
function Log-Warn ($m) { Write-Host "[WARN] $m" -ForegroundColor Yellow }
function Log-Fail ($m) { Write-Host "[FAIL] $m" -ForegroundColor Red }

Write-Host ''
Write-Host '=== DSH 搜索代理 · 精准重启 ===' -ForegroundColor Cyan
Write-Host ("端口: {0}   计划任务: {1}   时间: {2}" -f $Port, $TaskName, (Get-Date -Format 'yyyy-MM-dd HH:mm:ss')) -ForegroundColor DarkGray

# ───────────────────────── 1. 解析代理目录 ─────────────────────────
function Resolve-ProxyDir {
    param([string]$Hint)

    if ($Hint -and (Test-Path (Join-Path $Hint 'dsh-search-proxy.js'))) { return (Resolve-Path $Hint).Path }

    # 计划任务动作里含 start-proxy.vbs 的完整路径
    try {
        $t = Get-ScheduledTask -TaskName $TaskName -ErrorAction Stop
        foreach ($a in $t.Actions) {
            $cand = @($a.Execute, $a.Arguments, $a.WorkingDirectory) -join ' '
            if ($cand -match '([A-Za-z]:\\[^"'']*?)\\start-proxy\.vbs') {
                $d = $Matches[1]
                if (Test-Path (Join-Path $d 'dsh-search-proxy.js')) { return $d }
            }
        }
    } catch { }

    # 脚本自身所在目录
    $self = Split-Path -Parent $MyInvocation.MyCommand.Path
    if ($self -and (Test-Path (Join-Path $self 'dsh-search-proxy.js'))) { return $self }

    return ''
}

$proxyHome = Resolve-ProxyDir -Hint $ProxyDir
if ($proxyHome) { Log-Info "代理目录: $proxyHome" }
else { Log-Warn '未能解析代理目录（只会做进程层重启，不做目录操作）' }

# ───────────────────────── 2. 定位 PID（两种方式，交叉校验） ─────────────────────────
function Get-PortPids {
    param([int]$P)

    $ids = New-Object System.Collections.Generic.List[int]

    # 方式①-a：Get-NetTCPConnection
    try {
        Get-NetTCPConnection -LocalPort $P -State Listen -ErrorAction Stop |
            ForEach-Object { if ($_.OwningProcess) { [void]$ids.Add([int]$_.OwningProcess) } }
    } catch {
        Log-Warn "Get-NetTCPConnection 不可用，改用 netstat（$($_.Exception.Message)）"
    }

    # 方式①-b：netstat 兜底
    if ($ids.Count -eq 0) {
        $rows = netstat -ano | Select-String -Pattern ("^\s*TCP\s+\S+:{0}\s+\S+\s+LISTENING\s+(\d+)\s*$" -f $P)
        foreach ($r in $rows) {
            if ($r.Matches.Count -gt 0) { [void]$ids.Add([int]$r.Matches[0].Groups[1].Value) }
        }
    }

    return ($ids | Sort-Object -Unique)
}

function Get-CmdLineOf {
    param([int]$ProcId)
    try {
        $p = Get-CimInstance Win32_Process -Filter ("ProcessId={0}" -f $ProcId) -ErrorAction Stop
        return [string]$p.CommandLine
    } catch { return '' }
}

function Find-ProxyByCmdLine {
    # 只用于"补杀同一代理的残留实例"，匹配特征是 dsh-search-proxy.js，绝不碰其它 node
    $res = @()
    try {
        $all = Get-CimInstance Win32_Process -Filter "Name='node.exe'" -ErrorAction Stop
        foreach ($p in $all) {
            if ($p.CommandLine -and $p.CommandLine -like '*dsh-search-proxy.js*') { $res += [int]$p.ProcessId }
        }
    } catch { }
    return $res
}

$portPids = @(Get-PortPids -P $Port)
$cmdPids  = @(Find-ProxyByCmdLine)
$targetPids = @($portPids + $cmdPids | Sort-Object -Unique)

Log-Info ("端口 {0} 占用者: {1}" -f $Port, $(if ($portPids.Count) { $portPids -join ', ' } else { '无' }))
Log-Info ("命令行含 dsh-search-proxy.js 的 node: {0}" -f $(if ($cmdPids.Count) { $cmdPids -join ', ' } else { '无' }))

# ───────────────────────── 3. 交叉校验：端口占用者必须是本代理 ─────────────────────────
foreach ($procId in $portPids) {
    $cl = Get-CmdLineOf -ProcId $procId
    if ($cl -and ($cl -notlike '*dsh-search-proxy.js*')) {
        Log-Fail ("端口 {0} 被非本代理进程占用：PID {1}" -f $Port, $procId)
        Log-Fail ("命令行: {0}" -f $cl)
        Log-Fail '按安全铁律：拒绝强杀，脚本中止。请人工确认该进程是谁后再处理。'
        exit 2
    }
    if (-not $cl) { Log-Warn ("PID {0} 取不到命令行（权限不足），按端口归属判定为本代理，继续。" -f $procId) }
}

if ($targetPids.Count -eq 0) {
    Log-Warn '未发现运行中的代理进程（可能已停止），直接进入启动阶段。'
}

# ───────────────────────── 4. 停：先停计划任务，再精准杀 PID ─────────────────────────
if (-not $DryRun) {
    $taskExists = $false
    try { $null = Get-ScheduledTask -TaskName $TaskName -ErrorAction Stop; $taskExists = $true } catch { }

    if ($taskExists) {
        try {
            Stop-ScheduledTask -TaskName $TaskName -ErrorAction Stop
            Log-Ok "已停止计划任务 $TaskName（防 5 分钟守活把进程拉回来）"
        } catch { Log-Warn "停止计划任务失败（可能本就未运行）: $($_.Exception.Message)" }
    } else {
        Log-Info "计划任务 $TaskName 不存在，跳过"
    }

    foreach ($procId in $targetPids) {
        try {
            Stop-Process -Id $procId -Force -ErrorAction Stop
            Log-Ok "已精准结束代理进程 PID $procId"
        } catch {
            Log-Warn ("结束 PID {0} 失败：{1}" -f $procId, $_.Exception.Message)
        }
    }

    # 端口释放确认（最多 10 秒）
    $freed = $false
    for ($i = 1; $i -le 10; $i++) {
        $still = @(Get-PortPids -P $Port)
        if ($still.Count -eq 0) { $freed = $true; break }
        Start-Sleep -Seconds 1
    }
    if ($freed) { Log-Ok "端口 $Port 已释放" }
    else { Log-Fail "端口 $Port 仍被占用，启动可能失败（旧进程未退干净）" }
} else {
    Log-Info '[DryRun] 跳过停止动作'
    Write-Host ''
    Log-Info ("将要结束的 PID: {0}" -f $(if ($targetPids.Count) { $targetPids -join ', ' } else { '（无）' }))
    exit 0
}

# ───────────────────────── 5. 启：优先计划任务，其次 start-proxy.vbs ─────────────────────────
$started = $false
try {
    $null = Get-ScheduledTask -TaskName $TaskName -ErrorAction Stop
    Start-ScheduledTask -TaskName $TaskName
    Log-Ok "已通过计划任务 $TaskName 拉起代理"
    $started = $true
} catch {
    Log-Info "计划任务不可用，改用 start-proxy.vbs"
}

if (-not $started) {
    if (-not $proxyHome) { Log-Fail '拿不到代理目录，无法启动。请用 -ProxyDir 指定。'; exit 3 }
    $vbs = Join-Path $proxyHome 'start-proxy.vbs'
    if (-not (Test-Path $vbs)) { Log-Fail "找不到启动器: $vbs"; exit 3 }
    Start-Process -FilePath 'wscript.exe' -ArgumentList ('"' + $vbs + '"') -WorkingDirectory $proxyHome
    Log-Ok "已通过 start-proxy.vbs 拉起代理（隐藏窗口）"
}

# ───────────────────────── 6. 健康校验 ─────────────────────────
$url = "http://127.0.0.1:$Port/health"
$healthy = $false
for ($i = 1; $i -le $HealthTimeoutSec; $i++) {
    Start-Sleep -Seconds 1
    try {
        $r = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 3
        if ($r.StatusCode -eq 200) {
            Log-Ok ("/health 返回 200：{0}" -f ($r.Content -replace '\s+', ' ').Trim())
            $healthy = $true
            break
        }
    } catch { }
}

# ───────────────────────── 7. 结论 ─────────────────────────
Write-Host ''
$newPids = @(Get-PortPids -P $Port)
if ($healthy -and $newPids.Count -eq 1) {
    Log-Ok ("重启成功。监听 PID = {0}" -f $newPids[0])
} elseif ($healthy) {
    Log-Warn ("健康检查通过，但端口 {0} 有 {1} 个监听者：{2}（异常，请排查多实例）" -f $Port, $newPids.Count, ($newPids -join ', '))
} else {
    Log-Fail "重启失败：$HealthTimeoutSec 秒内 /health 未返回 200"
    Log-Fail "排查：查看 <代理目录>\logs\proxy-$(Get-Date -f yyyy-MM-dd).jsonl，或手动 wscript 启动看报错"
    exit 1
}
Write-Host ''
