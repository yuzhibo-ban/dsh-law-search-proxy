<#
  DSH 搜索代理 · 日志查看器（UTF-8 安全读取）
  ------------------------------------------------------------------
  背景：proxy-*.jsonl 本身按 UTF-8 写入。PowerShell 5.1 的 Get-Content 默认按
  系统 ANSI（简体中文 Windows = GBK）解码，直接 Get-Content 会看到
  「姘戣瘔娉曡В閲?3鏉℃槸浠€涔堬紵」这类乱码。文件没坏，是读取端编码不对。

  用法：
    powershell -ExecutionPolicy Bypass -File view-log.ps1            # 最近 5 条摘要
    powershell -ExecutionPolicy Bypass -File view-log.ps1 -Last 20    # 最近 20 条
    powershell -ExecutionPolicy Bypass -File view-log.ps1 -Json      # 输出完整 JSON
#>

[CmdletBinding()]
param(
    [int]$Last = 5,
    [string]$LogDir = '',
    [switch]$Json
)

$ErrorActionPreference = 'Stop'
if (-not $LogDir) { $LogDir = Join-Path $PSScriptRoot 'logs' }
if (-not (Test-Path $LogDir)) { Write-Host "[FAIL] 日志目录不存在: $LogDir"; exit 1 }

$file = Get-ChildItem -Path $LogDir -Filter 'proxy-*.jsonl' | Sort-Object LastWriteTime -Descending | Select-Object -First 1
if (-not $file) { Write-Host "[FAIL] 未找到 proxy-*.jsonl"; exit 1 }

# 关键点：明确以 UTF-8 读取，禁用默认 ANSI 推断
$lines = [System.IO.File]::ReadAllLines($file.FullName, [System.Text.Encoding]::UTF8)
$tail = $lines | Where-Object { $_.Trim() } | Select-Object -Last $Last

Write-Host ("=== {0}  (共 {1} 条，显示末尾 {2} 条) ===" -f $file.Name, $lines.Count, $tail.Count) -ForegroundColor Cyan

foreach ($l in $tail) {
    try { $o = $l | ConvertFrom-Json } catch { Write-Host "[WARN] 该行非合法 JSON，已跳过"; continue }
    if ($Json) { $o | ConvertTo-Json -Depth 4; continue }
    Write-Host ''
    Write-Host ("[{0}]  {1}ms  status={2}  channel={3}" -f $o.ts, $o.duration_ms, $o.status, $o.channel) -ForegroundColor Green
    Write-Host ("  问: {0}" -f $o.user_head)
    Write-Host ("  路由: {0} by={1} | npc={2}/{3} ({4}ms) statute_hit={5}" -f $o.routing_mode, $o.route_legal_by, $o.npc_hit, $o.npc_total, $o.npc_ms, $o.statute_hit)
    Write-Host ("  本地预路由: {0}ms fallback={1} err={2} skip={3} | 改写: {4}ms {5}" -f $o.local_ms, $o.local_fallback, $o.local_err, $o.local_pre_skip, $o.rewrite_ms, $o.rewrite_engine)
    Write-Host ("  早停: early_stream={0} ({1}ms by={2}) | tokens out={3} in={4}" -f $o.early_stream, $o.early_stream_ms, $o.early_stream_by, $o.completion_tokens, $o.prompt_tokens)
}
