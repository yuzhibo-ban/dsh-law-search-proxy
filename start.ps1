# start.ps1 — 检查 .env → 提示 setup → 启动 → 打印 /health 地址
# 用法：右键「使用 PowerShell 运行」，或 powershell -ExecutionPolicy Bypass -File start.ps1
$ErrorActionPreference = 'Continue'
Set-Location -Path $PSScriptRoot

Write-Host '============================================'
Write-Host ' DSH Search Proxy - generic edition'
Write-Host '============================================'

if (-not (Test-Path '.env')) {
  Write-Host '[warn] 未找到 .env' -ForegroundColor Yellow
  Write-Host '       可执行 npm run setup 生成，或复制 .env.minimal 为 .env'
  Write-Host '       继续使用内置默认值（上游 = 本地 Ollama）启动...'
  Write-Host ''
}

$envMap = @{}
if (Test-Path '.env') {
  Get-Content '.env' | ForEach-Object {
    if ($_ -match '^\s*([A-Za-z0-9_]+)\s*=\s*(.*)$') { $envMap[$matches[1]] = $matches[2].Trim() }
  }
}
$bindHost = if ($envMap['HOST'] -and $envMap['HOST'] -ne '0.0.0.0') { $envMap['HOST'] } else { '127.0.0.1' }
$port = if ($envMap['PORT']) { $envMap['PORT'] } else { '8080' }
$base = "http://${bindHost}:${port}"

Write-Host "  监听      : $base"
Write-Host "  健康检查  : $base/health"
Write-Host "  客户端地址: $base/v1"
Write-Host ''

node dsh-search-proxy.js

Write-Host ''
Write-Host '[proxy 已退出] 按回车关闭'
[void](Read-Host)
