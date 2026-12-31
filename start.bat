@echo off
chcp 65001 >nul
setlocal
cd /d "%~dp0"

echo ============================================
echo  DSH Search Proxy - generic edition
echo ============================================

if not exist ".env" (
  echo [warn] .env not found.
  echo        Run "npm run setup" to create it, or copy .env.minimal to .env
  echo        Continuing with built-in defaults ^(upstream = local Ollama^) ...
  echo.
)

if not exist "node_modules" (
  echo [info] node_modules not found. This project has zero runtime dependencies;
  echo        only "npm install" is needed if you want dev tooling.
  echo.
)

node -e "const fs=require('fs');const p=fs.existsSync('.env')?fs.readFileSync('.env','utf8'):'';const m={};p.split(/\r?\n/).forEach(l=>{const x=l.match(/^\s*([A-Za-z0-9_]+)\s*=\s*(.*)$/);if(x)m[x[1]]=x[2].trim();});console.log('  listening on : '+((m.HOST&&m.HOST!=='0.0.0.0')?m.HOST:'127.0.0.1')+':'+(m.PORT||'8080'));console.log('  health check: http://'+((m.HOST&&m.HOST!=='0.0.0.0')?m.HOST:'127.0.0.1')+':'+(m.PORT||'8080')+'/health');console.log('  client base : http://'+((m.HOST&&m.HOST!=='0.0.0.0')?m.HOST:'127.0.0.1')+':'+(m.PORT||'8080')+'/v1');"

echo.
node dsh-search-proxy.js

echo.
echo [proxy exited] press any key to close
pause >nul
