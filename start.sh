#!/usr/bin/env bash
# start.sh — 检查 .env → 提示 setup → 启动 → 打印 /health 地址
set -u
cd "$(dirname "$0")"

echo '============================================'
echo ' DSH Search Proxy - generic edition'
echo '============================================'

if [ ! -f .env ]; then
  echo '[warn] 未找到 .env'
  echo '       可执行 npm run setup 生成，或 cp .env.minimal .env'
  echo '       继续使用内置默认值（上游 = 本地 Ollama）启动...'
  echo
fi

HOST_VAL="$(grep -E '^\s*HOST\s*=' .env 2>/dev/null | tail -n1 | cut -d= -f2- | tr -d ' \r')"
PORT_VAL="$(grep -E '^\s*PORT\s*=' .env 2>/dev/null | tail -n1 | cut -d= -f2- | tr -d ' \r')"
[ -z "${HOST_VAL:-}" ] && HOST_VAL="127.0.0.1"
[ "$HOST_VAL" = "0.0.0.0" ] && BIND="127.0.0.1" || BIND="$HOST_VAL"
[ -z "${PORT_VAL:-}" ] && PORT_VAL="8080"
BASE="http://${BIND}:${PORT_VAL}"

echo "  监听      : $BASE"
echo "  健康检查  : $BASE/health"
echo "  客户端地址: $BASE/v1"
echo

exec node dsh-search-proxy.js
