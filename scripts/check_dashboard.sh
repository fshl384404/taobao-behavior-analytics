#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:5000}"

printf '%s\n' "=== page checks ==="
for route in / /realtime /offline /models /explorer /system; do
  code="$(curl -sS -o /dev/null -w '%{http_code}' "$BASE_URL$route")"
  printf '%-12s %s\n' "$route" "$code"
  [[ "$code" == "200" ]]
done

printf '%s\n' "=== api check ==="
for api in /api/health /api/realtime /api/offline /api/model /api/explorer; do
  code="$(curl -sS -o /dev/null -w '%{http_code}' "$BASE_URL$api")"
  printf '%-18s %s\n' "$api" "$code"
  [[ "$code" == "200" ]]
done
curl -fsS "$BASE_URL/api/health"
printf '\n'

printf '%s\n' "=== static assets ==="
for asset in /static/app.css /static/app.js /static/echarts.min.js; do
  code="$(curl -sS -o /dev/null -w '%{http_code}' "$BASE_URL$asset")"
  printf '%-28s %s\n' "$asset" "$code"
  [[ "$code" == "200" ]]
done
