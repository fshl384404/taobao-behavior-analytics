#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT/rt/dashboard"
pkill -f "python3 app.py" 2>/dev/null || true
sleep 1
nohup python3 app.py > ../flask.log 2>&1 &
sleep 4
echo "--- api ---"
curl -s http://localhost:5000/api/realtime | head -c 350
echo
echo "--- html title ---"
curl -s http://localhost:5000/ | grep -o "<title>[^<]*" | head -1
echo "--- flask log ---"
tail -5 ../flask.log
