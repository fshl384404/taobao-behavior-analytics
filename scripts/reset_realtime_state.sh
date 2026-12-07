#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RT="$ROOT/rt"

export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export HBASE_HOME=/opt/module/hbase-2.5.15
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HBASE_HOME/bin:$PATH"

pkill -f "[p]roducer.py" 2>/dev/null || true
pkill -f "[R]ealtimeJob" 2>/dev/null || true
sleep 1

rm -rf "$RT/checkpoint-session"
rm -rf "$RT/stream-input"
rm -f "$RT/metrics.json" "$RT/scores.json"
printf "truncate 'taobao_realtime_session'\nexit\n" | hbase shell -n >/dev/null 2>&1 || true

echo "real-time state reset"
