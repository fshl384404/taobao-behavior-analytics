#!/usr/bin/env bash
set -euo pipefail

export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export HBASE_HOME=/opt/module/hbase-2.5.15
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HBASE_HOME/bin:$PATH"

if ! pgrep -f "org.apache.hadoop.hbase.master.HMaster" >/dev/null; then
  setsid "$HBASE_HOME/bin/start-hbase.sh" </dev/null >/tmp/hbase-start.log 2>&1
  for _ in $(seq 1 20); do
    if ss -lnt | grep -q ':16000 '; then
      break
    fi
    sleep 1
  done
fi

TABLE=taobao_realtime_session
printf "create '%s', 'score'\nexit\n" "$TABLE" | hbase shell -n >/dev/null 2>&1 || true

if ! ss -lnt | grep -q ':8086 '; then
  setsid hbase-daemon.sh start rest -p 8086 </dev/null >/tmp/hbase-rest-start.log 2>&1
  for _ in $(seq 1 20); do
    if ss -lnt | grep -q ':8086 '; then
      break
    fi
    sleep 1
  done
fi

# Remove the row used by the early connectivity check.
curl -fsS -X DELETE "http://localhost:8086/$TABLE/dGVzdC0x" >/dev/null 2>&1 || true
curl -fsS -H 'Accept: application/json' http://localhost:8086/status/cluster
printf '\n'
