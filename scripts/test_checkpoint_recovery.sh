#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RT="$ROOT/rt"
HDFS_ROOT="${TAOBAO_HDFS_ROOT:-/user/${USER}/hadoop-lab/taobao}"
MODEL="hdfs://localhost:9000$HDFS_ROOT/models/gbt"
CHECKPOINT="$RT/checkpoint-session"
INPUT="$RT/stream-input"
LOG="$RT/realtime-recovery.log"
TEST_USER=990000001

export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export SPARK_HOME=/opt/module/spark-3.4.4-bin-without-hadoop
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH"
export TAOBAO_STREAM_DIR="$INPUT"
export HBASE_REST_URL=http://localhost:8086

stop_job() {
  pkill -f "SparkSubmit.*RealtimeJob" 2>/dev/null || true
  for _ in $(seq 1 30); do
    pgrep -f "SparkSubmit.*RealtimeJob" >/dev/null || return 0
    sleep 1
  done
  echo "RealtimeJob did not stop within 30 seconds" >&2
  return 1
}

start_job() {
  cd "$RT"
  nohup spark-submit --master 'local[*]' --class RealtimeJob \
    --conf spark.driver.memory=3g --conf spark.ui.enabled=false \
    --conf spark.executorEnv.TAOBAO_STREAM_DIR="$INPUT" \
    --conf spark.executorEnv.HBASE_REST_URL="$HBASE_REST_URL" \
    --conf spark.yarn.appMasterEnv.TAOBAO_STREAM_DIR="$INPUT" \
    --conf spark.yarn.appMasterEnv.HBASE_REST_URL="$HBASE_REST_URL" \
    realtime.jar "$MODEL" "$RT" "$CHECKPOINT" >"$LOG" 2>&1 &
}

write_event() {
  local sequence="$1"
  local timestamp="$2"
  local name="${TEST_USER}-${sequence}.json"
  local temporary="$INPUT/.${name}.tmp"
  printf '{"user_id":%d,"item_id":300001,"category_id":11,"behavior_type":"pv","ts":%d}\n' \
    "$TEST_USER" "$timestamp" >"$temporary"
  mv "$temporary" "$INPUT/$name"
}

echo "=== reset isolated recovery test ==="
pkill -f producer.py 2>/dev/null || true
stop_job
rm -rf "$CHECKPOINT" "$INPUT"
rm -f "$RT/metrics.json" "$RT/scores.json"
mkdir -p "$INPUT"

echo "=== start job with a fresh checkpoint ==="
start_job
for _ in $(seq 1 120); do
  grep -q "Stream started from" "$LOG" && break
  if ! pgrep -f "SparkSubmit.*RealtimeJob" >/dev/null; then
    echo "Checkpoint initialization failed" >&2
    tail -n 80 "$LOG" >&2
    exit 1
  fi
  sleep 1
done
[[ "$(grep -c "Stream started from" "$LOG" || true)" -ge 1 ]] || {
  echo "Checkpoint initialization failed" >&2
  tail -n 80 "$LOG" >&2
  exit 1
}

echo "=== send seven events and wait for state commit ==="
for _ in $(seq 1 7); do
  write_event "$_" "$((1512300000 + _ * 60))"
done
for _ in $(seq 1 45); do
  if [[ -f "$RT/metrics.json" ]] && grep -q '"events":7' "$RT/metrics.json"; then
    break
  fi
  sleep 1
done
grep -q '"events":7' "$RT/metrics.json" || {
  echo "The seven-event partial session was not committed" >&2
  tail -n 80 "$LOG" >&2
  exit 1
}

echo "=== stop job, keep checkpoint, send the eighth event ==="
stop_job
write_event 8 1512300480

echo "=== resume from the same checkpoint ==="
start_job
for _ in $(seq 1 60); do
  if [[ -f "$RT/scores.json" ]] && grep -q "\"user\":$TEST_USER" "$RT/scores.json"; then
    break
  fi
  sleep 2
done

if ! grep -q "\"user\":$TEST_USER" "$RT/scores.json"; then
  echo "Recovered state did not emit the eighth-event prediction" >&2
  tail -n 100 "$LOG" >&2
  exit 1
fi

resume_line="$(grep -m1 'Resuming at batch' "$LOG" || true)"
echo "checkpoint recovery passed"
echo "$resume_line"
cat "$RT/scores.json"
