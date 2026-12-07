#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HDFS_ROOT="${TAOBAO_HDFS_ROOT:-/user/${USER}/hadoop-lab/taobao}"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export SPARK_HOME=/opt/module/spark-3.4.4-bin-without-hadoop
export HBASE_REST_URL=http://localhost:8086
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH"

D="$ROOT/rt"
export TAOBAO_STREAM_DIR="${TAOBAO_STREAM_DIR:-$D/stream-input}"
mkdir -p "$D/classes"

echo "=== 准备 HBase REST ==="
bash "$ROOT/scripts/init_hbase_realtime.sh"

echo "=== 编译实时作业 ==="
cd "$D"
rm -rf classes realtime.jar
mkdir -p classes
javac -encoding UTF-8 -cp "$SPARK_HOME/jars/*" -d classes RealtimeJob.java
jar -cf realtime.jar -C classes .

echo "=== 停止旧进程 ==="
pkill -f producer.py 2>/dev/null || true
pkill -f RealtimeJob 2>/dev/null || true
sleep 1
mkdir -p "$TAOBAO_STREAM_DIR"

echo "=== 启动 Spark Structured Streaming ==="
nohup spark-submit --master 'local[*]' --class RealtimeJob \
  --conf spark.driver.memory=3g --conf spark.ui.enabled=false \
  --conf spark.executorEnv.TAOBAO_STREAM_DIR="$TAOBAO_STREAM_DIR" \
  --conf spark.executorEnv.HBASE_REST_URL=http://localhost:8086 \
  --conf spark.yarn.appMasterEnv.TAOBAO_STREAM_DIR="$TAOBAO_STREAM_DIR" \
  --conf spark.yarn.appMasterEnv.HBASE_REST_URL=http://localhost:8086 \
  realtime.jar \
  "hdfs://localhost:9000$HDFS_ROOT/models/gbt" \
  "$D" \
  "$D/checkpoint-session" > "$D/realtime.log" 2>&1 &

echo "等待文件流完成初始化..."
for _ in $(seq 1 120); do
  grep -q "Stream started from" "$D/realtime.log" && break
  if ! pgrep -f "SparkSubmit.*RealtimeJob" >/dev/null; then
    echo "RealtimeJob 启动失败" >&2
    tail -n 80 "$D/realtime.log" >&2
    exit 1
  fi
  sleep 1
done
grep -q "Stream started from" "$D/realtime.log" || {
  echo "等待文件流初始化超时" >&2
  tail -n 80 "$D/realtime.log" >&2
  exit 1
}

echo "=== 启动 producer ==="
nohup python3 "$D/producer.py" 0.02 > "$D/producer.log" 2>&1 &
sleep 2
tail -2 "$D/producer.log"

echo "等待 60 秒收集数据..."
sleep 60

echo "=== 输出文件 ==="
ls -l "$D/metrics.json" "$D/scores.json" 2>&1
echo "--- metrics ---"; cat "$D/metrics.json" 2>/dev/null | head -c 600; echo
echo "--- scores ---"; cat "$D/scores.json" 2>/dev/null | head -c 400; echo
echo "--- realtime log tail ---"; tail -6 "$D/realtime.log"
