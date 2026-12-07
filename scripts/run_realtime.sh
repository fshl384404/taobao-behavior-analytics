#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HDFS_ROOT="${TAOBAO_HDFS_ROOT:-/user/${USER}/hadoop-lab/taobao}"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export SPARK_HOME=/opt/module/spark-3.4.4-bin-without-hadoop
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH"

D="$ROOT/rt"
mkdir -p "$D/classes"

echo "=== 编译实时作业 ==="
cd "$D"
rm -rf classes realtime.jar
mkdir -p classes
javac -encoding UTF-8 -cp "$SPARK_HOME/jars/*" -d classes RealtimeJob.java
jar -cf realtime.jar -C classes .

echo "=== 启动 producer ==="
pkill -f producer.py 2>/dev/null || true
pkill -f RealtimeJob 2>/dev/null || true
sleep 1
rm -rf "$D/checkpoint-session"
nohup python3 "$D/producer.py" 0.02 > "$D/producer.log" 2>&1 &
sleep 2
tail -2 "$D/producer.log"

echo "=== 启动 Spark Structured Streaming ==="
nohup spark-submit --master 'local[*]' --class RealtimeJob \
  --conf spark.driver.memory=3g --conf spark.ui.enabled=false \
  realtime.jar \
  "hdfs://localhost:9000$HDFS_ROOT/models/gbt" \
  "$D" \
  "$D/checkpoint-session" > "$D/realtime.log" 2>&1 &

echo "等待 60 秒收集数据..."
sleep 60

echo "=== 输出文件 ==="
ls -l "$D/metrics.json" "$D/scores.json" 2>&1
echo "--- metrics ---"; cat "$D/metrics.json" 2>/dev/null | head -c 600; echo
echo "--- scores ---"; cat "$D/scores.json" 2>/dev/null | head -c 400; echo
echo "--- realtime log tail ---"; tail -6 "$D/realtime.log"
