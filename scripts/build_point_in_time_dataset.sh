#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HDFS_ROOT="${TAOBAO_HDFS_ROOT:-/user/${USER}/hadoop-lab/taobao}"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export SPARK_HOME=/opt/module/spark-3.4.4-bin-without-hadoop
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH"

D="$ROOT/ml"
mkdir -p "$D/classes" "$ROOT/output"

cd "$D"
rm -rf classes
mkdir -p classes
javac -encoding UTF-8 -cp "$SPARK_HOME/jars/*" -d classes BuildPointInTimeDataset.java
jar -cf taobao-point-in-time.jar -C classes .

spark-submit --master 'local[*]' --class BuildPointInTimeDataset \
  --conf spark.driver.memory=3g \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.ui.enabled=false \
  taobao-point-in-time.jar \
  "hdfs://localhost:9000$HDFS_ROOT/ods/events.csv" \
  "hdfs://localhost:9000$HDFS_ROOT/ml/point_in_time" \
  > "$ROOT/output/point_in_time.log" 2>&1

grep -E "samples=|train_positive=|output=" "$ROOT/output/point_in_time.log"
