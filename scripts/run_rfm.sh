#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HDFS_ROOT="${TAOBAO_HDFS_ROOT:-/user/${USER}/hadoop-lab/taobao}"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export SPARK_HOME=/opt/module/spark-3.4.4-bin-without-hadoop
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH"

D="$ROOT/ml"
OUTPUT="$ROOT/output/rfm_segments.json"
USERS_OUTPUT="$ROOT/output/rfm_users.tsv"
mkdir -p "$D/classes" "$ROOT/output"

cd "$D"
rm -rf classes
mkdir -p classes
javac -encoding UTF-8 -cp "$SPARK_HOME/jars/*" -d classes RfmSegmentation.java
jar -cf taobao-rfm.jar -C classes .

spark-submit --master 'local[*]' --class RfmSegmentation \
  --conf spark.driver.memory=3g \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.ui.enabled=false \
  taobao-rfm.jar \
  "hdfs://localhost:9000$HDFS_ROOT/ods/events.csv" \
  "$OUTPUT" \
  "hdfs://localhost:9000$HDFS_ROOT/models/kmeans-rfm" \
  "$USERS_OUTPUT" \
  > "$ROOT/output/rfm_segments.log" 2>&1

grep -E "users=|高价值用户|活跃用户|潜力用户|流失风险用户|model=|output=" \
  "$ROOT/output/rfm_segments.log"

if [[ -f "$ROOT/output/business_categories.tsv" ]]; then
  python3 "$ROOT/scripts/build_business_insights.py"
fi
