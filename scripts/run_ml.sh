#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HDFS_ROOT="${TAOBAO_HDFS_ROOT:-/user/${USER}/hadoop-lab/taobao}"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export SPARK_HOME=/opt/module/spark-3.4.4-bin-without-hadoop
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH"

D="$ROOT/ml"
mkdir -p "$D/classes" "$D/output"

cd "$D"
rm -rf classes
mkdir -p classes
javac -encoding UTF-8 -cp "$SPARK_HOME/jars/*" -d classes TrainModel.java
jar -cf taobao-ml.jar -C classes .

spark-submit --master 'local[*]' --class TrainModel \
  --conf spark.driver.memory=3g \
  --conf spark.ui.enabled=false \
  taobao-ml.jar \
  "hdfs://localhost:9000$HDFS_ROOT/ml/point_in_time" \
  "hdfs://localhost:9000$HDFS_ROOT/models" \
  "hdfs://localhost:9000$HDFS_ROOT/ml/top_sessions" \
  > "$D/output/train.log" 2>&1

echo "rc=$?"
hdfs dfs -getmerge "$HDFS_ROOT/ml/top_sessions" "$D/output/top_sessions.csv"
python3 "$ROOT/scripts/update_model_metrics.py" \
  "$D/output/train.log" "$ROOT/rt/dashboard/model_metrics.json"
grep -E "==========|AUC=|样本数|训练集|类别权重|LR 系数|GBT 特征|  [a-z_]+ +[0-9]|模型已保存|Top100" "$D/output/train.log"
