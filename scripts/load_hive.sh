#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HDFS_ROOT="${TAOBAO_HDFS_ROOT:-/user/${USER}/hadoop-lab/taobao}"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export HIVE_HOME=/opt/module/apache-hive-3.1.3-bin
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HIVE_HOME/bin:$PATH"

CSV="$ROOT/data/clean.csv"
HDFS_DIR="$HDFS_ROOT/ods"

test -f "$CSV"

echo "=== 上传 HDFS ==="
hdfs dfs -mkdir -p "$HDFS_DIR"
hdfs dfs -put -f "$CSV" "$HDFS_DIR/events.csv"
hdfs dfs -ls "$HDFS_DIR"

echo "=== 建 Hive 表并统计 ==="
hive -e "
CREATE DATABASE IF NOT EXISTS taobao;
CREATE EXTERNAL TABLE IF NOT EXISTS taobao.events_raw (
  user_id BIGINT,
  item_id BIGINT,
  category_id BIGINT,
  behavior_type STRING,
  ts BIGINT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '$HDFS_DIR';
SELECT behavior_type, COUNT(*) AS cnt FROM taobao.events_raw GROUP BY behavior_type;
SELECT COUNT(DISTINCT user_id) AS users FROM taobao.events_raw;
" < /dev/null > /tmp/hive_load.log 2>&1

echo "hive rc=$?"
grep -E "^pv|^cart|^fav|^buy|users|^[0-9]+$" /tmp/hive_load.log | tail -10
echo "--- 末尾 ---"
tail -8 /tmp/hive_load.log
