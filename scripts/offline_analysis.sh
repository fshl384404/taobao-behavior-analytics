#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export HIVE_HOME=/opt/module/apache-hive-3.1.3-bin
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HIVE_HOME/bin:$PATH"
export HADOOP_HEAPSIZE=2048

OUT="$ROOT/output"
mkdir -p "$OUT"

CONF="--hiveconf hive.exec.mode.local.auto=false \
      --hiveconf hive.exec.dynamic.partition=true \
      --hiveconf hive.exec.dynamic.partition.mode=nonstrict \
      --hiveconf hive.exec.max.dynamic.partitions=100 \
      --hiveconf hive.exec.max.dynamic.partitions.pernode=100"

echo "=== 1) 建 Parquet 分区表并导入 ==="
hive $CONF -e "
DROP TABLE IF EXISTS taobao.events_parquet;
CREATE TABLE taobao.events_parquet (
  user_id BIGINT, item_id BIGINT, category_id BIGINT,
  behavior_type STRING, ts BIGINT
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET;
INSERT OVERWRITE TABLE taobao.events_parquet PARTITION(dt)
SELECT user_id, item_id, category_id, behavior_type, ts,
       from_unixtime(ts, 'yyyy-MM-dd') AS dt
FROM taobao.events_raw;
" < /dev/null > /tmp/parquet_insert.log 2>&1
echo "parquet rc=$?"
grep -E "Loading data|Ended Job|FAILED" /tmp/parquet_insert.log | tail -3

echo "=== 2) 四组离线分析 ==="
hive $CONF -e "
DROP TABLE IF EXISTS taobao.ads_funnel;
CREATE TABLE taobao.ads_funnel STORED AS PARQUET AS
SELECT
  COUNT(DISTINCT user_id) AS all_users,
  COUNT(DISTINCT CASE WHEN behavior_type='pv' THEN user_id END) AS pv_users,
  COUNT(DISTINCT CASE WHEN behavior_type IN ('cart','fav') THEN user_id END) AS cart_fav_users,
  COUNT(DISTINCT CASE WHEN behavior_type='buy' THEN user_id END) AS buy_users
FROM taobao.events_parquet;

DROP TABLE IF EXISTS taobao.ads_hourly;
CREATE TABLE taobao.ads_hourly STORED AS PARQUET AS
SELECT hour(from_unixtime(ts)) AS hr,
       SUM(CASE WHEN behavior_type='pv'  THEN 1 ELSE 0 END) AS pv_cnt,
       SUM(CASE WHEN behavior_type='cart' THEN 1 ELSE 0 END) AS cart_cnt,
       SUM(CASE WHEN behavior_type='fav' THEN 1 ELSE 0 END) AS fav_cnt,
       SUM(CASE WHEN behavior_type='buy' THEN 1 ELSE 0 END) AS buy_cnt
FROM taobao.events_parquet
GROUP BY hour(from_unixtime(ts));

DROP TABLE IF EXISTS taobao.ads_weekday;
CREATE TABLE taobao.ads_weekday STORED AS PARQUET AS
SELECT dayofweek(from_unixtime(ts)) AS weekday,
       SUM(CASE WHEN behavior_type='pv'  THEN 1 ELSE 0 END) AS pv_cnt,
       SUM(CASE WHEN behavior_type='buy' THEN 1 ELSE 0 END) AS buy_cnt
FROM taobao.events_parquet
GROUP BY dayofweek(from_unixtime(ts));

DROP TABLE IF EXISTS taobao.ads_category;
CREATE TABLE taobao.ads_category STORED AS PARQUET AS
SELECT category_id,
       COUNT(CASE WHEN behavior_type='pv'  THEN 1 END) AS pv_cnt,
       COUNT(CASE WHEN behavior_type='buy' THEN 1 END) AS buy_cnt,
       COUNT(DISTINCT CASE WHEN behavior_type='pv'  THEN user_id END) AS pv_users,
       COUNT(DISTINCT CASE WHEN behavior_type='buy' THEN user_id END) AS buy_users
FROM taobao.events_parquet
GROUP BY category_id;

DROP TABLE IF EXISTS taobao.ads_rfm;
CREATE TABLE taobao.ads_rfm STORED AS PARQUET AS
SELECT user_id,
       DATEDIFF(TO_DATE('2017-12-05'),
                TO_DATE(FROM_UNIXTIME(MAX(CASE WHEN behavior_type='buy' THEN ts END)))) AS recency_days,
       SUM(CASE WHEN behavior_type='buy' THEN 1 ELSE 0 END) AS frequency,
       SUM(CASE WHEN behavior_type='buy' THEN 1 ELSE 0 END) AS monetary
FROM taobao.events_parquet
GROUP BY user_id
HAVING SUM(CASE WHEN behavior_type='buy' THEN 1 ELSE 0 END) > 0;
" < /dev/null > /tmp/analysis.log 2>&1
echo "analysis rc=$?"
grep -E "FAILED|ERROR" /tmp/analysis.log | tail -5

echo "=== 3) 导出结果 ==="
hive $CONF -S -e "SELECT * FROM taobao.ads_funnel;" < /dev/null > "$OUT/funnel.tsv" 2>/dev/null
hive $CONF -S -e "SELECT * FROM taobao.ads_hourly ORDER BY hr;" < /dev/null > "$OUT/hourly.tsv" 2>/dev/null
hive $CONF -S -e "SELECT * FROM taobao.ads_weekday ORDER BY weekday;" < /dev/null > "$OUT/weekday.tsv" 2>/dev/null
hive $CONF -S -e "SELECT * FROM taobao.ads_category ORDER BY buy_cnt DESC LIMIT 20;" < /dev/null > "$OUT/category_top20.tsv" 2>/dev/null
hive $CONF -S -e "SELECT COUNT(*) AS buyers, ROUND(AVG(recency_days),2) AS avg_r, ROUND(AVG(frequency),2) AS avg_f FROM taobao.ads_rfm;" < /dev/null > "$OUT/rfm_stats.tsv" 2>/dev/null

echo "--- 漏斗 ---"; cat "$OUT/funnel.tsv"
echo "--- 小时 ---"; head -8 "$OUT/hourly.tsv"
echo "--- 星期 ---"; cat "$OUT/weekday.tsv"
echo "--- 品类 Top10 ---"; head -10 "$OUT/category_top20.tsv"
echo "--- RFM ---"; cat "$OUT/rfm_stats.tsv"

echo "=== 4) 业务机会分析 ==="
bash "$ROOT/scripts/business_analysis.sh"
