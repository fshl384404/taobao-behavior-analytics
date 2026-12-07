#!/usr/bin/env bash
set -euo pipefail

HDFS_ROOT="${TAOBAO_HDFS_ROOT:-/user/${USER}/hadoop-lab/taobao}"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export HIVE_HOME=/opt/module/apache-hive-3.1.3-bin
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HIVE_HOME/bin:$PATH"
export HADOOP_HEAPSIZE=2048

CONF="--hiveconf hive.exec.mode.local.auto=false"

echo "=== 构建会话级数据集（30 分钟无操作切分会话） ==="
hive $CONF -e "
DROP TABLE IF EXISTS taobao.session_dataset;
CREATE TABLE taobao.session_dataset
STORED AS PARQUET
LOCATION '$HDFS_ROOT/ml/sessions'
AS
WITH ordered AS (
  SELECT user_id, item_id, category_id, behavior_type, ts,
         LAG(ts) OVER (PARTITION BY user_id ORDER BY ts, item_id) AS prev_ts
  FROM taobao.events_parquet
  WHERE dt BETWEEN '2017-11-25' AND '2017-12-03'
),
numbered AS (
  SELECT user_id, item_id, category_id, behavior_type, ts,
         SUM(CASE WHEN prev_ts IS NULL OR ts - prev_ts > 1800 THEN 1 ELSE 0 END)
           OVER (PARTITION BY user_id ORDER BY ts, item_id
                 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS session_no
  FROM ordered
)
SELECT user_id,
       session_no,
       MIN(ts) AS start_ts,
       (MAX(ts) - MIN(ts)) AS duration_sec,
       SUM(CASE WHEN behavior_type='pv'   THEN 1 ELSE 0 END) AS view_cnt,
       SUM(CASE WHEN behavior_type='cart' THEN 1 ELSE 0 END) AS cart_cnt,
       SUM(CASE WHEN behavior_type='fav'  THEN 1 ELSE 0 END) AS fav_cnt,
       COUNT(DISTINCT item_id) AS unique_items,
       COUNT(DISTINCT category_id) AS cat_cnt,
       hour(from_unixtime(MIN(ts))) AS start_hour,
       dayofweek(from_unixtime(MIN(ts))) AS weekday,
       ROUND(SUM(CASE WHEN behavior_type='cart' THEN 1 ELSE 0 END)
             / GREATEST(SUM(CASE WHEN behavior_type='pv' THEN 1 ELSE 0 END), 1), 4) AS cart_view_ratio,
       ROUND(SUM(CASE WHEN behavior_type='fav' THEN 1 ELSE 0 END)
             / GREATEST(SUM(CASE WHEN behavior_type='pv' THEN 1 ELSE 0 END), 1), 4) AS fav_view_ratio,
       ROUND(SUM(CASE WHEN behavior_type='pv' THEN 1 ELSE 0 END)
             / GREATEST(COUNT(DISTINCT item_id), 1), 4) AS view_per_item,
       CASE WHEN SUM(CASE WHEN behavior_type='buy' THEN 1 ELSE 0 END) > 0
            THEN 1.0 ELSE 0.0 END AS label
FROM numbered
GROUP BY user_id, session_no;
" < /dev/null > /tmp/session_dataset.log 2>&1
echo "rc=$?"
grep -E "FAILED|ERROR" /tmp/session_dataset.log | tail -5

echo "=== 标签分布 ==="
hive $CONF -S -e "SELECT label, COUNT(*) FROM taobao.session_dataset GROUP BY label;" < /dev/null 2>/dev/null
