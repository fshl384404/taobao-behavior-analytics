#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME=/usr/lib/jvm/jdk8u504-b01
export HADOOP_HOME=/opt/module/hadoop-3.3.6
export HIVE_HOME=/opt/module/apache-hive-3.1.3-bin
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HIVE_HOME/bin:$PATH"
export HADOOP_HEAPSIZE=2048

OUT="$ROOT/output"
CONF="--hiveconf hive.exec.mode.local.auto=false"
mkdir -p "$OUT"

echo "=== 建业务分析表 ==="
hive $CONF -f "$ROOT/scripts/business_analysis.sql" < /dev/null \
  > /tmp/business_analysis.log 2>&1
grep -E "FAILED|ERROR" /tmp/business_analysis.log | tail -5 || true

echo "=== 建会话推荐转移表 ==="
hive $CONF -f "$ROOT/scripts/session_recommendation.sql" < /dev/null \
  > /tmp/session_recommendation.log 2>&1
grep -E "FAILED|ERROR" /tmp/session_recommendation.log | tail -5 || true

echo "=== 导出业务结果 ==="
hive $CONF -S -e "
SET hive.cli.print.header=false;
SELECT category_id, pv_cnt, buy_cnt, pv_users, buy_users,
       conversion_rate, repeat_buyers, fav_cnt, cart_cnt,
       fav_users, cart_users
FROM taobao.ads_business_category
ORDER BY pv_users DESC
LIMIT 120;
" < /dev/null > "$OUT/business_categories.tsv" 2>/dev/null

hive $CONF -S -e "
SET hive.cli.print.header=false;
SELECT user_id, buy_days, first_buy_date, last_buy_date, avg_interval_days
FROM taobao.ads_repurchase_user
ORDER BY buy_days DESC, user_id;
" < /dev/null > "$OUT/repurchase_users.tsv" 2>/dev/null

hive $CONF -S -e "
SET hive.cli.print.header=false;
SELECT user_id, last_active_date, active_days, pv_cnt, cart_cnt,
       fav_cnt, buy_cnt, buy_days, buy_item_cnt, buy_category_cnt
FROM taobao.ads_business_user_activity;
" < /dev/null > "$OUT/business_user_activity.tsv" 2>/dev/null

hive $CONF -S -e "
SET hive.cli.print.header=false;
SELECT user_id, category_id, buy_days
FROM taobao.ads_business_user_category;
" < /dev/null > "$OUT/business_user_category.tsv" 2>/dev/null

hive $CONF -S -e "
SET hive.cli.print.header=false;
SELECT user_id, category_id, buy_days, buy_items, buy_events, last_buy_date
FROM taobao.ads_business_category_buyer;
" < /dev/null > "$OUT/business_category_buyers.tsv" 2>/dev/null

hive $CONF -S -e "
SET hive.cli.print.header=false;
SELECT session_id, session_date, source_category, target_category
FROM taobao.ads_business_session_transition;
" < /dev/null > "$OUT/session_category_transitions.tsv" 2>/dev/null

if [[ -f "$OUT/rfm_users.tsv" ]]; then
  python3 "$ROOT/scripts/build_business_insights.py"
fi

wc -l "$OUT/business_categories.tsv" \
  "$OUT/repurchase_users.tsv" \
  "$OUT/business_user_activity.tsv" \
  "$OUT/business_user_category.tsv" \
  "$OUT/business_category_buyers.tsv" \
  "$OUT/session_category_transitions.tsv"
