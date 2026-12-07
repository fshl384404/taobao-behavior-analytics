DROP TABLE IF EXISTS taobao.ads_business_category;
CREATE TABLE taobao.ads_business_category STORED AS PARQUET AS
WITH purchase_days AS (
  SELECT user_id, category_id,
         COUNT(DISTINCT TO_DATE(FROM_UNIXTIME(ts))) AS buy_days
  FROM taobao.events_parquet
  WHERE behavior_type = 'buy'
  GROUP BY user_id, category_id
),
repeat_buyers AS (
  SELECT category_id,
         COUNT(CASE WHEN buy_days >= 2 THEN 1 END) AS repeat_buyers
  FROM purchase_days
  GROUP BY category_id
),
engagement AS (
  SELECT category_id,
         COUNT(CASE WHEN behavior_type = 'fav' THEN 1 END) AS fav_cnt,
         COUNT(CASE WHEN behavior_type = 'cart' THEN 1 END) AS cart_cnt,
         COUNT(DISTINCT CASE WHEN behavior_type = 'fav' THEN user_id END) AS fav_users,
         COUNT(DISTINCT CASE WHEN behavior_type = 'cart' THEN user_id END) AS cart_users
  FROM taobao.events_parquet
  GROUP BY category_id
)
SELECT c.category_id,
       c.pv_cnt,
       c.buy_cnt,
       c.pv_users,
       c.buy_users,
       ROUND(c.buy_cnt / GREATEST(c.pv_cnt, 1), 6) AS conversion_rate,
       COALESCE(r.repeat_buyers, 0) AS repeat_buyers,
       COALESCE(e.fav_cnt, 0) AS fav_cnt,
       COALESCE(e.cart_cnt, 0) AS cart_cnt,
       COALESCE(e.fav_users, 0) AS fav_users,
       COALESCE(e.cart_users, 0) AS cart_users
FROM taobao.ads_category c
LEFT JOIN repeat_buyers r ON c.category_id = r.category_id
LEFT JOIN engagement e ON c.category_id = e.category_id
WHERE c.pv_users >= 100 AND c.buy_users > 0;

DROP TABLE IF EXISTS taobao.ads_repurchase_user;
CREATE TABLE taobao.ads_repurchase_user STORED AS PARQUET AS
WITH purchase_days AS (
  SELECT user_id,
         TO_DATE(FROM_UNIXTIME(ts)) AS purchase_date
  FROM taobao.events_parquet
  WHERE behavior_type = 'buy'
  GROUP BY user_id, TO_DATE(FROM_UNIXTIME(ts))
),
per_user AS (
  SELECT user_id,
         COUNT(*) AS buy_days,
         MIN(purchase_date) AS first_buy_date,
         MAX(purchase_date) AS last_buy_date
  FROM purchase_days
  GROUP BY user_id
)
SELECT user_id,
       buy_days,
       first_buy_date,
       last_buy_date,
       CASE WHEN buy_days >= 2
            THEN ROUND(DATEDIFF(last_buy_date, first_buy_date) * 1.0 / (buy_days - 1), 4)
            ELSE NULL END AS avg_interval_days
FROM per_user;

DROP TABLE IF EXISTS taobao.ads_business_user_activity;
CREATE TABLE taobao.ads_business_user_activity STORED AS PARQUET AS
SELECT user_id,
       MAX(TO_DATE(FROM_UNIXTIME(ts))) AS last_active_date,
       COUNT(DISTINCT TO_DATE(FROM_UNIXTIME(ts))) AS active_days,
       SUM(CASE WHEN behavior_type = 'pv' THEN 1 ELSE 0 END) AS pv_cnt,
       SUM(CASE WHEN behavior_type = 'cart' THEN 1 ELSE 0 END) AS cart_cnt,
       SUM(CASE WHEN behavior_type = 'fav' THEN 1 ELSE 0 END) AS fav_cnt,
       SUM(CASE WHEN behavior_type = 'buy' THEN 1 ELSE 0 END) AS buy_cnt,
       COUNT(DISTINCT CASE WHEN behavior_type = 'buy'
                           THEN TO_DATE(FROM_UNIXTIME(ts)) END) AS buy_days,
       COUNT(DISTINCT CASE WHEN behavior_type = 'buy'
                           THEN item_id END) AS buy_item_cnt,
       COUNT(DISTINCT CASE WHEN behavior_type = 'buy'
                           THEN category_id END) AS buy_category_cnt
FROM taobao.events_parquet
GROUP BY user_id;

DROP TABLE IF EXISTS taobao.ads_business_user_category;
CREATE TABLE taobao.ads_business_user_category STORED AS PARQUET AS
SELECT user_id, category_id, buy_days
FROM (
  SELECT user_id,
         category_id,
         COUNT(DISTINCT TO_DATE(FROM_UNIXTIME(ts))) AS buy_days,
         ROW_NUMBER() OVER (
           PARTITION BY user_id
           ORDER BY COUNT(DISTINCT TO_DATE(FROM_UNIXTIME(ts))) DESC,
                    COUNT(*) DESC,
                    category_id
         ) AS row_num
  FROM taobao.events_parquet
  WHERE behavior_type = 'buy'
  GROUP BY user_id, category_id
) ranked
WHERE row_num = 1;

DROP TABLE IF EXISTS taobao.ads_business_category_buyer;
CREATE TABLE taobao.ads_business_category_buyer STORED AS PARQUET AS
SELECT user_id,
       category_id,
       COUNT(DISTINCT TO_DATE(FROM_UNIXTIME(ts))) AS buy_days,
       COUNT(DISTINCT item_id) AS buy_items,
       COUNT(*) AS buy_events,
       MAX(TO_DATE(FROM_UNIXTIME(ts))) AS last_buy_date
FROM taobao.events_parquet
WHERE behavior_type = 'buy'
GROUP BY user_id, category_id;
