DROP TABLE IF EXISTS taobao.ads_business_session_transition;
CREATE TABLE taobao.ads_business_session_transition STORED AS PARQUET AS
WITH ordered_events AS (
  SELECT user_id,
         item_id,
         category_id,
         behavior_type,
         ts,
         LAG(ts) OVER (
           PARTITION BY user_id
           ORDER BY ts, item_id, category_id, behavior_type
         ) AS previous_ts
  FROM taobao.events_parquet
),
sessionized AS (
  SELECT user_id,
         item_id,
         category_id,
         behavior_type,
         ts,
         SUM(
           CASE
             WHEN previous_ts IS NULL OR ts - previous_ts > 1800 THEN 1
             ELSE 0
           END
         ) OVER (
           PARTITION BY user_id
           ORDER BY ts, item_id, category_id, behavior_type
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
         ) AS session_no
  FROM ordered_events
),
session_rows AS (
  SELECT CONCAT(CAST(user_id AS STRING), '-', CAST(session_no AS STRING)) AS session_id,
         TO_DATE(FROM_UNIXTIME(ts)) AS session_date,
         behavior_type,
         category_id,
         LAST_VALUE(
           CASE WHEN behavior_type = 'pv' THEN category_id END,
           TRUE
         ) OVER (
           PARTITION BY user_id, session_no
           ORDER BY ts, item_id, category_id, behavior_type
           ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
         ) AS viewed_category
  FROM sessionized
)
SELECT DISTINCT session_id,
       session_date,
       viewed_category AS source_category,
       category_id AS target_category
FROM session_rows
WHERE behavior_type = 'buy'
  AND viewed_category IS NOT NULL
  AND viewed_category <> category_id;
