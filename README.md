# Taobao User Behavior Analytics

A Flask-based analytics application for the public Taobao UserBehavior dataset.
The project combines Hadoop, Hive, Spark ML, HBase and ECharts to demonstrate an
end-to-end offline and streaming analytics workflow.

## Features

- Load sampled behavior events into HDFS and Hive.
- Build a date-partitioned Parquet table for analytical queries.
- Calculate conversion funnel, hourly activity, weekday activity and category performance.
- Train Logistic Regression and Gradient-Boosted Tree classifiers on point-in-time session features without distorting the probability scale with class weights.
- Build leak-free point-in-time examples: prefix features are collected before
  each prediction timestamp and the label uses only later purchase behavior.
- Maintain real-time session state across micro-batches and score each session
  once after its eighth behavior event.
- Recover incomplete sessions and source offsets from Spark Checkpoint after a
  job restart.
- Build historical user features from earlier sessions and validate the model
  with rolling time splits.
- Evaluate probability calibration, Brier Score and seven decision thresholds.
- Score current streaming micro-batch user aggregates with the trained GBT model.
- Persist real-time session scores to HBase through the HBase REST API.
- Build category conversion matrices, repurchase intervals and a ranked user
  list from Hive aggregation results.
- Display live metrics, offline analysis, business opportunities, model
  evaluation and query tools in a seven-page web application.
- Preserve explorer filters, sorting and pagination in the page URL.
- Show session feature values and reconstructed event paths in a drill-down drawer.
- Segment users into four RFM groups with Spark KMeans.

## Architecture

```text
Taobao CSV
    |
    v
HDFS + Hive
    |
    +-- Offline SQL ----------------> Flask analytics and business pages
    |
    +-- Session features --> Spark ML --> GBT model
    |
    +-- Session scores -------------> HBase real-time table

JSON file event stream
    |
    v
Spark Structured Streaming --> metrics.json / scores.json --> Flask
    |                                      |
    +--> Spark Checkpoint                  +--> HBase REST reader
```

## Technology Stack

| Component | Version | Purpose |
| --- | --- | --- |
| Java | 8 | Hadoop and Spark jobs |
| Hadoop | 3.3.6 | HDFS and YARN |
| Hive | 3.1.3 | Offline analytical tables |
| Spark | 3.4.4 | Feature generation, ML and Structured Streaming |
| HBase | 2.5.15 | Real-time session-score storage |
| Python | 3 | Data generation and Flask application |
| ECharts | Local bundle | Browser charts |

## Repository Layout

```text
.
├── ml/
│   ├── TrainModel.java
│   ├── BuildPointInTimeDataset.java
│   └── RfmSegmentation.java
├── rt/
│   ├── RealtimeJob.java
│   ├── producer.py
│   └── dashboard/
│       ├── app.py
│       ├── model_metrics.json
│       ├── static/
│       └── templates/
├── scripts/
│   ├── load_hive.sh
│   ├── offline_analysis.sh
│   ├── business_analysis.sh
│   ├── business_analysis.sql
│   ├── build_business_insights.py
│   ├── build_session_dataset.sh
│   ├── run_ml.sh
│   ├── build_session_details.py
│   ├── run_rfm.sh
│   ├── run_realtime.sh
│   ├── init_hbase_realtime.sh
│   ├── reset_realtime_state.sh
│   ├── test_checkpoint_recovery.sh
│   ├── start_flask.sh
│   ├── restart_demo.sh
│   └── check_dashboard.sh
└── .gitignore
```

## Input Data

The runtime dataset is not committed to this repository. The ingestion script
expects a cleaned CSV at `data/clean.csv` with the following columns:

```text
user_id,item_id,category_id,behavior_type,ts
```

`behavior_type` values are `pv`, `fav`, `cart` and `buy`. `ts` is a Unix
timestamp in seconds.

## Configuration

The scripts use these optional environment variables:

| Variable | Default |
| --- | --- |
| `TAOBAO_HDFS_ROOT` | `/user/$USER/hadoop-lab/taobao` |
| `RT_DIR` | `rt/` relative to the dashboard application |
| `OFFLINE_DIR` | `output/` relative to the project root |
| `ML_DIR` | `ml/` relative to the project root |
| `BUSINESS_INSIGHTS_FILE` | `output/business_insights.json` |
| `TAOBAO_CSV` | `data/clean.csv` relative to the project root |
| `TAOBAO_STREAM_DIR` | `rt/stream-input` relative to the project root |
| `HBASE_REST_URL` | `http://localhost:8086` |
| `HBASE_SESSION_TABLE` | `taobao_realtime_session` |

## Run

Start Hadoop, HBase, the file-stream producer, Spark Streaming and Flask:

```bash
cd ~/code/hadoop-lab/taobao
bash scripts/restart_demo.sh
```

The producer writes each event to a temporary file and atomically renames it
to a JSON file. Spark starts first and consumes only files that appear after
the file source is initialized. This ordering prevents startup events from
being skipped.

Open:

```text
http://localhost:5000
```

Run the page and API smoke check:

```bash
bash scripts/check_dashboard.sh
```

Rebuild the offline pipeline when required:

```bash
bash scripts/load_hive.sh
bash scripts/offline_analysis.sh
bash scripts/build_session_dataset.sh
bash scripts/build_point_in_time_dataset.sh
bash scripts/run_ml.sh
python3 scripts/build_session_details.py
bash scripts/run_rfm.sh
```

## Web Routes

| Route | Page |
| --- | --- |
| `/` | Data overview |
| `/realtime` | Real-time batch metrics and user scores |
| `/offline` | Funnel, hourly, weekday and category analysis |
| `/business` | Category opportunities, repurchase intervals and focus users |
| `/models` | Model comparison, confusion matrix and feature importance |
| `/explorer` | Session and category filtering, sorting, pagination and CSV export |
| `/system` | Pipeline architecture and artifact status |

JSON endpoints:

```text
/api/realtime
/api/offline
/api/business
/api/model
/api/explorer
/api/session/<user_id>/<session_no>
/api/hbase/sessions
/api/health
```

## Model Results

| Model | AUC | Accuracy | Precision | Recall | F1 | PR-AUC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Logistic Regression | 0.6620 | 0.7558 | 0.1510 | 0.4302 | 0.2235 | 0.1526 |
| Gradient-Boosted Trees | 0.6597 | 0.7303 | 0.1455 | 0.4724 | 0.2225 | 0.1399 |

Point-in-time dataset:

- Prediction samples: 179,802
- Positive samples: 15,698 (8.73%)
- Training samples: 129,922
- Test samples: 49,880
- Prediction time: after the first 8 events in a 30-minute session

The model uses only behavior before the prediction point. Historical features
include previous session count, purchases, carts, views and purchase rate.
Two rolling time folds produce AUC values of `0.6648` and `0.6596`.

GBT reaches a Brier Score of `0.073855`. The dashboard exposes thresholds from
`0.08` to `0.40`; the default `0.10` threshold has precision `0.1455`, recall
`0.4724`, F1 `0.2225` and accuracy `0.7303`.

The current implementation is a single-node demonstration environment. The
streaming scorer maintains user sessions across micro-batches with
`flatMapGroupsWithState`, scores once after the eighth event, and stores state
and file-source offsets in a local Spark checkpoint. The Flask development
server is intended for local demonstration rather than production deployment.

Checkpoint recovery can be tested without a second Kafka installation:

```bash
bash scripts/test_checkpoint_recovery.sh
```

The test commits a seven-event partial session, stops Spark, sends the eighth
event and restarts from the same checkpoint. A successful run reports a batch
number above zero and a prediction for user `990000001`.

Use `bash scripts/reset_realtime_state.sh` only when intentionally discarding
the checkpoint, stream input, generated real-time scores and HBase session rows.

## HBase

The real-time job writes each eligible session to the
`taobao_realtime_session` table with row key
`inverted-updated-at-session-id`. The `score` column family stores session ID,
prediction, event counts and model feature values.

```bash
bash scripts/init_hbase_realtime.sh
curl -s http://localhost:8086/taobao_realtime_session/schema
```

The Flask endpoint `GET /api/hbase/sessions` opens a short REST scanner, reads
the latest scored sessions and closes the scanner.

The RFM KMeans model uses `k=4`, random seed `42`, and `log1p`-transformed,
standardized R/F/M features. Frequency is purchase count. Monetary value is a
proxy based on the number of distinct purchased items, so it is no longer a
copy of Frequency.

| RFM Segment | Users | Share | Avg. R | Avg. F | Avg. M |
| --- | ---: | ---: | ---: | ---: | ---: |
| High-value users | 13,279 | 26.88% | 2.10 days | 5.21 | 4.95 |
| Active users | 18,128 | 36.70% | 2.10 days | 1.46 | 1.42 |
| Potential users | 14,648 | 29.65% | 2.12 days | 0.00 | 0.00 |
| Churn-risk users | 3,341 | 6.76% | 2.90 days | 1.22 | 1.18 |

Silhouette score: `0.6032`.

## Business Results

The business page uses Hive tables built from the same date-partitioned event
data. It adds three simple outputs:

- A category matrix with browsing users, purchase-user conversion and purchase
  user count. The matrix uses median values as reference lines.
- A category detail drawer with browse, favorite, cart and purchase user
  counts, buyer segments, representative buyers and three related-category
  recommendations. Recommendations use same-session next purchases first and
  fall back to shared buyers when session evidence is unavailable.
- Repurchase intervals based on distinct purchase dates. A user with purchases
  on two or more dates is counted as a repeat buyer.
- A 40-user focus list combining RFM segments with activity, purchase days,
  purchased item counts and the main purchased category.

Measured results from the current sample:

| Metric | Result |
| --- | ---: |
| Purchase users | 33,620 |
| Repeat buyers | 18,502 |
| Repeat-purchase rate | 55.03% |
| Average repurchase interval | 2.75 days |
| Categories in the matrix | 120 |
| High-browsing, below-median conversion categories | 37 |

Recommendation validation uses sessions before `2017-12-02` for training and
sessions from `2017-12-02` onward for testing:

| Method | HitRate@3 |
| --- | ---: |
| Popular category baseline | 4.88% |
| Session-aware category recommendation | 14.68% |

The session-aware method covers 79.86% of test source categories and has a
`3.01x` hit-rate lift over the popularity baseline.

The focus list contains objective data reasons such as purchase days,
purchased items and last active date. It does not claim that a particular
message or promotion will cause a future purchase.
