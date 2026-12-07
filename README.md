# Taobao User Behavior Analytics

A Flask-based analytics application for the public Taobao UserBehavior dataset.
The project combines Hadoop, Hive, Spark ML, HBase and ECharts to demonstrate an
end-to-end offline and streaming analytics workflow.

## Features

- Load sampled behavior events into HDFS and Hive.
- Build a date-partitioned Parquet table for analytical queries.
- Calculate conversion funnel, hourly activity, weekday activity and category performance.
- Train Logistic Regression and Gradient-Boosted Tree classifiers on point-in-time session features.
- Build leak-free point-in-time examples: prefix features are collected before
  each prediction timestamp and the label uses only later purchase behavior.
- Maintain real-time session state across micro-batches and score each session
  once after its eighth behavior event.
- Score current streaming micro-batch user aggregates with the trained GBT model.
- Display live metrics, offline analysis, model evaluation and query tools in a six-page web application.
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
    +-- Offline SQL ----------------> Flask analytics pages
    |
    +-- Session features --> Spark ML --> GBT model
    |
    +-- Optional batch export ------> HBase profile tables

Socket event stream
    |
    v
Spark Structured Streaming --> metrics.json / scores.json --> Flask
```

## Technology Stack

| Component | Version | Purpose |
| --- | --- | --- |
| Java | 8 | Hadoop and Spark jobs |
| Hadoop | 3.3.6 | HDFS and YARN |
| Hive | 3.1.3 | Offline analytical tables |
| Spark | 3.4.4 | Feature generation, ML and Structured Streaming |
| HBase | 2.5.15 | Optional batch profile and session-score storage |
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
│   ├── build_session_dataset.sh
│   ├── run_ml.sh
│   ├── build_session_details.py
│   ├── run_rfm.sh
│   ├── run_realtime.sh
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
| `TAOBAO_CSV` | `data/clean.csv` relative to the project root |
| `TAOBAO_SOCKET_HOST` | `0.0.0.0` |
| `TAOBAO_SOCKET_PORT` | `9999` |

## Run

Start Hadoop, HBase, the Socket producer, Spark Streaming and Flask:

```bash
cd ~/code/hadoop-lab/taobao
bash scripts/restart_demo.sh
```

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
| `/models` | Model comparison, confusion matrix and feature importance |
| `/explorer` | Session and category filtering, sorting, pagination and CSV export |
| `/system` | Pipeline architecture and artifact status |

JSON endpoints:

```text
/api/realtime
/api/offline
/api/model
/api/explorer
/api/session/<user_id>/<session_no>
/api/health
```

## Model Results

| Model | AUC | Accuracy | F1 |
| --- | ---: | ---: | ---: |
| Logistic Regression | 0.6194 | 0.6154 | 0.7022 |
| Gradient-Boosted Trees | 0.6176 | 0.6206 | 0.7064 |

Point-in-time dataset:

- Prediction samples: 179,802
- Positive samples: 15,698 (8.73%)
- Training samples: 129,922
- Test samples: 49,880
- Prediction time: after the first 8 events in a 30-minute session

The lower AUC is expected after removing features from after the prediction
point. It measures future purchase prediction rather than full-session
classification.

The current implementation is a single-node demonstration environment. The
streaming scorer maintains user sessions across micro-batches with
`flatMapGroupsWithState`, scores once after the eighth event, and stores state in
a local Spark checkpoint. The Flask development server is intended for local
demonstration rather than production deployment.

The RFM KMeans model uses `k=4`, random seed `42`, and standardized R/F/M
features. The generated segmentation JSON includes cluster summaries and up to
100 sampled users per cluster.

| RFM Segment | Users | Share | Avg. Recency | Avg. Frequency |
| --- | ---: | ---: | ---: | ---: |
| High-value users | 2,763 | 5.59% | 2.10 days | 9.86 |
| Active users | 16,916 | 34.25% | 2.07 days | 3.23 |
| Potential users | 21,207 | 42.93% | 2.06 days | 0.42 |
| Churn-risk users | 8,510 | 17.23% | 2.62 days | 1.06 |

Silhouette score: `0.4979`.
