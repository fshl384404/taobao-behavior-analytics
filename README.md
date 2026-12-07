# Taobao User Behavior Analytics

A Flask-based analytics application for the public Taobao UserBehavior dataset.
The project combines Hadoop, Hive, Spark ML, HBase and ECharts to demonstrate an
end-to-end offline and streaming analytics workflow.

## Features

- Load sampled behavior events into HDFS and Hive.
- Build a date-partitioned Parquet table for analytical queries.
- Calculate conversion funnel, hourly activity, weekday activity and category performance.
- Train Logistic Regression and Gradient-Boosted Tree classifiers on session features.
- Score current streaming micro-batch user aggregates with the trained GBT model.
- Display live metrics, offline analysis, model evaluation and query tools in a six-page web application.
- Preserve explorer filters, sorting and pagination in the page URL.
- Show session feature values and reconstructed event paths in a drill-down drawer.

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
│   └── TrainModel.java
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
bash scripts/run_ml.sh
python3 scripts/build_session_details.py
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
| Logistic Regression | 0.8145 | 0.8083 | 0.8409 |
| Gradient-Boosted Trees | 0.9206 | 0.8407 | 0.8666 |

The current implementation is a single-node demonstration environment. The
streaming scorer aggregates each micro-batch by user; it does not yet maintain
cross-batch session state. The Flask development server is also intended for
local demonstration rather than production deployment.
