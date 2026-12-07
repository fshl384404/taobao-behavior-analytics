#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""淘宝用户行为分析平台：多页面 Flask 应用。"""
import base64
import csv
import datetime as dt
import json
import os
import subprocess
import urllib.error
import urllib.request

from flask import Flask, jsonify, render_template, request

app = Flask(__name__)
DASHBOARD_DIR = os.path.dirname(os.path.abspath(__file__))
RT_DIR = os.environ.get("RT_DIR", os.path.dirname(DASHBOARD_DIR))
PROJECT_ROOT = os.path.dirname(RT_DIR)
OFFLINE_DIR = os.environ.get("OFFLINE_DIR", os.path.join(PROJECT_ROOT, "output"))
ML_DIR = os.environ.get("ML_DIR", os.path.join(PROJECT_ROOT, "ml"))
SESSION_DETAILS_FILE = os.environ.get(
    "SESSION_DETAILS_FILE",
    os.path.join(ML_DIR, "output", "session_details.json"),
)
RFM_SEGMENTS_FILE = os.environ.get(
    "RFM_SEGMENTS_FILE",
    os.path.join(PROJECT_ROOT, "output", "rfm_segments.json"),
)
BUSINESS_INSIGHTS_FILE = os.environ.get(
    "BUSINESS_INSIGHTS_FILE",
    os.path.join(PROJECT_ROOT, "output", "business_insights.json"),
)
HBASE_REST_URL = os.environ.get("HBASE_REST_URL", "http://localhost:8086").rstrip("/")
HBASE_TABLE = os.environ.get("HBASE_SESSION_TABLE", "taobao_realtime_session")


def load_json(path):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {}


def load_tsv(name):
    path = os.path.join(OFFLINE_DIR, name)
    rows = []
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.rstrip("\n")
                if line:
                    rows.append(line.split("\t"))
    except Exception:
        pass
    return rows


def load_top_sessions(limit=20):
    path = os.path.join(ML_DIR, "output", "top_sessions.csv")
    rows = []
    try:
        with open(path, encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                rows.append({
                    "user_id": int(row["user_id"]),
                    "session_no": int(row["session_no"]),
                    "label": int(float(row["label"])),
                    "score": float(row["score"]),
                })
                if len(rows) >= limit:
                    break
    except (OSError, ValueError, KeyError):
        pass
    return rows


def file_state(path):
    try:
        stamp = os.path.getmtime(path)
        return {
            "exists": True,
            "bytes": os.path.getsize(path),
            "updated_at": dt.datetime.fromtimestamp(stamp).strftime("%Y-%m-%d %H:%M:%S"),
        }
    except OSError:
        return {"exists": False, "bytes": 0, "updated_at": None}


def git_revision():
    try:
        result = subprocess.run(
            ["git", "-C", PROJECT_ROOT, "rev-parse", "--short", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
            timeout=2,
        )
        return result.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def decode_hbase_value(value):
    if not value:
        return ""
    return base64.b64decode(value).decode("utf-8")


def hbase_connected(timeout=1.5):
    try:
        with urllib.request.urlopen(
            f"{HBASE_REST_URL}/status/cluster",
            timeout=timeout,
        ) as response:
            return 200 <= response.status < 300
    except (OSError, urllib.error.URLError):
        return False


def load_hbase_sessions(limit=30):
    scanner_url = f"{HBASE_REST_URL}/{HBASE_TABLE}/scanner"
    request = urllib.request.Request(
        scanner_url,
        data=f'<Scanner batch="{limit}"/>'.encode("utf-8"),
        method="POST",
        headers={
            "Accept": "application/json",
            "Content-Type": "text/xml",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=2.5) as response:
            location = response.headers.get("Location")
        if not location:
            raise ValueError("HBase REST 未返回扫描器地址")

        scan_request = urllib.request.Request(
            location,
            headers={"Accept": "application/json"},
        )
        with urllib.request.urlopen(scan_request, timeout=2.5) as response:
            payload = json.load(response)

        rows = []
        for item in payload.get("Row", []):
            cells = {}
            for cell in item.get("Cell", []):
                column = decode_hbase_value(cell.get("column"))
                cells[column] = decode_hbase_value(cell.get("$"))

            updated_at = int(cells.get("score:updated_at") or 0)
            rows.append({
                "row_key": decode_hbase_value(item.get("key")),
                "session_id": cells.get("score:session_id"),
                "user_id": int(cells.get("score:user_id") or 0),
                "probability": float(cells.get("score:probability") or 0),
                "prediction_ts": int(cells.get("score:prediction_ts") or 0),
                "event_count": int(cells.get("score:event_count") or 0),
                "batches": int(cells.get("score:batches") or 0),
                "view_count": int(cells.get("score:view_count") or 0),
                "cart_count": int(cells.get("score:cart_count") or 0),
                "fav_count": int(cells.get("score:fav_count") or 0),
                "updated_at": (
                    dt.datetime.fromtimestamp(updated_at / 1000).strftime(
                        "%Y-%m-%d %H:%M:%S"
                    )
                    if updated_at
                    else None
                ),
            })
        rows.sort(key=lambda row: row.get("updated_at") or "", reverse=True)
        return {
            "connected": True,
            "table": HBASE_TABLE,
            "rows": rows,
        }
    except (OSError, ValueError, KeyError, TypeError, urllib.error.URLError) as error:
        return {
            "connected": False,
            "table": HBASE_TABLE,
            "error": str(error),
            "rows": [],
        }
    finally:
        if "location" in locals() and location:
            try:
                cleanup = urllib.request.Request(location, method="DELETE")
                urllib.request.urlopen(cleanup, timeout=1).close()
            except (OSError, urllib.error.URLError):
                pass


@app.context_processor
def inject_globals():
    model_metrics = load_json(os.path.join(DASHBOARD_DIR, "model_metrics.json"))
    return {
        "active_path": request.path,
        "git_rev": git_revision(),
        "model_metrics": model_metrics,
        "current_year": dt.date.today().year,
    }


@app.route("/")
def index():
    return render_template("overview.html")


@app.route("/realtime")
def realtime_page():
    return render_template("realtime.html")


@app.route("/offline")
def offline_page():
    return render_template("offline.html")


@app.route("/business")
def business_page():
    return render_template("business.html")


@app.route("/models")
def models_page():
    return render_template("models.html")


@app.route("/explorer")
def explorer_page():
    return render_template("explorer.html")


@app.route("/system")
def system_page():
    artifacts = [
        {"name": "实时指标", "path": os.path.join(RT_DIR, "metrics.json")},
        {"name": "实时打分", "path": os.path.join(RT_DIR, "scores.json")},
        {"name": "离线漏斗", "path": os.path.join(OFFLINE_DIR, "funnel.tsv")},
        {"name": "小时分布", "path": os.path.join(OFFLINE_DIR, "hourly.tsv")},
        {"name": "品类排行", "path": os.path.join(OFFLINE_DIR, "category_top20.tsv")},
        {"name": "业务机会", "path": BUSINESS_INSIGHTS_FILE},
        {"name": "高潜会话", "path": os.path.join(ML_DIR, "output", "top_sessions.csv")},
        {"name": "用户分群", "path": RFM_SEGMENTS_FILE},
    ]
    for item in artifacts:
        item.update(file_state(item["path"]))
    return render_template("system.html", artifacts=artifacts)


@app.route("/api/realtime")
def realtime():
    return jsonify({
        "metrics": load_json(os.path.join(RT_DIR, "metrics.json")),
        "scores": load_json(os.path.join(RT_DIR, "scores.json")),
    })


@app.route("/api/offline")
def offline():
    return jsonify({
        "funnel": load_tsv("funnel.tsv"),
        "hourly": load_tsv("hourly.tsv"),
        "weekday": load_tsv("weekday.tsv"),
        "category": load_tsv("category_top20.tsv"),
        "rfm": load_tsv("rfm_stats.tsv"),
    })


@app.route("/api/model")
def model_summary():
    return jsonify({
        "metrics": load_json(os.path.join(DASHBOARD_DIR, "model_metrics.json")),
        "top_sessions": load_top_sessions(),
    })


@app.route("/api/business")
def business_insights():
    data = load_json(BUSINESS_INSIGHTS_FILE)
    if not data:
        return jsonify({
            "error": "业务机会结果尚未生成",
            "hint": "运行 scripts/business_analysis.sh 和 scripts/run_rfm.sh",
        }), 404
    return jsonify(data)


@app.route("/api/explorer")
def explorer_data():
    categories = []
    for row in load_tsv("category_top20.tsv"):
        if len(row) < 5:
            continue
        try:
            pv = int(row[1])
            buy = int(row[2])
            categories.append({
                "category_id": int(row[0]),
                "pv": pv,
                "buy": buy,
                "pv_users": int(row[3]),
                "buy_users": int(row[4]),
                "conversion": buy / max(pv, 1),
            })
        except ValueError:
            continue
    return jsonify({
        "sessions": load_top_sessions(100),
        "categories": categories,
        "feature_metadata": load_json(
            os.path.join(DASHBOARD_DIR, "model_metrics.json")
        ).get("features", []),
        "updated": {
            "sessions": file_state(os.path.join(ML_DIR, "output", "top_sessions.csv"))["updated_at"],
            "categories": file_state(os.path.join(OFFLINE_DIR, "category_top20.tsv"))["updated_at"],
        },
    })


@app.route("/api/session/<int:user_id>/<int:session_no>")
def session_detail(user_id, session_no):
    details = load_json(SESSION_DETAILS_FILE).get("sessions", {})
    detail = details.get(f"{user_id}-{session_no}")
    if not detail:
        return jsonify({
            "error": "会话明细尚未生成",
            "hint": "运行 scripts/build_session_details.py",
        }), 404
    return jsonify(detail)


@app.route("/api/segments")
def segments():
    data = load_json(RFM_SEGMENTS_FILE)
    if not data:
        return jsonify({
            "error": "用户分群结果尚未生成",
            "hint": "运行 scripts/run_rfm.sh",
        }), 404
    return jsonify(data)


@app.route("/api/hbase/sessions")
def hbase_sessions():
    data = load_hbase_sessions()
    return jsonify(data), (200 if data["connected"] else 503)


@app.route("/api/health")
def health():
    realtime_state = file_state(os.path.join(RT_DIR, "metrics.json"))
    return jsonify({
        "status": "ok" if realtime_state["exists"] else "degraded",
        "service": "taobao-insight",
        "git": git_revision(),
        "server_time": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "files": {
            "realtime": realtime_state,
            "offline": file_state(os.path.join(OFFLINE_DIR, "funnel.tsv")),
            "scores": file_state(os.path.join(RT_DIR, "scores.json")),
            "business": file_state(BUSINESS_INSIGHTS_FILE),
        },
        "hbase": {
            "connected": hbase_connected(),
            "table": HBASE_TABLE,
            "url": HBASE_REST_URL,
        },
    })


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)
