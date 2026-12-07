#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""实时监控大屏：读取实时作业输出的 metrics.json / scores.json"""
import json
import os

from flask import Flask, jsonify, render_template

app = Flask(__name__)
RT_DIR = os.environ.get("RT_DIR", "/home/hadoop/code/hadoop-lab/taobao/rt")
OFFLINE_DIR = os.environ.get("OFFLINE_DIR", "/home/hadoop/code/hadoop-lab/taobao/output")


def load_json(name):
    path = os.path.join(RT_DIR, name)
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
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


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/realtime")
def realtime():
    return jsonify({
        "metrics": load_json("metrics.json"),
        "scores": load_json("scores.json"),
    })


@app.route("/api/offline")
def offline():
    return jsonify({
        "funnel": load_tsv("funnel.tsv"),
        "hourly": load_tsv("hourly.tsv"),
        "category": load_tsv("category_top20.tsv"),
    })


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=False)
