#!/usr/bin/env python3
"""Convert the Spark training log into the dashboard's model summary JSON."""

import json
import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
LOG_PATH = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "ml" / "output" / "train.log"
OUTPUT_PATH = (
    Path(sys.argv[2])
    if len(sys.argv) > 2
    else ROOT / "rt" / "dashboard" / "model_metrics.json"
)

FEATURE_LABELS = {
    "duration_sec": "预测时点前的会话时长",
    "start_hour": "会话开始时点",
    "cat_cnt": "预测时点前的跨品类数",
    "view_per_item": "人均商品浏览深度",
    "weekday": "星期",
    "unique_items": "预测时点前的独立商品数",
    "fav_view_ratio": "收藏 / 浏览比",
    "cart_view_ratio": "加购 / 浏览比",
    "cart_cnt": "预测时点前的加购次数",
    "view_cnt": "预测时点前的浏览次数",
    "fav_cnt": "预测时点前的收藏次数",
    "prior_session_count": "当前会话前的历史会话数",
    "prior_buy_cnt": "当前会话前的历史购买次数",
    "prior_cart_cnt": "当前会话前的历史加购次数",
    "prior_view_cnt": "当前会话前的历史浏览次数",
    "prior_buy_rate": "当前会话前的历史购买率",
}


def require(pattern, text, label):
    match = re.search(pattern, text)
    if not match:
        raise ValueError(f"无法从训练日志解析 {label}")
    return match


def main():
    text = LOG_PATH.read_text(encoding="utf-8")
    # Spark may interleave an INFO line inside a metric line when stdout and
    # stderr share a redirected file. Remove log records before parsing.
    text = re.sub(
        r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3} [^\n]*\n?",
        "",
        text,
    )
    summary = require(
        r"样本数: (\d+).*?正样本: (\d+).*?负样本: (\d+).*?正样本比例 ([\d.]+)%",
        text,
        "样本概况",
    )
    split = require(r"训练集: (\d+).*?测试集: (\d+)", text, "训练测试切分")
    metric_rows = re.findall(
        r"AUC=([\d.]+)\s+Accuracy=([\d.]+)\s+F1=([\d.]+)\s+"
        r"Precision=([\d.]+)\s+Recall=([\d.]+)",
        text,
    )
    pr_auc_rows = re.findall(r"PR_AUC=([\d.]+)", text)
    confusion_rows = re.findall(
        r"混淆矩阵: TP=(\d+) FP=(\d+) TN=(\d+) FN=(\d+)",
        text,
    )
    if len(metric_rows) < 2 or len(pr_auc_rows) < 2 or len(confusion_rows) < 2:
        raise ValueError("训练日志中缺少完整模型指标")

    feature_block = require(
        r"GBT 特征重要性：\n((?:\s+\w+\s+[\d.]+\n)+)",
        text,
        "GBT 特征重要性",
    ).group(1)
    features = [
        {
            "name": name,
            "label": FEATURE_LABELS.get(name, name),
            "importance": float(score),
        }
        for name, score in re.findall(r"^\s+(\w+)\s+([\d.]+)$", feature_block, re.MULTILINE)
    ]
    brier = float(require(r"Brier=([\d.]+)", text, "Brier Score").group(1))
    calibration = [
        {
            "bucket": float(bucket),
            "predicted": float(predicted),
            "actual": float(actual),
            "samples": int(samples),
        }
        for bucket, predicted, actual, samples in re.findall(
            r"CALIBRATION bucket=([\d.]+) predicted=([\d.]+) "
            r"actual=([\d.]+) samples=(\d+)",
            text,
        )
    ]
    thresholds = [
        {
            "threshold": float(threshold),
            "precision": float(precision),
            "recall": float(recall),
            "f1": float(f1),
            "accuracy": float(accuracy),
            "predicted": int(predicted),
        }
        for threshold, precision, recall, f1, accuracy, predicted in re.findall(
            r"THRESHOLD value=([\d.]+) precision=([\d.]+) recall=([\d.]+) "
            r"f1=([\d.]+) accuracy=([\d.]+) predicted=(\d+)",
            text,
        )
    ]
    rolling = [
        {
            "fold": int(fold),
            "train": int(train),
            "test": int(test),
            "auc": float(fold_auc),
        }
        for fold, train, test, fold_auc in re.findall(
            r"ROLLING_FOLD=(\d+) train=(\d+) test=(\d+) auc=([\d.]+)",
            text,
        )
    ]

    total = int(summary.group(1))
    positive = int(summary.group(2))
    negative = int(summary.group(3))
    positive_rate = float(summary.group(4)) / 100
    train = int(split.group(1))
    test = int(split.group(2))

    def model(index, name, short_name):
        values = [float(value) for value in metric_rows[index]]
        confusion = [int(value) for value in confusion_rows[index]]
        return {
            "name": name,
            "short_name": short_name,
            "auc": values[0],
            "accuracy": values[1],
            "f1": values[2],
            "precision": values[3],
            "recall": values[4],
            "pr_auc": float(pr_auc_rows[index]),
            "confusion": {
                "tp": confusion[0],
                "fp": confusion[1],
                "tn": confusion[2],
                "fn": confusion[3],
            },
        }

    baseline_rate = (
        int(confusion_rows[1][0]) + int(confusion_rows[1][3])
    ) / max(test, 1)
    output = {
        "version": "Point-in-Time GBT v1.2",
        "dataset": {
            "samples": total,
            "positive": positive,
            "negative": negative,
            "positive_rate": round(positive_rate, 4),
            "train": train,
            "test": test,
            "prediction_rule": "After the first 8 events in each 30-minute session",
        },
        "baseline": {
            "name": "All positive",
            "auc": 0.5,
            "accuracy": round(baseline_rate, 4),
            "f1": round(2 * baseline_rate / (1 + baseline_rate), 4),
        },
        "models": [
            model(0, "逻辑回归", "LR"),
            model(1, "梯度提升树", "GBT"),
        ],
        "evaluation_threshold": 0.1,
        "brier_score": brier,
        "calibration": calibration,
        "thresholds": thresholds,
        "rolling_validation": rolling,
        "features": features,
        "notes": [
            "每个会话只生成一个预测样本，预测时点为会话第 8 个行为之后。",
            "特征只使用预测时点之前的行为。",
            "标签表示预测时点之后、同一会话内是否发生购买。",
            "训练集使用 2017-11-25 至 12-01 的预测样本，测试集使用 12-02 至 12-03。",
            "模型不再使用类别权重，避免概率整体抬高；展示与默认分类使用 0.10 阈值。",
        ],
    }
    OUTPUT_PATH.write_text(
        json.dumps(output, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"model metrics written: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()
