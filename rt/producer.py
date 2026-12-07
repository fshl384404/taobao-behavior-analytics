#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""模拟实时行为流：把 clean.csv 的事件逐条原子写入文件流目录。"""
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CSV = os.environ.get("TAOBAO_CSV", str(ROOT / "data" / "clean.csv"))
STREAM_DIR = Path(os.environ.get(
    "TAOBAO_STREAM_DIR",
    str(ROOT / "rt" / "stream-input"),
))
DELAY = float(sys.argv[1]) if len(sys.argv) > 1 else 0.05


def load_events(limit=30000):
    events = []
    with open(CSV, encoding="utf-8") as fh:
        for line in fh:
            p = line.strip().split(",")
            if len(p) != 5:
                continue
            if int(p[4]) < 1512230400:      # 2017-12-03 起
                continue
            events.append({
                "user_id": int(p[0]),
                "item_id": int(p[1]),
                "category_id": int(p[2]),
                "behavior_type": p[3],
                "ts": int(p[4]),
            })
            if len(events) >= limit:
                break
    return events


def main():
    events = load_events()
    events.sort(key=lambda event: event["ts"])
    STREAM_DIR.mkdir(parents=True, exist_ok=True)
    print("待发送事件:", len(events), flush=True)
    print("文件流目录:", STREAM_DIR, flush=True)

    sent = 0
    run_id = f"{time.time_ns()}-{os.getpid()}"
    while True:
        for index, ev in enumerate(events):
            name = f"{run_id}-{index:08d}.json"
            temporary = STREAM_DIR / f".{name}.tmp"
            target = STREAM_DIR / name
            temporary.write_text(
                json.dumps(ev, ensure_ascii=False) + "\n",
                encoding="utf-8",
            )
            os.replace(temporary, target)
            sent += 1
            if sent % 1000 == 0:
                print("已写入:", sent, flush=True)
            time.sleep(DELAY)


if __name__ == "__main__":
    main()
