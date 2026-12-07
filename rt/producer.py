#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""模拟实时行为流：从 clean.csv 取 12-04 的事件，按 JSON 行发到 socket"""
import json
import os
import socket
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CSV = os.environ.get("TAOBAO_CSV", str(ROOT / "data" / "clean.csv"))
HOST = os.environ.get("TAOBAO_SOCKET_HOST", "0.0.0.0")
PORT = int(os.environ.get("TAOBAO_SOCKET_PORT", "9999"))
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
    print("待发送事件:", len(events), flush=True)

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((HOST, PORT))
    srv.listen(1)
    print("等待 Spark 连接 %s:%d ..." % (HOST, PORT), flush=True)
    conn, addr = srv.accept()
    print("已连接:", addr, flush=True)

    sent = 0
    while True:
        for ev in events:
            try:
                conn.sendall((json.dumps(ev) + "\n").encode("utf-8"))
            except OSError:
                print("连接断开，退出", flush=True)
                return
            sent += 1
            if sent % 1000 == 0:
                print("已发送:", sent, flush=True)
            time.sleep(DELAY)


if __name__ == "__main__":
    main()
