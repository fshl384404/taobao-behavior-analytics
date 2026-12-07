#!/usr/bin/env python3
"""Generate drill-down details for the top-scored sessions.

    The source CSV is streamed once. Only events belonging to target users are
    retained, then sessions are reconstructed with the same 30-minute rule used by
    the point-in-time dataset.
"""

import csv
import datetime as dt
import json
import os
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
CSV_PATH = Path(os.environ.get("TAOBAO_CSV", ROOT / "data" / "clean.csv"))
TOP_PATH = Path(os.environ.get("TOP_SESSIONS", ROOT / "ml" / "output" / "top_sessions.csv"))
OUTPUT_PATH = Path(
    os.environ.get("SESSION_DETAILS", ROOT / "ml" / "output" / "session_details.json")
)
MAX_PATH_EVENTS = 80


def load_targets():
    targets = {}
    by_user = {}
    with TOP_PATH.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            user_id = int(row["user_id"])
            session_no = int(row["session_no"])
            targets[(user_id, session_no)] = {
                "label": int(float(row["label"])),
                "score": float(row["score"]),
                "prediction_ts": int(float(row["prediction_ts"])),
            }
            by_user.setdefault(user_id, set()).add(session_no)
    return targets, by_user


def load_target_events(by_user):
    events = {user_id: [] for user_id in by_user}
    with CSV_PATH.open(encoding="utf-8", newline="") as handle:
        for row in csv.reader(handle):
            if len(row) != 5:
                continue
            try:
                user_id = int(row[0])
            except ValueError:
                continue
            if user_id not in by_user:
                continue
            try:
                timestamp = int(row[4])
            except ValueError:
                continue
            events[user_id].append({
                "user_id": user_id,
                "item_id": int(row[1]),
                "category_id": int(row[2]),
                "behavior_type": row[3],
                "ts": timestamp,
            })
    return events


def session_detail(user_id, session_no, events, target):
    prefix_events = events[:8]
    behaviors = {"pv": 0, "fav": 0, "cart": 0, "buy": 0}
    for event in prefix_events:
        behaviors[event["behavior_type"]] = behaviors.get(event["behavior_type"], 0) + 1
    start_ts = min(event["ts"] for event in prefix_events)
    end_ts = max(event["ts"] for event in prefix_events)
    unique_items = len({event["item_id"] for event in prefix_events})
    category_count = len({event["category_id"] for event in prefix_events})
    duration = end_ts - start_ts
    path = []
    for index, event in enumerate(events[:MAX_PATH_EVENTS]):
        path.append({
            "time": dt.datetime.fromtimestamp(event["ts"]).strftime("%H:%M:%S"),
            "offset_sec": event["ts"] - start_ts,
            "behavior_type": event["behavior_type"],
            "item_id": event["item_id"],
            "category_id": event["category_id"],
            "phase": "before" if index < 8 else "after",
        })
    return {
        "user_id": user_id,
        "session_no": session_no,
        "label": target["label"],
        "score": target["score"],
        "start_time": dt.datetime.fromtimestamp(start_ts).strftime("%Y-%m-%d %H:%M:%S"),
        "prediction_time": dt.datetime.fromtimestamp(target["prediction_ts"]).strftime("%Y-%m-%d %H:%M:%S"),
        "end_time": dt.datetime.fromtimestamp(max(event["ts"] for event in events)).strftime("%Y-%m-%d %H:%M:%S"),
        "event_count": len(events),
        "model_event_count": len(prefix_events),
        "path_truncated": len(events) > MAX_PATH_EVENTS,
        "features": {
            "duration_sec": duration,
            "view_cnt": behaviors["pv"],
            "cart_cnt": behaviors["cart"],
            "fav_cnt": behaviors["fav"],
            "buy_cnt": behaviors["buy"],
            "unique_items": unique_items,
            "cat_cnt": category_count,
            "start_hour": dt.datetime.fromtimestamp(start_ts).hour,
            "weekday": (dt.datetime.fromtimestamp(start_ts).weekday() + 1) % 7 + 1,
            "cart_view_ratio": round(behaviors["cart"] / max(behaviors["pv"], 1), 4),
            "fav_view_ratio": round(behaviors["fav"] / max(behaviors["pv"], 1), 4),
            "view_per_item": round(behaviors["pv"] / max(unique_items, 1), 4),
        },
        "path": path,
    }


def reconstruct(events_by_user, targets, by_user):
    details = {}
    for user_id, events in events_by_user.items():
        events.sort(key=lambda item: (item["ts"], item["item_id"]))
        session_no = 1
        current = []
        previous_ts = None
        for event in events:
            if previous_ts is not None and event["ts"] - previous_ts > 1800:
                if session_no in by_user[user_id]:
                    details[f"{user_id}-{session_no}"] = session_detail(
                        user_id, session_no, current, targets[(user_id, session_no)]
                    )
                session_no += 1
                current = []
            current.append(event)
            previous_ts = event["ts"]
        if current and session_no in by_user[user_id]:
            details[f"{user_id}-{session_no}"] = session_detail(
                user_id, session_no, current, targets[(user_id, session_no)]
            )
    return details


def main():
    targets, by_user = load_targets()
    events_by_user = load_target_events(by_user)
    sessions = reconstruct(events_by_user, targets, by_user)
    output = {
        "generated_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "source": str(CSV_PATH),
        "sessions": sessions,
    }
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text(
        json.dumps(output, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    missing = len(targets) - len(sessions)
    print(f"sessions written: {len(sessions)}")
    print(f"target sessions missing: {missing}")
    print(f"output: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()
