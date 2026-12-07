#!/usr/bin/env python3
"""Combine Hive business summaries and RFM user segments for the dashboard."""

import datetime as dt
import json
import statistics
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "output"
SEGMENT_LIMITS = {
    "高价值用户": 16,
    "活跃用户": 12,
    "流失风险用户": 6,
    "潜力用户": 6,
}
SEGMENT_ORDER = {
    "高价值用户": 0,
    "活跃用户": 1,
    "流失风险用户": 2,
    "潜力用户": 3,
}
SEGMENTS = ["高价值用户", "活跃用户", "流失风险用户", "潜力用户"]


def read_tsv(path, width):
    rows = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            parts = line.rstrip("\n").split("\t")
            if len(parts) == width:
                if parts[0] == "user_id":
                    continue
                rows.append(parts)
    return rows


def as_number(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def build_categories():
    rows = []
    for parts in read_tsv(OUTPUT / "business_categories.tsv", 11):
        pv_users = int(parts[3])
        buy_users = int(parts[4])
        rows.append({
            "category_id": int(parts[0]),
            "pv_events": int(parts[1]),
            "buy_events": int(parts[2]),
            "pv_users": pv_users,
            "buy_users": buy_users,
            "event_conversion": round(float(parts[5]), 6),
            "repeat_buyers": int(parts[6]),
            "fav_events": int(parts[7]),
            "cart_events": int(parts[8]),
            "fav_users": int(parts[9]),
            "cart_users": int(parts[10]),
            "user_conversion": round(buy_users / max(pv_users, 1), 6),
        })

    median_pv = statistics.median(row["pv_users"] for row in rows)
    median_conversion = statistics.median(row["user_conversion"] for row in rows)
    opportunities = [
        row for row in rows
        if row["pv_users"] >= median_pv
        and row["user_conversion"] < median_conversion
    ]
    opportunities.sort(
        key=lambda row: (
            row["pv_users"] * (median_conversion - row["user_conversion"]),
            row["buy_users"],
        ),
        reverse=True,
    )
    attach_category_details(rows)
    return {
        "rows": rows,
        "median_pv_users": round(median_pv, 2),
        "median_conversion": round(median_conversion, 6),
        "opportunity_count": len(opportunities),
        "opportunities": opportunities[:8],
    }


def load_rfm_users():
    rows = {}
    for parts in read_tsv(OUTPUT / "rfm_users.tsv", 6):
        rows[int(parts[0])] = {
            "segment": parts[5],
            "recency_days": as_number(parts[1]),
            "frequency": int(parts[2]),
            "monetary": int(parts[3]),
        }
    return rows


def attach_category_details(category_rows):
    category_ids = {row["category_id"] for row in category_rows}
    rfm_rows = load_rfm_users()
    buyers_by_category = defaultdict(list)
    categories_by_user = defaultdict(set)
    pair_counts = defaultdict(int)
    session_pair_counts = defaultdict(int)
    session_source_counts = defaultdict(set)

    for parts in read_tsv(OUTPUT / "business_category_buyers.tsv", 6):
        user_id = int(parts[0])
        category_id = int(parts[1])
        if category_id not in category_ids:
            continue
        rfm = rfm_rows.get(user_id, {})
        buyers_by_category[category_id].append({
            "user_id": user_id,
            "segment": rfm.get("segment", "未分群"),
            "buy_days": int(parts[2]),
            "buy_items": int(parts[3]),
            "buy_events": int(parts[4]),
            "last_buy_date": parts[5],
        })
        categories_by_user[user_id].add(category_id)

    for user_categories in categories_by_user.values():
        for pair in combinations(sorted(user_categories), 2):
            pair_counts[pair] += 1

    for parts in read_tsv(OUTPUT / "session_category_transitions.tsv", 4):
        session_id = parts[0]
        source = int(parts[2])
        target = int(parts[3])
        if source not in category_ids or target not in category_ids:
            continue
        session_pair_counts[(source, target)] += 1
        session_source_counts[source].add(session_id)

    for row in category_rows:
        category_id = row["category_id"]
        buyers = buyers_by_category.get(category_id, [])
        shared_candidates = [
            {
                "category_id": other_category_id,
                "shared_buyers": pair_counts.get(
                    tuple(sorted((category_id, other_category_id))),
                    0,
                ),
            }
            for other_category_id in category_ids
            if other_category_id != category_id
        ]
        shared_candidates.sort(
            key=lambda item: (item["shared_buyers"], -item["category_id"]),
            reverse=True,
        )
        segment_counts = Counter(buyer["segment"] for buyer in buyers)
        row["buyer_segments"] = [
            {"segment": segment, "users": segment_counts.get(segment, 0)}
            for segment in SEGMENTS
        ]
        row["representative_users"] = sorted(
            buyers,
            key=lambda buyer: (
                -buyer["buy_days"],
                -buyer["buy_items"],
                -buyer["buy_events"],
                buyer["user_id"],
            ),
        )[:8]
        association_candidates = []
        for item in shared_candidates:
            if item["shared_buyers"] <= 0:
                continue
            item["basis"] = "shared"
            item["recommendation_rate"] = round(
                item["shared_buyers"] / max(row["buy_users"], 1),
                6,
            )
            association_candidates.append(item)

        source_session_total = len(session_source_counts.get(category_id, set()))
        session_candidates = []
        for (source, target), sessions in session_pair_counts.items():
            if source != category_id:
                continue
            session_candidates.append({
                "category_id": target,
                "basis": "session",
                "session_count": sessions,
                "session_rate": round(
                    sessions / max(source_session_total, 1),
                    6,
                ),
                "shared_buyers": pair_counts.get(
                    tuple(sorted((source, target))),
                    0,
                ),
                "recommendation_rate": round(
                    sessions / max(source_session_total, 1),
                    6,
                ),
            })
        session_candidates.sort(
            key=lambda item: (
                item["session_rate"],
                item["shared_buyers"],
                -item["category_id"],
            ),
            reverse=True,
        )

        seen = set()
        recommendations = []
        for item in session_candidates + association_candidates:
            if item["category_id"] in seen:
                continue
            seen.add(item["category_id"])
            recommendations.append(item)
            if len(recommendations) >= 6:
                break
        row["related_categories"] = recommendations
        row["session_source_count"] = source_session_total


def build_repurchase():
    rows = read_tsv(OUTPUT / "repurchase_users.tsv", 5)
    buyers = len(rows)
    repeat_intervals = [
        as_number(parts[4])
        for parts in rows
        if int(parts[1]) >= 2 and parts[4]
    ]
    buckets = [
        {"name": "1 天", "users": 0},
        {"name": "2–3 天", "users": 0},
        {"name": "4–7 天", "users": 0},
        {"name": "8 天以上", "users": 0},
    ]
    for interval in repeat_intervals:
        if interval < 1.5:
            buckets[0]["users"] += 1
        elif interval < 3.5:
            buckets[1]["users"] += 1
        elif interval < 7.5:
            buckets[2]["users"] += 1
        else:
            buckets[3]["users"] += 1

    repeat_buyers = len(repeat_intervals)
    return {
        "buyer_users": buyers,
        "repeat_buyers": repeat_buyers,
        "repeat_rate": round(repeat_buyers / max(buyers, 1), 6),
        "average_interval_days": round(
            statistics.mean(repeat_intervals), 2
        ) if repeat_intervals else None,
        "median_interval_days": round(
            statistics.median(repeat_intervals), 2
        ) if repeat_intervals else None,
        "buckets": buckets,
    }


def build_recommendation_evaluation():
    cutoff = "2017-12-02"
    transitions = read_tsv(OUTPUT / "session_category_transitions.tsv", 4)
    train_rows = [parts for parts in transitions if parts[1] < cutoff]
    test_rows = [parts for parts in transitions if parts[1] >= cutoff]

    pair_sessions = Counter((int(parts[2]), int(parts[3])) for parts in train_rows)
    target_popularity = Counter(int(parts[3]) for parts in train_rows)
    popularity_top3 = [
        target for target, _ in target_popularity.most_common(3)
    ]

    by_source = defaultdict(list)
    for (source, target), sessions in pair_sessions.items():
        by_source[source].append((target, sessions))
    for candidates in by_source.values():
        candidates.sort(key=lambda item: (item[1], -item[0]), reverse=True)

    popular_hits = 0
    session_hits = 0
    covered_sources = set()
    test_sources = set()
    for parts in test_rows:
        source = int(parts[2])
        target = int(parts[3])
        test_sources.add(source)
        if target in popularity_top3:
            popular_hits += 1
        source_top3 = [
            candidate for candidate, _ in by_source.get(source, [])[:3]
        ]
        if source_top3:
            covered_sources.add(source)
        else:
            source_top3 = popularity_top3
        if target in source_top3:
            session_hits += 1

    cases = len(test_rows)
    popular_rate = popular_hits / max(cases, 1)
    session_rate = session_hits / max(cases, 1)
    return {
        "train_start": min((parts[1] for parts in train_rows), default=None),
        "train_end": max((parts[1] for parts in train_rows), default=None),
        "test_start": cutoff,
        "test_end": max((parts[1] for parts in test_rows), default=None),
        "test_cases": cases,
        "popularity_hit_rate_at_3": round(popular_rate, 6),
        "session_hit_rate_at_3": round(session_rate, 6),
        "coverage": round(len(covered_sources) / max(len(test_sources), 1), 6),
        "lift": round(
            session_rate / max(popular_rate, 1e-9),
            4,
        ),
    }


def build_focus_users():
    rfm_rows = load_rfm_users()

    activity = {}
    for parts in read_tsv(OUTPUT / "business_user_activity.tsv", 10):
        activity[int(parts[0])] = {
            "last_active_date": parts[1],
            "active_days": int(parts[2]),
            "pv_cnt": int(parts[3]),
            "cart_cnt": int(parts[4]),
            "fav_cnt": int(parts[5]),
            "buy_cnt": int(parts[6]),
            "buy_days": int(parts[7]),
            "buy_item_cnt": int(parts[8]),
            "buy_category_cnt": int(parts[9]),
        }

    top_category = {
        int(parts[0]): int(parts[1])
        for parts in read_tsv(OUTPUT / "business_user_category.tsv", 3)
    }

    candidates = []
    for user_id, rfm in rfm_rows.items():
        stats = activity.get(user_id)
        if not stats:
            continue
        row = {
            "user_id": user_id,
            **rfm,
            **stats,
            "top_category_id": top_category.get(user_id),
        }
        segment = row["segment"]
        if segment == "高价值用户":
            row["focus_reason"] = (
                f"{row['buy_days']} 个购买日，覆盖 {row['monetary']} 个商品"
            )
            sort_key = (-row["frequency"], -row["monetary"], row["recency_days"])
        elif segment == "活跃用户":
            row["focus_reason"] = (
                f"购买 {row['frequency']} 次，最近活跃 {row['last_active_date']}"
            )
            sort_key = (-row["buy_days"], -row["frequency"], row["recency_days"])
        elif segment == "流失风险用户":
            row["focus_reason"] = (
                f"曾有 {row['buy_days']} 个购买日，最近活跃 {row['last_active_date']}"
            )
            sort_key = (-row["frequency"], -row["recency_days"], -row["pv_cnt"])
        else:
            row["focus_reason"] = f"浏览 {row['pv_cnt']} 次，尚无购买"
            sort_key = (-row["pv_cnt"], row["recency_days"], -row["active_days"])
        row["_sort"] = sort_key
        candidates.append(row)

    selected = []
    for segment, limit in SEGMENT_LIMITS.items():
        segment_rows = sorted(
            (row for row in candidates if row["segment"] == segment),
            key=lambda row: row["_sort"],
        )
        selected.extend(segment_rows[:limit])
    selected.sort(key=lambda row: (SEGMENT_ORDER[row["segment"]], row["_sort"]))
    for row in selected:
        row.pop("_sort", None)
    return selected


def main():
    result = {
        "generated_at": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "definition": {
            "repurchase": "同一用户在两个或以上不同日期发生购买",
            "category_conversion": "购买用户数 / 浏览用户数",
            "interval": "首次与末次购买日之间按购买日数平均的间隔",
            "recommendation": "同一 30 分钟会话中，最近浏览品类之后发生购买的品类",
        },
        "categories": build_categories(),
        "repurchase": build_repurchase(),
        "recommendation_evaluation": build_recommendation_evaluation(),
        "focus_users": build_focus_users(),
    }
    target = OUTPUT / "business_insights.json"
    temporary = target.with_suffix(".json.tmp")
    temporary.write_text(
        json.dumps(result, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    temporary.replace(target)
    print(
        "business_insights="
        f"categories:{len(result['categories']['rows'])}, "
        f"buyers:{result['repurchase']['buyer_users']}, "
        f"focus_users:{len(result['focus_users'])}"
    )


if __name__ == "__main__":
    main()
