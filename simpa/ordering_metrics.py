
#!/usr/bin/env python3
"""
ordering_metrics.py

Block-level ordering and fairness metrics for Rusty Kaspa DAG/GHOSTDAG runs.

Works with either:
  1. *_dag_frames.json visualizer exports
  2. public_dag.csv / mined_blocks.csv event exports

Outputs:
  - per-frame metrics CSV
  - optional region annotation JSON for the visualizer

Transaction-level metrics can be added later by joining tx_id -> included_block_id.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
from collections import defaultdict
from pathlib import Path
from statistics import mean
from typing import Any, Dict, Iterable, List, Optional, Tuple


def pick(d: Dict[str, Any], *keys: str, default: Any = None) -> Any:
    for k in keys:
        if k in d and d[k] not in (None, ""):
            return d[k]
    return default


def parse_bool(v: Any) -> Optional[bool]:
    if isinstance(v, bool):
        return v
    if v is None or v == "":
        return None
    s = str(v).strip().lower()
    if s in {"1", "true", "yes", "y", "t"}:
        return True
    if s in {"0", "false", "no", "n", "f"}:
        return False
    return None


def parse_float(v: Any) -> Optional[float]:
    if v is None or v == "":
        return None
    try:
        return float(v)
    except Exception:
        return None


def parse_int(v: Any) -> Optional[int]:
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except Exception:
        return None


def parse_parent_ids(v: Any) -> List[str]:
    if v is None:
        return []
    if isinstance(v, list):
        return [str(x).strip() for x in v if str(x).strip()]
    if isinstance(v, tuple):
        return [str(x).strip() for x in v if str(x).strip()]

    s = str(v).strip()
    if not s or s in {"[]", "None", "null"}:
        return []

    # Try JSON-ish arrays first.
    if s.startswith("[") and s.endswith("]"):
        try:
            arr = json.loads(s.replace("'", '"'))
            if isinstance(arr, list):
                return [str(x).strip() for x in arr if str(x).strip()]
        except Exception:
            pass
        s = s[1:-1]

    # Common formats from CSV exports.
    for sep in ["|", ";"]:
        if sep in s:
            return [p.strip().strip('"').strip("'") for p in s.split(sep) if p.strip()]

    return [p.strip().strip('"').strip("'") for p in s.split(",") if p.strip()]


def normalize_block(raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    block_id = pick(raw, "block_id", "id", "hash", "blockHash", "block_hash")
    if block_id is None:
        return None

    color = str(pick(raw, "ghostdag_color", "color", "gd_color", default="")).strip().lower()
    is_blue_raw = parse_bool(pick(raw, "is_blue", "blue", "isBlue"))
    is_red_raw = parse_bool(pick(raw, "is_red", "red", "isRed"))

    is_red = bool(is_red_raw) or color == "red"
    is_blue = bool(is_blue_raw) or color == "blue"

    # If the export has is_blue=false, treat that as red for region purposes.
    if is_blue_raw is False:
        is_red = True

    event_type = str(pick(raw, "event_type", "event", "type", default="")).strip()
    is_adversarial = bool(parse_bool(pick(raw, "is_adversarial", "adversarial", "is_attack_block", "isAdversarial")))
    is_released = bool(parse_bool(pick(raw, "is_released", "released", "was_released", "isReleased")))

    # Some exports only encode release in event_type.
    if "release" in event_type.lower():
        is_released = True

    return {
        "block_id": str(block_id),
        "parent_ids": parse_parent_ids(pick(raw, "parent_ids", "parents", "parentHashes", "parent_hashes")),
        "timestamp": parse_float(pick(raw, "timestamp", "time", "created_at", "createdAt")),
        "miner_id": pick(raw, "miner_id", "miner", "node_id", "nodeId"),
        "selected_parent_id": pick(raw, "selected_parent_id", "selected_parent", "selectedParent"),
        "blue_score": parse_int(pick(raw, "blue_score", "blueScore")),
        "order_rank": parse_int(pick(raw, "order_rank", "rank", "current_order_rank", "ghostdag_order")),
        "is_adversarial": is_adversarial,
        "is_released": is_released,
        "event_type": event_type,
        "is_blue": is_blue,
        "is_red": is_red,
        "raw": raw,
    }


def frame_blocks_from_raw_frame(frame: Any) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    if isinstance(frame, list):
        meta = {}
        blocks_raw = frame
    elif isinstance(frame, dict):
        meta = {
            "frame_id": pick(frame, "frame_id", "frame", "index", "height"),
            "timestamp": pick(frame, "timestamp", "time"),
        }
        blocks_raw = pick(frame, "blocks", "nodes", "dag", "visible_blocks", default=[])
        if isinstance(blocks_raw, dict):
            blocks_raw = list(blocks_raw.values())
    else:
        return {}, []

    blocks = []
    for b in blocks_raw or []:
        if isinstance(b, dict):
            nb = normalize_block(b)
            if nb is not None:
                blocks.append(nb)
    return meta, blocks


def load_frames_json(path: Path) -> List[Dict[str, Any]]:
    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    if isinstance(data, dict):
        raw_frames = pick(data, "frames", "snapshots", "dag_frames", default=None)
        if raw_frames is None:
            # Some visualizers export a single frame dict.
            raw_frames = [data]
    elif isinstance(data, list):
        raw_frames = data
    else:
        raise ValueError(f"Unsupported JSON shape in {path}")

    frames: List[Dict[str, Any]] = []
    for i, raw_frame in enumerate(raw_frames):
        meta, blocks = frame_blocks_from_raw_frame(raw_frame)
        if not blocks:
            continue
        frame_id = pick(meta, "frame_id", default=i)
        timestamp = parse_float(pick(meta, "timestamp", default=None))
        if timestamp is None:
            ts_values = [b["timestamp"] for b in blocks if b["timestamp"] is not None]
            timestamp = max(ts_values) if ts_values else float(i)

        frames.append({
            "frame_id": frame_id if frame_id is not None else i,
            "timestamp": timestamp,
            "blocks": blocks,
        })

    return frames


def load_frames_csv(path: Path, frame_step: int) -> List[Dict[str, Any]]:
    with path.open("r", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))

    normalized = []
    for r in rows:
        nb = normalize_block(r)
        if nb is not None:
            normalized.append(nb)

    normalized.sort(key=lambda b: (
        b["timestamp"] if b["timestamp"] is not None else math.inf,
        b["block_id"],
    ))

    visible: Dict[str, Dict[str, Any]] = {}
    frames: List[Dict[str, Any]] = []
    step = max(1, int(frame_step))

    for i, b in enumerate(normalized, start=1):
        visible[b["block_id"]] = b
        if i % step == 0 or i == len(normalized):
            ts_values = [x["timestamp"] for x in visible.values() if x["timestamp"] is not None]
            frames.append({
                "frame_id": i,
                "timestamp": max(ts_values) if ts_values else float(i),
                "blocks": list(visible.values()),
            })

    return frames


class Fenwick:
    def __init__(self, n: int):
        self.n = n
        self.bit = [0] * (n + 2)

    def add(self, idx: int, delta: int = 1) -> None:
        idx += 1
        while idx <= self.n + 1:
            self.bit[idx] += delta
            idx += idx & -idx

    def sum(self, idx: int) -> int:
        # inclusive prefix sum over 0..idx
        idx += 1
        out = 0
        while idx > 0:
            out += self.bit[idx]
            idx -= idx & -idx
        return out


def count_inversions(seq: List[int]) -> int:
    if len(seq) < 2:
        return 0
    vals = {v: i for i, v in enumerate(sorted(set(seq)))}
    bit = Fenwick(len(vals) + 2)
    inv = 0
    seen = 0
    for v in seq:
        x = vals[v]
        leq = bit.sum(x)
        inv += seen - leq
        bit.add(x, 1)
        seen += 1
    return inv


def normalized_inversion_rate(prev_rank: Dict[str, int], cur_rank: Dict[str, int], ids: Iterable[str]) -> float:
    common = [bid for bid in ids if bid in prev_rank and bid in cur_rank]
    n = len(common)
    if n < 2:
        return 0.0
    common.sort(key=lambda bid: prev_rank[bid])
    seq = [cur_rank[bid] for bid in common]
    inv = count_inversions(seq)
    total_pairs = n * (n - 1) // 2
    return inv / total_pairs if total_pairs else 0.0


def derive_order(blocks: List[Dict[str, Any]]) -> List[str]:
    # Prefer explicit GHOSTDAG/order ranks if present.
    ranked = [b for b in blocks if b.get("order_rank") is not None]
    if len(ranked) >= max(1, len(blocks) // 2):
        ordered = sorted(blocks, key=lambda b: (
            b["order_rank"] if b["order_rank"] is not None else 10**18,
            b["timestamp"] if b["timestamp"] is not None else math.inf,
            b["block_id"],
        ))
        return [b["block_id"] for b in ordered]

    # Otherwise approximate selected order with blue_score/timestamp.
    ordered = sorted(blocks, key=lambda b: (
        b["blue_score"] if b["blue_score"] is not None else 10**18,
        b["timestamp"] if b["timestamp"] is not None else math.inf,
        b["block_id"],
    ))
    return [b["block_id"] for b in ordered]


def dag_width(blocks: List[Dict[str, Any]]) -> Tuple[int, List[str]]:
    ids = {b["block_id"] for b in blocks}
    referenced_as_parent = set()
    for b in blocks:
        for p in b["parent_ids"]:
            if p in ids:
                referenced_as_parent.add(p)
    tips = sorted(ids - referenced_as_parent)
    return len(tips), tips


def adversarial_ordering_gain(blocks: List[Dict[str, Any]], rank: Dict[str, int]) -> Tuple[float, int, int]:
    """
    Counts how often adversarial blocks are ordered before older honest blocks.

    normalized gain =
      adversarial overtakes of older honest blocks / eligible older honest/adversarial pairs
    """
    honest = [
        b for b in blocks
        if not b["is_adversarial"] and b["timestamp"] is not None and b["block_id"] in rank
    ]
    adv = [
        b for b in blocks
        if b["is_adversarial"] and b["timestamp"] is not None and b["block_id"] in rank
    ]
    if not honest or not adv:
        return 0.0, 0, 0

    honest.sort(key=lambda b: (b["timestamp"], b["block_id"]))
    adv.sort(key=lambda b: (b["timestamp"], b["block_id"]))

    bit = Fenwick(len(rank) + 2)
    h_i = 0
    inserted = 0
    overtakes = 0
    eligible = 0

    for a in adv:
        while h_i < len(honest) and honest[h_i]["timestamp"] <= a["timestamp"]:
            bit.add(rank[honest[h_i]["block_id"]], 1)
            inserted += 1
            h_i += 1

        eligible += inserted
        if inserted:
            # Honest blocks with rank greater than adversarial rank were overtaken.
            adv_rank = rank[a["block_id"]]
            honest_up_to_adv_rank = bit.sum(adv_rank)
            overtakes += inserted - honest_up_to_adv_rank

    return (overtakes / eligible if eligible else 0.0), overtakes, eligible


def classify_region(row: Dict[str, Any], args: argparse.Namespace) -> Tuple[str, str]:
    reasons = []

    if row["finality_inversion_rate"] >= args.collapse_finality_inversion:
        reasons.append("finality inversion")
    if row["transaction_reorder_frequency"] >= args.collapse_reorder:
        reasons.append("high reorder")
    if row["red_ratio"] >= args.collapse_red:
        reasons.append("high red ratio")
    if row["dag_width"] >= args.collapse_width:
        reasons.append("wide DAG")
    if row["ordering_drift_under_withholding"] >= args.collapse_drift:
        reasons.append("large withholding drift")

    if reasons:
        return "collapse", ", ".join(reasons)

    if row["finality_inversion_rate"] >= args.degraded_finality_inversion:
        reasons.append("some finality inversion")
    if row["transaction_reorder_frequency"] >= args.degraded_reorder:
        reasons.append("some reorder")
    if row["red_ratio"] >= args.degraded_red:
        reasons.append("red ratio rising")
    if row["dag_width"] >= args.degraded_width:
        reasons.append("DAG width rising")
    if row["ordering_drift_under_withholding"] >= args.degraded_drift:
        reasons.append("withholding drift")

    if reasons:
        return "degraded", ", ".join(reasons)

    return "stable", "low reorder/red/drift"


def round_metric(v: Any, ndigits: int = 6) -> Any:
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return ""
        return round(v, ndigits)
    return v


def compute_metrics(frames: List[Dict[str, Any]], args: argparse.Namespace) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    first_seen: Dict[str, float] = {}
    confirmed_at: Dict[str, float] = {}
    block_info: Dict[str, Dict[str, Any]] = {}

    prev_rank: Optional[Dict[str, int]] = None
    prev_order: Optional[List[str]] = None
    prev_release_count = 0

    rows: List[Dict[str, Any]] = []
    annotations = {
        "finality_depth": args.finality_depth,
        "region_thresholds": {
            "degraded_reorder": args.degraded_reorder,
            "collapse_reorder": args.collapse_reorder,
            "degraded_red": args.degraded_red,
            "collapse_red": args.collapse_red,
            "degraded_width": args.degraded_width,
            "collapse_width": args.collapse_width,
            "degraded_drift": args.degraded_drift,
            "collapse_drift": args.collapse_drift,
        },
        "frames": [],
    }

    for index, frame in enumerate(frames):
        blocks = frame["blocks"]
        timestamp = float(frame["timestamp"])
        by_id = {b["block_id"]: b for b in blocks}
        for b in blocks:
            block_info[b["block_id"]] = b
            first_seen.setdefault(b["block_id"], timestamp)

        order = derive_order(blocks)
        rank = {bid: i for i, bid in enumerate(order)}
        n = len(order)

        finality_cutoff = max(0, n - args.finality_depth)
        finalized_ids = set(order[:finality_cutoff])

        for bid in finalized_ids:
            confirmed_at.setdefault(bid, timestamp)

        width, tips = dag_width(blocks)

        red_count = sum(1 for b in blocks if b["is_red"])
        blue_count = sum(1 for b in blocks if b["is_blue"])
        adv_count = sum(1 for b in blocks if b["is_adversarial"])

        # Count only attack-related releases/publications.
        # Do NOT count normal honest blocks where is_released=true.
        def is_attack_release(b):
            event = (b.get("event_type") or "").lower()

            # Explicit release-style events.
            if (
                "withheld_block_released" in event
                or "burst_release" in event
                or event == "withheld_block_released"
                or event == "adversarial_block_released"
            ):
                return True

            # In our current export, withheld adversarial blocks become visible as
            # adversarial_block_published with is_released=true.
            if (
                b.get("is_adversarial")
                and b.get("is_released")
                and event == "adversarial_block_published"
            ):
                return True

            return False

        release_count = sum(1 for b in blocks if b.get("is_adversarial") and (("release" in (b.get("event_type") or "").lower()) or ((b.get("event_type") or "").lower() == "adversarial_block_published" and b.get("is_released"))))
        release_delta = max(0, release_count - prev_release_count)

        if prev_rank is None:
            reorder_frequency = 0.0
            finality_inversion_rate = 0.0
            drift = 0.0
        else:
            common_ids = set(prev_rank) & set(rank)
            reorder_frequency = normalized_inversion_rate(prev_rank, rank, common_ids)

            prev_finality_cutoff = max(0, len(prev_order or []) - args.finality_depth)
            prev_finalized = set((prev_order or [])[:prev_finality_cutoff])
            finality_inversion_rate = normalized_inversion_rate(prev_rank, rank, prev_finalized)

            if release_delta > 0:
                deltas = [abs(rank[bid] - prev_rank[bid]) for bid in common_ids]
                drift = mean(deltas) if deltas else 0.0
            else:
                drift = 0.0

        honest_latencies = []
        adv_latencies = []
        for bid, confirmed_ts in confirmed_at.items():
            if bid not in first_seen:
                continue
            latency = confirmed_ts - first_seen[bid]
            b = block_info.get(bid)
            if not b:
                continue
            if b["is_adversarial"]:
                adv_latencies.append(latency)
            else:
                honest_latencies.append(latency)

        avg_honest_latency = mean(honest_latencies) if honest_latencies else 0.0
        avg_adv_latency = mean(adv_latencies) if adv_latencies else 0.0
        latency_gap = avg_honest_latency - avg_adv_latency

        adv_gain, overtakes, eligible_pairs = adversarial_ordering_gain(blocks, rank)

        row = {
            "frame_index": index,
            "frame_id": frame["frame_id"],
            "timestamp": timestamp,
            "total_blocks": len(blocks),
            "dag_width": width,
            "tips_count": len(tips),
            "red_blocks": red_count,
            "blue_blocks": blue_count,
            "adversarial_blocks": adv_count,
            "red_ratio": red_count / len(blocks) if blocks else 0.0,
            "blue_ratio": blue_count / len(blocks) if blocks else 0.0,
            "adversarial_ratio": adv_count / len(blocks) if blocks else 0.0,
            "release_events_seen": release_count,
            "release_delta": release_delta,
            # Block-level proxy until tx_id ordering exports are available.
            "transaction_reorder_frequency": reorder_frequency,
            "finality_inversion_rate": finality_inversion_rate,
            "ordering_drift_under_withholding": drift,
            "avg_confirmation_latency_honest": avg_honest_latency,
            "avg_confirmation_latency_adversarial": avg_adv_latency,
            "fair_confirmation_latency_gap": latency_gap,
            "adversarial_ordering_gain": adv_gain,
            "adversarial_overtake_pairs": overtakes,
            "eligible_honest_adversarial_pairs": eligible_pairs,
        }

        region, reason = classify_region(row, args)
        row["region"] = region
        row["region_reason"] = reason

        rows.append({k: round_metric(v) for k, v in row.items()})

        annotations["frames"].append({
            "frame_index": index,
            "frame_id": frame["frame_id"],
            "timestamp": timestamp,
            "region": region,
            "reason": reason,
            "metrics": {
                "dag_width": width,
                "red_ratio": row["red_ratio"],
                "transaction_reorder_frequency": row["transaction_reorder_frequency"],
                "finality_inversion_rate": row["finality_inversion_rate"],
                "ordering_drift_under_withholding": row["ordering_drift_under_withholding"],
                "fair_confirmation_latency_gap": row["fair_confirmation_latency_gap"],
                "adversarial_ordering_gain": row["adversarial_ordering_gain"],
                "release_delta": release_delta,
            },
            "tips": tips[: args.max_tips_in_annotation],
        })

        prev_rank = rank
        prev_order = order
        prev_release_count = release_count

    return rows, annotations


def write_csv(path: Path, rows: List[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        raise ValueError("No metric rows to write.")
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def write_json(path: Path, obj: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Compute ordering-centric DAG/GHOSTDAG metrics.")
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--frames", help="Path to *_dag_frames.json")
    src.add_argument("--csv", help="Path to public_dag.csv or mined_blocks.csv")

    p.add_argument("--output", required=True, help="Output metrics CSV path")
    p.add_argument("--annotations-output", help="Optional output region annotation JSON path")
    p.add_argument("--frame-step", type=int, default=25, help="For CSV mode: make one cumulative frame every N blocks")
    p.add_argument("--finality-depth", type=int, default=20, help="Blocks from tip not considered final")
    p.add_argument("--max-tips-in-annotation", type=int, default=50)

    # Region thresholds. Tune these using honest baseline runs.
    p.add_argument("--degraded-reorder", type=float, default=0.03)
    p.add_argument("--collapse-reorder", type=float, default=0.20)
    p.add_argument("--degraded-finality-inversion", type=float, default=0.001)
    p.add_argument("--collapse-finality-inversion", type=float, default=0.02)
    p.add_argument("--degraded-red", type=float, default=0.10)
    p.add_argument("--collapse-red", type=float, default=0.35)
    p.add_argument("--degraded-width", type=int, default=8)
    p.add_argument("--collapse-width", type=int, default=25)
    p.add_argument("--degraded-drift", type=float, default=3.0)
    p.add_argument("--collapse-drift", type=float, default=15.0)

    return p.parse_args()


def main() -> None:
    args = parse_args()

    if args.frames:
        frames = load_frames_json(Path(args.frames))
        source = args.frames
    else:
        frames = load_frames_csv(Path(args.csv), args.frame_step)
        source = args.csv

    if not frames:
        raise SystemExit(f"No frames could be loaded from {source}")

    rows, annotations = compute_metrics(frames, args)
    annotations["source"] = source

    write_csv(Path(args.output), rows)

    if args.annotations_output:
        write_json(Path(args.annotations_output), annotations)

    regions = defaultdict(int)
    for r in rows:
        regions[r["region"]] += 1

    print(f"Wrote metrics: {args.output}")
    if args.annotations_output:
        print(f"Wrote annotations: {args.annotations_output}")
    print("Region counts:", dict(regions))


if __name__ == "__main__":
    main()
