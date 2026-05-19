#!/usr/bin/env python3
"""
transaction_ordering_metrics.py

Transaction-level ordering/fairness metrics for Rusty Kaspa DAG simulations.

Inputs:
  --tx-lifecycle CSV:
      tx_id,is_adversarial_tx,created_time,first_seen_time,included_block_id,
      included_block_time,finalized_time,final_order_rank

  --tx-snapshots CSV (recommended for exact reorder/finality metrics):
      frame_index,frame_id,timestamp,tx_id,current_order_rank,is_final,block_id

  --blocks CSV (optional, used for frame timestamps and withholding/release windows):
      block_id,timestamp,is_adversarial,is_released,event_type,parent_ids,...

If --tx-lifecycle is omitted but --blocks is provided, the script can generate
virtual per-block transactions with --virtual-txs-per-block. This is useful to
test the pipeline, but it is still a block-level proxy, not true mempool-level
transaction fairness.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple


def norm_bool(v: Any) -> bool:
    return str(v).strip().lower() in {"1", "true", "t", "yes", "y"}


def as_float(v: Any, default: float = 0.0) -> float:
    if v is None or v == "":
        return default
    try:
        return float(v)
    except Exception:
        return default


def as_int(v: Any, default: int = 0) -> int:
    if v is None or v == "":
        return default
    try:
        return int(float(v))
    except Exception:
        return default


def pick(row: Dict[str, Any], names: Sequence[str], default: Any = "") -> Any:
    for n in names:
        if n in row and row[n] not in (None, ""):
            return row[n]
    return default


def read_csv_dicts(path: Optional[str]) -> List[Dict[str, Any]]:
    if not path:
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def write_csv(path: str, rows: List[Dict[str, Any]]) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    if not rows:
        with open(path, "w", newline="") as f:
            f.write("")
        return
    fieldnames: List[str] = []
    seen = set()
    for r in rows:
        for k in r.keys():
            if k not in seen:
                seen.add(k)
                fieldnames.append(k)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


@dataclass
class Tx:
    tx_id: str
    is_adversarial_tx: bool
    created_time: float
    first_seen_time: float
    included_block_id: str
    included_block_time: float
    finalized_time: float
    final_order_rank: int


@dataclass
class SnapshotRow:
    frame_index: int
    frame_id: str
    timestamp: float
    tx_id: str
    current_order_rank: int
    is_final: bool
    block_id: str


@dataclass
class Block:
    block_id: str
    timestamp: float
    is_adversarial: bool
    is_released: bool
    event_type: str


class Fenwick:
    def __init__(self, n: int):
        self.n = n
        self.bit = [0] * (n + 1)

    def add(self, i: int, delta: int) -> None:
        i += 1
        while i <= self.n:
            self.bit[i] += delta
            i += i & -i

    def sum(self, i: int) -> int:
        i += 1
        out = 0
        while i > 0:
            out += self.bit[i]
            i -= i & -i
        return out


def inversion_count(values: List[int]) -> int:
    if len(values) < 2:
        return 0
    compressed = {v: i for i, v in enumerate(sorted(set(values)))}
    fw = Fenwick(len(compressed))
    inv = 0
    seen = 0
    for v in values:
        idx = compressed[v]
        leq = fw.sum(idx)
        inv += seen - leq
        fw.add(idx, 1)
        seen += 1
    return inv


def normalized_kendall_distance(values: List[int]) -> float:
    n = len(values)
    if n < 2:
        return 0.0
    inv = inversion_count(values)
    return inv / (n * (n - 1) / 2)


def percentile(vals: List[float], p: float) -> float:
    vals = sorted(v for v in vals if math.isfinite(v))
    if not vals:
        return 0.0
    if len(vals) == 1:
        return vals[0]
    k = (len(vals) - 1) * p
    lo = int(math.floor(k))
    hi = int(math.ceil(k))
    if lo == hi:
        return vals[lo]
    return vals[lo] * (hi - k) + vals[hi] * (k - lo)


def read_blocks(path: Optional[str]) -> List[Block]:
    rows = read_csv_dicts(path)
    blocks: List[Block] = []
    for i, r in enumerate(rows):
        block_id = str(pick(r, ["block_id", "id", "hash"], f"block_{i}"))
        event_type = str(pick(r, ["event_type", "event"], ""))
        blocks.append(
            Block(
                block_id=block_id,
                timestamp=as_float(pick(r, ["timestamp", "time", "block_time"], i)),
                is_adversarial=norm_bool(pick(r, ["is_adversarial", "adversarial", "is_adversarial_block"], False)),
                is_released=norm_bool(pick(r, ["is_released", "released"], False)),
                event_type=event_type,
            )
        )
    blocks.sort(key=lambda b: (b.timestamp, b.block_id))
    return blocks


def read_tx_lifecycle(path: Optional[str]) -> List[Tx]:
    rows = read_csv_dicts(path)
    txs: List[Tx] = []
    seen_tx_ids = set()
    for i, r in enumerate(rows):
        tx_id = str(pick(r, ["tx_id", "transaction_id", "id"], f"tx_{i}"))
        if tx_id in seen_tx_ids:
            # A transaction should normally appear once. If the exporter ever emits
            # duplicates, keep the first lifecycle record to avoid double counting.
            continue
        seen_tx_ids.add(tx_id)

        created = as_float(pick(r, ["created_time", "creation_time", "tx_created_time", "timestamp"], 0.0))
        included_time = as_float(pick(r, ["included_block_time", "inclusion_time", "block_time"], created))
        event_type = str(pick(r, ["event_type", "event"], "")).lower()
        is_released = norm_bool(pick(r, ["is_released", "released"], False))
        raw_first_seen = pick(r, ["first_seen_time", "seen_time", "arrival_time"], None)

        if raw_first_seen is None:
            # Private withheld rows intentionally have no first_seen_time. Treat them
            # as not publicly visible unless the event is a public/release event.
            if is_released or "published" in event_type or "released" in event_type:
                first_seen = included_time
            else:
                first_seen = math.inf
        else:
            first_seen = as_float(raw_first_seen, included_time)

        finalized = as_float(pick(r, ["finalized_time", "finality_time", "confirmed_time"], 0.0), 0.0)
        final_rank = as_int(pick(r, ["final_order_rank", "final_rank", "rank"], i), i)
        txs.append(
            Tx(
                tx_id=tx_id,
                is_adversarial_tx=norm_bool(pick(r, ["is_adversarial_tx", "is_adversarial", "adversarial_tx"], False)),
                created_time=created,
                first_seen_time=first_seen,
                included_block_id=str(pick(r, ["included_block_id", "block_id"], "")),
                included_block_time=included_time,
                finalized_time=finalized,
                final_order_rank=final_rank,
            )
        )
    return txs


def virtual_txs_from_blocks(blocks: List[Block], per_block: int, finality_depth: int) -> List[Tx]:
    txs: List[Tx] = []
    ordered = sorted(blocks, key=lambda b: (b.timestamp, b.block_id))
    times = [b.timestamp for b in ordered]
    for rank, b in enumerate(ordered):
        final_index = min(len(times) - 1, rank + finality_depth)
        finalized_time = times[final_index] if times else b.timestamp
        for j in range(per_block):
            tx_rank = rank * per_block + j
            txs.append(
                Tx(
                    tx_id=f"vtx_{b.block_id}_{j}",
                    is_adversarial_tx=b.is_adversarial,
                    created_time=b.timestamp,
                    first_seen_time=b.timestamp,
                    included_block_id=b.block_id,
                    included_block_time=b.timestamp,
                    finalized_time=finalized_time,
                    final_order_rank=tx_rank,
                )
            )
    return txs


def synthesize_finality_and_order(txs: List[Tx], blocks: List[Block], finality_depth: int) -> None:
    """Fill final_order_rank and finalized_time using block order when absent.

    This makes confirmation-latency metrics usable even before a dedicated
    tx_order_snapshots.csv exporter exists. Finality is approximated as the
    timestamp of the block that is `finality_depth` blocks after the tx's
    inclusion block in timestamp order.
    """
    if not txs or not blocks:
        return

    ordered_blocks = sorted(blocks, key=lambda b: (b.timestamp, b.block_id))
    block_index = {b.block_id: i for i, b in enumerate(ordered_blocks)}

    # Preserve transaction order within each block according to lifecycle CSV order.
    per_block_counter: Dict[str, int] = defaultdict(int)
    tx_sort_keys: List[Tuple[int, int, str, Tx]] = []
    unknown_base = len(ordered_blocks) + 1

    for tx in txs:
        idx = block_index.get(tx.included_block_id, unknown_base)
        seq = per_block_counter[tx.included_block_id]
        per_block_counter[tx.included_block_id] += 1
        tx_sort_keys.append((idx, seq, tx.tx_id, tx))

        if tx.finalized_time <= 0.0 and idx < len(ordered_blocks):
            final_idx = idx + max(0, finality_depth)
            if final_idx < len(ordered_blocks):
                tx.finalized_time = ordered_blocks[final_idx].timestamp
            else:
                # Not enough future blocks at the end of the run; leave unfinalized.
                tx.finalized_time = 0.0

    for rank, (_, _, _, tx) in enumerate(sorted(tx_sort_keys, key=lambda x: (x[0], x[1], x[2]))):
        tx.final_order_rank = rank


def read_snapshots(path: Optional[str]) -> List[SnapshotRow]:
    rows = read_csv_dicts(path)
    out: List[SnapshotRow] = []
    for i, r in enumerate(rows):
        out.append(
            SnapshotRow(
                frame_index=as_int(pick(r, ["frame_index", "frame"], 0), 0),
                frame_id=str(pick(r, ["frame_id"], pick(r, ["frame_index", "frame"], ""))),
                timestamp=as_float(pick(r, ["timestamp", "time"], 0.0)),
                tx_id=str(pick(r, ["tx_id", "transaction_id"], "")),
                current_order_rank=as_int(pick(r, ["current_order_rank", "order_rank", "rank"], i), i),
                is_final=norm_bool(pick(r, ["is_final", "final", "is_finalized"], False)),
                block_id=str(pick(r, ["block_id", "included_block_id"], "")),
            )
        )
    return [s for s in out if s.tx_id]


def build_synthetic_snapshots(txs: List[Tx], blocks: List[Block], frame_step: int) -> List[SnapshotRow]:
    txs_sorted = sorted(txs, key=lambda t: (t.included_block_time, t.final_order_rank, t.tx_id))
    frames: List[Tuple[int, float]] = []
    if blocks:
        ordered_blocks = sorted(blocks, key=lambda b: (b.timestamp, b.block_id))
        for idx in range(frame_step, len(ordered_blocks) + 1, frame_step):
            frames.append((idx, ordered_blocks[idx - 1].timestamp))
        if ordered_blocks and (not frames or frames[-1][0] != len(ordered_blocks)):
            frames.append((len(ordered_blocks), ordered_blocks[-1].timestamp))
    else:
        for idx in range(frame_step, len(txs_sorted) + 1, frame_step):
            frames.append((idx, txs_sorted[min(idx - 1, len(txs_sorted) - 1)].included_block_time))
        if txs_sorted and (not frames or frames[-1][0] != len(txs_sorted)):
            frames.append((len(txs_sorted), txs_sorted[-1].included_block_time))

    snapshots: List[SnapshotRow] = []
    for fi, (frame_id_num, ts) in enumerate(frames):
        visible = [t for t in txs_sorted if t.first_seen_time <= ts and t.included_block_time <= ts]
        visible.sort(key=lambda t: (t.final_order_rank, t.tx_id))
        for rank, tx in enumerate(visible):
            snapshots.append(
                SnapshotRow(
                    frame_index=fi,
                    frame_id=str(frame_id_num),
                    timestamp=ts,
                    tx_id=tx.tx_id,
                    current_order_rank=rank,
                    is_final=(tx.finalized_time > 0 and tx.finalized_time <= ts),
                    block_id=tx.included_block_id,
                )
            )
    return snapshots


def is_attack_release_block(b: Block) -> bool:
    event = (b.event_type or "").lower()
    if "withheld_block_released" in event or "burst_release" in event or event == "adversarial_block_released":
        return True
    if b.is_adversarial and b.is_released and event == "adversarial_block_published":
        return True
    return False


def release_count_until(blocks: List[Block], ts: float) -> int:
    return sum(1 for b in blocks if b.timestamp <= ts and is_attack_release_block(b))


def adversarial_gain_for_txs(txs: List[Tx]) -> Tuple[float, int, int]:
    honest = [t for t in txs if not t.is_adversarial_tx]
    adv = [t for t in txs if t.is_adversarial_tx]
    overtakes = 0
    eligible = 0
    for a in adv:
        for h in honest:
            if h.first_seen_time <= a.first_seen_time:
                eligible += 1
                if a.final_order_rank < h.final_order_rank:
                    overtakes += 1
    gain = overtakes / eligible if eligible else 0.0
    return gain, overtakes, eligible




def _median_positive(values):
    vals = sorted(float(v) for v in values if v is not None and float(v) > 0)
    if not vals:
        return 0.0
    mid = len(vals) // 2
    if len(vals) % 2:
        return vals[mid]
    return (vals[mid - 1] + vals[mid]) / 2.0


def _unit_scale_factor(sample, reference):
    """Return a scale factor that converts sample times to reference units."""
    if sample <= 0 or reference <= 0:
        return 1.0
    # milliseconds -> seconds
    if sample > reference * 100.0:
        return 0.001
    # seconds -> milliseconds
    if sample * 100.0 < reference:
        return 1000.0
    return 1.0


def normalize_metric_input_units(txs, snapshots, blocks):
    """Normalize tx/block timestamps to snapshot timestamp units.

    The Rust exporters may emit:
      * tx lifecycle timestamps in milliseconds
      * mined-block timestamps in milliseconds
      * tx-order snapshot timestamps in seconds

    Metric comparisons require all three to use the same unit. This mutates the
    dataclass objects in place and is intentionally conservative.
    """
    snap_ref = _median_positive([getattr(s, "timestamp", 0.0) for s in snapshots[:200]])
    block_ref = _median_positive([getattr(b, "timestamp", 0.0) for b in blocks[:200]])
    tx_ref = _median_positive(
        [getattr(t, "created_time", 0.0) for t in txs[:200]]
        + [getattr(t, "first_seen_time", 0.0) for t in txs[:200]]
        + [getattr(t, "included_block_time", 0.0) for t in txs[:200]]
        + [getattr(t, "finalized_time", 0.0) for t in txs[:200]]
    )

    # Prefer snapshots as the reference because per-frame metrics iterate over
    # snapshot timestamps. Fallback to tx/block refs for synthetic-snapshot mode.
    reference = snap_ref or tx_ref or block_ref
    if reference <= 0:
        return

    block_scale = _unit_scale_factor(block_ref, reference)
    if block_scale != 1.0:
        for b in blocks:
            b.timestamp *= block_scale

    tx_scale = _unit_scale_factor(tx_ref, reference)
    if tx_scale != 1.0:
        for t in txs:
            t.created_time *= tx_scale
            if t.first_seen_time > 0:
                t.first_seen_time *= tx_scale
            if t.included_block_time > 0:
                t.included_block_time *= tx_scale
            if t.finalized_time > 0:
                t.finalized_time *= tx_scale


def compute_metrics(txs: List[Tx], snapshots: List[SnapshotRow], blocks: List[Block]) -> List[Dict[str, Any]]:
    tx_by_id = {t.tx_id: t for t in txs}
    final_rank = {t.tx_id: t.final_order_rank for t in txs}
    frames: Dict[int, List[SnapshotRow]] = defaultdict(list)
    for s in snapshots:
        frames[s.frame_index].append(s)

    rows: List[Dict[str, Any]] = []
    prev_rank_by_tx: Optional[Dict[str, int]] = None
    prev_release_count = 0

    for frame_index in sorted(frames):
        ss = frames[frame_index]
        if not ss:
            continue
        timestamp = max(s.timestamp for s in ss)
        frame_id = ss[0].frame_id
        current = sorted(ss, key=lambda s: (s.current_order_rank, s.tx_id))
        current_ids = [s.tx_id for s in current if s.tx_id in final_rank]

        reorder_frequency = normalized_kendall_distance([final_rank[x] for x in current_ids])

        final_ids: List[str] = []
        for s in current:
            tx = tx_by_id.get(s.tx_id)
            if not tx:
                continue
            is_final = s.is_final or (tx.finalized_time > 0 and tx.finalized_time <= timestamp)
            if is_final and s.tx_id in final_rank:
                final_ids.append(s.tx_id)
        finality_inversion_rate = normalized_kendall_distance([final_rank[x] for x in final_ids])

        rank_now = {s.tx_id: s.current_order_rank for s in current}
        release_count = release_count_until(blocks, timestamp)
        release_delta = max(0, release_count - prev_release_count)
        if prev_rank_by_tx is not None and release_delta > 0:
            common = [tx_id for tx_id in rank_now if tx_id in prev_rank_by_tx]
            if common:
                denom = max(1, len(common) - 1)
                ordering_drift = sum(abs(rank_now[x] - prev_rank_by_tx[x]) / denom for x in common) / len(common)
            else:
                ordering_drift = 0.0
        else:
            ordering_drift = 0.0

        visible_txs = [tx_by_id[x] for x in current_ids if x in tx_by_id]
        finalized_txs = [t for t in visible_txs if t.finalized_time > 0 and t.finalized_time <= timestamp]
        def safe_confirmation_latency(t: Tx) -> Optional[float]:
            # Use first_seen_time when valid. For private/withheld txs the lifecycle
            # export may leave first_seen_time empty or use a non-finite sentinel;
            # fall back to inclusion/creation time so averages never become +/-inf.
            start = t.first_seen_time
            if not math.isfinite(start) or start <= 0:
                if math.isfinite(t.included_block_time) and t.included_block_time > 0:
                    start = t.included_block_time
                else:
                    start = t.created_time

            end = t.finalized_time
            if not math.isfinite(start) or not math.isfinite(end) or end <= 0:
                return None

            latency = end - start
            if not math.isfinite(latency) or latency < 0:
                return None
            return latency

        honest_lat = [lat for t in finalized_txs if not t.is_adversarial_tx for lat in [safe_confirmation_latency(t)] if lat is not None]
        adv_lat = [lat for t in finalized_txs if t.is_adversarial_tx for lat in [safe_confirmation_latency(t)] if lat is not None]
        avg_honest = sum(honest_lat) / len(honest_lat) if honest_lat else 0.0
        avg_adv = sum(adv_lat) / len(adv_lat) if adv_lat else 0.0
        p95_honest = percentile(honest_lat, 0.95)
        p95_adv = percentile(adv_lat, 0.95)
        gain, overtakes, eligible = adversarial_gain_for_txs(visible_txs)

        rows.append({
            "frame_index": frame_index,
            "frame_id": frame_id,
            "timestamp": timestamp,
            "visible_transactions": len(current_ids),
            "finalized_transactions": len(finalized_txs),
            "honest_transactions": sum(1 for t in visible_txs if not t.is_adversarial_tx),
            "adversarial_transactions": sum(1 for t in visible_txs if t.is_adversarial_tx),
            "release_events_seen": release_count,
            "release_delta": release_delta,
            "transaction_reorder_frequency": round(reorder_frequency, 8),
            "finality_inversion_rate": round(finality_inversion_rate, 8),
            "ordering_drift_under_withholding": round(ordering_drift, 8),
            "avg_confirmation_latency_honest": round(avg_honest, 6),
            "avg_confirmation_latency_adversarial": round(avg_adv, 6),
            "fair_confirmation_latency_gap": round(avg_honest - avg_adv, 6),
            "p95_confirmation_latency_honest": round(p95_honest, 6),
            "p95_confirmation_latency_adversarial": round(p95_adv, 6),
            "p95_fair_confirmation_latency_gap": round(p95_honest - p95_adv, 6),
            "adversarial_ordering_gain": round(gain, 8),
            "adversarial_overtake_pairs": overtakes,
            "eligible_honest_adversarial_pairs": eligible,
        })
        prev_rank_by_tx = rank_now
        prev_release_count = release_count
    return rows


def write_summary(path: str, metric_rows: List[Dict[str, Any]], txs: List[Tx]) -> None:
    if not path:
        return
    summary: Dict[str, Any] = {
        "frames": len(metric_rows),
        "transactions": len(txs),
        "honest_transactions": sum(1 for t in txs if not t.is_adversarial_tx),
        "adversarial_transactions": sum(1 for t in txs if t.is_adversarial_tx),
    }
    if metric_rows:
        last = metric_rows[-1]
        for key in [
            "transaction_reorder_frequency",
            "finality_inversion_rate",
            "ordering_drift_under_withholding",
            "fair_confirmation_latency_gap",
            "p95_fair_confirmation_latency_gap",
            "adversarial_ordering_gain",
        ]:
            summary[f"final_{key}"] = last.get(key, 0)
        for key in [
            "transaction_reorder_frequency",
            "finality_inversion_rate",
            "ordering_drift_under_withholding",
            "adversarial_ordering_gain",
        ]:
            vals = [as_float(r.get(key, 0)) for r in metric_rows]
            summary[f"max_{key}"] = max(vals) if vals else 0
            summary[f"avg_{key}"] = sum(vals) / len(vals) if vals else 0
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w") as f:
        json.dump(summary, f, indent=2, sort_keys=True)


def main() -> None:
    ap = argparse.ArgumentParser(description="Compute transaction-level ordering/fairness metrics.")
    ap.add_argument("--tx-lifecycle", help="CSV containing one row per transaction.")
    ap.add_argument("--tx-snapshots", help="CSV containing transaction order snapshots per frame.")
    ap.add_argument("--blocks", help="Optional block CSV for frame times and attack release events.")
    ap.add_argument("--output", required=True, help="Output per-frame metrics CSV.")
    ap.add_argument("--summary-output", help="Optional output summary JSON.")
    ap.add_argument("--frame-step", type=int, default=25, help="Frame step used when synthetic snapshots are built.")
    ap.add_argument("--finality-depth", type=int, default=20, help="Virtual tx finality depth in blocks.")
    ap.add_argument("--virtual-txs-per-block", type=int, default=0, help="Create N virtual txs per block if --tx-lifecycle is not given.")
    args = ap.parse_args()

    blocks = read_blocks(args.blocks)
    if args.tx_lifecycle:
        txs = read_tx_lifecycle(args.tx_lifecycle)
    elif blocks and args.virtual_txs_per_block > 0:
        txs = virtual_txs_from_blocks(blocks, args.virtual_txs_per_block, args.finality_depth)
        print("WARNING: using virtual transactions derived from blocks. This is pipeline/proxy mode, not exact mempool-level transaction fairness.")
    else:
        raise SystemExit("Need --tx-lifecycle, or --blocks with --virtual-txs-per-block N.")

    synthesize_finality_and_order(txs, blocks, args.finality_depth)

    if args.tx_snapshots:
        snapshots = read_snapshots(args.tx_snapshots)
    else:
        snapshots = build_synthetic_snapshots(txs, blocks, args.frame_step)
        print("WARNING: no --tx-snapshots provided. Built synthetic snapshots; reorder/finality inversion may be underreported.")

    normalize_metric_input_units(txs, snapshots, blocks)

    rows = compute_metrics(txs, snapshots, blocks)
    write_csv(args.output, rows)
    print(f"Wrote transaction metrics: {args.output}")
    if args.summary_output:
        write_summary(args.summary_output, rows, txs)
        print(f"Wrote summary: {args.summary_output}")
    if rows:
        print("Final frame:")
        for k in [
            "transaction_reorder_frequency",
            "finality_inversion_rate",
            "ordering_drift_under_withholding",
            "fair_confirmation_latency_gap",
            "adversarial_ordering_gain",
        ]:
            print(f"  {k}: {rows[-1].get(k)}")


if __name__ == "__main__":
    main()
