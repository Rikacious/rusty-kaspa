#!/usr/bin/env python3
"""
tx_order_logger.py

Small transaction-order export helper for Rusty Kaspa DAG simulations.

It writes the two CSVs needed by transaction_ordering_metrics.py:
  1) *_tx_lifecycle.csv
  2) *_tx_order_snapshots.csv

Use it from the simulator runner:

    from simpa.tx_order_logger import TxOrderLogger
    txlog = TxOrderLogger(run_name="withhold_bps74_500ms", output_dir="adversarial_runs/csv")

    txlog.created(tx_id, timestamp, is_adversarial_tx, creator_miner_id)
    txlog.seen(tx_id, timestamp)
    txlog.included(tx_id, block_id, block_timestamp)
    txlog.snapshot(frame_index, frame_id, timestamp, ordered_tx_ids, final_tx_ids, tx_to_block)
    txlog.write()

If your simulator currently has no explicit transactions, add real txpool events first.
Do not use block ids as tx ids for final thesis claims unless you label them as proxies.
"""
from __future__ import annotations

import csv
import os
from typing import Dict, Iterable, Optional, Set


class TxOrderLogger:
    def __init__(self, run_name: str, output_dir: str = "adversarial_runs/csv"):
        self.run_name = run_name
        self.output_dir = output_dir
        self.txs: Dict[str, Dict[str, object]] = {}
        self.snapshots = []

    def _row(self, tx_id: str) -> Dict[str, object]:
        tx_id = str(tx_id)
        if tx_id not in self.txs:
            self.txs[tx_id] = {
                "tx_id": tx_id,
                "is_adversarial_tx": False,
                "creator_miner_id": "",
                "created_time": "",
                "first_seen_time": "",
                "included_block_id": "",
                "included_block_time": "",
                "finalized_time": "",
                "final_order_rank": "",
            }
        return self.txs[tx_id]

    def created(self, tx_id: str, timestamp: float, is_adversarial_tx: bool = False, creator_miner_id: object = "") -> None:
        r = self._row(tx_id)
        if r["created_time"] == "":
            r["created_time"] = timestamp
        if r["first_seen_time"] == "":
            r["first_seen_time"] = timestamp
        r["is_adversarial_tx"] = bool(is_adversarial_tx)
        r["creator_miner_id"] = creator_miner_id

    def seen(self, tx_id: str, timestamp: float) -> None:
        r = self._row(tx_id)
        if r["first_seen_time"] == "" or float(timestamp) < float(r["first_seen_time"]):
            r["first_seen_time"] = timestamp
        if r["created_time"] == "":
            r["created_time"] = timestamp

    def included(self, tx_id: str, block_id: str, block_timestamp: float) -> None:
        r = self._row(tx_id)
        r["included_block_id"] = str(block_id)
        r["included_block_time"] = block_timestamp
        if r["first_seen_time"] == "":
            r["first_seen_time"] = block_timestamp
        if r["created_time"] == "":
            r["created_time"] = block_timestamp

    def finalized(self, tx_id: str, timestamp: float, final_order_rank: Optional[int] = None) -> None:
        r = self._row(tx_id)
        if r["finalized_time"] == "":
            r["finalized_time"] = timestamp
        if final_order_rank is not None:
            r["final_order_rank"] = int(final_order_rank)

    def set_final_order(self, ordered_tx_ids: Iterable[str], finalized_time: Optional[float] = None) -> None:
        for rank, tx_id in enumerate(ordered_tx_ids):
            r = self._row(str(tx_id))
            r["final_order_rank"] = rank
            if finalized_time is not None and r["finalized_time"] == "":
                r["finalized_time"] = finalized_time

    def snapshot(
        self,
        frame_index: int,
        frame_id: object,
        timestamp: float,
        ordered_tx_ids: Iterable[str],
        final_tx_ids: Optional[Set[str]] = None,
        tx_to_block: Optional[Dict[str, str]] = None,
    ) -> None:
        final_tx_ids = final_tx_ids or set()
        tx_to_block = tx_to_block or {}
        for rank, tx_id in enumerate(ordered_tx_ids):
            tx_id = str(tx_id)
            self._row(tx_id)
            self.snapshots.append({
                "frame_index": int(frame_index),
                "frame_id": str(frame_id),
                "timestamp": timestamp,
                "tx_id": tx_id,
                "current_order_rank": rank,
                "is_final": tx_id in final_tx_ids,
                "block_id": tx_to_block.get(tx_id, ""),
            })

    def write(self) -> None:
        os.makedirs(self.output_dir, exist_ok=True)
        lifecycle_path = os.path.join(self.output_dir, f"{self.run_name}_tx_lifecycle.csv")
        snapshots_path = os.path.join(self.output_dir, f"{self.run_name}_tx_order_snapshots.csv")

        lifecycle_fields = [
            "tx_id",
            "is_adversarial_tx",
            "creator_miner_id",
            "created_time",
            "first_seen_time",
            "included_block_id",
            "included_block_time",
            "finalized_time",
            "final_order_rank",
        ]
        with open(lifecycle_path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=lifecycle_fields)
            w.writeheader()
            for tx_id in sorted(self.txs):
                w.writerow(self.txs[tx_id])

        snapshot_fields = ["frame_index", "frame_id", "timestamp", "tx_id", "current_order_rank", "is_final", "block_id"]
        with open(snapshots_path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=snapshot_fields)
            w.writeheader()
            w.writerows(self.snapshots)

        print(f"Wrote tx lifecycle: {lifecycle_path}")
        print(f"Wrote tx snapshots: {snapshots_path}")
