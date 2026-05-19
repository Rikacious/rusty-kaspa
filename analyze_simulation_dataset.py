#!/usr/bin/env python3
"""
Analyze Rusty Kaspa simulation dataset outputs.

Input:
  adversarial_runs/dataset/simulation_dataset_clean.csv

Outputs:
  adversarial_runs/analysis/
    top_adversarial_ordering_gain.csv
    top_finality_inversion.csv
    top_transaction_reorder.csv
    region_counts_by_attack.csv
    aggregate_by_attack.csv
    aggregate_by_attack_bps_delay.csv
    analysis_summary.md
    plots/*.png
"""

from __future__ import annotations

import csv
import math
import statistics
from collections import Counter, defaultdict
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

try:
    import matplotlib.pyplot as plt
except Exception as exc:  # pragma: no cover
    plt = None
    MATPLOTLIB_ERROR = exc
else:
    MATPLOTLIB_ERROR = None

ROOT = Path(".")
DEFAULT_INPUT = ROOT / "adversarial_runs" / "dataset" / "simulation_dataset_clean.csv"
OUT_DIR = ROOT / "adversarial_runs" / "analysis"
PLOTS_DIR = OUT_DIR / "plots"

NUMERIC_FIELDS = [
    "alpha",
    "bps",
    "delay_ms",
    "delay_seconds",
    "transactions",
    "honest_transactions",
    "adversarial_transactions",
    "frames",
    "avg_transaction_reorder_frequency",
    "max_transaction_reorder_frequency",
    "final_transaction_reorder_frequency",
    "avg_finality_inversion_rate",
    "max_finality_inversion_rate",
    "final_finality_inversion_rate",
    "avg_ordering_drift_under_withholding",
    "max_ordering_drift_under_withholding",
    "final_ordering_drift_under_withholding",
    "avg_adversarial_ordering_gain",
    "max_adversarial_ordering_gain",
    "final_adversarial_ordering_gain",
    "final_fair_confirmation_latency_gap",
    "final_p95_fair_confirmation_latency_gap",
    "final_visible_transactions",
    "final_finalized_transactions",
    "final_release_events_seen",
    "final_release_delta",
    "final_avg_confirmation_latency_honest",
    "final_avg_confirmation_latency_adversarial",
    "final_p95_confirmation_latency_honest",
    "final_p95_confirmation_latency_adversarial",
    "final_adversarial_overtake_pairs",
    "final_eligible_honest_adversarial_pairs",
    "block_total_blocks",
    "block_dag_width",
    "block_tips_count",
    "block_red_blocks",
    "block_blue_blocks",
    "block_adversarial_blocks",
    "block_red_ratio",
    "block_blue_ratio",
    "block_adversarial_ratio",
    "stable_frames",
    "degraded_frames",
    "collapse_frames",
    "attack_events_total",
    "withheld_block_created",
    "withheld_block_released",
    "burst_release_events",
    "miners",
    "tpb",
    "target_blocks",
    "frame_step",
    "finality_depth",
]

METRICS = [
    "final_adversarial_ordering_gain",
    "final_transaction_reorder_frequency",
    "final_finality_inversion_rate",
    "final_fair_confirmation_latency_gap",
    "max_adversarial_ordering_gain",
    "max_transaction_reorder_frequency",
    "max_finality_inversion_rate",
    "block_red_ratio",
    "block_dag_width",
    "collapse_frames",
]


def parse_float(value: str | None) -> float:
    if value is None or value == "":
        return 0.0
    try:
        v = float(value)
        if math.isfinite(v):
            return v
        return 0.0
    except Exception:
        return 0.0


def read_rows(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        raise SystemExit(f"Input dataset not found: {path}\nRun build_simulation_dataset.py and create simulation_dataset_clean.csv first.")
    with path.open(newline="") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        for field in NUMERIC_FIELDS:
            r[f"_{field}"] = parse_float(r.get(field))
    return rows


def write_csv(path: Path, rows: List[Dict[str, object]], fieldnames: List[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not fieldnames:
        keys = []
        seen = set()
        for row in rows:
            for k in row.keys():
                if k not in seen:
                    keys.append(k)
                    seen.add(k)
        fieldnames = keys
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {path}")


def top_rows(rows: List[Dict[str, str]], metric: str, n: int = 10) -> List[Dict[str, object]]:
    cols = [
        "run_name",
        "attack",
        "bps",
        "delay_ms",
        "block_region",
        "stable_frames",
        "degraded_frames",
        "collapse_frames",
        "final_adversarial_ordering_gain",
        "final_transaction_reorder_frequency",
        "final_finality_inversion_rate",
        "final_fair_confirmation_latency_gap",
        "block_red_ratio",
        "block_dag_width",
    ]
    out = []
    for r in sorted(rows, key=lambda x: x.get(f"_{metric}", 0.0), reverse=True)[:n]:
        out.append({c: r.get(c, "") for c in cols})
    return out


def mean(values: Iterable[float]) -> float:
    vals = list(values)
    return sum(vals) / len(vals) if vals else 0.0


def aggregate_by(rows: List[Dict[str, str]], keys: List[str]) -> List[Dict[str, object]]:
    grouped: Dict[Tuple[str, ...], List[Dict[str, str]]] = defaultdict(list)
    for r in rows:
        grouped[tuple(r.get(k, "") for k in keys)].append(r)

    out: List[Dict[str, object]] = []
    for key_values, group in sorted(grouped.items()):
        row: Dict[str, object] = {k: v for k, v in zip(keys, key_values)}
        row["runs"] = len(group)
        region_counts = Counter(r.get("block_region", "unknown") for r in group)
        row["stable_runs"] = region_counts.get("stable", 0)
        row["degraded_runs"] = region_counts.get("degraded", 0)
        row["collapse_runs"] = region_counts.get("collapse", 0)
        for m in METRICS:
            row[f"avg_{m}"] = round(mean(r.get(f"_{m}", 0.0) for r in group), 10)
            row[f"max_{m}"] = round(max((r.get(f"_{m}", 0.0) for r in group), default=0.0), 10)
        out.append(row)
    return out


def region_counts_by_attack(rows: List[Dict[str, str]]) -> List[Dict[str, object]]:
    attacks = sorted(set(r.get("attack", "unknown") for r in rows))
    out = []
    for attack in attacks:
        c = Counter(r.get("block_region", "unknown") for r in rows if r.get("attack") == attack)
        out.append({
            "attack": attack,
            "stable": c.get("stable", 0),
            "degraded": c.get("degraded", 0),
            "collapse": c.get("collapse", 0),
            "total": sum(c.values()),
        })
    return out


def plot_bar(path: Path, labels: List[str], values: List[float], title: str, ylabel: str, rotate: bool = True) -> None:
    if plt is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(12, 6))
    ax.bar(labels, values)
    ax.set_title(title)
    ax.set_ylabel(ylabel)
    if rotate:
        ax.tick_params(axis="x", rotation=60)
        for tick in ax.get_xticklabels():
            tick.set_horizontalalignment("right")
    fig.tight_layout()
    fig.savefig(path, dpi=220)
    plt.close(fig)
    print(f"Wrote {path}")


def plot_grouped_region_counts(path: Path, counts: List[Dict[str, object]]) -> None:
    if plt is None:
        return
    labels = [str(r["attack"]) for r in counts]
    stable = [float(r["stable"]) for r in counts]
    degraded = [float(r["degraded"]) for r in counts]
    collapse = [float(r["collapse"]) for r in counts]
    x = list(range(len(labels)))
    width = 0.25
    fig, ax = plt.subplots(figsize=(9, 5))
    ax.bar([i - width for i in x], stable, width, label="stable")
    ax.bar(x, degraded, width, label="degraded")
    ax.bar([i + width for i in x], collapse, width, label="collapse")
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_title("Region counts by attack")
    ax.set_ylabel("Number of runs")
    ax.legend()
    fig.tight_layout()
    fig.savefig(path, dpi=220)
    plt.close(fig)
    print(f"Wrote {path}")


def plot_heatmap(rows: List[Dict[str, str]], attack: str, metric: str, path: Path) -> None:
    if plt is None:
        return
    subset = [r for r in rows if r.get("attack") == attack]
    bps_values = sorted({int(r.get("_bps", 0)) for r in subset})
    delay_values = sorted({int(r.get("_delay_ms", 0)) for r in subset})
    if not bps_values or not delay_values:
        return
    grid = []
    for bps in bps_values:
        row = []
        for delay in delay_values:
            matches = [r for r in subset if int(r.get("_bps", 0)) == bps and int(r.get("_delay_ms", 0)) == delay]
            row.append(mean(r.get(f"_{metric}", 0.0) for r in matches))
        grid.append(row)

    fig, ax = plt.subplots(figsize=(7, 5))
    im = ax.imshow(grid, aspect="auto")
    ax.set_title(f"{metric}\nattack={attack}")
    ax.set_xlabel("delay_ms")
    ax.set_ylabel("bps")
    ax.set_xticks(list(range(len(delay_values))))
    ax.set_xticklabels(delay_values)
    ax.set_yticks(list(range(len(bps_values))))
    ax.set_yticklabels(bps_values)
    for i, bps in enumerate(bps_values):
        for j, delay in enumerate(delay_values):
            ax.text(j, i, f"{grid[i][j]:.3g}", ha="center", va="center")
    fig.colorbar(im, ax=ax)
    fig.tight_layout()
    fig.savefig(path, dpi=220)
    plt.close(fig)
    print(f"Wrote {path}")


def write_summary(rows: List[Dict[str, str]], path: Path) -> None:
    region_counts = Counter(r.get("block_region", "unknown") for r in rows)
    by_attack_region = defaultdict(Counter)
    for r in rows:
        by_attack_region[r.get("attack", "unknown")][r.get("block_region", "unknown")] += 1

    top_gain = top_rows(rows, "final_adversarial_ordering_gain", 5)
    top_inv = top_rows(rows, "final_finality_inversion_rate", 5)
    top_reorder = top_rows(rows, "final_transaction_reorder_frequency", 5)

    lines = []
    lines.append("# Simulation Dataset Analysis Summary")
    lines.append("")
    lines.append(f"Runs analyzed: **{len(rows)}**")
    lines.append("")
    lines.append("## Region counts")
    lines.append("")
    for region, count in sorted(region_counts.items()):
        lines.append(f"- {region}: {count}")
    lines.append("")
    lines.append("## Region counts by attack")
    lines.append("")
    for attack, counts in sorted(by_attack_region.items()):
        lines.append(f"- {attack}: stable={counts.get('stable', 0)}, degraded={counts.get('degraded', 0)}, collapse={counts.get('collapse', 0)}")
    lines.append("")

    def add_table(title: str, table_rows: List[Dict[str, object]]) -> None:
        lines.append(f"## {title}")
        lines.append("")
        lines.append("| run | attack | bps | delay_ms | region | gain | reorder | inversion |")
        lines.append("|---|---:|---:|---:|---|---:|---:|---:|")
        for r in table_rows:
            lines.append(
                f"| {r.get('run_name','')} | {r.get('attack','')} | {r.get('bps','')} | {r.get('delay_ms','')} | {r.get('block_region','')} | "
                f"{r.get('final_adversarial_ordering_gain','')} | {r.get('final_transaction_reorder_frequency','')} | {r.get('final_finality_inversion_rate','')} |"
            )
        lines.append("")

    add_table("Top adversarial ordering gain", top_gain)
    add_table("Top finality inversion", top_inv)
    add_table("Top transaction reorder frequency", top_reorder)

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")
    print(f"Wrote {path}")


def main() -> None:
    global OUT_DIR, PLOTS_DIR
    import argparse

    parser = argparse.ArgumentParser(description="Analyze simulation_dataset_clean.csv and produce tables/plots.")
    parser.add_argument("--input", default=str(DEFAULT_INPUT), help="Path to simulation_dataset_clean.csv")
    parser.add_argument("--output-dir", default=str(OUT_DIR), help="Output analysis directory")
    args = parser.parse_args()

    OUT_DIR = Path(args.output_dir)
    PLOTS_DIR = OUT_DIR / "plots"
    rows = read_rows(Path(args.input))
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    PLOTS_DIR.mkdir(parents=True, exist_ok=True)

    common_top_fields = [
        "run_name", "attack", "bps", "delay_ms", "block_region", "stable_frames", "degraded_frames", "collapse_frames",
        "final_adversarial_ordering_gain", "final_transaction_reorder_frequency", "final_finality_inversion_rate",
        "final_fair_confirmation_latency_gap", "block_red_ratio", "block_dag_width"
    ]

    top_gain = top_rows(rows, "final_adversarial_ordering_gain", 10)
    top_inv = top_rows(rows, "final_finality_inversion_rate", 10)
    top_reorder = top_rows(rows, "final_transaction_reorder_frequency", 10)

    write_csv(OUT_DIR / "top_adversarial_ordering_gain.csv", top_gain, common_top_fields)
    write_csv(OUT_DIR / "top_finality_inversion.csv", top_inv, common_top_fields)
    write_csv(OUT_DIR / "top_transaction_reorder.csv", top_reorder, common_top_fields)

    region_counts = region_counts_by_attack(rows)
    write_csv(OUT_DIR / "region_counts_by_attack.csv", region_counts, ["attack", "stable", "degraded", "collapse", "total"])

    attack_agg = aggregate_by(rows, ["attack"])
    write_csv(OUT_DIR / "aggregate_by_attack.csv", attack_agg)

    attack_bps_delay_agg = aggregate_by(rows, ["attack", "bps", "delay_ms"])
    write_csv(OUT_DIR / "aggregate_by_attack_bps_delay.csv", attack_bps_delay_agg)

    write_summary(rows, OUT_DIR / "analysis_summary.md")

    if plt is None:
        print(f"matplotlib not available; skipped plots: {MATPLOTLIB_ERROR}")
        return

    plot_grouped_region_counts(PLOTS_DIR / "region_counts_by_attack.png", region_counts)
    plot_bar(
        PLOTS_DIR / "top_adversarial_ordering_gain.png",
        [r["run_name"] for r in top_gain],
        [parse_float(str(r["final_adversarial_ordering_gain"])) for r in top_gain],
        "Top adversarial ordering gain",
        "final_adversarial_ordering_gain",
    )
    plot_bar(
        PLOTS_DIR / "top_finality_inversion.png",
        [r["run_name"] for r in top_inv],
        [parse_float(str(r["final_finality_inversion_rate"])) for r in top_inv],
        "Top finality inversion rate",
        "final_finality_inversion_rate",
    )
    plot_bar(
        PLOTS_DIR / "top_transaction_reorder.png",
        [r["run_name"] for r in top_reorder],
        [parse_float(str(r["final_transaction_reorder_frequency"])) for r in top_reorder],
        "Top transaction reorder frequency",
        "final_transaction_reorder_frequency",
    )

    for attack in sorted(set(r.get("attack", "unknown") for r in rows)):
        safe_attack = attack.replace("/", "_")
        for metric in ["final_adversarial_ordering_gain", "final_finality_inversion_rate", "final_transaction_reorder_frequency", "collapse_frames"]:
            plot_heatmap(rows, attack, metric, PLOTS_DIR / f"heatmap_{safe_attack}_{metric}.png")

    print("Analysis complete.")


if __name__ == "__main__":
    main()
