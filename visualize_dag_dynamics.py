#!/usr/bin/env python3

import re
import glob
import argparse
from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt


LINE_RE = re.compile(
    r"^(?P<file>[^:]+):"
    r"(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+\+\d{2}:\d{2})"
    r".*?\[Average stats of generated DAG\]\s*"
    r"blues:\s*(?P<blues>[0-9.]+),\s*"
    r"reds:\s*(?P<reds>[0-9.]+),\s*"
    r"parents:\s*(?P<parents>[0-9.]+),\s*"
    r"txs:\s*(?P<txs>[0-9.]+)"
)


def infer_k(filename):
    m = re.search(r"k(\d+)", filename)
    return int(m.group(1)) if m else None


def infer_bps(filename):
    m = re.search(r"bps(\d+)", filename)
    return int(m.group(1)) if m else None


def infer_delay(filename):
    m = re.search(r"delay(\d+)ms", filename)
    return int(m.group(1)) if m else None


def infer_attack(filename):
    name = filename.lower()
    if "withhold" in name:
        return "withhold"
    if "burst" in name:
        return "burst"
    if "baseline" in name:
        return "baseline"
    return "unknown"


def parse_logs(pattern):
    rows = []

    for path in glob.glob(pattern):
        path_obj = Path(path)
        filename = path_obj.name

        with open(path, "r", errors="ignore") as f:
            for line in f:
                candidate = f"{filename}:{line.strip()}"
                m = LINE_RE.search(candidate)

                if not m:
                    continue

                rows.append({
                    "file": filename,
                    "attack": infer_attack(filename),
                    "k": infer_k(filename),
                    "bps": infer_bps(filename),
                    "delay_ms": infer_delay(filename),
                    "timestamp": pd.to_datetime(m.group("timestamp"), utc=True),
                    "avg_blues": float(m.group("blues")),
                    "avg_reds": float(m.group("reds")),
                    "avg_parents": float(m.group("parents")),
                    "avg_txs": float(m.group("txs")),
                })

    df = pd.DataFrame(rows)

    if df.empty:
        raise SystemExit("No '[Average stats of generated DAG]' lines found.")

    df = df.sort_values(["file", "timestamp"])

    df["elapsed_seconds"] = (
        df.groupby("file")["timestamp"]
        .transform(lambda s: (s - s.min()).dt.total_seconds())
    )

    df["red_ratio"] = df["avg_reds"] / (df["avg_blues"] + df["avg_reds"])
    df["blue_red_total"] = df["avg_blues"] + df["avg_reds"]

    return df


def plot_one_file(df_file, out_dir):
    name = df_file["file"].iloc[0].replace(".log", "")

    metrics = [
        ("avg_blues", "Average Blue Blocks"),
        ("avg_reds", "Average Red Blocks"),
        ("avg_parents", "Average Parent Count"),
        ("avg_txs", "Average Transactions"),
        ("red_ratio", "Red Ratio"),
    ]

    for col, title in metrics:
        plt.figure(figsize=(10, 6))
        plt.plot(df_file["elapsed_seconds"], df_file[col], marker="o")
        plt.xlabel("Elapsed time inside log file (seconds)")
        plt.ylabel(title)
        plt.title(f"{title} over time\n{name}")
        plt.grid(True)
        plt.tight_layout()

        out = Path(out_dir) / f"{name}_{col}.png"
        plt.savefig(out, dpi=200)
        plt.close()

        print(f"Wrote {out}")


def plot_combined_by_attack(df, out_dir):
    metrics = [
        ("avg_blues", "Average Blue Blocks"),
        ("avg_reds", "Average Red Blocks"),
        ("avg_parents", "Average Parent Count"),
        ("avg_txs", "Average Transactions"),
        ("red_ratio", "Red Ratio"),
    ]

    grouped = (
        df.groupby(["attack", "bps", "delay_ms"], dropna=False)
        .agg({
            "avg_blues": "mean",
            "avg_reds": "mean",
            "avg_parents": "mean",
            "avg_txs": "mean",
            "red_ratio": "mean",
        })
        .reset_index()
    )

    for col, title in metrics:
        for bps, bps_df in grouped.groupby("bps"):
            plt.figure(figsize=(11, 7))

            for attack, attack_df in bps_df.groupby("attack"):
                attack_df = attack_df.sort_values("delay_ms")
                plt.plot(
                    attack_df["delay_ms"],
                    attack_df[col],
                    marker="o",
                    label=attack
                )

            plt.xlabel("Delay (ms)")
            plt.ylabel(title)
            plt.title(f"{title} vs delay, BPS={bps}")
            plt.grid(True)
            plt.legend()
            plt.tight_layout()

            out = Path(out_dir) / f"attack_comparison_bps{bps}_{col}_vs_delay.png"
            plt.savefig(out, dpi=200)
            plt.close()

            print(f"Wrote {out}")


def plot_combined_time_series(df, out_dir):
    metrics = [
        ("avg_blues", "Average Blue Blocks"),
        ("avg_reds", "Average Red Blocks"),
        ("avg_parents", "Average Parent Count"),
        ("avg_txs", "Average Transactions"),
        ("red_ratio", "Red Ratio"),
    ]

    for col, title in metrics:
        plt.figure(figsize=(14, 8))

        for filename, group in df.groupby("file"):
            group = group.sort_values("elapsed_seconds")
            plt.plot(
                group["elapsed_seconds"],
                group[col],
                marker="o",
                label=filename.replace(".log", "")
            )

        plt.xlabel("Elapsed time inside log file (seconds)")
        plt.ylabel(title)
        plt.title(f"{title} comparison across runs")
        plt.grid(True)
        plt.legend(fontsize=6)
        plt.tight_layout()

        out = Path(out_dir) / f"combined_time_series_{col}.png"
        plt.savefig(out, dpi=200)
        plt.close()

        print(f"Wrote {out}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--pattern", default="*.log", help="Input log glob pattern")
    parser.add_argument("--out-dir", default="dag_dynamics_plots")
    args = parser.parse_args()

    Path(args.out_dir).mkdir(parents=True, exist_ok=True)

    df = parse_logs(args.pattern)

    csv_path = Path(args.out_dir) / "dag_dynamics_metrics.csv"
    xlsx_path = Path(args.out_dir) / "dag_dynamics_metrics.xlsx"

    df.to_csv(csv_path, index=False)

    # Excel cannot write timezone-aware datetime columns.
    df_excel = df.copy()
    if "timestamp" in df_excel.columns:
        df_excel["timestamp"] = df_excel["timestamp"].dt.tz_convert(None)

    df_excel.to_excel(xlsx_path, index=False)

    print(f"Wrote {csv_path}")
    print(f"Wrote {xlsx_path}")
    print(f"Parsed {len(df)} DAG-dynamics rows from {df['file'].nunique()} log files")

    for _, group in df.groupby("file"):
        plot_one_file(group, args.out_dir)

    plot_combined_time_series(df, args.out_dir)
    plot_combined_by_attack(df, args.out_dir)


if __name__ == "__main__":
    main()
