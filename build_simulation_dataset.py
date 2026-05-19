#!/usr/bin/env python3
"""Aggregate Rusty-Kaspa simulation outputs into analysis datasets.

Creates:
  adversarial_runs/dataset/simulation_dataset.csv
  adversarial_runs/dataset/tx_frame_metrics_dataset.csv
  adversarial_runs/dataset/block_frame_metrics_dataset.csv
  adversarial_runs/dataset/simulation_dataset.xlsx   (if openpyxl is installed)
"""
from __future__ import annotations

import csv
import json
import math
import re
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

ROOT = Path('.')
DATASET_DIR = ROOT / 'adversarial_runs' / 'dataset'
METRICS_TX_DIR = ROOT / 'adversarial_runs' / 'metrics_tx'
METRICS_TIMELINE_DIR = ROOT / 'adversarial_runs' / 'metrics_timeline'
METRICS_DIR = ROOT / 'adversarial_runs' / 'metrics'
CSV_DIR = ROOT / 'dag_reconstruction' / 'csv'


def safe_float(value: Any) -> Optional[float]:
    if value is None or value == '':
        return None
    try:
        x = float(value)
    except Exception:
        return None
    if math.isfinite(x):
        return x
    return None


def safe_int(value: Any) -> Optional[int]:
    if value is None or value == '':
        return None
    try:
        return int(float(value))
    except Exception:
        return None


def read_json(path: Path) -> Dict[str, Any]:
    try:
        return json.loads(path.read_text())
    except Exception:
        return {}


def read_csv_rows(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        return []
    with path.open(newline='') as f:
        return list(csv.DictReader(f))


def count_csv_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open(newline='') as f:
        return max(0, sum(1 for _ in f) - 1)


def parse_run_name(run: str) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        'run_name': run,
        'attack': '',
        'alpha': '',
        'bps': '',
        'delay_ms': '',
        'delay_seconds': '',
    }

    if run.startswith('baseline'):
        out['attack'] = 'none'
        out['alpha'] = 0.0
    elif run.startswith('withhold'):
        out['attack'] = 'withhold'
        out['alpha'] = 0.3
    elif run.startswith('burst'):
        out['attack'] = 'burst'
        out['alpha'] = 0.3

    m = re.search(r'bps(\d+)', run)
    if m:
        out['bps'] = int(m.group(1))

    m = re.search(r'_(\d+)ms(?:_|$)', run)
    if m:
        out['delay_ms'] = int(m.group(1))
        out['delay_seconds'] = int(m.group(1)) / 1000.0

    m = re.search(r'alpha(\d+)', run)
    if m:
        out['alpha'] = int(m.group(1)) / 100.0

    return out


def read_manifest() -> Dict[str, Dict[str, str]]:
    manifest_path = DATASET_DIR / 'simulation_manifest.csv'
    rows = read_csv_rows(manifest_path)
    latest: Dict[str, Dict[str, str]] = {}
    for r in rows:
        if r.get('run_name'):
            latest[r['run_name']] = r
    return latest


def last_row(path: Path) -> Dict[str, str]:
    rows = read_csv_rows(path)
    return rows[-1] if rows else {}


def region_counts(path: Path) -> Dict[str, int]:
    counts = {'stable_frames': 0, 'degraded_frames': 0, 'collapse_frames': 0}
    for r in read_csv_rows(path):
        region = (r.get('region') or '').lower()
        if region == 'stable':
            counts['stable_frames'] += 1
        elif region == 'degraded':
            counts['degraded_frames'] += 1
        elif region == 'collapse':
            counts['collapse_frames'] += 1
    return counts


def count_events(path: Path) -> Dict[str, int]:
    out = {
        'attack_events_total': 0,
        'withheld_block_created': 0,
        'withheld_block_released': 0,
        'burst_release_events': 0,
    }
    for r in read_csv_rows(path):
        out['attack_events_total'] += 1
        event = (r.get('event_type') or r.get('kind') or r.get('event') or '').lower()
        if 'withheld' in event and 'created' in event:
            out['withheld_block_created'] += 1
        if 'released' in event and 'burst' not in event:
            out['withheld_block_released'] += 1
        if 'burst' in event:
            out['burst_release_events'] += 1
    return out


def collect_run_names() -> List[str]:
    names = set()
    for p in METRICS_TX_DIR.glob('*_tx_full_summary.json'):
        names.add(p.name.removesuffix('_tx_full_summary.json'))
    for p in METRICS_DIR.glob('*_ordering_metrics.csv'):
        names.add(p.name.removesuffix('_ordering_metrics.csv'))
    for p in CSV_DIR.glob('*_mined_blocks.csv'):
        names.add(p.name.removesuffix('_mined_blocks.csv'))
    return sorted(names)


def build_summary_dataset() -> List[Dict[str, Any]]:
    manifest = read_manifest()
    rows: List[Dict[str, Any]] = []

    for run in collect_run_names():
        base = parse_run_name(run)
        if run in manifest:
            for k, v in manifest[run].items():
                if v != '':
                    base[k] = v

        tx_summary_path = METRICS_TX_DIR / f'{run}_tx_full_summary.json'
        tx_summary = read_json(tx_summary_path)

        tx_metrics_path = METRICS_TX_DIR / f'{run}_tx_full_metrics.csv'
        tx_final = last_row(tx_metrics_path)

        block_timeline_path = METRICS_TIMELINE_DIR / f'{run}_mined_ordering_metrics_timeline.csv'
        if not block_timeline_path.exists():
            block_timeline_path = METRICS_TIMELINE_DIR / f'{run}_ordering_metrics_timeline.csv'
        block_final = last_row(block_timeline_path)

        block_snapshot_path = METRICS_DIR / f'{run}_ordering_metrics.csv'
        block_snapshot_final = last_row(block_snapshot_path)

        attack_events_path = CSV_DIR / f'{run}_attack_events.csv'
        mined_blocks_path = CSV_DIR / f'{run}_mined_blocks.csv'
        lifecycle_path = CSV_DIR / f'{run}_tx_lifecycle.csv'
        snapshots_path = CSV_DIR / f'{run}_public_dag_tx_order_snapshots.csv'
        public_dag_path = CSV_DIR / f'{run}_public_dag.csv'

        row: Dict[str, Any] = {}
        row.update(base)
        row.update({
            'tx_summary_exists': tx_summary_path.exists(),
            'tx_metrics_exists': tx_metrics_path.exists(),
            'block_timeline_exists': block_timeline_path.exists(),
            'mined_blocks_rows': count_csv_rows(mined_blocks_path),
            'tx_lifecycle_rows': count_csv_rows(lifecycle_path),
            'tx_snapshot_rows': count_csv_rows(snapshots_path),
            'public_dag_rows': count_csv_rows(public_dag_path),
        })

        # Transaction-level summary fields.
        for key in [
            'transactions', 'honest_transactions', 'adversarial_transactions', 'frames',
            'avg_transaction_reorder_frequency', 'max_transaction_reorder_frequency', 'final_transaction_reorder_frequency',
            'avg_finality_inversion_rate', 'max_finality_inversion_rate', 'final_finality_inversion_rate',
            'avg_ordering_drift_under_withholding', 'max_ordering_drift_under_withholding', 'final_ordering_drift_under_withholding',
            'avg_adversarial_ordering_gain', 'max_adversarial_ordering_gain', 'final_adversarial_ordering_gain',
            'final_fair_confirmation_latency_gap', 'final_p95_fair_confirmation_latency_gap',
        ]:
            row[key] = tx_summary.get(key, '')

        # Final tx frame fields.
        for key in [
            'visible_transactions', 'finalized_transactions', 'release_events_seen', 'release_delta',
            'avg_confirmation_latency_honest', 'avg_confirmation_latency_adversarial',
            'fair_confirmation_latency_gap', 'p95_confirmation_latency_honest', 'p95_confirmation_latency_adversarial',
            'p95_fair_confirmation_latency_gap', 'adversarial_overtake_pairs', 'eligible_honest_adversarial_pairs',
        ]:
            row[f'final_{key}'] = tx_final.get(key, '')

        # Block/topology final fields.
        source_block = block_final or block_snapshot_final
        for key in [
            'total_blocks', 'dag_width', 'tips_count', 'red_blocks', 'blue_blocks', 'adversarial_blocks',
            'red_ratio', 'blue_ratio', 'adversarial_ratio', 'region', 'region_reason',
        ]:
            row[f'block_{key}'] = source_block.get(key, '')

        row.update(region_counts(block_timeline_path))
        row.update(count_events(attack_events_path))
        rows.append(row)

    return rows


def write_csv(path: Path, rows: List[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text('')
        return
    fieldnames: List[str] = []
    for row in rows:
        for k in row.keys():
            if k not in fieldnames:
                fieldnames.append(k)
    with path.open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def add_run_name_to_rows(path: Path, run: str) -> List[Dict[str, str]]:
    rows = read_csv_rows(path)
    for r in rows:
        r.setdefault('run_name', run)
        if r.get('run_name') != run:
            r['source_run_name'] = r.get('run_name', '')
            r['run_name'] = run
    return rows


def build_frame_datasets() -> None:
    tx_rows: List[Dict[str, str]] = []
    for p in sorted(METRICS_TX_DIR.glob('*_tx_full_metrics.csv')):
        run = p.name.removesuffix('_tx_full_metrics.csv')
        meta = parse_run_name(run)
        for r in add_run_name_to_rows(p, run):
            r.update({k: str(v) for k, v in meta.items() if k != 'run_name'})
            tx_rows.append(r)
    write_csv(DATASET_DIR / 'tx_frame_metrics_dataset.csv', tx_rows)

    block_rows: List[Dict[str, str]] = []
    for p in sorted(METRICS_TIMELINE_DIR.glob('*_ordering_metrics_timeline.csv')):
        run = p.name.removesuffix('_ordering_metrics_timeline.csv').removesuffix('_mined')
        meta = parse_run_name(run)
        for r in add_run_name_to_rows(p, run):
            r.update({k: str(v) for k, v in meta.items() if k != 'run_name'})
            block_rows.append(r)
    write_csv(DATASET_DIR / 'block_frame_metrics_dataset.csv', block_rows)


def write_excel(summary_rows: List[Dict[str, Any]]) -> None:
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment
        from openpyxl.utils import get_column_letter
    except Exception:
        print('openpyxl not installed; skipped .xlsx. CSV files were still created.')
        print('Install if needed: python3 -m pip install --user openpyxl')
        return

    wb = Workbook()
    ws = wb.active
    ws.title = 'Run Summary'

    def write_sheet(sheet, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            sheet.append(['No data'])
            return
        headers: List[str] = []
        for row in rows:
            for k in row.keys():
                if k not in headers:
                    headers.append(k)
        sheet.append(headers)
        for row in rows:
            sheet.append([row.get(h, '') for h in headers])
        for cell in sheet[1]:
            cell.font = Font(bold=True, color='FFFFFF')
            cell.fill = PatternFill('solid', fgColor='1F4E78')
            cell.alignment = Alignment(horizontal='center')
        sheet.freeze_panes = 'A2'
        sheet.auto_filter.ref = sheet.dimensions
        for idx, h in enumerate(headers, start=1):
            width = min(max(len(str(h)) + 2, 10), 32)
            sheet.column_dimensions[get_column_letter(idx)].width = width

    write_sheet(ws, summary_rows)

    for title, path in [
        ('TX Frames', DATASET_DIR / 'tx_frame_metrics_dataset.csv'),
        ('Block Frames', DATASET_DIR / 'block_frame_metrics_dataset.csv'),
    ]:
        sheet = wb.create_sheet(title)
        write_sheet(sheet, read_csv_rows(path))

    dashboard = wb.create_sheet('Dashboard', 0)
    dashboard['A1'] = 'Rusty-Kaspa Simulation Dataset'
    dashboard['A1'].font = Font(bold=True, size=16)
    dashboard['A3'] = 'Runs'
    dashboard['B3'] = len(summary_rows)
    dashboard['A4'] = 'Total transactions'
    dashboard['B4'] = sum(safe_int(r.get('transactions')) or 0 for r in summary_rows)
    dashboard['A5'] = 'Max adversarial ordering gain'
    vals = [safe_float(r.get('max_adversarial_ordering_gain')) for r in summary_rows]
    dashboard['B5'] = max([v for v in vals if v is not None], default=0)
    dashboard['A6'] = 'Collapse runs'
    dashboard['B6'] = sum(1 for r in summary_rows if str(r.get('block_region','')).lower() == 'collapse' or (safe_int(r.get('collapse_frames')) or 0) > 0)
    for c in ['A3','A4','A5','A6']:
        dashboard[c].font = Font(bold=True)
    dashboard.column_dimensions['A'].width = 32
    dashboard.column_dimensions['B'].width = 18

    out = DATASET_DIR / 'simulation_dataset.xlsx'
    wb.save(out)
    print(f'Wrote {out}')


def main() -> None:
    DATASET_DIR.mkdir(parents=True, exist_ok=True)
    summary_rows = build_summary_dataset()
    write_csv(DATASET_DIR / 'simulation_dataset.csv', summary_rows)
    build_frame_datasets()
    write_excel(summary_rows)
    print(f'Wrote {DATASET_DIR / "simulation_dataset.csv"}')
    print(f'Wrote {DATASET_DIR / "tx_frame_metrics_dataset.csv"}')
    print(f'Wrote {DATASET_DIR / "block_frame_metrics_dataset.csv"}')
    print(f'Runs in summary: {len(summary_rows)}')


if __name__ == '__main__':
    main()
