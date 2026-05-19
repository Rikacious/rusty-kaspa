#!/usr/bin/env python3
from __future__ import annotations

import csv, json, shutil
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path('.')
DATASET_DIR = ROOT / 'adversarial_runs' / 'dataset'
ANALYSIS_DIR = ROOT / 'adversarial_runs' / 'analysis'
PLOTS_DIR = ANALYSIS_DIR / 'plots'
FIGURES_DIR = ROOT / 'adversarial_runs' / 'figures'
FINAL_DIR = ROOT / 'adversarial_runs' / 'final_assets'
FINAL_DATASET_DIR = FINAL_DIR / 'dataset'
FINAL_PLOTS_DIR = FINAL_DIR / 'plots'
FINAL_TABLES_DIR = FINAL_DIR / 'tables'
FINAL_SUMMARIES_DIR = FINAL_DIR / 'summaries'
FINAL_DAG_DIR = FINAL_DIR / 'dag_figures'

SELECTED_PLOTS = [
    'region_counts_by_attack.png',
    'top_adversarial_ordering_gain.png',
    'top_finality_inversion.png',
    'top_transaction_reorder.png',
    'heatmap_burst_final_adversarial_ordering_gain.png',
    'heatmap_withhold_collapse_frames.png',
    'heatmap_burst_final_finality_inversion_rate.png',
    'heatmap_withhold_final_transaction_reorder_frequency.png',
    'heatmap_none_final_finality_inversion_rate.png',
]
SELECTED_TABLES = [
    'top_adversarial_ordering_gain.csv',
    'top_finality_inversion.csv',
    'top_transaction_reorder.csv',
    'region_counts_by_attack.csv',
    'aggregate_by_attack.csv',
    'aggregate_by_attack_bps_delay.csv',
]
SELECTED_DATASETS = [
    'simulation_dataset_clean.csv',
    'simulation_dataset.csv',
    'simulation_dataset.xlsx',
    'tx_frame_metrics_dataset.csv',
    'block_frame_metrics_dataset.csv',
]

def read_csv(path: Path):
    if not path.exists():
        return []
    with path.open(newline='') as f:
        return list(csv.DictReader(f))

def to_float(v, default=0.0):
    try:
        if v is None or v == '':
            return default
        return float(v)
    except Exception:
        return default

def fmt_num(v, digits=6):
    try:
        x = float(v)
    except Exception:
        return ''
    if x == 0:
        return '0'
    if abs(x) >= 1:
        return f'{x:.4f}'
    return f'{x:.{digits}g}'

def ensure_dirs():
    for d in [FINAL_DIR, FINAL_DATASET_DIR, FINAL_PLOTS_DIR, FINAL_TABLES_DIR, FINAL_SUMMARIES_DIR, FINAL_DAG_DIR]:
        d.mkdir(parents=True, exist_ok=True)

def copy_if_exists(src: Path, dst: Path, copied, missing):
    if src.exists():
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        copied.append((str(src), str(dst)))
    else:
        missing.append(str(src))

def markdown_table(rows, columns, max_rows=10):
    rows = rows[:max_rows]
    header = '| ' + ' | '.join(label for _, label in columns) + ' |'
    sep = '| ' + ' | '.join('---' for _ in columns) + ' |'
    lines = [header, sep]
    for r in rows:
        vals = []
        for key, _ in columns:
            v = r.get(key, '')
            if key.startswith('final_') or key.startswith('avg_') or key.startswith('max_'):
                v = fmt_num(v)
            vals.append(str(v))
        lines.append('| ' + ' | '.join(vals) + ' |')
    return '\n'.join(lines)

def summarize(rows):
    region_counts = Counter(r.get('block_region', 'unknown') for r in rows)
    by_attack = defaultdict(Counter)
    for r in rows:
        by_attack[r.get('attack', 'unknown')][r.get('block_region', 'unknown')] += 1
    top_gain = sorted(rows, key=lambda r: to_float(r.get('final_adversarial_ordering_gain')), reverse=True)
    top_inv = sorted(rows, key=lambda r: to_float(r.get('final_finality_inversion_rate')), reverse=True)
    top_reorder = sorted(rows, key=lambda r: to_float(r.get('final_transaction_reorder_frequency')), reverse=True)
    return region_counts, by_attack, top_gain, top_inv, top_reorder

def write_dataset_readme(rows):
    region_counts, by_attack, *_ = summarize(rows)
    lines = []
    lines += ['# Dataset README', '', f'Generated: {datetime.now(timezone.utc).isoformat(timespec="seconds")}', '']
    lines += ['## Main files', '', '| File | Purpose |', '|---|---|']
    lines += ['| `simulation_dataset_clean.csv` | Clean 36-run matrix used for report analysis. |']
    lines += ['| `simulation_dataset.csv` | Raw master summary, including older/test runs. |']
    lines += ['| `simulation_dataset.xlsx` | Excel version of the master summary if available. |']
    lines += ['| `tx_frame_metrics_dataset.csv` | Per-frame transaction ordering metrics. |']
    lines += ['| `block_frame_metrics_dataset.csv` | Per-frame block/DAG topology metrics. |', '']
    lines += ['## Clean matrix', '', f'The clean dataset contains **{len(rows)}** runs:', '']
    lines += ['- attacks: `none`, `burst`, `withhold`', '- BPS values: `1`, `10`, `50`, `74`', '- delay values: `20ms`, `100ms`, `500ms`', '- transactions per block: `50`', '- target blocks: `500`', '- transaction-order frame step: `25`', '- finality depth: `20`', '']
    lines += ['## Important columns', '', '| Column | Meaning |', '|---|---|']
    for col, meaning in [
        ('block_region','Final DAG/topology region: stable, degraded, or collapse.'),
        ('stable_frames, degraded_frames, collapse_frames','Timeline region counts for the run.'),
        ('final_adversarial_ordering_gain','Final transaction-level adversarial ordering advantage.'),
        ('final_transaction_reorder_frequency','Final transaction reorder frequency.'),
        ('final_finality_inversion_rate','Finality inversion rate.'),
        ('final_fair_confirmation_latency_gap','Honest minus adversarial confirmation latency.'),
        ('block_dag_width, block_red_ratio, block_blue_ratio','Final block/DAG topology indicators.'),
        ('withheld_block_created, withheld_block_released, burst_release_events','Attack event counters.'),
    ]:
        lines.append(f'| `{col}` | {meaning} |')
    lines += ['', '## Region counts', '', '```json', json.dumps(dict(region_counts), indent=2), '```', '', '## Region counts by attack', '', '```json', json.dumps({k: dict(v) for k, v in by_attack.items()}, indent=2), '```']
    (FINAL_DATASET_DIR / 'README_dataset.md').write_text('\n'.join(lines))

def write_report_tables(rows):
    _, _, top_gain, top_inv, top_reorder = summarize(rows)
    cols = [
        ('run_name', 'Run'), ('attack', 'Attack'), ('bps', 'BPS'), ('delay_ms', 'Delay ms'), ('block_region', 'Region'),
        ('final_adversarial_ordering_gain', 'Gain'), ('final_transaction_reorder_frequency', 'Reorder'), ('final_finality_inversion_rate', 'Inversion'),
    ]
    text = '\n\n'.join([
        '# Report Tables\n',
        f'Generated: {datetime.now(timezone.utc).isoformat(timespec="seconds")}',
        '## Top adversarial ordering gain\n\n' + markdown_table(top_gain, cols, 10),
        '## Top finality inversion\n\n' + markdown_table(top_inv, cols, 10),
        '## Top transaction reorder frequency\n\n' + markdown_table(top_reorder, cols, 10),
    ])
    (FINAL_TABLES_DIR / 'report_tables.md').write_text(text)

def write_results_summary(rows):
    region_counts, by_attack, top_gain, top_inv, top_reorder = summarize(rows)
    tg = top_gain[0] if top_gain else {}
    ti = top_inv[0] if top_inv else {}
    tr = top_reorder[0] if top_reorder else {}
    attack_lines = []
    for attack in ['none', 'burst', 'withhold']:
        c = by_attack.get(attack, Counter())
        attack_lines.append(f'- `{attack}`: stable={c.get("stable",0)}, degraded={c.get("degraded",0)}, collapse={c.get("collapse",0)}')
    lines = []
    lines += ['# Results Summary', '', f'Generated: {datetime.now(timezone.utc).isoformat(timespec="seconds")}', '']
    lines += ['## Dataset', '', f'The clean experiment matrix contains **{len(rows)}** runs across three attack classes (`none`, `burst`, `withhold`), four block-rate settings (`1`, `10`, `50`, `74` BPS), and three propagation-delay settings (`20ms`, `100ms`, `500ms`).', '']
    lines += ['## Region counts', '', 'Overall region distribution:', '', f'- stable: {region_counts.get("stable",0)}', f'- degraded: {region_counts.get("degraded",0)}', f'- collapse: {region_counts.get("collapse",0)}', '', 'By attack:', '', *attack_lines, '']
    lines += ['## Key findings', '', '1. **Withholding is the strongest topology-level attack.** All 12 withholding configurations entered the collapse region in the clean matrix.', '2. **Burst release is the strongest transaction-ordering attack.** The largest final adversarial ordering gains appear in burst runs.', '3. **High BPS and high delay can create finality instability even without attacks.** Baseline runs appear among the worst finality-inversion cases.', '4. **Ordering gain and finality inversion are distinct failure modes.** Degraded runs can show very high adversarial ordering gain, while collapse/high-delay runs tend to show stronger reorder/finality instability.', '']
    def worst_block(title, r):
        return [f'### {title}', '', f'- run: `{r.get("run_name", "")}`', f'- attack: `{r.get("attack", "")}`', f'- BPS: `{r.get("bps", "")}`', f'- delay_ms: `{r.get("delay_ms", "")}`', f'- region: `{r.get("block_region", "")}`', f'- final_adversarial_ordering_gain: `{r.get("final_adversarial_ordering_gain", "")}`', f'- final_transaction_reorder_frequency: `{r.get("final_transaction_reorder_frequency", "")}`', f'- final_finality_inversion_rate: `{r.get("final_finality_inversion_rate", "")}`', '']
    lines += ['## Worst cases', ''] + worst_block('Highest adversarial ordering gain', tg) + worst_block('Highest finality inversion', ti) + worst_block('Highest transaction reorder frequency', tr)
    lines += ['## Report-ready paragraph', '', 'Across the clean 36-run dataset, topology-level collapse and transaction-level ordering unfairness appear as related but distinct failure modes. Withholding is the most destructive topology-level attack: all 12 withholding configurations entered the collapse region. Burst release, however, produced the highest adversarial ordering gains, with the strongest case occurring in a degraded region rather than a collapse region. Finality inversion was not exclusively adversarial: high-BPS baseline runs also produced elevated inversion, showing that throughput and propagation conditions alone can destabilize ordering. Collapse-region runs, especially under higher delay, consistently produced the strongest reorder and finality-risk signals.', '', '## Recommended plots', '', '1. `plots/region_counts_by_attack.png`', '2. `plots/top_adversarial_ordering_gain.png`', '3. `plots/top_finality_inversion.png`', '4. `plots/top_transaction_reorder.png`', '5. `plots/heatmap_burst_final_adversarial_ordering_gain.png`', '6. `plots/heatmap_withhold_collapse_frames.png`']
    text = '\n'.join(lines)
    (FINAL_SUMMARIES_DIR / 'results_summary.md').write_text(text)
    (FINAL_DIR / 'results_summary.md').write_text(text)

def write_reproduce_script():
    lines = ['#!/usr/bin/env bash', 'set -euo pipefail', '', 'python3 build_simulation_dataset.py', 'python3 analyze_simulation_dataset.py', 'python3 package_final_assets.py', '', 'echo "Done. See adversarial_runs/final_assets/"']
    p = FINAL_DIR / 'reproduce_assets.sh'
    p.write_text('\n'.join(lines) + '\n')
    p.chmod(0o755)

def copy_dag_figures(copied, missing):
    for folder in [FIGURES_DIR / 'regions_examples', FIGURES_DIR / 'regions_test', FIGURES_DIR / 'regions_dark']:
        if folder.exists():
            for src in sorted(folder.glob('*.png')):
                copy_if_exists(src, FINAL_DAG_DIR / src.name, copied, missing)

def main():
    ensure_dirs()
    copied, missing = [], []
    for name in SELECTED_DATASETS:
        copy_if_exists(DATASET_DIR / name, FINAL_DATASET_DIR / name, copied, missing)
    for name in SELECTED_TABLES:
        copy_if_exists(ANALYSIS_DIR / name, FINAL_TABLES_DIR / name, copied, missing)
    copy_if_exists(ANALYSIS_DIR / 'analysis_summary.md', FINAL_SUMMARIES_DIR / 'analysis_summary.md', copied, missing)
    for name in SELECTED_PLOTS:
        copy_if_exists(PLOTS_DIR / name, FINAL_PLOTS_DIR / name, copied, missing)
    copy_dag_figures(copied, missing)
    rows = read_csv(DATASET_DIR / 'simulation_dataset_clean.csv')
    if rows:
        write_dataset_readme(rows)
        write_report_tables(rows)
        write_results_summary(rows)
    else:
        (FINAL_SUMMARIES_DIR / 'results_summary.md').write_text('No clean dataset found.\n')
    write_reproduce_script()
    with (FINAL_DIR / 'manifest.csv').open('w', newline='') as f:
        w = csv.writer(f); w.writerow(['source', 'destination']); w.writerows(copied)
    readme_lines = ['# Final Assets', '', f'Generated: {datetime.now(timezone.utc).isoformat(timespec="seconds")}', '', 'This folder packages final outputs for the Rusty Kaspa adversarial ordering experiment.', '', '## Folders', '', '| Folder | Contents |', '|---|---|', '| `dataset/` | Clean/raw datasets plus dataset README. |', '| `tables/` | CSV tables and Markdown report tables. |', '| `plots/` | Main analysis plots for report/PPT. |', '| `dag_figures/` | Selected DAG/region visualizer images, if available. |', '| `summaries/` | Generated analysis and results summaries. |', '', '## Start here', '', '1. Read `results_summary.md`.', '2. Use `plots/` for report/PPT figures.', '3. Use `tables/report_tables.md` for result tables.', '4. Use `dataset/simulation_dataset_clean.csv` as the main clean dataset.', '', '## Reproduce packaging', '', '```bash', './adversarial_runs/final_assets/reproduce_assets.sh', '```', '', 'Copied files are listed in `manifest.csv`.']
    (FINAL_DIR / 'README.md').write_text('\n'.join(readme_lines))
    print(f'Final assets written to: {FINAL_DIR}')
    print(f'Copied files: {len(copied)}')
    if missing:
        print('Missing optional files:')
        for m in missing:
            print(f'  {m}')

if __name__ == '__main__':
    main()
