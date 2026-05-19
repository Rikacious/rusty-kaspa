# Final Assets

Generated: 2026-05-19T15:51:08+00:00

This folder packages final outputs for the Rusty Kaspa adversarial ordering experiment.

## Folders

| Folder | Contents |
|---|---|
| `dataset/` | Clean/raw datasets plus dataset README. |
| `tables/` | CSV tables and Markdown report tables. |
| `plots/` | Main analysis plots for report/PPT. |
| `dag_figures/` | Selected DAG/region visualizer images, if available. |
| `summaries/` | Generated analysis and results summaries. |

## Start here

1. Read `results_summary.md`.
2. Use `plots/` for report/PPT figures.
3. Use `tables/report_tables.md` for result tables.
4. Use `dataset/simulation_dataset_clean.csv` as the main clean dataset.

## Reproduce packaging

```bash
./adversarial_runs/final_assets/reproduce_assets.sh
```

Copied files are listed in `manifest.csv`.