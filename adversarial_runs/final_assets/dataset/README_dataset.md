# Dataset README

Generated: 2026-05-19T15:51:08+00:00

## Main files

| File | Purpose |
|---|---|
| `simulation_dataset_clean.csv` | Clean 36-run matrix used for report analysis. |
| `simulation_dataset.csv` | Raw master summary, including older/test runs. |
| `simulation_dataset.xlsx` | Excel version of the master summary if available. |
| `tx_frame_metrics_dataset.csv` | Per-frame transaction ordering metrics. |
| `block_frame_metrics_dataset.csv` | Per-frame block/DAG topology metrics. |

## Clean matrix

The clean dataset contains **36** runs:

- attacks: `none`, `burst`, `withhold`
- BPS values: `1`, `10`, `50`, `74`
- delay values: `20ms`, `100ms`, `500ms`
- transactions per block: `50`
- target blocks: `500`
- transaction-order frame step: `25`
- finality depth: `20`

## Important columns

| Column | Meaning |
|---|---|
| `block_region` | Final DAG/topology region: stable, degraded, or collapse. |
| `stable_frames, degraded_frames, collapse_frames` | Timeline region counts for the run. |
| `final_adversarial_ordering_gain` | Final transaction-level adversarial ordering advantage. |
| `final_transaction_reorder_frequency` | Final transaction reorder frequency. |
| `final_finality_inversion_rate` | Finality inversion rate. |
| `final_fair_confirmation_latency_gap` | Honest minus adversarial confirmation latency. |
| `block_dag_width, block_red_ratio, block_blue_ratio` | Final block/DAG topology indicators. |
| `withheld_block_created, withheld_block_released, burst_release_events` | Attack event counters. |

## Region counts

```json
{
  "stable": 10,
  "degraded": 11,
  "collapse": 15
}
```

## Region counts by attack

```json
{
  "none": {
    "stable": 8,
    "degraded": 3,
    "collapse": 1
  },
  "burst": {
    "stable": 2,
    "degraded": 8,
    "collapse": 2
  },
  "withhold": {
    "collapse": 12
  }
}
```