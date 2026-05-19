# Results Summary

Generated: 2026-05-19T15:51:08+00:00

## Dataset

The clean experiment matrix contains **36** runs across three attack classes (`none`, `burst`, `withhold`), four block-rate settings (`1`, `10`, `50`, `74` BPS), and three propagation-delay settings (`20ms`, `100ms`, `500ms`).

## Region counts

Overall region distribution:

- stable: 10
- degraded: 11
- collapse: 15

By attack:

- `none`: stable=8, degraded=3, collapse=1
- `burst`: stable=2, degraded=8, collapse=2
- `withhold`: stable=0, degraded=0, collapse=12

## Key findings

1. **Withholding is the strongest topology-level attack.** All 12 withholding configurations entered the collapse region in the clean matrix.
2. **Burst release is the strongest transaction-ordering attack.** The largest final adversarial ordering gains appear in burst runs.
3. **High BPS and high delay can create finality instability even without attacks.** Baseline runs appear among the worst finality-inversion cases.
4. **Ordering gain and finality inversion are distinct failure modes.** Degraded runs can show very high adversarial ordering gain, while collapse/high-delay runs tend to show stronger reorder/finality instability.

## Worst cases

### Highest adversarial ordering gain

- run: `burst_bps74_100ms`
- attack: `burst`
- BPS: `74`
- delay_ms: `100`
- region: `degraded`
- final_adversarial_ordering_gain: `0.84813599`
- final_transaction_reorder_frequency: `0.00034292`
- final_finality_inversion_rate: `0.00051206`

### Highest finality inversion

- run: `baseline_bps74_100ms`
- attack: `none`
- BPS: `74`
- delay_ms: `100`
- region: `degraded`
- final_adversarial_ordering_gain: `0.0`
- final_transaction_reorder_frequency: `0.00117641`
- final_finality_inversion_rate: `0.00243678`

### Highest transaction reorder frequency

- run: `withhold_bps50_500ms`
- attack: `withhold`
- BPS: `50`
- delay_ms: `500`
- region: `collapse`
- final_adversarial_ordering_gain: `0.08531152`
- final_transaction_reorder_frequency: `0.0021002`
- final_finality_inversion_rate: `0.00227035`

## Report-ready paragraph

Across the clean 36-run dataset, topology-level collapse and transaction-level ordering unfairness appear as related but distinct failure modes. Withholding is the most destructive topology-level attack: all 12 withholding configurations entered the collapse region. Burst release, however, produced the highest adversarial ordering gains, with the strongest case occurring in a degraded region rather than a collapse region. Finality inversion was not exclusively adversarial: high-BPS baseline runs also produced elevated inversion, showing that throughput and propagation conditions alone can destabilize ordering. Collapse-region runs, especially under higher delay, consistently produced the strongest reorder and finality-risk signals.

## Recommended plots

1. `plots/region_counts_by_attack.png`
2. `plots/top_adversarial_ordering_gain.png`
3. `plots/top_finality_inversion.png`
4. `plots/top_transaction_reorder.png`
5. `plots/heatmap_burst_final_adversarial_ordering_gain.png`
6. `plots/heatmap_withhold_collapse_frames.png`