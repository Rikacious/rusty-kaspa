# Simulation Dataset Analysis Summary

Runs analyzed: **36**

## Region counts

- collapse: 15
- degraded: 11
- stable: 10

## Region counts by attack

- burst: stable=2, degraded=8, collapse=2
- none: stable=8, degraded=3, collapse=1
- withhold: stable=0, degraded=0, collapse=12

## Top adversarial ordering gain

| run | attack | bps | delay_ms | region | gain | reorder | inversion |
|---|---:|---:|---:|---|---:|---:|---:|
| burst_bps74_100ms | burst | 74 | 100 | degraded | 0.84813599 | 0.00034292 | 0.00051206 |
| burst_bps10_500ms | burst | 10 | 500 | degraded | 0.6867939 | 0.0001632 | 0.00020665 |
| burst_bps50_100ms | burst | 50 | 100 | degraded | 0.67781951 | 0.00020511 | 0.00026161 |
| burst_bps74_20ms | burst | 74 | 20 | degraded | 0.56004912 | 3.635e-05 | 4.282e-05 |
| burst_bps74_500ms | burst | 74 | 500 | collapse | 0.55650029 | 0.00167535 | 0.00179433 |

## Top finality inversion

| run | attack | bps | delay_ms | region | gain | reorder | inversion |
|---|---:|---:|---:|---|---:|---:|---:|
| baseline_bps74_100ms | none | 74 | 100 | degraded | 0.0 | 0.00117641 | 0.00243678 |
| withhold_bps50_500ms | withhold | 50 | 500 | collapse | 0.08531152 | 0.0021002 | 0.00227035 |
| baseline_bps50_500ms | none | 50 | 500 | degraded | 0.0 | 0.00178758 | 0.00193174 |
| withhold_bps74_500ms | withhold | 74 | 500 | collapse | 0.02771693 | 0.00169138 | 0.00180408 |
| burst_bps74_500ms | burst | 74 | 500 | collapse | 0.55650029 | 0.00167535 | 0.00179433 |

## Top transaction reorder frequency

| run | attack | bps | delay_ms | region | gain | reorder | inversion |
|---|---:|---:|---:|---|---:|---:|---:|
| withhold_bps50_500ms | withhold | 50 | 500 | collapse | 0.08531152 | 0.0021002 | 0.00227035 |
| baseline_bps50_500ms | none | 50 | 500 | degraded | 0.0 | 0.00178758 | 0.00193174 |
| withhold_bps74_500ms | withhold | 74 | 500 | collapse | 0.02771693 | 0.00169138 | 0.00180408 |
| burst_bps74_500ms | burst | 74 | 500 | collapse | 0.55650029 | 0.00167535 | 0.00179433 |
| baseline_bps74_500ms | none | 74 | 500 | collapse | 0.0 | 0.00161122 | 0.00174843 |

