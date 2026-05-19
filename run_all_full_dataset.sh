#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

mkdir -p dag_reconstruction/csv adversarial_runs/metrics_tx adversarial_runs/metrics_timeline adversarial_runs/metrics adversarial_runs/dataset adversarial_runs/logs

TPB="${TPB:-50}"
TARGET_BLOCKS="${TARGET_BLOCKS:-500}"
MINERS="${MINERS:-10}"
TX_ORDER_FRAME_STEP="${TX_ORDER_FRAME_STEP:-25}"
TX_ORDER_FINALITY_DEPTH="${TX_ORDER_FINALITY_DEPTH:-20}"
FORCE="${FORCE:-0}"

MANIFEST="adversarial_runs/dataset/simulation_manifest.csv"
if [ ! -f "$MANIFEST" ]; then
  echo "run_name,attack,alpha,bps,delay_seconds,delay_ms,miners,tpb,target_blocks,frame_step,finality_depth,status,started_at,finished_at" > "$MANIFEST"
fi

run_one() {
  local NAME="$1"
  local ATTACK="$2"
  local ALPHA="$3"
  local BPS="$4"
  local DELAY="$5"
  local DELAY_MS="$6"

  local SUMMARY="adversarial_runs/metrics_tx/${NAME}_tx_full_summary.json"
  if [ "$FORCE" != "1" ] && [ -f "$SUMMARY" ]; then
    echo "[SKIP] $NAME already has $SUMMARY (set FORCE=1 to rerun)"
    return 0
  fi

  local STARTED
  STARTED="$(date -Is)"
  echo "[RUN] $NAME attack=$ATTACK alpha=$ALPHA bps=$BPS delay=$DELAY tpb=$TPB blocks=$TARGET_BLOCKS"

  TX_ORDER_FRAME_STEP="$TX_ORDER_FRAME_STEP" \
  TX_ORDER_FINALITY_DEPTH="$TX_ORDER_FINALITY_DEPTH" \
  DAG_EXPORT_RUN="$NAME" \
  DAG_EXPORT_PATH="dag_reconstruction/csv/${NAME}_mined_blocks.csv" \
  cargo run --manifest-path simpa/Cargo.toml -- \
    --bps "$BPS" \
    --delay "$DELAY" \
    --miners "$MINERS" \
    --tpb "$TPB" \
    --target-blocks "$TARGET_BLOCKS" \
    --adversarial-hash-power "$ALPHA" \
    --attack-strategy "$ATTACK" \
    --track-advantage \
    --summarize-attack-events \
    --attack-events-output "dag_reconstruction/csv/${NAME}_attack_events.csv" \
    --adversarial-metrics-output "dag_reconstruction/csv/${NAME}_adversarial_metrics.csv" \
    --dag-topology-output "dag_reconstruction/csv/${NAME}_public_dag.csv" \
    --dag-topology-include-genesis \
    --loglevel info 2>&1 | tee "adversarial_runs/logs/${NAME}.log"

  python3 simpa/transaction_ordering_metrics.py \
    --tx-lifecycle "dag_reconstruction/csv/${NAME}_tx_lifecycle.csv" \
    --tx-snapshots "dag_reconstruction/csv/${NAME}_public_dag_tx_order_snapshots.csv" \
    --blocks "dag_reconstruction/csv/${NAME}_mined_blocks.csv" \
    --output "adversarial_runs/metrics_tx/${NAME}_tx_full_metrics.csv" \
    --summary-output "adversarial_runs/metrics_tx/${NAME}_tx_full_summary.json" \
    --frame-step "$TX_ORDER_FRAME_STEP" \
    --finality-depth "$TX_ORDER_FINALITY_DEPTH"

  python3 simpa/ordering_metrics.py \
    --csv "dag_reconstruction/csv/${NAME}_mined_blocks.csv" \
    --output "adversarial_runs/metrics_timeline/${NAME}_mined_ordering_metrics_timeline.csv" \
    --annotations-output "adversarial_runs/metrics_timeline/${NAME}_mined_regions_timeline.json" \
    --frame-step "$TX_ORDER_FRAME_STEP" \
    --finality-depth "$TX_ORDER_FINALITY_DEPTH"

  python3 simpa/ordering_metrics.py \
    --frames "dag_reconstruction/csv/${NAME}_public_dag_dag_frames.json" \
    --output "adversarial_runs/metrics/${NAME}_ordering_metrics.csv" \
    --annotations-output "adversarial_runs/metrics/${NAME}_regions.json" \
    --finality-depth "$TX_ORDER_FINALITY_DEPTH" || true

  local FINISHED
  FINISHED="$(date -Is)"
  echo "$NAME,$ATTACK,$ALPHA,$BPS,$DELAY,$DELAY_MS,$MINERS,$TPB,$TARGET_BLOCKS,$TX_ORDER_FRAME_STEP,$TX_ORDER_FINALITY_DEPTH,completed,$STARTED,$FINISHED" >> "$MANIFEST"
}

# Matrix: 3 attack modes × 4 BPS × 3 delays = 36 runs.
for BPS in 1 10 50 74; do
  for DELAY_SPEC in "0.02:20" "0.1:100" "0.5:500"; do
    DELAY="${DELAY_SPEC%%:*}"
    DELAY_MS="${DELAY_SPEC##*:}"
    run_one "baseline_bps${BPS}_${DELAY_MS}ms" "none" "0.0" "$BPS" "$DELAY" "$DELAY_MS"
    run_one "withhold_bps${BPS}_${DELAY_MS}ms" "withhold" "0.3" "$BPS" "$DELAY" "$DELAY_MS"
    run_one "burst_bps${BPS}_${DELAY_MS}ms" "burst" "0.3" "$BPS" "$DELAY" "$DELAY_MS"
  done
done

python3 build_simulation_dataset.py

echo "Dataset created:"
echo "  adversarial_runs/dataset/simulation_dataset.csv"
echo "  adversarial_runs/dataset/tx_frame_metrics_dataset.csv"
echo "  adversarial_runs/dataset/block_frame_metrics_dataset.csv"
echo "  adversarial_runs/dataset/simulation_dataset.xlsx (if openpyxl is installed)"
