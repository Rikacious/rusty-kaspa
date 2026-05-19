#!/usr/bin/env bash
set -euo pipefail

python3 build_simulation_dataset.py
python3 analyze_simulation_dataset.py
python3 package_final_assets.py

echo "Done. See adversarial_runs/final_assets/"
