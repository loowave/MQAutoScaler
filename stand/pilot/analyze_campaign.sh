#!/usr/bin/env bash
# Run from the repository root after the real-stand campaign.
set -euo pipefail
PYTHON="${PYTHON:-.venv/bin/python}"
RUNS=datasets/runs
OUT="$RUNS/analysis"
mkdir -p "$OUT"
while [ ! -f "$RUNS/campaign.status" ]; do sleep 30; done
trap 'code=$?; printf "%s\n" "$code" > "$OUT/analysis.status"' EXIT
# A failed repeat or scale test does not invalidate completed baseline runs.
"$PYTHON" - "$RUNS/s1-baseline.json" <<'PY'
import json
import sys
from pathlib import Path
index = json.loads(Path(sys.argv[1]).read_text())
if len(index) != 11 or any(run["status"] != "ok" for run in index.values()):
    raise SystemExit("The eleven real baseline profiles must finish successfully")
PY
export PYTHONPATH="$PWD/simulator${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
model_status=0
"$PYTHON" -m pip install scikit-learn > "$OUT/dependencies.log" 2>&1 &&
  "$PYTHON" -u stand/pilot/train_overload.py "$RUNS" --out "$OUT/model" > "$OUT/model.log" 2>&1 || model_status=$?
printf '%s\n' "$model_status" > "$OUT/model.status"
calibration_status=0
"$PYTHON" -u stand/pilot/calibrate_sim.py --out "$OUT/comparison.csv" > "$OUT/calibration.log" 2>&1 || calibration_status=$?
printf '%s\n' "$calibration_status" > "$OUT/calibration.status"
if [ "$model_status" -ne 0 ] || [ "$calibration_status" -ne 0 ]; then exit 1; fi
