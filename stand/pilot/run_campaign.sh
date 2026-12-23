#!/usr/bin/env bash
# Execute from repository root on infra-cp-mon.
set -euo pipefail

export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
PYTHON="${PYTHON:-.venv/bin/python}"
OUT=datasets/runs
mkdir -p "$OUT"
trap 'code=$?; printf "%s\n" "$code" > "$OUT/campaign.status"' EXIT

"$PYTHON" -u stand/pilot/run_k8s.py stand/pilot/profiles/reference \
  --run-id cluster-reference-01 --out "$OUT/pilot-reference/stand/cluster-reference-01"
for group in baseline repeats scale; do
  "$PYTHON" -u stand/pilot/run_suite_k8s.py --profiles datasets/profiles \
    --out "$OUT" --prefix s1 --group "$group"
done
