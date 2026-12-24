#!/usr/bin/env bash
# Run from the repository root on infra-cp-mon after the baseline campaign.
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/config}"
PYTHON="${PYTHON:-.venv/bin/python}"
runs=datasets/runs
stand_commit="${1:?pass the Git revision deployed on the stand}"
trap 'printf "%s\n" "$?" > "$runs/misha-handoff.status"' EXIT
for spec in steps-wide:3 latency-ladder:1 latency-ladder:3; do
  profile=${spec%:*}
  replicas=${spec#*:}
  run_id=misha-${profile}-n${replicas}
  "$PYTHON" -u stand/pilot/run_k8s.py "datasets/profiles/$profile" \
    --run-id "$run_id" --replicas "$replicas" --out "$runs/$profile/stand/$run_id" \
    --stand-commit "$stand_commit"
done
"$PYTHON" -u stand/pilot/export_handoff.py --stand-commit "$stand_commit" --out "$runs/misha-handoff.zip"
