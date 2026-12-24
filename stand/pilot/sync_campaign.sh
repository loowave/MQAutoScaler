#!/usr/bin/env bash
# Copy completed run artifacts without touching local simulator datasets.
set -euo pipefail
if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
  echo "Usage: $0 ubuntu@infra-ip local-run-directory [campaign-name]" >&2
  exit 2
fi
remote="$1"
destination="$2"
campaign="${3:-campaign}"
if [[ ! "$campaign" =~ ^[a-z0-9-]+$ ]]; then exit 2; fi
mkdir -p "$destination"
ssh_options=(-n -i "$HOME/.ssh/id_rsa" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=8)
while :; do
  status=$(ssh "${ssh_options[@]}" "$remote" "cat ~/mqautoscaler/datasets/runs/$campaign.status 2>/dev/null") || status=
  if ! paths=$(ssh "${ssh_options[@]}" "$remote" 'cd ~/mqautoscaler/datasets/runs && find . -path "*/stand/*/load.log" -printf "%h\n" | sort'); then
    sleep 30
    continue
  fi
  pending=0
  while IFS= read -r path; do
    if [[ ! "$path" =~ ^\./[a-z0-9-]+/stand/[a-z0-9-]+$ ]]; then continue; fi
    if [ -f "$destination/$path/.synced" ]; then continue; fi
    if ssh "${ssh_options[@]}" "$remote" "cd ~/mqautoscaler/datasets/runs && tar -czf - '$path'" |
        tar -xzf - -C "$destination"; then
      touch "$destination/$path/.synced"
      printf 'Saved %s\n' "$path"
    else
      pending=1
    fi
  done <<< "$paths"
  if [ -n "$status" ] && [ "$pending" -eq 0 ]; then
    printf 'Campaign status: %s\n' "$status"
    ssh "${ssh_options[@]}" "$remote" "cd ~/mqautoscaler/datasets/runs && find . -maxdepth 1 -type f \\( -name '$campaign.*' -o -name 's1-*.json' \\) -print0 | tar -czf - --null -T -" |
      tar -xzf - -C "$destination"
    if [ "$campaign" = campaign ] && ssh "${ssh_options[@]}" "$remote" 'test -d ~/mqautoscaler/datasets/runs/analysis'; then
      while ! ssh "${ssh_options[@]}" "$remote" 'test -f ~/mqautoscaler/datasets/runs/analysis/analysis.status'; do sleep 60; done
      ssh "${ssh_options[@]}" "$remote" 'cd ~/mqautoscaler/datasets/runs && tar -czf - analysis' |
        tar -xzf - -C "$destination"
      printf 'Analysis status: %s\n' "$(cat "$destination/analysis/analysis.status")"
      if [ "$status" -eq 0 ]; then status=$(cat "$destination/analysis/analysis.status"); fi
    fi
    exit "$status"
  fi
  sleep 30
done
