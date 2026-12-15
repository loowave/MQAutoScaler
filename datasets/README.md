# Shared datasets

Inputs and outputs shared by the stand (`stand/`) and the simulator
(`simulator/`). The goal is one layout and one schema, so a run produced on
either side can be compared without conversion.

## Layout

```
datasets/
  tools/                     # dataset-side scripts: profile generator, replay adapter
  profiles/                  # tracked: generated load profiles (inputs)
    README.md
    index.json               # metadata for every generated profile
    <profile>/profile.csv    # headerless integer counts, one row per tick
    <profile>/meta.json      # columns, tick/drain/warmup, role, batch/bytes, hashes
  suites/                    # tracked: suite specs for batch simulator runs
  runs/                      # git-ignored: experiment outputs
    <scenario>/<backend>/<run_id>/
      run.yaml
      summary.json
      metrics.csv | metrics.parquet
      metrics.manifest.json
      dashboard.png          # when requested
    index.csv                # one row per suite run
```

`datasets/runs/` is ignored because it contains
generated or externally supplied data. `datasets/profiles/` is tracked: the
profiles are small, deterministic inputs that define experiments. A profile
does not map columns to nodes; its `meta.json` lists endpoint column names, and
the service graph declares matching `entrypoints` (`publish: {node: ...,
interaction: ...}`). The runner binds columns to entrypoints by name and fails
loudly on a mismatch.

## Shared metric format

Every run's `metrics` file is the long format already used by both sides:

```
run_id, backend, t_offset_s, metric, value, <label columns...>
```

`backend` is `stand` or `sim`; `t_offset_s` is seconds from the start of the
load profile; remaining columns are series labels (`service`, `topic`,
`consumergroup`, `endpoint`, ...). CSV is always available; Parquet if
`pyarrow` is installed.

## Run directory contract

- `run.yaml` — run id, backend, scenario, graph/config/profile/params hashes,
  tick/step lengths, drain/end time, seed, simulator revision or stand commit.
- `summary.json` — generated/accepted/written totals, drained/expired counts,
  peak/final backlog, per-node totals, seeds.
- `metrics.*` — the long-format series above; `metrics.manifest.json` is the
  simulator reproducibility manifest.

## Example: run a generated profile

From `simulator/`, a run combines three independent parts: the service graph
config (`examples/pipeline` or `examples/pilot`), the dataset
(`../datasets/profiles/ramp-capacity`) and the run command. The drain window
comes from the dataset's `meta.json` unless `--drain-seconds` is passed.
`--dashboard` optionally draws a dashboard PNG (`dashboard.png` when using the
suite; `<out stem>.dashboard.png` for a single `run` unless `--dashboard-out`):

```bash
uv run python -m mqsim run examples/pilot \
    --dataset ../datasets/profiles/ramp-capacity \
    --run-id ramp-capacity \
    --out ../datasets/runs/ramp-capacity/sim/metrics.csv \
    --dashboard
```

## Suites

`python -m mqsim suite <spec.yaml>` runs many profiles on one graph in parallel
processes, writes the run-directory contract under
`<out>/<scenario>/sim/<run_id>/` and an `<out>/index.csv`, and skips runs whose
config and profile hashes already match an existing manifest. A spec:

```yaml
scenario: steps-fit
graph: ../../simulator/examples/pilot
profiles: ../profiles/*        # glob, directory, index.json or list
role: fit                      # optional filter (fit | validation)
seeds: [1, 2, 3]
overrides: fits/pilot-v1.json  # optional fitted params (node.param -> value)
out: ../runs
dashboard: false
workers: 4
```

## Dashboards

Dashboards are drawn by the simulator run command via the `--dashboard` flag
(implemented in `mqsim/dashboard.py`), not by a separate dataset script. The
dashboard has six panels: throughput, Kafka backlog, produce/consume rates,
broker idle ratio, p95 latency and CPU utilization. Suite outputs live in
`runs/<scenario>/sim/<run_id>/` (`metrics.csv`, `metrics.manifest.json`,
`run.yaml`, `summary.json`, optional `dashboard.png`); `runs/index.csv`
summarises every run.
