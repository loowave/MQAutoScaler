# Pilot pipeline: stand parity for the first comparison

The pilot replays one fixed load profile on Dima's real stand and in `mqsim`,
then compares the two Prometheus views on a common time axis.  Everything here
is simulator-side; the stand is not modified.

Topology (write traffic only):

```
load (profile) -> ingest (HTTP front) -> kafka:events-raw -> enricher -> postgres
```

`ingest` answers `202` once the broker acknowledges the write and `503` when the
write is rejected.  `enricher` commits the offset only after the database
accepts the row, so publish and completion rates are measured separately. A
drain window is appended after the profile ends: `suggested_drain_s` from the
dataset `meta.json` (or `--drain-seconds` if given), defaulting to 30 s when
the dataset does not specify one.

## Input profile format (fixed)

The profile is shared with the stand and will not change:

* Data rows only: **no header and no time column**.
* Row `i` is the workload for simulator tick `i`; the first row feeds the first
  tick.
* Field `j` is the request count for the `j`-th declared endpoint.
* Column order and the node/interaction each column feeds are declared by
  matching the dataset's `columns` (in `meta.json`) to named graph
  `entrypoints`, so the file stays data-only.
* Counts are non-negative integers.  Blank lines are ignored.
* The tick length is `manager.tick`, not part of the file.

Example (`examples/pilot/profiles/steps.csv`, one endpoint):

```
20
20
40
40
```

declared by the graph `entrypoints` and the dataset `meta.json`:

```yaml
# graph config (e.g. examples/pilot/entrypoints.yaml)
entrypoints:
  publish:
    node: ingest
    interaction: publish
```

```json
// dataset meta.json
{"columns": ["publish"], "tick_s": 1.0, "suggested_drain_s": 120}
```

A profile producer is open-loop: every request in a row is scheduled regardless
of earlier responses, and it cannot also set `rate`, `targets`, `stop` or
`retry`.  Requests are never retried, so a rejected publish is a failed client
request, matching the stand's open-loop generator.

## Running the pilot

```bash
# from simulator/; defaults to examples/pilot/*.yaml
python -m mqsim run --ticks 120 --out runs/pilot.csv [--view raw]
python -m mqsim run --ticks 120 --out runs/pilot.csv --dashboard
```

The export is the long format shared with the stand:
`run_id, backend, t_offset_s, metric, value, <label columns...>` with
`backend = "sim"`, one row per series point.  Each export also writes
`<stem>.manifest.json` next to the dataset: resolved-config digest, profile
hashes, git commit, tick count, seeds and point/series counts.  CSV is always
available; Parquet is read and written when `pyarrow` is installed (it is not a
declared dependency — install it manually or use CSV).

## Metric contract

The simulator records the raw metric names and labels the stand's services and
exporters produce (`http_requests_total`, `consumer_wait_seconds`,
`kafka_consumergroup_lag`, `producer_send_seconds`, `pg_stat_database_*`,
`platform_events_*`, `k6_*`, ...).  Scrape-style target labels (`service`,
`namespace`, `workload`) are merged in from the node id, exactly as Prometheus
adds them at scrape time; `nodes.<id>.labels` overrides any of them when the
simulator's node name differs from the stand's service name.
`mqsim.prometheus.MQRules` then evaluates the stand's
recording rules (`mq:*`) in Python on a regular timestamp grid, so both
backends export the same series.

`mq:*` families implemented for the pilot: HTTP (`mq:http_rps`, errors,
availability, latency p50/p95/p99/mean, apdex, in-flight), consumers
(throughput, processing/wait quantiles, busy ratio, capacity, rho, evictions,
rebalances, partitions), broker (lag, produce/consume rate, lag growth and lag
seconds, messages/bytes in/out, idle ratios, queue size, request-time and log
flush p99, producer send p95 and error ratio), storage (operations, latency p95,
pool wait p95, transactions, connections, buffer-hit ratio, rows written),
business (received/rejected/processed, acceptance, processed ratio, SLA met,
lost/evicted, end-to-end p50/p95), load (`k6` throughput, failures,
availability, latency p95, dropped iterations, VUs) and SLO violation flags.

Two literal deviations from the stand's `rules.yaml` are intentional:

1. The broker idle gauges are broker-only here; the stand subtracts the
   controller pool, which the simulator does not model.
2. `histogram_quantile` reads materialised `_bucket` series rather than the raw
   histogram name.

**End-to-end latency** follows Dima's definition: from the front's receipt of
the event to the write in PostgreSQL.  The front stamps `arrived_at` on
accepted requests; the broker carries that origin through its backlog, and the
database records `platform_event_end_to_end_seconds` plus
`platform_events_sla_total{result=met|breached}`.

## Comparing a stand run

```bash
python -m mqsim compare stand.parquet runs/pilot-sim.csv \
    --out runs/comparison.csv --plot runs/plots
```

Series are matched by metric name plus identity labels (`service`, `name`,
`topic`, `consumergroup`, `status`, `result`, `db`, `op`, `request`, `reason`,
`stage`); scrape-only labels are ignored.  Points are joined on `t_offset_s`, so
both runs must start at the same load-profile time.  The report gives MAE, RMSE,
bias and max error per series; `--label-key` changes the identity labels and the
`aliases` argument can rename stand labels.

## Fitting parameters

```bash
python -m mqsim fit examples/pilot --dataset ../datasets/profiles/steps-wide \
    --stand stand.parquet --out runs/fit.json \
    --write-sim runs/fit-sim.csv --report runs/fit-report.csv
```

`mqsim.fit.pilot_space` searches `base_ms` and `queue_coefficient` for every
service node and the broker's produce latency and read capacity.  Admission
capacity is derived from the processing time
(`instances * 1000 * tick / base_ms`) so the latency model and the admission
limit stay consistent.  Search is deterministic coordinate descent over fixed
grids with seeded RNGs; the objective is the weighted, scale-normalised MAE over
the pilot metric list (`mqsim.compare.DEFAULT_METRICS`), each series divided by
its stand mean.

## Tests

```bash
uv run pytest          # from simulator/
```

`tests/test_pilot.py` runs the full profile and checks the exported `mq:*` view;
`tests/test_profile.py` fixes the input format; the remaining modules cover
series recording, rules, datasets, comparison and fitting.
