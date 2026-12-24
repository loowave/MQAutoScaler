# Load profiles

Profiles are inputs to the simulator's fixed profile format:

- headerless CSV;
- one row per simulator tick (1 s here);
- one column per declared endpoint — here a single `publish` column;
- non-negative integer request counts.

The mapping from dataset columns to graph inputs is not stored in the dataset.
A profile directory declares only `columns` (endpoint names), `tick_s`,
`suggested_drain_s`, `batch_size` and `bytes_per_message` in `meta.json`. A
service graph declares matching named `entrypoints`, and the runner binds
columns to entrypoints by name, failing on a mismatch. The same profile can
therefore run on any graph that exposes the `publish` entrypoint.

## Generated profiles

The first pilot measured the stand's write throughput at about
**103 events/s**; the calibrated front admission capacity is about **230 rps**.
Profiles cover low-load latency, below/near/above capacity, front saturation,
drain with concurrent input, long-run drift and idle baseline. `role` splits
them into fitting and held-out validation sets.

| Profile | Role | Duration | Mean rps | Peak rps | Requests | Drain |
|---|---|---:|---:|---:|---:|---:|
| `latency-ladder` | fit | 910 s | 52.6 | 97.9 | 47 895 | 60 s |
| `front-saturation` | fit | 465 s | 89.0 | 368.0 | 41 400 | 120 s |
| `steps-wide` | fit | 900 s | 83.3 | 150.0 | 75 000 | 90 s |
| `diurnal` | fit | 1800 s | 90.1 | 146.9 | 162 105 | 90 s |
| `idle` | fit | 300 s | 0.0 | 0.0 | 0 | 30 s |
| `ramp-capacity` | validation | 900 s | 113.3 | 160.0 | 101 930 | 240 s |
| `spike-overload` | validation | 600 s | 72.5 | 220.0 | 43 500 | 120 s |
| `input-stop` | validation | 600 s | 48.0 | 120.0 | 28 800 | 150 s |
| `bursty-mixed` | validation | 900 s | 106.5 | 175.1 | 95 810 | 120 s |
| `overload-recovery` | validation | 600 s | 98.9 | 154.5 | 59 328 | 60 s |
| `long-steady` | validation | 1800 s | 87.5 | 87.5 | 157 590 | 60 s |

Why these shapes:

- `latency-ladder` — 30 s gap, then seven 100 s plateaus at 0.2, 0.4, 0.6,
  0.75, 0.85, 0.9 and 0.95 × capacity with 30 s zero gaps. Main fit profile
  for `base_ms` and `queue_coefficient` across low-to-high load.
- `front-saturation` — three 45 s plateaus at 1.1, 1.3 and 1.6 × front
  capacity (253/299/368 rps) with 90 s recoveries after a 60 s gap. Exercises
  front admission, 503s and availability.
- `steps-wide` — 40/80/110/150 rps plateaus, then 60 rps; covers below, near
  and above capacity.
- `diurnal` — 30 min sinusoidal day shape with noise, realistic fit input.
- `idle` — 5 min of zero load: baseline for idle ratios, connections and
  background CPU.
- `ramp-capacity` — linear ramp crossing capacity around minute 6; capacity
  identification, held out from fitting.
- `spike-overload` — two short bursts far above capacity with recoveries.
- `input-stop` — 120 rps for 4 min, then no input for 6 min: separates queue
  drain from producer stop.
- `bursty-mixed` — 30 s blocks cycling through six levels with noise.
- `overload-recovery` — 1.5 × capacity for 240 s then 0.6 × capacity for
  360 s: drain while input continues, not at zero input.
- `long-steady` — 0.85 × capacity for 30 min: detects drift the simulator
  does not model (table/index growth, GC, Kafka segment rolls, pools).

All features (plateaus/gaps/bursts) are at least 30 s long, matching the
stand's 5 s scrape grid comfortably. `meta.json` stores `warmup_s: 30`;
scoring should exclude or model the first 30 s of each run. Relative profiles
also store `load_factors` and `load_factor_reference_rps` so they can be
regenerated if the capacity estimate changes. Replica variants of
`steps-wide`/`latency-ladder` are stand configuration datasets, not new
profiles.

Each profile directory contains only:

- `profile.csv` — the headerless per-tick counts;
- `meta.json` — formula, seed, role, columns, tick/drain times, warmup,
  load factors (when relative), batch/bytes, peak/mean, total requests and
  profile hash.

The static replay adapter `datasets/tools/profile_to_replay.py` converts a
single-column `profile.csv` to the stand's `t_offset_s,rps` CSV:

```bash
python3 datasets/tools/profile_to_replay.py \
    datasets/profiles/ramp-capacity/profile.csv \
    --out datasets/profiles/ramp-capacity/replay.csv
```

## Regenerating

From the repository root:

```bash
python3 datasets/tools/make_profiles.py
```

Counts use cumulative rounding: each tick's integer is the difference of the
rounded running integral, so the total matches the intended event count instead
of drifting by one event per second. Generation is deterministic per profile
seed; `index.json` records the metadata for all profiles.

## Using a profile

From `simulator/`, pass the service graph and the dataset separately; the
dataset's `columns` are matched to the graph's `entrypoints`, and the drain
window defaults to `suggested_drain_s` from `meta.json`:

```bash
uv run python -m mqsim run examples/pipeline \
    --dataset ../datasets/profiles/steps-wide \
    --run-id steps-wide \
    --out ../datasets/runs/steps-wide/sim/metrics.csv \
    --dashboard
```

Any graph with `entrypoints: {publish: {node: ..., interaction: ...}}` works,
for example both `examples/pipeline` and `examples/pilot`. Use the suite
command for many profiles:

```bash
uv run python -m mqsim suite ../datasets/suites/steps-fit.yaml
```

The first validation round is to fit on the fit-role profiles and predict the
held-out validation profiles (`ramp-capacity`, `spike-overload`, `input-stop`,
`bursty-mixed`, `overload-recovery`, `long-steady`). Stand repeats for
`steps-wide` and `latency-ladder` give the noise floor.
