"""Generate load profiles for simulator-vs-stand experiments.

This tool belongs to the datasets workspace, not the simulator: the simulator
only builds and runs service graphs, while experiment datasets are generated
here.  The fixed profile format is a headerless matrix: one row per tick,
one column per declared endpoint, integer request counts.  The tool builds
profiles from a requested rate curve, applies cumulative rounding so the total
event count matches the intended integral, and writes ready-to-use metadata.

Profiles are designed against the first pilot's findings: the stand writes at
about 103 events/s, so the curves cover below-capacity, near-capacity and
overload regimes.  ``role`` marks whether a profile is intended for fitting or
for held-out validation.

Example::

    python datasets/tools/make_profiles.py
    python datasets/tools/make_profiles.py --out datasets/profiles --only ramp-capacity
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import random
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

TICK_SECONDS = 1.0
DEFAULT_OUT = Path(__file__).resolve().parents[1] / "profiles"
CAPACITY_RPS = 103.0  # stand write throughput measured in the first pilot
FRONT_CAPACITY_RPS = 230.0  # calibrated front admission capacity from pilot-steps
WARMUP_SECONDS = 30  # ignore this initial part of every profile when scoring


@dataclass(frozen=True)
class ProfileSpec:
    name: str
    description: str
    role: str
    duration_s: int
    rate: Callable[[int, random.Random], float]
    formula: str
    seed: int = 0
    suggested_drain_s: int = 60
    load_factors: tuple[float, ...] = ()
    load_factor_reference_rps: float = CAPACITY_RPS
    warmup_s: int = WARMUP_SECONDS


def _clip(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def _ramp_capacity(t: int, rng: random.Random) -> float:
    return 20.0 + 140.0 * min(t, 600) / 600.0


def _spike_overload(t: int, rng: random.Random) -> float:
    if t < 120:
        return 60.0
    if t < 150:
        return 220.0
    if t < 270:
        return 60.0
    if t < 300:
        return 150.0
    return 60.0


def _steps_wide(t: int, rng: random.Random) -> float:
    if t < 150:
        return 40.0
    if t < 300:
        return 80.0
    if t < 450:
        return 110.0
    if t < 600:
        return 150.0
    return 60.0


def _diurnal(t: int, rng: random.Random) -> float:
    phase = 2.0 * math.pi * t / 1800.0 - math.pi / 2.0
    noise = rng.gauss(0.0, 3.0)
    return _clip(90.0 + 50.0 * math.sin(phase) + noise, 10.0, 160.0)


def _input_stop(t: int, rng: random.Random) -> float:
    return 120.0 if t < 240 else 0.0


def _bursty_mixed(t: int, rng: random.Random) -> float:
    levels = (70.0, 120.0, 90.0, 160.0, 60.0, 140.0)
    base = levels[(t // 30) % len(levels)]
    return base * (1.0 + 0.10 * (2.0 * rng.random() - 1.0))




LATENCY_LADDER_FACTORS = (0.2, 0.4, 0.6, 0.75, 0.85, 0.9, 0.95)
LATENCY_LADDER_INITIAL_GAP = 30
LATENCY_LADDER_PLATEAU = 100
LATENCY_LADDER_GAP = 30
LATENCY_LADDER_CYCLE = LATENCY_LADDER_PLATEAU + LATENCY_LADDER_GAP


def _latency_ladder(t: int, rng: random.Random) -> float:
    if t < LATENCY_LADDER_INITIAL_GAP:
        return 0.0
    offset = t - LATENCY_LADDER_INITIAL_GAP
    index = offset // LATENCY_LADDER_CYCLE
    if index >= len(LATENCY_LADDER_FACTORS):
        return 0.0
    if offset % LATENCY_LADDER_CYCLE >= LATENCY_LADDER_PLATEAU:
        return 0.0
    return LATENCY_LADDER_FACTORS[index] * CAPACITY_RPS


FRONT_SATURATION_FACTORS = (1.1, 1.3, 1.6)
FRONT_SATURATION_INITIAL_GAP = 60
FRONT_SATURATION_PLATEAU = 45
FRONT_SATURATION_RECOVERY = 90
FRONT_SATURATION_CYCLE = FRONT_SATURATION_PLATEAU + FRONT_SATURATION_RECOVERY


def _front_saturation(t: int, rng: random.Random) -> float:
    if t < FRONT_SATURATION_INITIAL_GAP:
        return 0.0
    offset = t - FRONT_SATURATION_INITIAL_GAP
    index = offset // FRONT_SATURATION_CYCLE
    if index >= len(FRONT_SATURATION_FACTORS):
        return 0.0
    if offset % FRONT_SATURATION_CYCLE >= FRONT_SATURATION_PLATEAU:
        return 0.0
    return FRONT_SATURATION_FACTORS[index] * FRONT_CAPACITY_RPS


OVERLOAD_RECOVERY_FACTOR = 1.5
OVERLOAD_RECOVERY_RECOVERY_FACTOR = 0.6
OVERLOAD_RECOVERY_OVERLOAD_S = 240


def _overload_recovery(t: int, rng: random.Random) -> float:
    factor = (
        OVERLOAD_RECOVERY_FACTOR
        if t < OVERLOAD_RECOVERY_OVERLOAD_S
        else OVERLOAD_RECOVERY_RECOVERY_FACTOR
    )
    return factor * CAPACITY_RPS


LONG_STEADY_FACTOR = 0.85


def _long_steady(t: int, rng: random.Random) -> float:
    return LONG_STEADY_FACTOR * CAPACITY_RPS


def _idle(t: int, rng: random.Random) -> float:
    return 0.0


SPECS = (
    ProfileSpec(
        name="ramp-capacity",
        description=(
            "Linear ramp 20 -> 160 rps over 10 min, then 5 min at 160. "
            "Crosses the stand's ~103/s write capacity around 6 min."
        ),
        role="validation",
        duration_s=900,
        rate=_ramp_capacity,
        formula="rate(t) = 20 + 140 * min(t, 600) / 600",
        seed=11,
        suggested_drain_s=240,
    ),
    ProfileSpec(
        name="spike-overload",
        description=(
            "Steady 60 rps with a 30 s spike to 220 and a second spike to 150, "
            "separated by recovery windows."
        ),
        role="validation",
        duration_s=600,
        rate=_spike_overload,
        formula="60 | 220 for 30 s | 60 | 150 for 30 s | 60",
        seed=12,
        suggested_drain_s=120,
    ),
    ProfileSpec(
        name="steps-wide",
        description=(
            "Four 150 s plateaus at 40, 80, 110 and 150 rps, then 300 s at 60. "
            "Covers below, near and above the measured capacity."
        ),
        role="fit",
        duration_s=900,
        rate=_steps_wide,
        formula="40/80/110/150 rps, 150 s each, then 60 rps",
        seed=13,
        suggested_drain_s=90,
    ),
    ProfileSpec(
        name="diurnal",
        description=(
            "30 min sinusoidal day shape, 40-140 rps around a 90 rps mean, "
            "with small Gaussian noise."
        ),
        role="fit",
        duration_s=1800,
        rate=_diurnal,
        formula="90 + 50 sin(2*pi*t/1800 - pi/2) + N(0, 3), clipped [10, 160]",
        seed=14,
        suggested_drain_s=90,
    ),
    ProfileSpec(
        name="input-stop",
        description=(
            "120 rps for 4 min, then no input for 6 min. The queue must drain "
            "and the correct reaction is not to scale down."
        ),
        role="validation",
        duration_s=600,
        rate=_input_stop,
        formula="120 rps for 240 s, then 0",
        seed=15,
        suggested_drain_s=150,
    ),
    ProfileSpec(
        name="bursty-mixed",
        description=(
            "30 s blocks cycling through 70/120/90/160/60/140 rps with 10% "
            "uniform noise; exercises transitions and near-capacity control."
        ),
        role="validation",
        duration_s=900,
        rate=_bursty_mixed,
        formula="30 s blocks from [70, 120, 90, 160, 60, 140], +/-10% noise",
        seed=16,
        suggested_drain_s=120,
    ),
    ProfileSpec(
        name="latency-ladder",
        description=(
            "Warm-up gap, then seven 100 s steady plateaus at 0.2, 0.4, 0.6, "
            "0.75, 0.85, 0.9 and 0.95 x capacity with 30 s zero gaps. "
            "Identifies base_ms and queue_coefficient across low-to-high load."
        ),
        role="fit",
        duration_s=LATENCY_LADDER_INITIAL_GAP + len(LATENCY_LADDER_FACTORS) * LATENCY_LADDER_CYCLE - LATENCY_LADDER_GAP,
        rate=_latency_ladder,
        formula="30 s gap; 7 x (100 s at factor*capacity + 30 s gap), factors [0.2, 0.4, 0.6, 0.75, 0.85, 0.9, 0.95]",
        seed=17,
        suggested_drain_s=60,
        load_factors=LATENCY_LADDER_FACTORS,
        load_factor_reference_rps=CAPACITY_RPS,
    ),
    ProfileSpec(
        name="front-saturation",
        description=(
            "Three 45 s plateaus at 1.1, 1.3 and 1.6 x front capacity (253/299/368 rps) "
            "separated by 90 s zero recovery periods after a 60 s warm-up gap. "
            "Exercises front admission, 503s and availability."
        ),
        role="fit",
        duration_s=FRONT_SATURATION_INITIAL_GAP + len(FRONT_SATURATION_FACTORS) * FRONT_SATURATION_CYCLE,
        rate=_front_saturation,
        formula="60 s gap; 3 x (45 s at factor*front_capacity + 90 s recovery), factors [1.1, 1.3, 1.6]",
        seed=18,
        suggested_drain_s=120,
        load_factors=FRONT_SATURATION_FACTORS,
        load_factor_reference_rps=FRONT_CAPACITY_RPS,
    ),
    ProfileSpec(
        name="overload-recovery",
        description=(
            "240 s at 1.5 x capacity (154.5 rps) then 360 s at 0.6 x capacity "
            "(61.8 rps) instead of zero: drains while input continues."
        ),
        role="validation",
        duration_s=600,
        rate=_overload_recovery,
        formula="1.5*capacity for 240 s, then 0.6*capacity for 360 s",
        seed=19,
        suggested_drain_s=60,
        load_factors=(OVERLOAD_RECOVERY_FACTOR, OVERLOAD_RECOVERY_RECOVERY_FACTOR),
        load_factor_reference_rps=CAPACITY_RPS,
    ),
    ProfileSpec(
        name="long-steady",
        description=(
            "30 min at 0.85 x capacity (87.55 rps) to detect slow drift: "
            "table/index growth, GC, Kafka segment rolls, pool behaviour."
        ),
        role="validation",
        duration_s=1800,
        rate=_long_steady,
        formula="0.85*capacity for 1800 s",
        seed=20,
        suggested_drain_s=60,
        load_factors=(LONG_STEADY_FACTOR,),
        load_factor_reference_rps=CAPACITY_RPS,
    ),
    ProfileSpec(
        name="idle",
        description=(
            "Zero load for 5 min: baseline for idle ratios, connection counts "
            "and background CPU."
        ),
        role="fit",
        duration_s=300,
        rate=_idle,
        formula="0 rps for 300 s",
        seed=21,
        suggested_drain_s=30,
        load_factors=(0.0,),
        load_factor_reference_rps=CAPACITY_RPS,
    ),
)


def integer_counts(spec: ProfileSpec, tick: float = TICK_SECONDS) -> list[int]:
    """Rates -> integer per-tick counts with cumulative rounding.

    Rounding each tick independently loses or invents events; carrying the
    rounding error forward keeps the run total equal to the integral of the
    rate curve (rounded once at the end).
    """
    rng = random.Random(spec.seed)
    target_total = 0.0
    assigned = 0
    counts: list[int] = []
    for index in range(spec.duration_s):
        rate = max(0.0, spec.rate(index, rng))
        target_total += rate * tick
        intended = int(math.floor(target_total + 0.5))
        counts.append(intended - assigned)
        assigned = intended
    return counts


def write_profile(spec: ProfileSpec, out_dir: Path, tick: float = TICK_SECONDS) -> dict:
    target = out_dir / spec.name
    target.mkdir(parents=True, exist_ok=True)
    counts = integer_counts(spec, tick)
    profile_path = target / "profile.csv"
    profile_path.write_text(
        "".join(f"{count}\n" for count in counts), encoding="utf-8"
    )

    rng = random.Random(spec.seed)
    rates = [max(0.0, spec.rate(index, rng)) for index in range(spec.duration_s)]
    meta = {
        "name": spec.name,
        "description": spec.description,
        "role": spec.role,
        "formula": spec.formula,
        "seed": spec.seed,
        "tick_s": tick,
        "duration_s": spec.duration_s,
        "peak_rps": round(max(rates), 3),
        "mean_rps": round(sum(rates) / len(rates), 3),
        "capacity_reference_rps": CAPACITY_RPS,
        "total_requests": sum(counts),
        "suggested_drain_s": spec.suggested_drain_s,
        "columns": ["publish"],
        "batch_size": 10,
        "bytes_per_message": 512,
        "warmup_s": spec.warmup_s,
        "profile_sha256": hashlib.sha256(profile_path.read_bytes()).hexdigest(),
    }
    if spec.load_factors:
        meta["load_factors"] = list(spec.load_factors)
        meta["load_factor_reference_rps"] = spec.load_factor_reference_rps
    (target / "meta.json").write_text(
        json.dumps(meta, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return meta


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default=str(DEFAULT_OUT))
    parser.add_argument(
        "--only",
        action="append",
        default=None,
        help="generate only these profile names (repeatable)",
    )
    args = parser.parse_args(argv)

    out_dir = Path(args.out)
    wanted = set(args.only) if args.only else None
    index = []
    for spec in SPECS:
        if wanted is not None and spec.name not in wanted:
            continue
        meta = write_profile(spec, out_dir)
        index.append(meta)
        print(
            f"{spec.name:16} role={spec.role:10} "
            f"{meta['total_requests']:7d} requests  "
            f"mean={meta['mean_rps']:6.1f} peak={meta['peak_rps']:6.1f} rps"
        )
    (out_dir / "index.json").write_text(
        json.dumps(index, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(f"wrote {len(index)} profiles to {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
