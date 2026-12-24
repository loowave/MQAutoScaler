"""Подача POST по посекундному CSV и метрики генератора для Prometheus."""
import asyncio
import csv
import io
import json
import os
import time
from pathlib import Path


def read_profile(directory):
    directory = Path(directory)
    csv_path = directory / "profile.csv"
    profile = csv_path.read_text()
    meta_path = directory / "meta.json"
    if meta_path.exists():
        try:
            meta = json.loads(meta_path.read_text())
        except (json.JSONDecodeError, OSError) as error:
            raise ValueError("Invalid meta.json") from error
        tick_s = meta.get("tick_s") if isinstance(meta, dict) else None
        if (not isinstance(tick_s, (int, float)) or isinstance(tick_s, bool) or tick_s != 1
                or meta.get("columns") != ["publish"]):
            raise ValueError("Expected tick_s=1 and columns=['publish']")

    rows = list(csv.reader(io.StringIO(profile)))
    if rows and rows[0] == ["t_offset_s", "publish"]:
        values = []
        for second, row in enumerate(rows[1:]):
            if len(row) != 2 or not all(field.isascii() and field.isdecimal() for field in row):
                raise ValueError(f"Invalid CSV row at second {second}")
            offset, count = map(int, row)
            if offset != second:
                raise ValueError(f"Expected contiguous second {second}")
            values.append(count)
        if not values:
            raise ValueError("Empty profile")
        return values

    values = []
    for second, row in enumerate(rows):
        if len(row) != 1 or not row[0].isascii() or not row[0].isdecimal():
            raise ValueError(f"Invalid CSV row at second {second}")
        values.append(int(row[0]))
    if not values:
        raise ValueError("Empty profile")
    return values


def runtime_config(environment):
    profile_dir = environment.get("PROFILE_DIR", "/run-data")
    result_dir = environment.get("RESULT_DIR", profile_dir)
    ingest_url = environment.get("INGEST_URL", "http://ingest:8080/events").rstrip("/")
    if not ingest_url.endswith("/events"):
        ingest_url += "/events"
    try:
        warmup = int(environment.get("WARMUP_S", "15"))
    except ValueError as error:
        raise ValueError("WARMUP_S must be a non-negative integer") from error
    if warmup < 0:
        raise ValueError("WARMUP_S must be a non-negative integer")
    return profile_dir, result_dir, ingest_url, warmup


def write_started(result_directory, timestamp):
    temporary = Path(result_directory) / "started.tmp"
    temporary.write_text(json.dumps({"start": timestamp}))
    temporary.replace(Path(result_directory) / "started.json")


def schedule(profile):
    reader = csv.reader(io.StringIO(profile))
    first = next(reader, None)
    if first is None:
        raise ValueError("Empty profile")
    headered = first == ["t_offset_s", "publish"]
    if not headered:
        reader = iter([first, *reader])
    duration = 0
    for second, row in enumerate(reader):
        if headered:
            valid = len(row) == 2 and all(field.isascii() and field.isdecimal() for field in row)
        else:
            valid = len(row) == 1 and row[0].isascii() and row[0].isdecimal()
        if not valid:
            raise ValueError(f"Invalid CSV row at second {second}")
        if headered:
            offset, count = map(int, row)
            if offset != second:
                raise ValueError(f"Expected contiguous second {second}")
        else:
            count = int(row[0])
        duration += 1
        for index in range(count):
            yield second, second + index / count
    if not duration:
        raise ValueError("Empty profile")


async def generate(directory, result_directory, run_id, ingest_url, warmup_s):
    from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector
    from prometheus_client import Counter, Histogram, start_http_server

    counts = read_profile(directory)
    points = list(schedule((directory / "profile.csv").read_text()))
    duration = len(counts)
    sent = Counter("pilot_http_sent_total", "Requests handed to the HTTP client", ["endpoint"]).labels("publish")
    result = Counter("pilot_http_results_total", "HTTP results", ["endpoint", "result"])
    accepted = result.labels("publish", "accepted")
    rejected = result.labels("publish", "rejected")
    errors = result.labels("publish", "transport_error")
    dropped = Counter("pilot_http_dropped_total", "Requests skipped by the generator", ["endpoint"]).labels("publish")
    latency = Histogram(
        "pilot_http_duration_seconds", "Client latency including failures", ["endpoint"],
        buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10),
    ).labels("publish")
    start_http_server(9100)
    planned_by_second = [0] * duration
    sent_by_second = [0] * duration
    for second, _ in points:
        planned_by_second[second] += 1
    counts = dict(sent=0, accepted_202=0, rejected=0, transport_errors=0, dropped=0)

    def skip():
        counts["dropped"] += 1
        dropped.inc()

    async def publish(client, index, second, deadline):
        if asyncio.get_running_loop().time() >= deadline:
            skip()
            return
        start = time.monotonic()
        sent.inc()
        counts["sent"] += 1
        sent_by_second[second] += 1
        payload = {"id": f"{run_id}-{index}", "tenant": index % 10000,
                   "type": "business", "payload": "x" * 512}
        try:
            async with client.post(ingest_url, json=payload) as response:
                if response.status == 202:
                    accepted.inc()
                    counts["accepted_202"] += 1
                else:
                    rejected.inc()
                    counts["rejected"] += 1
        except (ClientError, asyncio.TimeoutError):
            errors.inc()
            counts["transport_errors"] += 1
        finally:
            latency.observe(time.monotonic() - start)

    async with ClientSession(timeout=ClientTimeout(total=10), connector=TCPConnector(limit=0)) as client:
        await asyncio.sleep(warmup_s)  # базовые нулевые значения попадают в Prometheus
        loop = asyncio.get_running_loop()
        timestamp = time.time()
        write_started(result_directory, timestamp)
        start = loop.time()
        pending = set()
        for index, (second, offset) in enumerate(points):
            delay = start + offset - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            if loop.time() >= start + second + 1 or len(pending) >= 1024:
                skip()
                continue
            task = asyncio.create_task(publish(client, index, second, start + second + 1))
            pending.add(task)
            task.add_done_callback(pending.discard)
        await asyncio.sleep(max(0, start + duration - loop.time()))
        await asyncio.gather(*pending)

    data = dict(start=timestamp, duration_s=duration, planned=len(points),
                planned_by_second=planned_by_second, sent_by_second=sent_by_second, **counts)
    temporary = result_directory / "load.tmp"
    temporary.write_text(json.dumps(data))
    temporary.replace(result_directory / "load.json")
    await asyncio.Event().wait()  # источник остаётся доступен до выгрузки метрик


if __name__ == "__main__":
    profile_dir, result_dir, ingest_url, warmup_s = runtime_config(os.environ)
    asyncio.run(generate(Path(profile_dir), Path(result_dir), os.environ["RUN_ID"], ingest_url, warmup_s))
