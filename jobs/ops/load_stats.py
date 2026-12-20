"""load_stats.py: helpers shared by the load-test summary tools (latency_summary, load_result,
steady_state). Standard library only. Not run on its own.

Percentiles are nearest rank: the p-th percentile of n sorted values is the value at rank
ceil(p * n / 100), counted from 1. For n = 100, p99 is the 99th value, not the largest.
Times are parsed to timezone-aware UTC datetimes; every time these tools read is written in UTC
with a trailing Z (probe.csv, meta.txt, docker_stats.csv, host_load.csv, the job's # lines).
"""
import csv
import datetime as dt
import math
import pathlib
import re

LATENCY_TARGET_S = 30.0                 # the brief's landed-to-queryable target
STEADY_STATE_MARK = "## Steady state"   # results.md: the section steady_state.py writes
META_SKIPPED = ("limits:", "status_after:", "#")   # meta.txt lines that are not key=value pairs
# docker stats memory units -> MiB (docker prints binary units with "i", decimal ones without)
MEMORY_UNITS_MIB = {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0,
                    "kB": 1000 / 2**20, "MB": 1000**2 / 2**20, "GB": 1000**3 / 2**20}
MEMORY_SIZE = re.compile(r"^\s*([\d.]+)\s*([A-Za-z]+)\s*$")


def pct(values, p: float) -> float:
    """Nearest-rank p-th percentile of values; NaN when there are none."""
    ordered = sorted(values)
    if not ordered:
        return float("nan")
    rank = math.ceil(p * len(ordered) / 100)
    return ordered[min(max(rank, 1), len(ordered)) - 1]


def utc_time(text: str) -> dt.datetime:
    """'2026-12-18T15:45:27Z' or '2026-12-18T15:45:27.123456Z' -> aware UTC datetime."""
    stamp = text.strip()
    if not stamp.endswith("Z"):
        raise ValueError(f"time {text!r} has no trailing Z (UTC expected)")
    whole, _, fraction = stamp[:-1].partition(".")
    parsed = dt.datetime.strptime(whole, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.timezone.utc)
    if not fraction:
        return parsed
    return parsed + dt.timedelta(microseconds=int(fraction.ljust(6, "0")[:6]))


def mib(size: str) -> float:
    """docker stats memory such as '1.381GiB' or '512kB' -> MiB. Unknown units raise."""
    match = MEMORY_SIZE.match(size)
    if not match or match[2] not in MEMORY_UNITS_MIB:
        raise ValueError(f"memory size {size!r}: unknown format or unit")
    return float(match[1]) * MEMORY_UNITS_MIB[match[2]]


def read_csv(path) -> list:
    """Every row of a CSV with a header line, as dicts."""
    with open(path, encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def read_meta(step_dir: pathlib.Path) -> dict:
    """key=value pairs of a step's meta.txt, leaving out the limits:, status_after: and
    comment lines (they hold free text)."""
    meta = {}
    for line in (step_dir / "meta.txt").read_text(encoding="utf-8").splitlines():
        if line.startswith(META_SKIPPED):
            continue
        for pair in line.split():
            if "=" in pair:
                key, value = pair.split("=", 1)
                meta[key] = value
    return meta


def limits_line(step_dir: pathlib.Path) -> str:
    """The limits: line a step recorded in meta.txt, or '' if it has none."""
    for line in (step_dir / "meta.txt").read_text(encoding="utf-8").splitlines():
        if line.startswith("limits:"):
            return line
    return ""
