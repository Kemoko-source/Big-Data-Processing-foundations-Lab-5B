"""latency_summary.py <probe.csv> <job log> [--threshold 30] [--slice-minutes 5]: summarise one
run's landed-to-queryable times for latency_report.md. Plain Python, standard library only.
Run from the repo root as a module:
    PYTHONPATH=jobs python -m ops.latency_summary evidence/load/x3/probe.csv logs/load_x3_v1.log

From the probe CSV (jobs/ops/probe.py): per-file probe_s (outside measure) and job_s (the
job's own), as count, median, p95, p99 and max (nearest rank, ops/load_stats.py), and the files
over the threshold; then the same by slice of landing time, to show any drift as the folder
grows. From the job log: the batch lines (files and time per batch), Spark's folder-listing
warnings ("Listed N file(s) in X ms"), and the trigger timing lines (where each trigger's time
went, from Spark's progress report), by slice, since listing time grows with the folder.

Times: the probe and the job's "# ...Z" lines are UTC. Spark's own log lines carry no zone
("yy/MM/dd HH:mm:ss", the container's local time); they are read as UTC because the Spark
container runs in UTC. This is checked on every run: in UTC, each Spark line's time lies
between the job's UTC lines around it in the log (within the second Spark rounds to); a warning
is printed for every Spark line out of that order, as another zone would put it.
Exit code 0; 2 on bad input (empty probe CSV, missing file).
"""
import argparse
import datetime as dt
import json
import re
import statistics
import sys
from typing import NamedTuple

from ops.load_stats import LATENCY_TARGET_S, pct, read_csv, utc_time

BATCH_LINE = re.compile(r"^# (\S+Z) batch (\d+): files=(\d+) .* took=([\d.]+)s")
UTC_LINE = re.compile(r"^# (\S+Z) ")
LISTING_LINE = re.compile(r"^(\d\d/\d\d/\d\d \d\d:\d\d:\d\d) WARN FileStreamSource: Listed "
                          r"(\d+) file\(s\) in (\d+) ms")
SPARK_TIME_FORMAT = "%y/%m/%d %H:%M:%S"
TRIGGER_LINE = re.compile(r"^# (\S+Z) trigger (\d+): rows=(\d+) durationMs=(\{.*\})")
TRIGGER_PARTS = ["latestOffset", "getBatch", "queryPlanning", "addBatch", "walCommit",
                 "commitOffsets", "triggerExecution"]
SHOWN_OVER = 20            # files over the threshold listed by name
SPARK_SLOW_LISTING_S = 2   # Spark logs a listing warning only when a listing takes longer
SPARK_TIME_ROUNDING = dt.timedelta(seconds=1)   # Spark's log times are whole seconds
RUN_LEAD_IN = dt.timedelta(minutes=1)   # log lines this long before the first file still count
DEFAULT_SLICE_MINUTES = 5


class BatchLine(NamedTuple):
    """One batch line of the job's log."""
    at: dt.datetime     # when the job logged it (UTC)
    files: int          # files in the batch
    took_s: float       # the job's read, clean and write time


class Listing(NamedTuple):
    """One Spark slow-listing warning."""
    at: dt.datetime     # Spark's log time, read as UTC
    files_listed: int   # files in the folder listing
    listing_s: float    # how long the listing took


def stats(values) -> str:
    """Count, median, p95, p99 and max of values on one line (n=0 when empty)."""
    if not values:
        return "n=0"
    return (f"n={len(values):4d}  median={statistics.median(values):6.2f}  "
            f"p95={pct(values, 95):6.2f}  p99={pct(values, 99):6.2f}  max={max(values):6.2f}")


def slice_of(at: dt.datetime, start: dt.datetime, slice_minutes: int) -> int:
    """Index of the slice <at> falls in, counting slices of slice_minutes from <start>."""
    return int((at - start).total_seconds() // (slice_minutes * 60))


def slice_label(index: int, slice_minutes: int) -> str:
    """'  5- 10': the minutes the slice covers."""
    return f"{index * slice_minutes:3d}-{(index + 1) * slice_minutes:3d}"


def summarise_probe(rows: list, threshold: float, slice_minutes: int) -> dt.datetime:
    """Prints the probe and job times, the files over the threshold, and the time by slice;
    returns when the first file landed."""
    probe_s = [float(row["probe_s"]) for row in rows]
    job_s = [float(row["job_s"]) for row in rows]
    landed = [utc_time(row["landed_at"]) for row in rows]
    first_landed = min(landed)
    print(f"files measured: {len(rows)}, first landed {first_landed:%Y-%m-%dT%H:%M:%SZ}, "
          f"last landed {max(landed):%Y-%m-%dT%H:%M:%SZ}")
    print(f"landed-to-queryable, probe (seconds): {stats(probe_s)}")
    print(f"landed-to-commit, job (seconds):      {stats(job_s)}")
    over = [row for row in rows if float(row["probe_s"]) > threshold]
    print(f"files over {threshold:g} s (probe): {len(over)}")
    for row in over[:SHOWN_OVER]:
        print(f"  {row['file_name']} probe_s={row['probe_s']} job_s={row['job_s']}")

    print(f"\nby {slice_minutes}-minute slice of landing time (probe seconds):")
    slices = {}
    for landed_at, seconds in zip(landed, probe_s):
        slices.setdefault(slice_of(landed_at, first_landed, slice_minutes), []).append(seconds)
    for index in sorted(slices):
        print(f"  minutes {slice_label(index, slice_minutes)}: {stats(slices[index])}")
    return first_landed


def spark_time(text: str) -> dt.datetime:
    """A Spark log4j time (no zone) read as UTC: see the module docstring."""
    return dt.datetime.strptime(text, SPARK_TIME_FORMAT).replace(tzinfo=dt.timezone.utc)


def spark_lines_out_of_order(log_lines: list) -> int:
    """Spark log lines whose time, read as UTC, is before the job's previous UTC line or after
    its next one (allowing Spark's whole-second rounding): 0 when the container runs in UTC."""
    entries = []   # (is_spark, time) in log order
    for line in log_lines:
        utc_match = UTC_LINE.match(line)
        if utc_match:
            entries.append((False, utc_time(utc_match[1])))
            continue
        listing_match = LISTING_LINE.match(line)
        if listing_match:
            entries.append((True, spark_time(listing_match[1])))
    out_of_order = 0
    previous_utc = None
    for index, (is_spark, at) in enumerate(entries):
        if not is_spark:
            previous_utc = at
            continue
        next_utc = next((later for later_is_spark, later in entries[index + 1:]
                         if not later_is_spark), None)
        if previous_utc is not None and at < previous_utc - SPARK_TIME_ROUNDING:
            out_of_order += 1
        elif next_utc is not None and at > next_utc + SPARK_TIME_ROUNDING:
            out_of_order += 1
    return out_of_order


def summarise_batches(log_lines: list, since: dt.datetime, first_landed: dt.datetime,
                      slice_minutes: int) -> None:
    """Batch lines and Spark's slow-listing warnings from <since> on."""
    batches, listings = [], []
    for line in log_lines:
        match = BATCH_LINE.match(line)
        if match:
            batches.append(BatchLine(utc_time(match[1]), int(match[3]), float(match[4])))
        match = LISTING_LINE.match(line)
        if match:
            listings.append(Listing(spark_time(match[1]), int(match[2]), int(match[3]) / 1000))
    batches = [batch for batch in batches if batch.at >= since]
    listings = [listing for listing in listings if listing.at >= since]
    out_of_order = spark_lines_out_of_order(log_lines)
    if out_of_order:
        print(f"\nWARNING: {out_of_order} Spark log line(s) fall outside the job's UTC lines "
              "around them: the container may not run in UTC; listing slices are unreliable")
    print(f"\nbatches with files: {len(batches)}; files per batch: "
          f"{stats([batch.files for batch in batches])}")
    print(f"batch write time (s): {stats([batch.took_s for batch in batches])}")
    print(f"Spark folder-listing warnings: {len(listings)} (Spark logs one when a listing takes "
          f"over {SPARK_SLOW_LISTING_S} s)")
    by_slice = {}
    for listing in listings:
        by_slice.setdefault(slice_of(listing.at, first_landed, slice_minutes), []).append(listing)
    for index in sorted(by_slice):
        found = by_slice[index]
        files_listed = [listing.files_listed for listing in found]
        print(f"  minutes {slice_label(index, slice_minutes)}: "
              f"{len(found)} slow listings, files listed {min(files_listed)}-"
              f"{max(files_listed)}, listing s {stats([listing.listing_s for listing in found])}")


def summarise_triggers(log_lines: list, since: dt.datetime, first_landed: dt.datetime,
                       slice_minutes: int) -> None:
    """Trigger timing lines (stream_events.py TriggerTimes): median ms of each part, by slice."""
    by_slice = {}
    for line in log_lines:
        match = TRIGGER_LINE.match(line)
        if match and utc_time(match[1]) >= since:
            by_slice.setdefault(slice_of(utc_time(match[1]), first_landed, slice_minutes),
                                []).append(json.loads(match[4]))
    if not by_slice:
        return
    print(f"\ntrigger time by part, median / p95 ms per {slice_minutes}-minute slice "
          f"(latestOffset = list the folder; addBatch = read, clean and write the batch; "
          f"walCommit, commitOffsets = checkpoint writes):")
    print("  minutes   triggers  " + "  ".join(f"{part:>16}" for part in TRIGGER_PARTS))
    for index in sorted(by_slice):
        triggers = by_slice[index]
        cells = []
        for part in TRIGGER_PARTS:
            part_ms = [durations.get(part, 0) for durations in triggers]
            cells.append(f"{statistics.median(part_ms):7.0f} /{pct(part_ms, 95):7.0f}")
        print(f"  {slice_label(index, slice_minutes)}  {len(triggers):9d}  "
              + "  ".join(f"{cell:>16}" for cell in cells))


def main() -> int:
    """Print the probe, batch and trigger summaries of one run."""
    parser = argparse.ArgumentParser(description="Landed-to-queryable summary of one run")
    parser.add_argument("probe_csv", help="the run's probe CSV (jobs/ops/probe.py)")
    parser.add_argument("job_log", help="the job's log of the same run")
    parser.add_argument("--threshold", type=float, default=LATENCY_TARGET_S,
                        help=f"seconds; files over it are listed (default {LATENCY_TARGET_S:g})")
    parser.add_argument("--slice-minutes", type=int, default=DEFAULT_SLICE_MINUTES,
                        help=f"slice length in minutes (default {DEFAULT_SLICE_MINUTES})")
    args = parser.parse_args()
    if args.slice_minutes < 1:
        parser.error("--slice-minutes must be 1 or more")
    try:
        rows = read_csv(args.probe_csv)
        with open(args.job_log, encoding="utf-8", errors="replace") as source:
            log_lines = source.readlines()
    except OSError as error:
        parser.error(str(error))
    if not rows:
        parser.error(f"{args.probe_csv} has no file rows: nothing was measured")
    first_landed = summarise_probe(rows, args.threshold, args.slice_minutes)
    since = first_landed - RUN_LEAD_IN   # the run's own lines, not an earlier run's
    summarise_batches(log_lines, since, first_landed, args.slice_minutes)
    summarise_triggers(log_lines, since, first_landed, args.slice_minutes)
    return 0


if __name__ == "__main__":
    sys.exit(main())
