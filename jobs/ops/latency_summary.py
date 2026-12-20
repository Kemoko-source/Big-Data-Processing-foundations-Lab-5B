"""latency_summary.py <probe.csv> <job log> [--threshold 30]: summarise one run's
landed-to-queryable times for latency_report.md. Plain Python, standard library only.

From the probe CSV (jobs/ops/probe.py): per-file probe_s (outside measure) and job_s (the
job's own), as count, median, p95, p99 and max, and the files over the threshold; then the
same by 5-minute slice of landing time, to show any drift as the folder grows.
From the job log: the batch lines (files and time per batch), Spark's folder-listing
warnings ("Listed N file(s) in X ms"), and the trigger timing lines (where each trigger's
time went, from Spark's progress report), by slice, since listing time grows with the folder.
"""
import argparse
import csv
import datetime as dt
import json
import re
import statistics

BATCH_LINE = re.compile(r"^# (\S+)Z batch (\d+): files=(\d+) .* took=([\d.]+)s")
LISTING_LINE = re.compile(r"^(\d\d/\d\d/\d\d \d\d:\d\d:\d\d) WARN FileStreamSource: Listed (\d+) "
                          r"file\(s\) in (\d+) ms")
TRIGGER_LINE = re.compile(r"^# (\S+)Z trigger (\d+): rows=(\d+) durationMs=(\{.*\})")
TRIGGER_PARTS = ["latestOffset", "getBatch", "queryPlanning", "addBatch", "walCommit",
                 "commitOffsets", "triggerExecution"]
SHOWN_OVER = 20   # files over the threshold listed by name


def pct(xs, p):
    xs = sorted(xs)
    if not xs:
        return float("nan")
    rank_index = max(0, min(len(xs) - 1, round(p / 100 * len(xs) + 0.5) - 1))   # nearest rank
    return xs[rank_index]


def stats(xs):
    return (f"n={len(xs):4d}  median={statistics.median(xs):6.2f}  p95={pct(xs, 95):6.2f}  "
            f"p99={pct(xs, 99):6.2f}  max={max(xs):6.2f}" if xs else "n=0")


def ts(text):
    return dt.datetime.strptime(text.replace("Z", ""), "%Y-%m-%dT%H:%M:%S.%f")


def slice_of(at, start, slice_minutes):
    return int((at - start).total_seconds() // (slice_minutes * 60))


def slice_label(k, slice_minutes):
    return f"{k * slice_minutes:3d}-{(k + 1) * slice_minutes:3d}"


def summarise_probe(rows, threshold, slice_minutes):
    """Prints the probe and job times, the files over the threshold, and the time by slice;
    returns when the first file landed."""
    probe = [float(r["probe_s"]) for r in rows]
    job = [float(r["job_s"]) for r in rows]
    first_landed = min(ts(r["landed_at"]) for r in rows)
    print(f"files measured: {len(rows)}, first landed {first_landed:%Y-%m-%dT%H:%M:%SZ}, "
          f"last landed {max(ts(r['landed_at']) for r in rows):%Y-%m-%dT%H:%M:%SZ}")
    print(f"landed-to-queryable, probe (seconds): {stats(probe)}")
    print(f"landed-to-commit, job (seconds):      {stats(job)}")
    over = [r for r in rows if float(r["probe_s"]) > threshold]
    print(f"files over {threshold:g} s (probe): {len(over)}")
    for r in over[:SHOWN_OVER]:
        print(f"  {r['file_name']} probe_s={r['probe_s']} job_s={r['job_s']}")

    print(f"\nby {slice_minutes}-minute slice of landing time (probe seconds):")
    slices = {}
    for r in rows:
        slices.setdefault(slice_of(ts(r["landed_at"]), first_landed, slice_minutes), []).append(float(r["probe_s"]))
    for k in sorted(slices):
        print(f"  minutes {slice_label(k, slice_minutes)}: {stats(slices[k])}")
    return first_landed


def summarise_batches(log_lines, since, first_landed, slice_minutes):
    """Batch lines and Spark's slow-listing warnings from <since> on."""
    batches, listings = [], []
    for line in log_lines:
        match = BATCH_LINE.match(line)
        if match:
            batches.append((ts(match[1]), int(match[2]), int(match[3]), float(match[4])))
        match = LISTING_LINE.match(line)
        if match:
            listings.append((dt.datetime.strptime(match[1], "%y/%m/%d %H:%M:%S"), int(match[2]), int(match[3])))
    batches = [b for b in batches if b[0] >= since]
    listings = [x for x in listings if x[0] >= since]
    print(f"\nbatches with files: {len(batches)}; files per batch: "
          f"{stats([b[2] for b in batches])}")
    print(f"batch write time (s): {stats([b[3] for b in batches])}")
    print(f"Spark folder-listing warnings: {len(listings)} (Spark logs one when a listing takes "
          f"over 2 s)")
    by_slice = {}
    for at, files_listed, listing_ms in listings:
        by_slice.setdefault(slice_of(at, first_landed, slice_minutes), []).append((files_listed, listing_ms / 1000))
    for k in sorted(by_slice):
        found = by_slice[k]
        print(f"  minutes {slice_label(k, slice_minutes)}: "
              f"{len(found)} slow listings, files listed {min(n for n, _ in found)}-"
              f"{max(n for n, _ in found)}, listing s {stats([s for _, s in found])}")


def summarise_triggers(log_lines, since, first_landed, slice_minutes):
    """Trigger timing lines (stream_events.py TriggerTimes): median ms of each part, by slice."""
    by_slice = {}
    for line in log_lines:
        match = TRIGGER_LINE.match(line)
        if match and ts(match[1]) >= since:
            by_slice.setdefault(slice_of(ts(match[1]), first_landed, slice_minutes), []).append(json.loads(match[4]))
    if not by_slice:
        return
    print(f"\ntrigger time by part, median / p95 ms per {slice_minutes}-minute slice "
          f"(latestOffset = list the folder; addBatch = read, clean and write the batch; "
          f"walCommit, commitOffsets = checkpoint writes):")
    print("  minutes   triggers  " + "  ".join(f"{part:>16}" for part in TRIGGER_PARTS))
    for k in sorted(by_slice):
        triggers = by_slice[k]
        cells = []
        for part in TRIGGER_PARTS:
            xs = [durations.get(part, 0) for durations in triggers]
            cells.append(f"{statistics.median(xs):7.0f} /{pct(xs, 95):7.0f}")
        print(f"  {slice_label(k, slice_minutes)}  {len(triggers):9d}  "
              + "  ".join(f"{c:>16}" for c in cells))


def main():
    parser = argparse.ArgumentParser(description="Landed-to-queryable summary of one run")
    parser.add_argument("probe_csv")
    parser.add_argument("job_log")
    parser.add_argument("--threshold", type=float, default=30.0)
    parser.add_argument("--slice-minutes", type=int, default=5)
    args = parser.parse_args()

    with open(args.probe_csv, encoding="utf-8") as source:
        rows = list(csv.DictReader(source))
    with open(args.job_log, encoding="utf-8", errors="replace") as source:
        log_lines = source.readlines()
    first_landed = summarise_probe(rows, args.threshold, args.slice_minutes)
    since = first_landed - dt.timedelta(minutes=1)   # the run's own lines, not an earlier run's
    summarise_batches(log_lines, since, first_landed, args.slice_minutes)
    summarise_triggers(log_lines, since, first_landed, args.slice_minutes)


if __name__ == "__main__":
    main()
