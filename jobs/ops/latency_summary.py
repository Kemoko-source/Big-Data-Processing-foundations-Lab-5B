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
import json
import datetime as dt
import re
import statistics


def pct(xs, p):
    xs = sorted(xs)
    if not xs:
        return float("nan")
    k = max(0, min(len(xs) - 1, round(p / 100 * len(xs) + 0.5) - 1))   # nearest rank
    return xs[k]


def stats(xs):
    return (f"n={len(xs):4d}  median={statistics.median(xs):6.2f}  p95={pct(xs, 95):6.2f}  "
            f"p99={pct(xs, 99):6.2f}  max={max(xs):6.2f}" if xs else "n=0")


def ts(s):
    return dt.datetime.strptime(s.replace("Z", ""), "%Y-%m-%dT%H:%M:%S.%f")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("probe_csv")
    ap.add_argument("job_log")
    ap.add_argument("--threshold", type=float, default=30.0)
    ap.add_argument("--slice-minutes", type=int, default=5)
    a = ap.parse_args()

    rows = list(csv.DictReader(open(a.probe_csv, encoding="utf-8")))
    probe = [float(r["probe_s"]) for r in rows]
    job = [float(r["job_s"]) for r in rows]
    t0 = min(ts(r["landed_at"]) for r in rows)
    print(f"files measured: {len(rows)}, first landed {t0:%Y-%m-%dT%H:%M:%SZ}, "
          f"last landed {max(ts(r['landed_at']) for r in rows):%Y-%m-%dT%H:%M:%SZ}")
    print(f"landed-to-queryable, probe (seconds): {stats(probe)}")
    print(f"landed-to-commit, job (seconds):      {stats(job)}")
    over = [r for r in rows if float(r["probe_s"]) > a.threshold]
    print(f"files over {a.threshold:g} s (probe): {len(over)}")
    for r in over[:20]:
        print(f"  {r['file_name']} probe_s={r['probe_s']} job_s={r['job_s']}")

    print(f"\nby {a.slice_minutes}-minute slice of landing time (probe seconds):")
    slices = {}
    for r in rows:
        k = int((ts(r["landed_at"]) - t0).total_seconds() // (a.slice_minutes * 60))
        slices.setdefault(k, []).append(float(r["probe_s"]))
    for k in sorted(slices):
        print(f"  minutes {k * a.slice_minutes:3d}-{(k + 1) * a.slice_minutes:3d}: {stats(slices[k])}")

    batch = re.compile(r"^# (\S+)Z batch (\d+): files=(\d+) .* took=([\d.]+)s")
    listed = re.compile(r"^(\d\d/\d\d/\d\d \d\d:\d\d:\d\d) WARN FileStreamSource: Listed (\d+) "
                        r"file\(s\) in (\d+) ms")
    batches, lists = [], []
    for line in open(a.job_log, encoding="utf-8", errors="replace"):
        m = batch.match(line)
        if m:
            batches.append((ts(m[1]), int(m[2]), int(m[3]), float(m[4])))
        m = listed.match(line)
        if m:
            lists.append((dt.datetime.strptime(m[1], "%y/%m/%d %H:%M:%S"), int(m[2]), int(m[3])))
    batches = [b for b in batches if b[0] >= t0 - dt.timedelta(minutes=1)]
    lists = [x for x in lists if x[0] >= t0 - dt.timedelta(minutes=1)]
    print(f"\nbatches with files: {len(batches)}; files per batch: "
          f"{stats([b[2] for b in batches])}")
    print(f"batch write time (s): {stats([b[3] for b in batches])}")
    print(f"Spark folder-listing warnings: {len(lists)} (Spark logs one when a listing takes "
          f"over 2 s)")
    by = {}
    for t, n, ms in lists:
        k = int((t - t0).total_seconds() // (a.slice_minutes * 60))
        by.setdefault(k, []).append((n, ms / 1000))
    for k in sorted(by):
        v = by[k]
        print(f"  minutes {k * a.slice_minutes:3d}-{(k + 1) * a.slice_minutes:3d}: "
              f"{len(v)} slow listings, files listed {min(n for n, _ in v)}-"
              f"{max(n for n, _ in v)}, listing s {stats([s for _, s in v])}")

    # Trigger timing lines (stream_events.py TriggerTimes): median ms of each part, by slice.
    trig = re.compile(r"^# (\S+)Z trigger (\d+): rows=(\d+) durationMs=(\{.*\})")
    parts = {}
    for line in open(a.job_log, encoding="utf-8", errors="replace"):
        m = trig.match(line)
        if m and ts(m[1]) >= t0 - dt.timedelta(minutes=1):
            k = int((ts(m[1]) - t0).total_seconds() // (a.slice_minutes * 60))
            parts.setdefault(k, []).append(json.loads(m[4]))
    if parts:
        keys = ["latestOffset", "getBatch", "queryPlanning", "addBatch", "walCommit",
                "commitOffsets", "triggerExecution"]
        print(f"\ntrigger time by part, median / p95 ms per {a.slice_minutes}-minute slice "
              f"(latestOffset = list the folder; addBatch = read, clean and write the batch; "
              f"walCommit, commitOffsets = checkpoint writes):")
        print("  minutes   triggers  " + "  ".join(f"{k:>16}" for k in keys))
        for k in sorted(parts):
            v = parts[k]
            cells = []
            for key in keys:
                xs = [d.get(key, 0) for d in v]
                cells.append(f"{statistics.median(xs):7.0f} /{pct(xs, 95):7.0f}")
            print(f"  {k * a.slice_minutes:3d}-{(k + 1) * a.slice_minutes:3d}  {len(v):9d}  "
                  + "  ".join(f"{c:>16}" for c in cells))


if __name__ == "__main__":
    main()
