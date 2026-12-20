"""steady_state.py: rewrite the steady-state section of evidence/load/results.md from every
valid step folder (evidence/load/<step>/, not invalid/): latency of the files that landed two
minutes or more after the generator started, so the first trigger (warm-up) and the backlog
it builds are left out. Same probe data as the main table. Standard library only.
"""
import csv
import datetime as dt
import pathlib
import statistics

MARK = "## Steady state"
LATENCY_TARGET_S = 30   # the brief's landed-to-queryable target


def ts(s):
    return dt.datetime.strptime(s.rstrip("Z").split(".")[0], "%Y-%m-%dT%H:%M:%S")


def pct(xs, p):
    xs = sorted(xs)
    return xs[max(0, min(len(xs) - 1, round(p / 100 * len(xs) + 0.5) - 1))]


def main():
    root = pathlib.Path("evidence/load")
    rows = []
    for step_dir in root.iterdir():
        if not (step_dir / "meta.txt").exists():
            continue
        meta = {}
        for line in (step_dir / "meta.txt").read_text(encoding="utf-8").splitlines():
            if not line.startswith(("limits:", "status_after:")):
                meta.update(pair.split("=", 1) for pair in line.split() if "=" in pair)
        gen_start = ts(meta["gen_start"])
        with open(step_dir / "probe.csv", encoding="utf-8") as source:
            latencies = [float(r["probe_s"]) for r in csv.DictReader(source)
                         if ts(r["landed_at"]) >= gen_start + dt.timedelta(minutes=2)]
        rows.append((float(meta["rate"]), step_dir.name, latencies))
    out = [f"{MARK}: files that landed 2 minutes or more after the generator started", "",
           "The first minutes of each step include the job's first trigger (warm-up) and the "
           "backlog it builds; this table leaves them out. Same probe data.", "",
           "| step | rate asked (ev/s) | files | median s | p95 s | p99 s | max s | files > 30 s |",
           "|---|---|---|---|---|---|---|---|"]
    for rate, name, xs in sorted(rows):   # xs: seconds, landed to queryable
        if not xs:                     # nothing that landed after minute 2 was stored
            out.append(f"| {name} | {rate:g} | 0 | n/a | n/a | n/a | n/a | n/a (none of the files "
                       f"that landed after minute 2 was stored before the job was stopped) |")
            continue
        out.append(f"| {name} | {rate:g} | {len(xs)} | {statistics.median(xs):.1f} | "
                   f"{pct(xs, 95):.1f} | {pct(xs, 99):.1f} | {max(xs):.1f} | "
                   f"{sum(x > LATENCY_TARGET_S for x in xs)} |")
    results_path = root / "results.md"
    text = results_path.read_text(encoding="utf-8")
    head = text.split(MARK)[0].rstrip("\n")
    results_path.write_text(head + "\n\n" + "\n".join(out) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(out))


if __name__ == "__main__":
    main()
