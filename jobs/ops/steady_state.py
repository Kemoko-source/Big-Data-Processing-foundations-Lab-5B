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


def ts(s):
    return dt.datetime.strptime(s.rstrip("Z").split(".")[0], "%Y-%m-%dT%H:%M:%S")


def pct(xs, p):
    xs = sorted(xs)
    return xs[max(0, min(len(xs) - 1, round(p / 100 * len(xs) + 0.5) - 1))]


def main():
    root = pathlib.Path("evidence/load")
    rows = []
    for d in root.iterdir():
        if not (d / "meta.txt").exists():
            continue
        meta = {}
        for line in (d / "meta.txt").read_text(encoding="utf-8").splitlines():
            if not line.startswith(("limits:", "status_after:")):
                meta.update(kv.split("=", 1) for kv in line.split() if "=" in kv)
        g0 = ts(meta["gen_start"])
        xs = [float(r["probe_s"]) for r in csv.DictReader(open(d / "probe.csv", encoding="utf-8"))
              if ts(r["landed_at"]) >= g0 + dt.timedelta(minutes=2)]
        rows.append((float(meta["rate"]), d.name, xs))
    out = [f"{MARK}: files that landed 2 minutes or more after the generator started", "",
           "The first minutes of each step include the job's first trigger (warm-up) and the "
           "backlog it builds; this table leaves them out. Same probe data.", "",
           "| step | rate asked (ev/s) | files | median s | p95 s | p99 s | max s | files > 30 s |",
           "|---|---|---|---|---|---|---|---|"]
    for rate, name, xs in sorted(rows):
        if not xs:                     # nothing that landed after minute 2 was stored
            out.append(f"| {name} | {rate:g} | 0 | n/a | n/a | n/a | n/a | n/a (none of the files "
                       f"that landed after minute 2 was stored before the job was stopped) |")
            continue
        out.append(f"| {name} | {rate:g} | {len(xs)} | {statistics.median(xs):.1f} | "
                   f"{pct(xs, 95):.1f} | {pct(xs, 99):.1f} | {max(xs):.1f} | "
                   f"{sum(x > 30 for x in xs)} |")
    res = root / "results.md"
    text = res.read_text(encoding="utf-8")
    head = text.split(MARK)[0].rstrip("\n")
    res.write_text(head + "\n\n" + "\n".join(out) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(out))


if __name__ == "__main__":
    main()
