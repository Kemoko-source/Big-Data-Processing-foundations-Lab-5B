"""load_result.py <evidence/load/<label>>: turn one load step's files into one row of
evidence/load/results.md (created with its header on first use; a re-run of a label replaces
its row). Plain Python, standard library only.

Columns: rate asked; rate the generator achieved (its own closing line); files and rows
written; landed-to-queryable from the outside probe (median, p95, p99, max) and files over
30 s, and the max for files that landed after the first minute (the first trigger warms the job
up); catch-up after the generator stopped; mean, p95 and max CPU of the Spark container and of
PostgreSQL while the generator ran (docker stats, % of one core: the Spark limit is 200 %);
Spark memory max; triggers that ran over 5 s; reconcile result; flags for what was hit.
"""
import csv
import datetime as dt
import pathlib
import re
import statistics
import sys

HEADER = ("| step | rate asked (ev/s) | flash | achieved (ev/s) | files | rows | median s | p95 s | "
          "p99 s | max s | max s after 1st min | files > 30 s | catch-up s | Spark CPU % mean / p95 / max | "
          "PostgreSQL CPU % mean / p95 / max | Spark mem max | triggers > 5 s | reconciled | flags |")
SEP = "|" + "---|" * (HEADER.count("|") - 1)


def pct(xs, p):
    xs = sorted(xs)
    return xs[max(0, min(len(xs) - 1, round(p / 100 * len(xs) + 0.5) - 1))] if xs else float("nan")


def ts(s):
    return dt.datetime.strptime(s.rstrip("Z").split(".")[0], "%Y-%m-%dT%H:%M:%S")


def main():
    d = pathlib.Path(sys.argv[1])
    meta = {}
    for line in (d / "meta.txt").read_text(encoding="utf-8").splitlines():
        for kv in line.split():
            if "=" in kv and not line.startswith(("limits:", "status_after:")):
                k, v = kv.split("=", 1)
                meta[k] = v
    gen = (d / "generator.log").read_text(encoding="utf-8", errors="replace")
    m = re.search(r"achieved ([\d,.]+) events/s against a target of ([\d.]+), over ([\d,.]+)s", gen)
    achieved = float(m[1].replace(",", "")) if m else float("nan")
    m = re.search(r"([\d,]+) file\(s\), ([\d,]+) row\(s\) written", gen)
    files, rows = (int(m[1].replace(",", "")), int(m[2].replace(",", ""))) if m else (0, 0)

    probe_rows = list(csv.DictReader(open(d / "probe.csv", encoding="utf-8")))
    probe = [float(r["probe_s"]) for r in probe_rows]
    g0, g1 = ts(meta["gen_start"]), ts(meta["gen_end"])
    # the job's first trigger starts it up (warm-up); files landed in the first minute show it
    settled = [float(r["probe_s"]) for r in probe_rows
               if ts(r["landed_at"]) >= g0 + dt.timedelta(minutes=1)]
    cpu = {"spark": [], "db": []}
    mem = []
    for r in csv.DictReader(open(d / "docker_stats.csv", encoding="utf-8")):
        try:
            t = ts(r["at"])
            c = float(r["cpu_pct"])
        except (ValueError, KeyError):
            continue
        if not g0 <= t <= g1:
            continue
        if r["container"] == "kk05b-spark-1":
            cpu["spark"].append(c)
            mem.append(r["mem"].split("/")[0].strip())
        elif r["container"] == "kloudkart_analytics":
            cpu["db"].append(c)

    def mib(s):
        n = float(re.match(r"[\d.]+", s)[0])
        return n * {"GiB": 1024, "MiB": 1, "KiB": 1 / 1024}.get(re.sub(r"[\d.]", "", s), 1)

    mem_max = max(mem, key=mib) if mem else "n/a"
    overruns = sum(1 for _ in open(d / "trigger_overruns.log", encoding="utf-8"))
    reconciled = "yes" if "# RECONCILED" in (d / "reconcile.txt").read_text(encoding="utf-8") else "NO"
    rate = float(meta["rate"])
    flags = []
    wall = (g1 - g0).total_seconds()
    if wall > float(meta.get("minutes", 5)) * 60 + 60:
        flags.append(f"HOST PAUSED? generator ran {wall:.0f} s of wall time for a "
                     f"{meta.get('minutes')}-minute step: invalid")
    if achieved < 0.9 * rate:
        flags.append("generator short of target")
    if probe and pct(probe, 99) > 30:
        flags.append("p99 over 30 s")
    if meta.get("caught_up") != "yes":
        flags.append("did not catch up in 600 s")
    if cpu["spark"] and statistics.mean(cpu["spark"]) >= 160:
        flags.append("Spark CPU busy on average (mean >= 80 % of its 2 CPUs)")

    host = d / "host_load.csv"
    if host.exists():
        hc, vl = [], []
        for r in csv.DictReader(open(host, encoding="utf-8")):
            try:
                if g0 <= ts(r["at"]) <= g1:
                    hc.append(float(r["host_cpu_pct"]))
                    vl.append(float(r["vm_load1"]))
            except (ValueError, KeyError):
                continue
        if hc:
            flags.append(f"host CPU mean {statistics.mean(hc):.0f} % of 8 threads, "
                          f"VM load mean {statistics.mean(vl):.1f}")

    def ms(xs):   # mean shows sustained load; p95 and max show the per-batch bursts
        return (f"{statistics.mean(xs):.0f} / {pct(xs, 95):.0f} / {max(xs):.0f}" if xs
                else "n/a")

    row = (f"| {meta['label']} | {rate:g} | {meta.get('flash') or 'no'} | {achieved:,.0f} | {files:,} | "
           f"{rows:,} | {statistics.median(probe):.1f} | {pct(probe, 95):.1f} | {pct(probe, 99):.1f} | "
           f"{max(probe):.1f} | {max(settled) if settled else float('nan'):.1f} | {sum(1 for x in probe if x > 30)} | {meta.get('catchup_s', 'n/a')} | "
           f"{ms(cpu['spark'])} | {ms(cpu['db'])} | {mem_max} | {overruns} | {reconciled} | "
           f"{'; '.join(flags) or 'none'} |")
    res = d.parent / "results.md"
    # The file has the main table, then (from "## Steady state" on) the steady-state section
    # written by steady_state.py. Rows go into the main table only; the rest is kept.
    text = res.read_text(encoding="utf-8") if res.exists() else ""
    main_part, mark, tail = text.partition("## Steady state")
    lines = main_part.rstrip("\n").splitlines() if main_part.strip() else [
        "# Load test results", "",
        "Spark container 2 CPU / 4 GB (cgroup), local[2], trigger 5 s; landing and checkpoints on "
        "Docker volumes; generator in its own one-off container (own 2 CPU / 4 GB). PostgreSQL 16 "
        "container (no limit set). Host i7-10510U 4C/8T, 31.8 GiB; Docker Desktop WSL2 VM 8 CPU / "
        "15.5 GiB. Latency from the outside probe (1 s polls). CPU from docker stats every 2 s while "
        "the generator ran, in % of one core (Spark's limit is 200 %; it is bursty: idle between batches, "
        "up to 200 % while one runs, so the mean is the sustained load). The first files of each step "
        "wait for the job's first trigger (warm-up): see 'max s after 1st min'. Each step: "
        "evidence/load/<step>/.", "", HEADER, SEP]
    lines = [l for l in lines if not l.startswith(f"| {meta['label']} |")] + [row]
    body = "\n".join(lines) + "\n"
    if mark:
        body += "\n" + mark + tail
    res.write_text(body, encoding="utf-8", newline="\n")
    print(row)


if __name__ == "__main__":
    main()
