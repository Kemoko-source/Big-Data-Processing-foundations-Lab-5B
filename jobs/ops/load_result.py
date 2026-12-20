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
import argparse
import csv
import datetime as dt
import pathlib
import re
import statistics

HEADER = ("| step | rate asked (ev/s) | flash | achieved (ev/s) | files | rows | median s | p95 s | "
          "p99 s | max s | max s after 1st min | files > 30 s | catch-up s | Spark CPU % mean / p95 / max | "
          "PostgreSQL CPU % mean / p95 / max | Spark mem max | triggers > 5 s | reconciled | flags |")
SEP = "|" + "---|" * (HEADER.count("|") - 1)
SPARK_CONTAINER = "kk05b-spark-1"
DB_CONTAINER = "kloudkart_analytics"
LATENCY_TARGET_S = 30            # the brief's landed-to-queryable target
SPARK_BUSY_MEAN_PCT = 160        # 80 % of the Spark container's 2 CPUs (200 % = both cores)
STEADY_STATE_MARK = "## Steady state"   # results.md section written by steady_state.py
RESULTS_INTRO = (
    "Spark container 2 CPU / 4 GB (cgroup), local[2], trigger 5 s; landing and checkpoints on "
    "Docker volumes; generator in its own one-off container (own 2 CPU / 4 GB). PostgreSQL 16 "
    "container (no limit set). Host i7-10510U 4C/8T, 31.8 GiB; Docker Desktop WSL2 VM 8 CPU / "
    "15.5 GiB. Latency from the outside probe (1 s polls). CPU from docker stats every 2 s while "
    "the generator ran, in % of one core (Spark's limit is 200 %; it is bursty: idle between batches, "
    "up to 200 % while one runs, so the mean is the sustained load). The first files of each step "
    "wait for the job's first trigger (warm-up): see 'max s after 1st min'. Each step: "
    "evidence/load/<step>/.")


def pct(xs, p):
    """Nearest-rank percentile; NaN for an empty list."""
    xs = sorted(xs)
    return xs[max(0, min(len(xs) - 1, round(p / 100 * len(xs) + 0.5) - 1))] if xs else float("nan")


def ts(text):
    return dt.datetime.strptime(text.rstrip("Z").split(".")[0], "%Y-%m-%dT%H:%M:%S")


def mib(size):
    """docker stats memory such as '1.381GiB' -> MiB."""
    number = float(re.match(r"[\d.]+", size)[0])
    return number * {"GiB": 1024, "MiB": 1, "KiB": 1 / 1024}.get(re.sub(r"[\d.]", "", size), 1)


def read_csv(path):
    with open(path, encoding="utf-8") as source:
        return list(csv.DictReader(source))


def read_meta(step_dir):
    """key=value pairs of meta.txt, leaving out the limits: and status_after: lines."""
    meta = {}
    for line in (step_dir / "meta.txt").read_text(encoding="utf-8").splitlines():
        if line.startswith(("limits:", "status_after:")):
            continue
        for pair in line.split():
            if "=" in pair:
                key, value = pair.split("=", 1)
                meta[key] = value
    return meta


def generator_totals(step_dir):
    """(achieved events/s, files written, rows written) from the generator's closing lines."""
    text = (step_dir / "generator.log").read_text(encoding="utf-8", errors="replace")
    match = re.search(r"achieved ([\d,.]+) events/s against a target of ([\d.]+), over ([\d,.]+)s", text)
    achieved = float(match[1].replace(",", "")) if match else float("nan")
    match = re.search(r"([\d,]+) file\(s\), ([\d,]+) row\(s\) written", text)
    files, rows = (int(match[1].replace(",", "")), int(match[2].replace(",", ""))) if match else (0, 0)
    return achieved, files, rows


def container_load(step_dir, gen_start, gen_end):
    """CPU % samples of Spark and PostgreSQL, and Spark memory readings, while the generator ran."""
    cpu = {"spark": [], "db": []}
    spark_mem = []
    for sample in read_csv(step_dir / "docker_stats.csv"):
        try:
            at = ts(sample["at"])
            cpu_pct = float(sample["cpu_pct"])
        except (ValueError, KeyError):
            continue
        if not gen_start <= at <= gen_end:
            continue
        if sample["container"] == SPARK_CONTAINER:
            cpu["spark"].append(cpu_pct)
            spark_mem.append(sample["mem"].split("/")[0].strip())
        elif sample["container"] == DB_CONTAINER:
            cpu["db"].append(cpu_pct)
    return cpu, spark_mem


def host_load_flag(step_dir, gen_start, gen_end):
    """'host CPU mean …' from host_load.csv while the generator ran, or None without samples."""
    path = step_dir / "host_load.csv"
    if not path.exists():
        return None
    host_cpu, vm_load = [], []
    for sample in read_csv(path):
        try:
            if gen_start <= ts(sample["at"]) <= gen_end:
                host_cpu.append(float(sample["host_cpu_pct"]))
                vm_load.append(float(sample["vm_load1"]))
        except (ValueError, KeyError):
            continue
    if not host_cpu:
        return None
    return (f"host CPU mean {statistics.mean(host_cpu):.0f} % of 8 threads, "
            f"VM load mean {statistics.mean(vm_load):.1f}")


def flags_for(meta, achieved, probe, spark_cpu, gen_start, gen_end):
    rate = float(meta["rate"])
    flags = []
    wall = (gen_end - gen_start).total_seconds()
    if wall > float(meta.get("minutes", 5)) * 60 + 60:
        flags.append(f"HOST PAUSED? generator ran {wall:.0f} s of wall time for a "
                     f"{meta.get('minutes')}-minute step: invalid")
    if achieved < 0.9 * rate:
        flags.append("generator short of target")
    if probe and pct(probe, 99) > LATENCY_TARGET_S:
        flags.append(f"p99 over {LATENCY_TARGET_S} s")
    if meta.get("caught_up") != "yes":
        flags.append("did not catch up in 600 s")
    if spark_cpu and statistics.mean(spark_cpu) >= SPARK_BUSY_MEAN_PCT:
        flags.append("Spark CPU busy on average (mean >= 80 % of its 2 CPUs)")
    return flags


def mean_p95_max(xs):
    """Mean shows sustained load; p95 and max show the per-batch bursts."""
    return f"{statistics.mean(xs):.0f} / {pct(xs, 95):.0f} / {max(xs):.0f}" if xs else "n/a"


def result_row(step_dir):
    meta = read_meta(step_dir)
    achieved, files, rows = generator_totals(step_dir)
    gen_start, gen_end = ts(meta["gen_start"]), ts(meta["gen_end"])
    probe_rows = read_csv(step_dir / "probe.csv")
    probe = [float(r["probe_s"]) for r in probe_rows]
    # the job's first trigger starts it up (warm-up); files landed in the first minute show it
    settled = [float(r["probe_s"]) for r in probe_rows
               if ts(r["landed_at"]) >= gen_start + dt.timedelta(minutes=1)]
    cpu, spark_mem = container_load(step_dir, gen_start, gen_end)
    mem_max = max(spark_mem, key=mib) if spark_mem else "n/a"
    with open(step_dir / "trigger_overruns.log", encoding="utf-8") as overrun_log:
        overruns = sum(1 for _ in overrun_log)
    reconciled = "yes" if "# RECONCILED" in (step_dir / "reconcile.txt").read_text(encoding="utf-8") else "NO"
    flags = flags_for(meta, achieved, probe, cpu["spark"], gen_start, gen_end)
    host_flag = host_load_flag(step_dir, gen_start, gen_end)
    if host_flag:
        flags.append(host_flag)
    rate = float(meta["rate"])
    files_over = sum(1 for x in probe if x > LATENCY_TARGET_S)
    settled_max = max(settled) if settled else float("nan")
    return meta["label"], (
        f"| {meta['label']} | {rate:g} | {meta.get('flash') or 'no'} | {achieved:,.0f} | {files:,} | "
        f"{rows:,} | {statistics.median(probe):.1f} | {pct(probe, 95):.1f} | {pct(probe, 99):.1f} | "
        f"{max(probe):.1f} | {settled_max:.1f} | {files_over} | {meta.get('catchup_s', 'n/a')} | "
        f"{mean_p95_max(cpu['spark'])} | {mean_p95_max(cpu['db'])} | {mem_max} | {overruns} | {reconciled} | "
        f"{'; '.join(flags) or 'none'} |")


def write_row(results_path, label, row):
    """Put <row> in the main table, replacing the label's earlier row. The file has the main
    table, then (from STEADY_STATE_MARK on) the section steady_state.py writes; that is kept."""
    text = results_path.read_text(encoding="utf-8") if results_path.exists() else ""
    main_part, mark, tail = text.partition(STEADY_STATE_MARK)
    lines = (main_part.rstrip("\n").splitlines() if main_part.strip()
             else ["# Load test results", "", RESULTS_INTRO, "", HEADER, SEP])
    lines = [line for line in lines if not line.startswith(f"| {label} |")] + [row]
    body = "\n".join(lines) + "\n"
    if mark:
        body += "\n" + mark + tail
    results_path.write_text(body, encoding="utf-8", newline="\n")


def main():
    parser = argparse.ArgumentParser(description="One load step's row of evidence/load/results.md")
    parser.add_argument("step_dir", type=pathlib.Path, help="evidence/load/<label>")
    step_dir = parser.parse_args().step_dir
    label, row = result_row(step_dir)
    write_row(step_dir.parent / "results.md", label, row)
    print(row)


if __name__ == "__main__":
    main()
