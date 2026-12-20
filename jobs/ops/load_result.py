"""load_result.py <evidence/load/<label>> [--spark-container N] [--db-container N]
[--host-threads 8]: turn one load step's files into one row of evidence/load/results.md.
Plain Python, standard library only. Run from the repo root as a module:
    PYTHONPATH=jobs python -m ops.load_result evidence/load/x3

results.md is a derived view: every figure in it is recomputed from the kept step folder, so a
re-run of a label replaces that label's row (the step folder, not the row, is the evidence).
The file is created with its header on first use; the intro then names the first step's
recorded limits and points to evidence/env/ for the machine.

Columns: rate asked; rate the generator achieved (its own closing line); files and rows
written; landed-to-queryable from the outside probe (median, p95, p99, max, nearest rank) and
files over the target (LATENCY_TARGET_S, 30 s), and the max for files that landed after the
first minute (WARMUP: the first trigger starts the job, so files of the first minute wait for
it); catch-up after the generator stopped; mean, p95 and max CPU of the Spark container and of
PostgreSQL while the generator ran (docker stats, % of one core: the Spark limit is 200 %);
Spark memory max; triggers that ran over 5 s; reconcile result; flags for what was hit.
The steady-state section (steady_state.py) leaves out STEADY_AFTER (two minutes), not one: it
also drops the backlog the warm-up builds, which takes about another minute to clear at the
higher rates.
Exit code 0 when the row was written; 2 on bad input.
"""
import argparse
import datetime as dt
import pathlib
import re
import statistics
import sys
from typing import NamedTuple, Optional

from ops.load_stats import (LATENCY_TARGET_S, STEADY_STATE_MARK, limits_line, mib, pct,
                            read_csv, read_meta, utc_time)

HEADER = ("| step | rate asked (ev/s) | flash | achieved (ev/s) | files | rows | median s | "
          f"p95 s | p99 s | max s | max s after 1st min | files > {LATENCY_TARGET_S:g} s | "
          "catch-up s | "
          "Spark CPU % mean / p95 / max | PostgreSQL CPU % mean / p95 / max | Spark mem max | "
          "triggers > 5 s | reconciled | flags |")
SEPARATOR = "|" + "---|" * (HEADER.count("|") - 1)
SPARK_CONTAINER = "kk05b-spark-1"      # defaults; the KK05B_PROJECT name and the bundle's
DB_CONTAINER = "kloudkart_analytics"   # fixed database container_name
HOST_THREADS = 8                       # logical CPUs of the machine that recorded the steps
SPARK_BUSY_MEAN_PCT = 160              # 80 % of the Spark container's 2 CPUs (200 % = both)
WARMUP = dt.timedelta(minutes=1)       # files landed this soon after the start wait for the
                                       # job's first trigger
DEFAULT_MINUTES = 5                    # load_step.sh's default step length
HOST_PAUSE_ALLOWANCE_S = 60            # generator wall time beyond its minutes: host paused
SHORT_OF_TARGET = 0.9                  # achieved below 90 % of the asked rate: its ceiling
CATCH_UP_LIMIT_S = 600                 # load_step.sh waits this long for the catch-up
GENERATOR_RATE = re.compile(r"achieved ([\d,.]+) events/s against a target of ([\d.]+), "
                            r"over ([\d,.]+)s")
GENERATOR_WRITTEN = re.compile(r"([\d,]+) file\(s\), ([\d,]+) row\(s\) written")


class GeneratorTotals(NamedTuple):
    """The generator's closing lines; None for each one its log does not hold."""
    achieved: Optional[float]   # events/s it achieved
    files: Optional[int]        # files written
    rows: Optional[int]         # rows written


def results_intro(step_dir: pathlib.Path) -> str:
    """The paragraph under results.md's title: the limits and how every column was measured."""
    return (f"Recorded limits of the first step ({step_dir.name}): {limits_line(step_dir)}. "
            "Generator in its own one-off container. PostgreSQL 16 container (no limit set). "
            "Host and Docker VM: evidence/env/ (the machine these steps were recorded on). "
            "Latency from the outside probe (1 s polls), nearest-rank percentiles. CPU from "
            "docker stats every 2 s while the generator ran, in % of one core (Spark's limit is "
            "200 %; it is bursty: idle between batches, up to 200 % while one runs, so the mean "
            "is the sustained load). The first files of each step wait for the job's first "
            "trigger (warm-up): see 'max s after 1st min'. Each step: evidence/load/<step>/.")


def generator_totals(step_dir: pathlib.Path) -> GeneratorTotals:
    """Achieved events/s, files written and rows written, from the generator's closing lines."""
    text = (step_dir / "generator.log").read_text(encoding="utf-8", errors="replace")
    rate_match = GENERATOR_RATE.search(text)
    achieved = float(rate_match[1].replace(",", "")) if rate_match else None
    written_match = GENERATOR_WRITTEN.search(text)
    if written_match:
        return GeneratorTotals(achieved, int(written_match[1].replace(",", "")),
                               int(written_match[2].replace(",", "")))
    return GeneratorTotals(achieved, None, None)


def container_load(step_dir: pathlib.Path, containers: dict, gen_start, gen_end):
    """CPU % samples of Spark and PostgreSQL, and Spark memory readings, while the generator
    ran. containers: {"spark": name, "db": name}."""
    cpu = {"spark": [], "db": []}
    spark_mem = []
    for sample in read_csv(step_dir / "docker_stats.csv"):
        try:
            at = utc_time(sample["at"])
            cpu_pct = float(sample["cpu_pct"])
        except (ValueError, KeyError, AttributeError):
            continue                    # a sampler line cut short when the step ended
        if not gen_start <= at <= gen_end:
            continue
        if sample["container"] == containers["spark"]:
            cpu["spark"].append(cpu_pct)
            spark_mem.append(sample["mem"].split("/")[0].strip())
        elif sample["container"] == containers["db"]:
            cpu["db"].append(cpu_pct)
    return cpu, spark_mem


def host_load_flag(step_dir: pathlib.Path, gen_start, gen_end, host_threads: int):
    """'host CPU mean …' from host_load.csv while the generator ran, or None without samples.
    typeperf's _Total is a % of all the host's logical CPUs."""
    path = step_dir / "host_load.csv"
    if not path.exists():
        return None
    host_cpu, vm_load = [], []
    for sample in read_csv(path):
        try:
            if gen_start <= utc_time(sample["at"]) <= gen_end:
                host_cpu.append(float(sample["host_cpu_pct"]))
                vm_load.append(float(sample["vm_load1"]))
        except (ValueError, KeyError, AttributeError):
            continue                    # a sample typeperf or the VM did not answer
    if not host_cpu:
        return None
    return (f"host CPU mean {statistics.mean(host_cpu):.0f} % of {host_threads} threads, "
            f"VM load mean {statistics.mean(vm_load):.1f}")


def flags_for(meta: dict, achieved, probe_s: list, spark_cpu: list, gen_start, gen_end) -> list:
    """What the step hit or what makes it doubtful, for the row's flags column."""
    rate = float(meta["rate"])
    minutes = float(meta.get("minutes", DEFAULT_MINUTES))
    flags = []
    wall = (gen_end - gen_start).total_seconds()
    if wall > minutes * 60 + HOST_PAUSE_ALLOWANCE_S:
        flags.append(f"HOST PAUSED? generator ran {wall:.0f} s of wall time for a "
                     f"{meta.get('minutes')}-minute step: invalid")
    if achieved is not None and achieved < SHORT_OF_TARGET * rate:
        flags.append("generator short of target")
    if probe_s and pct(probe_s, 99) > LATENCY_TARGET_S:
        flags.append(f"p99 over {LATENCY_TARGET_S:g} s")
    if meta.get("caught_up") != "yes":
        flags.append(f"did not catch up in {CATCH_UP_LIMIT_S} s")
    if meta.get("gen_exit", "0") != "0":
        flags.append(f"generator exit code {meta['gen_exit']}")
    if spark_cpu and statistics.mean(spark_cpu) >= SPARK_BUSY_MEAN_PCT:
        flags.append("Spark CPU busy on average (mean >= 80 % of its 2 CPUs)")
    return flags


def mean_p95_max(values: list) -> str:
    """Mean shows sustained load; p95 and max show the per-batch bursts."""
    if not values:
        return "n/a"
    return f"{statistics.mean(values):.0f} / {pct(values, 95):.0f} / {max(values):.0f}"


def thousands(number) -> str:
    """A whole number with thousands separators, or n/a for None."""
    return "n/a" if number is None else f"{number:,.0f}"


def result_row(step_dir: pathlib.Path, containers: dict, host_threads: int):
    """(label, results.md row) of one step folder, every figure recomputed from its files."""
    meta = read_meta(step_dir)
    achieved, files, rows = generator_totals(step_dir)
    gen_start, gen_end = utc_time(meta["gen_start"]), utc_time(meta["gen_end"])
    probe_rows = read_csv(step_dir / "probe.csv")
    if not probe_rows:
        raise ValueError(f"{step_dir / 'probe.csv'} has no file rows: nothing was measured")
    probe_s = [float(row["probe_s"]) for row in probe_rows]
    settled = [float(row["probe_s"]) for row in probe_rows
               if utc_time(row["landed_at"]) >= gen_start + WARMUP]
    cpu, spark_mem = container_load(step_dir, containers, gen_start, gen_end)
    mem_max = max(spark_mem, key=mib) if spark_mem else "n/a"
    with open(step_dir / "trigger_overruns.log", encoding="utf-8") as overrun_log:
        overruns = sum(1 for _ in overrun_log)
    reconcile_text = (step_dir / "reconcile.txt").read_text(encoding="utf-8")
    reconciled = "yes" if "# RECONCILED" in reconcile_text else "NO"
    flags = flags_for(meta, achieved, probe_s, cpu["spark"], gen_start, gen_end)
    if files is None:
        flags.append(f"generator.log has no 'written' line: achieved, files and rows not "
                     f"recorded ({len(probe_rows)} files landed per probe.csv; see meta.txt)")
    host_flag = host_load_flag(step_dir, gen_start, gen_end, host_threads)
    if host_flag:
        flags.append(host_flag)
    files_over = sum(1 for seconds in probe_s if seconds > LATENCY_TARGET_S)
    settled_max = f"{max(settled):.1f}" if settled else "n/a"   # n/a: none after the 1st min
    return meta["label"], (
        f"| {meta['label']} | {float(meta['rate']):g} | {meta.get('flash') or 'no'} | "
        f"{thousands(achieved)} | {thousands(files)} | {thousands(rows)} | "
        f"{statistics.median(probe_s):.1f} | {pct(probe_s, 95):.1f} | {pct(probe_s, 99):.1f} | "
        f"{max(probe_s):.1f} | {settled_max} | {files_over} | "
        f"{meta.get('catchup_s', 'n/a')} | {mean_p95_max(cpu['spark'])} | "
        f"{mean_p95_max(cpu['db'])} | {mem_max} | {overruns} | {reconciled} | "
        f"{'; '.join(flags) or 'none'} |")


def write_row(results_path: pathlib.Path, step_dir: pathlib.Path, label: str, row: str) -> None:
    """Put <row> in the main table, replacing the label's earlier row. The file has the main
    table, then (from STEADY_STATE_MARK on) the section steady_state.py writes; that is kept."""
    text = results_path.read_text(encoding="utf-8") if results_path.exists() else ""
    main_part, mark, tail = text.partition(STEADY_STATE_MARK)
    lines = (main_part.rstrip("\n").splitlines() if main_part.strip()
             else ["# Load test results", "", results_intro(step_dir), "", HEADER, SEPARATOR])
    lines = [line for line in lines if not line.startswith(f"| {label} |")] + [row]
    body = "\n".join(lines) + "\n"
    if mark:
        body += "\n" + mark + tail
    results_path.write_text(body, encoding="utf-8", newline="\n")


def main() -> int:
    """Write the step's row into results.md and print it."""
    parser = argparse.ArgumentParser(description="One load step's row of evidence/load/results.md")
    parser.add_argument("step_dir", type=pathlib.Path, help="evidence/load/<label>")
    parser.add_argument("--spark-container", default=SPARK_CONTAINER,
                        help="Spark container name in docker_stats.csv "
                             f"(default {SPARK_CONTAINER})")
    parser.add_argument("--db-container", default=DB_CONTAINER,
                        help="database container name in docker_stats.csv "
                             f"(default {DB_CONTAINER})")
    parser.add_argument("--host-threads", type=int, default=HOST_THREADS,
                        help="logical CPUs of the host that recorded host_load.csv")
    args = parser.parse_args()
    if not (args.step_dir / "meta.txt").exists():
        parser.error(f"{args.step_dir} has no meta.txt: not a load step folder")
    containers = {"spark": args.spark_container, "db": args.db_container}
    try:
        label, row = result_row(args.step_dir, containers, args.host_threads)
    except (OSError, KeyError, ValueError) as error:
        parser.error(f"{args.step_dir}: {type(error).__name__}: {error}")
    write_row(args.step_dir.parent / "results.md", args.step_dir, label, row)
    print(row)
    return 0


if __name__ == "__main__":
    sys.exit(main())
