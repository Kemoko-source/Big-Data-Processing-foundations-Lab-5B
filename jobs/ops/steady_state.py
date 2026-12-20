"""steady_state.py [--root evidence/load]: rewrite the steady-state section of
<root>/results.md from every valid step folder (<root>/<step>/, not invalid/): latency of the
files that landed STEADY_AFTER (two minutes) or more after the generator started. The main
table's "max s after 1st min" leaves out only the first minute (the files that wait for the
job's first trigger); this section also leaves out the second, in which the backlog the warm-up
built is still being cleared at the higher rates. Same probe data as the main table,
nearest-rank percentiles (ops/load_stats.py). Standard library only. Run from the repo root:
    PYTHONPATH=jobs python -m ops.steady_state
Exit code 0; 2 on bad input (no results.md, a step folder without probe.csv).
"""
import argparse
import datetime as dt
import pathlib
import statistics
import sys

from ops.load_stats import (LATENCY_TARGET_S, STEADY_STATE_MARK, pct, read_csv, read_meta,
                            utc_time)

STEADY_AFTER = dt.timedelta(minutes=2)
STEADY_AFTER_MIN = STEADY_AFTER.total_seconds() / 60   # for the text: "2 minutes", "minute 2"
TABLE_HEADER = ("| step | rate asked (ev/s) | files | median s | p95 s | p99 s | max s | "
                f"files > {LATENCY_TARGET_S:g} s |")


def steady_latencies(step_dir: pathlib.Path):
    """(rate asked, step name, probe seconds of the files landed after STEADY_AFTER)."""
    meta = read_meta(step_dir)
    gen_start = utc_time(meta["gen_start"])
    latencies = [float(row["probe_s"]) for row in read_csv(step_dir / "probe.csv")
                 if utc_time(row["landed_at"]) >= gen_start + STEADY_AFTER]
    return float(meta["rate"]), step_dir.name, latencies


def table_row(rate: float, name: str, latencies: list) -> str:
    """The step's row of the steady-state table."""
    if not latencies:                   # nothing that landed after STEADY_AFTER was stored
        return (f"| {name} | {rate:g} | 0 | n/a | n/a | n/a | n/a | n/a (none of the files "
                f"that landed after minute {STEADY_AFTER_MIN:g} was stored before the job "
                "was stopped) |")
    over = sum(seconds > LATENCY_TARGET_S for seconds in latencies)
    return (f"| {name} | {rate:g} | {len(latencies)} | {statistics.median(latencies):.1f} | "
            f"{pct(latencies, 95):.1f} | {pct(latencies, 99):.1f} | {max(latencies):.1f} | "
            f"{over} |")


def main() -> int:
    """Rewrite results.md's steady-state section and print it."""
    parser = argparse.ArgumentParser(description="Steady-state section of results.md")
    parser.add_argument("--root", type=pathlib.Path, default=pathlib.Path("evidence/load"),
                        help="folder holding results.md and the step folders")
    root = parser.parse_args().root
    results_path = root / "results.md"
    if not results_path.exists():
        parser.error(f"{results_path} not found; run load_result.py for a step first")
    try:
        steps = [steady_latencies(step_dir) for step_dir in sorted(root.iterdir())
                 if (step_dir / "meta.txt").exists()]
    except (OSError, KeyError, ValueError) as error:
        parser.error(f"{type(error).__name__}: {error}")
    out = [f"{STEADY_STATE_MARK}: files that landed {STEADY_AFTER_MIN:g} minutes or more after "
           "the generator started", "",
           "The first minutes of each step include the job's first trigger (warm-up) and the "
           "backlog it builds; this table leaves them out. Same probe data.", "",
           TABLE_HEADER, "|---|---|---|---|---|---|---|---|"]
    out += [table_row(rate, name, latencies) for rate, name, latencies in sorted(steps)]
    text = results_path.read_text(encoding="utf-8")
    head = text.split(STEADY_STATE_MARK)[0].rstrip("\n")
    results_path.write_text(head + "\n\n" + "\n".join(out) + "\n", encoding="utf-8",
                            newline="\n")
    print("\n".join(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
