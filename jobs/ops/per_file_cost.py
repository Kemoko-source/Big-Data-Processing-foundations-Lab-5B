"""per_file_cost.py <job.log A> <job.log B>: per-file processing cost of two load steps, from
the job's own logs (read only). Standard library only. Run from the repo root:
    python jobs/ops/per_file_cost.py evidence/load/r1000/job.log evidence/load/r1000_c/job.log

For each batch with files: took (the job's read, clean and write time), and Spark's
triggerExecution, addBatch and getBatch from the trigger line of the same batch id, each
divided by the batch's file count. Prints totals / total files and the median per batch, and
the ratio of the first step to the second.
Exit code 0; 2 when a log has no batch with files and a trigger line (nothing to compare).
"""
import argparse
import json
import re
import statistics
import sys
from typing import NamedTuple

BATCH_LINE = re.compile(r"batch (\d+): files=(\d+).*took=([\d.]+)s")
TRIGGER_LINE = re.compile(r"trigger (\d+): rows=\d+ durationMs=(\{.*\})")
MEASURES = ("took", "triggerExecution", "addBatch", "getBatch")


class Batch(NamedTuple):
    """One batch line of the job's log."""
    files: int          # files in the batch
    took_ms: float      # the job's own read, clean and write time


def read_log(path: str):
    """batch id -> Batch, and batch id -> Spark's durationMs of that trigger. A byte that is
    not UTF-8 (a line cut short when the log was copied) is replaced, not fatal."""
    batches, triggers = {}, {}
    with open(path, encoding="utf-8", errors="replace") as log:
        for line in log:
            match = BATCH_LINE.search(line)
            if match:
                batches[int(match[1])] = Batch(int(match[2]), float(match[3]) * 1000)
            match = TRIGGER_LINE.search(line)
            if match:
                triggers[int(match[1])] = json.loads(match[2])
    return batches, triggers


def measure_ms(measure: str, batch: Batch, trigger: dict) -> float:
    """Milliseconds one batch spent on <measure>: the job's own took, or a part of Spark's
    trigger time (0 when Spark did not report that part)."""
    if measure == "took":
        return batch.took_ms
    return trigger.get(measure, 0)


def per_file(path: str) -> dict:
    """For each measure: (total ms / total files, median of ms / files per batch)."""
    batches, triggers = read_log(path)
    batch_ids = [batch_id for batch_id in batches
                 if batch_id in triggers and batches[batch_id].files > 0]
    if not batch_ids:
        raise ValueError(f"{path}: no batch with files and a trigger line")
    files = sum(batches[batch_id].files for batch_id in batch_ids)
    cost = {"batches": len(batch_ids), "files": files}
    for measure in MEASURES:
        per_batch = [(measure_ms(measure, batches[batch_id], triggers[batch_id]),
                      batches[batch_id].files) for batch_id in batch_ids]
        cost[measure] = (sum(ms for ms, _ in per_batch) / files,
                         statistics.median(ms / batch_files for ms, batch_files in per_batch))
    return cost


def ratio(a: float, b: float) -> str:
    """a / b to two decimals, or n/a when b is 0."""
    return f"{a / b:.2f}" if b else "n/a"


def main() -> int:
    """Print the per-file cost of both steps and their ratios."""
    parser = argparse.ArgumentParser(description="Per-file processing cost of two load steps")
    parser.add_argument("log_a", help="job.log of the first step (A)")
    parser.add_argument("log_b", help="job.log of the second step (B)")
    args = parser.parse_args()
    try:
        cost_a, cost_b = per_file(args.log_a), per_file(args.log_b)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    print(f"A {args.log_a}: {cost_a['batches']} batches, {cost_a['files']} files")
    print(f"B {args.log_b}: {cost_b['batches']} batches, {cost_b['files']} files")
    print(f"{'ms per file':<18} {'A total/files':>14} {'A median':>9} {'B total/files':>14} "
          f"{'B median':>9} {'A/B total':>10} {'A/B median':>11}")
    for measure in MEASURES:
        (total_a, median_a), (total_b, median_b) = cost_a[measure], cost_b[measure]
        print(f"{measure:<18} {total_a:>14.1f} {median_a:>9.1f} {total_b:>14.1f} "
              f"{median_b:>9.1f} {ratio(total_a, total_b):>10} {ratio(median_a, median_b):>11}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
