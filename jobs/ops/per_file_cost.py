"""Per-file processing cost of a load step, from the job's own log (read only).

For each batch with files: took (the job's read, clean and write time), and Spark's
triggerExecution, addBatch and getBatch from the trigger line of the same batch id, each
divided by the batch's file count. Prints totals / total files and the median per batch, and
the ratio of the first step to the second.

    python3 jobs/ops/per_file_cost.py evidence/load/<step_a>/job.log evidence/load/<step_b>/job.log
"""
import argparse
import json
import re
import statistics

BATCH_LINE = re.compile(r"batch (\d+): files=(\d+).*took=([\d.]+)s")
TRIGGER_LINE = re.compile(r"trigger (\d+): rows=\d+ durationMs=(\{.*\})")
MEASURES = ("took", "triggerExecution", "addBatch", "getBatch")


def read_log(path):
    """batch id -> (files, took ms), and batch id -> Spark's durationMs of that trigger."""
    batches, triggers = {}, {}
    with open(path, encoding="utf-8") as log:
        for line in log:
            match = BATCH_LINE.search(line)
            if match:
                batches[int(match[1])] = (int(match[2]), float(match[3]) * 1000)
            match = TRIGGER_LINE.search(line)
            if match:
                triggers[int(match[1])] = json.loads(match[2])
    return batches, triggers


def per_file(path):
    """For each measure: (total ms / total files, median of ms / files per batch)."""
    batches, triggers = read_log(path)
    batch_ids = [i for i in batches if i in triggers and batches[i][0] > 0]
    files = sum(batches[i][0] for i in batch_ids)
    ms_of = {"took": lambda i: batches[i][1],
             "triggerExecution": lambda i: triggers[i]["triggerExecution"],
             "addBatch": lambda i: triggers[i].get("addBatch", 0),
             "getBatch": lambda i: triggers[i].get("getBatch", 0)}
    cost = {"batches": len(batch_ids), "files": files}
    for name in MEASURES:
        ms = ms_of[name]
        cost[name] = (sum(ms(i) for i in batch_ids) / files,
                      statistics.median(ms(i) / batches[i][0] for i in batch_ids))
    return cost


def main():
    parser = argparse.ArgumentParser(description="Per-file processing cost of two load steps")
    parser.add_argument("log_a", help="job.log of the first step (A)")
    parser.add_argument("log_b", help="job.log of the second step (B)")
    args = parser.parse_args()
    cost_a, cost_b = per_file(args.log_a), per_file(args.log_b)
    print(f"A {args.log_a}: {cost_a['batches']} batches, {cost_a['files']} files")
    print(f"B {args.log_b}: {cost_b['batches']} batches, {cost_b['files']} files")
    print(f"{'ms per file':<18} {'A total/files':>14} {'A median':>9} {'B total/files':>14} {'B median':>9} {'A/B total':>10} {'A/B median':>11}")
    for name in MEASURES:
        (total_a, median_a), (total_b, median_b) = cost_a[name], cost_b[name]
        print(f"{name:<18} {total_a:>14.1f} {median_a:>9.1f} {total_b:>14.1f} {median_b:>9.1f} "
              f"{total_a / total_b:>10.2f} {median_a / median_b:>11.2f}")


if __name__ == "__main__":
    main()
