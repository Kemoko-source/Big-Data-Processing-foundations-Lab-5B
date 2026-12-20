"""Per-file processing cost of a load step, from the job's own log (read only).

For each batch with files: took (the job's read, clean and write time), and Spark's
triggerExecution, addBatch and getBatch from the trigger line of the same batch id, each
divided by the batch's file count. Prints totals / total files and the median per batch, and
the ratio of the first step to the second.

    python3 jobs/ops/per_file_cost.py evidence/load/<step_a>/job.log evidence/load/<step_b>/job.log
"""
import json
import re
import statistics as st
import sys


def per_file(path):
    b, t = {}, {}
    for line in open(path, encoding="utf-8"):
        m = re.search(r"batch (\d+): files=(\d+).*took=([\d.]+)s", line)
        if m:
            b[int(m.group(1))] = (int(m.group(2)), float(m.group(3)) * 1000)
        m = re.search(r"trigger (\d+): rows=\d+ durationMs=(\{.*\})", line)
        if m:
            t[int(m.group(1))] = json.loads(m.group(2))
    ids = [i for i in b if i in t and b[i][0] > 0]
    files = sum(b[i][0] for i in ids)
    out = {"batches": len(ids), "files": files}
    for name, get in [("took", lambda i: b[i][1]),
                      ("triggerExecution", lambda i: t[i]["triggerExecution"]),
                      ("addBatch", lambda i: t[i].get("addBatch", 0)),
                      ("getBatch", lambda i: t[i].get("getBatch", 0))]:
        out[name] = (sum(get(i) for i in ids) / files, st.median(get(i) / b[i][0] for i in ids))
    return out


def main():
    a, b = sys.argv[1], sys.argv[2]
    ra, rb = per_file(a), per_file(b)
    print(f"A {a}: {ra['batches']} batches, {ra['files']} files")
    print(f"B {b}: {rb['batches']} batches, {rb['files']} files")
    print(f"{'ms per file':<18} {'A total/files':>14} {'A median':>9} {'B total/files':>14} {'B median':>9} {'A/B total':>10} {'A/B median':>11}")
    for k in ("took", "triggerExecution", "addBatch", "getBatch"):
        (at, am), (bt, bm) = ra[k], rb[k]
        print(f"{k:<18} {at:>14.1f} {am:>9.1f} {bt:>14.1f} {bm:>9.1f} {at / bt:>10.2f} {am / bm:>11.2f}")


if __name__ == "__main__":
    main()
