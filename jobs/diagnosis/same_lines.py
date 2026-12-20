"""Are two runs' data lines the same, apart from event_time?

Python standard library only; reads the two folders, writes nothing. Each data line is
compared as a multiset with its 2nd field (event_time) removed; header and blank lines are
skipped. Used to show that live run 1 (landing/live, files 2-400) carries normal run 1's rows
(landing/, files 63-461), so the job's tables for live run 1 reconcile data_findings.md.

    python3 jobs/diagnosis/same_lines.py <folder_a> <min_a> <max_a> <folder_b> <min_b> <max_b>
"""
import collections
import os
import re
import sys

NAME = re.compile(r"^events_(\d{6})_\d{8}T\d{6}\.csv$")


def lines(folder, lo, hi):
    names = [n for n in os.listdir(folder) if NAME.match(n) and lo <= int(NAME.match(n).group(1)) <= hi]
    c = collections.Counter()
    for n in names:
        for line in open(os.path.join(folder, n), encoding="utf-8", errors="replace"):
            line = line.rstrip("\r\n")
            if not line.strip() or line.startswith("event_id,"):
                continue
            p = line.split(",", 2)
            c[(p[0], p[2] if len(p) > 2 else "")] += 1
    return len(names), c


def main():
    fa, la, ha, fb, lb, hb = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], int(sys.argv[5]), int(sys.argv[6])
    na, a = lines(fa, la, ha)
    nb, b = lines(fb, lb, hb)
    print(f"A {fa} files {la}-{ha}: {na} files, {sum(a.values())} data lines")
    print(f"B {fb} files {lb}-{hb}: {nb} files, {sum(b.values())} data lines")
    print(f"lines in A not in B: {sum((a - b).values())}")
    print(f"lines in B not in A: {sum((b - a).values())}")
    print("RESULT: " + ("same lines apart from event_time" if a == b else "DIFFER"))


if __name__ == "__main__":
    main()
