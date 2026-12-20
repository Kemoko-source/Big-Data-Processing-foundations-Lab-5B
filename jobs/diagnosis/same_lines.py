"""same_lines.py <folder_a> <min_a> <max_a> <folder_b> <min_b> <max_b>: are two runs' data
lines the same, apart from event_time?

    cd jobs && python -m diagnosis.same_lines ../landing 63 461 ../landing/live 2 400

No Spark and no database: plain Python 3.10+; reads the two folders, writes nothing. Lines are
read, and blank and header lines skipped, by the job's own rules (kloudkart/plain_rules.py).
Each data line is compared as a multiset with its 2nd field (event_time) removed. Used to show
that live run 1 (landing/live, files 2-400) carries normal run 1's rows (landing/, files
63-461), so the job's tables for live run 1 reconcile data_findings.md.
Exit code 0 if the lines are the same, 1 if they differ.
"""
import argparse
import collections
import os
import re
import sys

from kloudkart import plain_rules as rules
from kloudkart.feed_contract import FILE_NAME_PATTERN

FILE_NAME = re.compile(FILE_NAME_PATTERN, re.ASCII)


def file_seq(name):
    """The file's sequence number, or None for a name that is not a feed file."""
    match = FILE_NAME.match(name)
    return int(match[1]) if match else None


def data_lines(folder, first_seq, last_seq):
    """(files read, multiset of data lines without their event_time field)."""
    names = [name for name in os.listdir(folder)
             if file_seq(name) is not None and first_seq <= file_seq(name) <= last_seq]
    counts = collections.Counter()
    for name in names:
        for line in rules.read_lines(os.path.join(folder, name)):
            if rules.is_blank(line) or rules.is_header(line):
                continue
            event_id, _event_time, rest = (line.split(",", 2) + ["", ""])[:3]
            counts[(event_id, rest)] += 1
    return len(names), counts


def main() -> int:
    """Parse the arguments, compare the two runs' lines, print counts."""
    parser = argparse.ArgumentParser(
        description="Are two runs' data lines the same, apart from event_time?")
    for side in ("a", "b"):
        parser.add_argument(f"folder_{side}", help=f"feed folder of run {side}")
        parser.add_argument(f"min_{side}", type=int, help="first file sequence number")
        parser.add_argument(f"max_{side}", type=int, help="last file sequence number")
    args = parser.parse_args()
    for folder in (args.folder_a, args.folder_b):
        if not os.path.isdir(folder):
            parser.error(f"folder {folder} not found")
    files_a, lines_a = data_lines(args.folder_a, args.min_a, args.max_a)
    files_b, lines_b = data_lines(args.folder_b, args.min_b, args.max_b)
    print(f"A {args.folder_a} files {args.min_a}-{args.max_a}: {files_a} files, "
          f"{sum(lines_a.values())} data lines")
    print(f"B {args.folder_b} files {args.min_b}-{args.max_b}: {files_b} files, "
          f"{sum(lines_b.values())} data lines")
    print(f"lines in A not in B: {sum((lines_a - lines_b).values())}")
    print(f"lines in B not in A: {sum((lines_b - lines_a).values())}")
    same = lines_a == lines_b
    print("RESULT: " + ("same lines apart from event_time" if same else "DIFFER"))
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
