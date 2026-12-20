"""Are two runs' data lines the same, apart from event_time?

Python standard library only; reads the two folders, writes nothing. Each data line is
compared as a multiset with its 2nd field (event_time) removed; header and blank lines are
skipped. Used to show that live run 1 (landing/live, files 2-400) carries normal run 1's rows
(landing/, files 63-461), so the job's tables for live run 1 reconcile data_findings.md.

    python3 jobs/diagnosis/same_lines.py <folder_a> <min_a> <max_a> <folder_b> <min_b> <max_b>
"""
import argparse
import collections
import os
import re

NAME = re.compile(r"^events_(\d{6})_\d{8}T\d{6}\.csv$")


def file_seq(name):
    """The file's sequence number, or None for a name that is not a feed file."""
    match = NAME.match(name)
    return int(match[1]) if match else None


def data_lines(folder, first_seq, last_seq):
    """(files read, multiset of data lines without their event_time field)."""
    names = [name for name in os.listdir(folder)
             if file_seq(name) is not None and first_seq <= file_seq(name) <= last_seq]
    counts = collections.Counter()
    for name in names:
        with open(os.path.join(folder, name), encoding="utf-8", errors="replace") as source:
            for line in source:
                line = line.rstrip("\r\n")
                if not line.strip() or line.startswith("event_id,"):
                    continue
                fields = line.split(",", 2)   # event_id, event_time, the rest
                counts[(fields[0], fields[2] if len(fields) > 2 else "")] += 1
    return len(names), counts


def main():
    parser = argparse.ArgumentParser(description="Are two runs' data lines the same, apart from event_time?")
    for side in ("a", "b"):
        parser.add_argument(f"folder_{side}")
        parser.add_argument(f"min_{side}", type=int, help="first file sequence number")
        parser.add_argument(f"max_{side}", type=int, help="last file sequence number")
    args = parser.parse_args()
    files_a, lines_a = data_lines(args.folder_a, args.min_a, args.max_a)
    files_b, lines_b = data_lines(args.folder_b, args.min_b, args.max_b)
    print(f"A {args.folder_a} files {args.min_a}-{args.max_a}: {files_a} files, {sum(lines_a.values())} data lines")
    print(f"B {args.folder_b} files {args.min_b}-{args.max_b}: {files_b} files, {sum(lines_b.values())} data lines")
    print(f"lines in A not in B: {sum((lines_a - lines_b).values())}")
    print(f"lines in B not in A: {sum((lines_b - lines_a).values())}")
    print("RESULT: " + ("same lines apart from event_time" if lines_a == lines_b else "DIFFER"))


if __name__ == "__main__":
    main()
