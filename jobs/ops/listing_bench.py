"""listing_bench.py <folder> [<folder> ...] [--repeat N]: time the folder listing the streaming
file source does on every trigger, on each folder, N times, in one Spark driver.

Two measures per folder:
  hadoop_listStatus  the JVM call Spark's file source uses to list a local folder (Hadoop
                     FileSystem.listStatus, which fills in each entry's length and modification
                     time); timed with one call back to Python, so the JVM work dominates.
                     Counts every entry, subfolders included (landing/ has two).
  python_scandir     os.scandir + stat in the driver's Python, as a check from outside the JVM
Prints one line per run and a median per folder. Read-only.
"""
import argparse
import os
import statistics
import time

from kloudkart.session import spark_session


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("folders", nargs="+")
    ap.add_argument("--repeat", type=int, default=7)
    a = ap.parse_args()
    spark = spark_session("kloudkart-listing-bench")
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    res = {}
    for i in range(a.repeat):
        for folder in a.folders:
            path = jvm.org.apache.hadoop.fs.Path(f"file://{folder}")
            fs = path.getFileSystem(conf)
            t0 = time.perf_counter()
            st = fs.listStatus(path)          # inside the JVM: each file's length and mtime
            n = len(st)                        # one call back to Python, not one per file
            h = time.perf_counter() - t0
            t0 = time.perf_counter()
            m = 0
            with os.scandir(folder) as it:
                for e in it:
                    if e.is_file() and e.name.endswith(".csv"):
                        e.stat(); m += 1
            p = time.perf_counter() - t0
            res.setdefault(folder, []).append((h, p, n))
            print(f"run {i} {folder}: files={n} hadoop_listStatus={h * 1000:.0f} ms "
                  f"python_scandir={p * 1000:.0f} ms", flush=True)
    for folder, v in res.items():
        print(f"median {folder}: files={v[0][2]} hadoop_listStatus="
              f"{statistics.median(x[0] for x in v) * 1000:.0f} ms python_scandir="
              f"{statistics.median(x[1] for x in v) * 1000:.0f} ms (n={len(v)})", flush=True)


if __name__ == "__main__":
    main()
