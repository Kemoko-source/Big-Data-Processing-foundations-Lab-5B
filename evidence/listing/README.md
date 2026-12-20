# evidence/listing/: index

Why the feed and the checkpoints moved to Docker volumes (ADR-004). `jobs/ops/listing_bench.py`
ran through `scripts/submit.sh`. Spark container 2 CPU / 4 GB, local[2].

| file | run | cited in |
|---|---|---|
| `listing_bench.txt` | 17 Dec 15:17Z: listing the 598 files of `landing/live` on the Windows bind mount against a copy on the container's own filesystem, with Hadoop's listing (what Spark uses) and Python's `scandir`; no job running | ADR-004, `latency_report.md` |
| `checkpoint_listing_bench.txt` | 17 Dec 15:44Z: the same for the checkpoint's `offsets/` folder of live2_v1, bind mount against a copy; `--repeat 7`, medians only. live2_v1 was running but idle | ADR-004, `latency_report.md` |
| `listing_bench.stderr.log` | Spark's stderr for both runs (the second run appended to it) | |
