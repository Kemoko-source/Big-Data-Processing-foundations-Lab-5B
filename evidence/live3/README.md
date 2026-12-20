# evidence/live3/: live run 3 (17 Dec, from 15:49Z)

Schema `live3`, stream `live3_v1`. The baseline with trigger timing: the job logs how long each
trigger's steps took. Generator log `evidence/feed/live_run_3.log`; reconcile
`evidence/reconcile/live3_20261217T160935Z.txt`. Cited in ADR-004 and `runbook.md` (folder), and
`latency_summary_live3_v1.txt` in `latency_report.md`.

Live runs 1 to 4 are 20-minute default-feed runs (cohort_1, 3 s interval) on the Spark container's
pinned 2 CPU / 4 GB, local[2], 5 s trigger. Each run changed one thing (`evidence/live4/comparison_runs_1-4.txt`).

| file pattern | written by |
|---|---|
| `job_<stream>.log` | `grep '^# '` of the job's log (`scripts/start_job.sh`): start, then one line per batch |
| `probe_<stream>.csv` | `jobs/ops/probe.py` in the Spark container, 1 s polls: landed-to-queryable per file, measured from outside the job |
| `probe*.stderr.log` | the probe's errors: empty (no errors) |
| `latency_summary_<stream>.txt` | `jobs/ops/latency_summary.py` on the probe CSV and the job's log; the first line says when it was made. Summaries can be regenerated from the two kept inputs (they were after the 20 Dec percentile fix, if the first line says 20 Dec) |

Here the probe's error log is named `probe.stderr.log`.
