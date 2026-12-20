# evidence/live4/: live run 4 (17 Dec, from 16:16Z)

Schema `live4`, stream `live4_v1`. The change from run 3: the checkpoints are on a Docker volume.
Generator log `evidence/feed/live_run_4.log`; reconcile
`evidence/reconcile/live4_20261217T163654Z.txt`. Also used by the Drill 2 tooling tests
(`evidence/drill2/`, read-only) and the alert smoke test (`evidence/alert/`).

Live runs 1 to 4 are 20-minute default-feed runs (cohort_1, 3 s interval) on the Spark container's
pinned 2 CPU / 4 GB, local[2], 5 s trigger. Each run changed one thing (`evidence/live4/comparison_runs_1-4.txt`).

| file pattern | written by |
|---|---|
| `job_<stream>.log` | `grep '^# '` of the job's log (`scripts/start_job.sh`): start, then one line per batch |
| `probe_<stream>.csv` | `jobs/ops/probe.py` in the Spark container, 1 s polls: landed-to-queryable per file, measured from outside the job |
| `probe*.stderr.log` | the probe's errors: empty (no errors) |
| `latency_summary_<stream>.txt` | `jobs/ops/latency_summary.py` on the probe CSV and the job's log; the first line says when it was made. Summaries can be regenerated from the two kept inputs (they were after the 20 Dec percentile fix, if the first line says 20 Dec) |

| file | cited in |
|---|---|
| `comparison_runs_1-4.txt` | the four runs side by side, written by hand from the four summaries; `latency_report.md` |
| `job_live4_v1.log` | ADR-001 |
| `latency_summary_live4_v1.txt` | ADR-001, `latency_report.md` |

Here the probe's error log is named `probe.stderr.log`.
