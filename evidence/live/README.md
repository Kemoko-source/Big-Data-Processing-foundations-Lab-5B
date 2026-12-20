# evidence/live/: live run 1 (17 Dec, 14:25Z to 14:45Z)

Schema `shopper`, stream `live_v1`, folder `/opt/kloudkart/landing/live`, on the Windows bind
mount (before ADR-004). The generator log is `evidence/feed/live_run_1.log`. The reconcile is
`evidence/reconcile/shopper_20261217T144605Z.txt`. The re-upload during this run is in
`evidence/replay_live/`.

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
| `clock_skew.txt` | `scripts/clock_skew.sh`, before the run: host against Spark container and PostgreSQL clocks, within measurement uncertainty. Cited in `latency_report.md` |
| `job_live_v1.log` | `data_findings.md` |
| `latency_summary_live_v1.txt` | `latency_report.md` |
| `probe_live_v1.csv`, `probe_live_v1.stderr.log` | input of the summary |
