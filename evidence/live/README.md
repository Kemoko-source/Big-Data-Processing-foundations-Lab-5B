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
| `latency_summary_<stream>.txt` | `jobs/ops/latency_summary.py` on the probe CSV and the job's log; the first line says when it was made. Summaries can be regenerated from the two kept inputs (they were after the 20 Dec percentile fix, if the first line says 20 Dec; for live_v1 see the note below) |

| file | cited in |
|---|---|
| `clock_skew.txt` | `scripts/clock_skew.sh`, before the run: host against Spark container and PostgreSQL clocks, within measurement uncertainty. Cited in `latency_report.md` |
| `job_live_v1.log` | `data_findings.md` |
| `latency_summary_live_v1.txt` | `latency_report.md` |
| `probe_live_v1.csv`, `probe_live_v1.stderr.log` | input of the summary |

`latency_summary_live_v1.txt`, how it was made (noted 20 Dec 2026):
- It was made at 14:47Z on 17 Dec, right after the run. Its batch, listing and trigger sections
  read the job's full log then (`logs/live_v1.log`, Spark's own log, kept on the machine but not
  committed: `logs/` is git-ignored). The 61 slow-listing warnings come only from that log.
- The job kept running until 15:08Z for the re-upload (`evidence/replay_live/`), so
  `job_live_v1.log` holds 217 batches with files: the 208 before 14:47Z plus 9 re-upload batches
  that stored no new event. Re-running the tool today on the committed files therefore gives 217
  batches and no listing section; its probe figures are the same.
- On 20 Dec the four "by 5-minute slice" lines were recomputed with the nearest-rank percentile
  from `probe_live_v1.csv` and put in place of the old ones; the first line was not changed. The
  replaced values are in git (commit 4e5f961). The run's headline figures (median 7.17, p95
  14.38, p99 25.16, max 30.03) did not change.
