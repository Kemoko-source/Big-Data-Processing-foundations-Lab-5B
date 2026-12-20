# evidence/fresh_clone/: index

The fresh-clone check, 20 Dec 2026, 00:09Z to 00:21Z. Does the pipeline reproduce from a new clone,
with only the feed and a new `.env`, following README.md step by step? Cited in README.

## How it was run

- Clone: `~/dev/lab5b_fresh_clone`, at commit b5074e2. It carried one local change. dc.sh,
  start_alert.sh, stop_alert.sh, start_job.sh and job_status.sh took the project name from
  `KK05B_PROJECT` (default `kk05b`). That let the clone run with project `kk05bclone`: its own
  containers and its own empty volumes (`kk05bclone_*`), beside the real stack's volumes. The change
  is the only script change the clone had. It was committed to main straight after the check, in
  89897cc.
- The real stack had to be down during the check, because the provided compose file fixes the
  database's `container_name` (`real_stack_down_up.txt`). It was brought down without `-v`, so its
  volumes and data stayed.
- The steps ran by hand from a scratch script. They were written down afterwards as
  `scripts/fresh_clone_check.sh`, which also logs the commit, the clone folder and KK05B_PROJECT
  at the top. The 00:11Z log below predates that script, so it does not show them; this index does.

## Files

| file | what it is |
|---|---|
| `20261220T001145Z/fresh_clone.log` | every step with its UTC time: `setup_env.sh cohort_1`, `dc.sh up -d --build`, `run_tests.sh`, a 4-minute feed with the job and the alert, a whole re-upload, counts before and after, `job_status.sh`, reconcile, and a check that the clone's password appears in no file except `.env` (value not printed) |
| `20261220T001145Z/test_pipeline.txt` | the clone's `run_tests.sh` output: ALL PASSED |
| `20261220T001145Z/reconcile.txt` | the clone's reconcile after the re-upload: RECONCILED |
| `20261220T001145Z/alert.log` | the clone's freshness alert (container `kk05bclone-alert-live-v1`) |
| `20261220T001145Z/clone_uncommitted_changes.txt` | `git diff --stat` in the clone, taken **after** the run. It lists the KK05B_PROJECT change above (dc.sh, job_status.sh, start_alert.sh, start_job.sh, stop_alert.sh), plus `evidence/tests/test_pipeline.txt` and `.stderr.log`, which the clone's own `run_tests.sh` rewrote. These are not hand edits to the pipeline |
| `real_stack_before.txt`, `real_stack_after.txt` | the real stack's fingerprint (volume creation times, row counts of every table in every schema) before and after. Apart from the header line they are identical: the check did not touch the real stack |
| `real_stack_down_up.txt` | the real stack taken down (no `-v`) before the check, the clone's own stack and volumes removed after it, and the real stack brought back up |

Spark container of the clone: the same 2 CPU / 4 GB limits (the provided compose file and `.env`).
The image rebuild in this check re-tagged the Spark image under a new id. See the note of
2026-12-20T11:29:41Z in `evidence/env/images_and_host.txt`.
