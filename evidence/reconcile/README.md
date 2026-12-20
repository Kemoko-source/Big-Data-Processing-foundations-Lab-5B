# evidence/reconcile/: index

Every file here was written by `./scripts/reconcile.sh <schema> <stream>=<folder> [...]`
(`jobs/reconcile.py` in the Spark container, 2 CPU / 4 GB, local[2]). It compares the files on disk
with every table (checks R1 to R8). The name is `<schema>_<UTC start>.txt`. Each `.txt` starts
with the limits, the schema, the streams and their folders, and ends with `# RECONCILED` or
`# N FAILED`. Load steps also keep a copy as `evidence/load/<step>/reconcile.txt` (same run).

Each `.stderr.log` is Spark's own stderr for the same run. Every one has the same harmless lines:
`WARN FileStreamSink: Assume no metadata directory` and a `java.io.FileNotFoundException` stack
trace for the `events_*.csv` glob. Spark looks for a `_spark_metadata` folder, finds none, and
carries on. They are not errors of the check.

## Status

Two files end in FAIL, as expected. Every other `.txt` ends in `# RECONCILED`.

| file | result | why |
|---|---|---|
| `rehearsal_20261219T223409Z.txt` | **FAIL, R1b (7 files)** | a false failure, kept on purpose: R1b raced the running job (files stored while the check ran counted as missing). R1b was fixed in the rehearsal and re-run 2 minutes later: `rehearsal_20261219T223549Z.txt`, RECONCILED. `postmortem.md` (timeline 22:34:09, action 2) |
| `load_r10000_20261218T132010Z.txt` | **FAIL, R1a (25,590 files never committed)** | the breaking step: at 10,000 ev/s the job never caught up. This is the load test's result, not a fault in the check. `latency_report.md` (load test), `evidence/load/r10000/` |

Reconciles of the three invalid load runs (host stalled or paused mid-step). The files are kept;
their figures are not used (`evidence/load/invalid/`):

| file | invalid run |
|---|---|
| `load_x3flash_20261217T185110Z.txt` | `evidence/load/invalid/x3flash_host_paused/` |
| `load_r1000_b_20261218T121003Z.txt` | `evidence/load/invalid/r1000_b_host_stalled/` |
| `load_p5_r1000_20261218T154428Z.txt` | `evidence/load/invalid/p5_r1000_host_standby/` |

## By schema

| schema (files) | run | cited in |
|---|---|---|
| `test_ops` (`test_ops_20261217T135949Z`) | runbook script test on the frozen dev feed, streams test_ops_v1 and test_ops_v2 (`evidence/runbook_test/`) | `runbook.md`, ADR-001 |
| `test_root` (`test_root_20261217T140057Z`) | first job runs on the dev feed and its replay (`evidence/job/`) | none (supporting) |
| `shopper` (`..._144605Z`, `..._150840Z`) | live run 1; after the re-upload | `150840Z`: `data_findings.md`, ADR-002 |
| `live2`, `live3`, `live4` | live runs 2 to 4 (`evidence/live2/` to `live4/`) | none by file name (supporting the latency summaries) |
| `load_*` | one per load step (`evidence/load/<step>/`); invalid runs above | `latency_report.md` (folder) |
| `test_poller` (`test_poller_20261218T133133Z`) | the plain-Python poller on the dev feed (`evidence/simpler/`) | none (supporting) |
| `alert_demo` (`alert_demo_20261219T194628Z`) | the alert demo (`evidence/alert/20261219T185918Z/reconcile.txt` is the same run) | `latency_report.md` (folder) |
| `rehearsal` (4 runs) | drill 1 rehearsal: `223409Z` FAIL above, `223549Z` the re-run, `224217Z` after the container kill, `225358Z` final with the job stopped (= `evidence/drill1_rehearsal/final_reconcile.txt`) | `postmortem.md`, `runbook.md` |
| `supdrill` (3 runs) | supervisor drill: `003852Z` after case (a), `004321Z` after (b), `011349Z` final (= `evidence/supervisor_drill/final_reconcile.txt`) | ADR-006 (folder) |
| `ckill` (2 runs) | container kill during a write: `013701Z` after attempt 2, `014244Z` final (= `evidence/drill1_container_kill_write/final_reconcile.txt`) | ADR-006 (folder) |

## Names

Re-run suffixes in schema names come from the load-step label. `_b` and `_c` (18 Dec) and
`_r2`/`_r3` (x3flash) both mean "the same step again". `evidence/load/README.md` says which
re-run supersedes which.

## 20 Dec, after the code review fixes

| file | run | result |
|---|---|---|
| `test_job_r20_20261220T153536Z.txt` | the refactored Spark job over the frozen dev feed (459 files, `/opt/kloudkart/landing_host`) | `# RECONCILED` |
| `test_job_r20_20261220T161701Z.txt` (+ `.stderr.log`) | the same schema again, after the final sloppiness fixes to `reconcile.py` and `reconcile.sh`; every line except the start and end times is the same as 153536Z | `# RECONCILED` |
| `test_poller_r20_20261220T153605Z.txt` | the refactored poller over the same files | `# RECONCILED` |
| `shopper_20261220T153700Z.txt` | live run 1's tables, re-checked read-only with the refactored reconcile (`./scripts/reconcile.sh shopper live_v1=/opt/kloudkart/landing_host/live`) | `# RECONCILED`, including the new check R2c |
| `shopper_20261220T153745Z.txt` | a deliberate refusal test: the same command with the wrong folder `/opt/kloudkart/landing/live` | refused with a clear message, exit 2; it used to end in a Spark traceback |
| `dbdown_20261220t153937z_20261220T154820Z.txt` | the database outage drill (`evidence/drill_db_outage/`); a copy is that folder's `reconcile.txt` | `# RECONCILED` |
