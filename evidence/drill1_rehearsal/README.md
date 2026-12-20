# evidence/drill1_rehearsal/: index

Drill 1 rehearsal, 19 Dec 2026, 22:28Z to 22:54Z (`postmortem.md`, `runbook.md` section 10).
Spark container 2 CPU / 4 GB, local[2], trigger 5 s; generator at normal pace; schema `rehearsal`,
stream `rehearsal_v1`, folder `/opt/kloudkart/landing/rehearsal`. The pipeline owner played both
the instructor and the on-call. `timeline.txt` lists every step in UTC.

| file | what it is |
|---|---|
| `timeline.txt` | every step, instructor and on-call, UTC |
| `instructor_kill.txt` | kill 1: `jobs/ops/drill_kill.py --schema rehearsal --stream rehearsal_v1` in the Spark container; SIGKILL of the job during batch 21's COPY |
| `instructor_container_kill.txt` | kill 2: a host-side watcher, run by hand, ran `docker kill kk05b-spark-1` at the next write. Batch 87 had already finished, so nothing was in flight. The watcher was later committed as `scripts/drill_container_kill.sh` and used in `evidence/drill1_container_kill_write/` |
| `step_outputs.txt` | the on-call's runbook steps after kill 1, each command and its output |
| `step_outputs_container_kill.txt` | the same after kill 2 |
| `alert.log` | the freshness alert during the rehearsal (fired and cleared) |
| `job.log`, `generator.log` | the job's log lines and the generator's output |
| `final_reconcile.txt` | reconcile with the job stopped: RECONCILED (same run as `evidence/reconcile/rehearsal_20261219T225358Z.txt`) |
| `refusal_check_20261220.txt` | 20 Dec 02:14Z, commit 643da46: `start_job.sh`, `job_status.sh` and `dc.sh exec` each refuse with exit 4 while the Spark container is down (postmortem). The name has a date stamp only |

The reconcile at 22:34:09Z failed one check (R1b). It was a false failure: the check raced the
running job. It was fixed and re-run at 22:35:49Z. See `evidence/reconcile/README.md`.
