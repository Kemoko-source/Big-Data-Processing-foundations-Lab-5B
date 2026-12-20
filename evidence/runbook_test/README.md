# evidence/runbook_test/: index

`test_ops.log`, 17 Dec 13:50Z to 13:59Z: the runbook's start, stop and status scripts tested on the
frozen dev feed (`landing/`, 459 files). Schema `test_ops`, streams `test_ops_v1` and `test_ops_v2`.
Spark 2 CPU / 4 GB, local[2]. Cited in `runbook.md`.

The file is the job's own log (`# ` lines). Two stops landed mid-batch 0; the third start committed
batch 0 once; the fourth found nothing to do. Then the checkpoint deletion test ran: deleting
`checkpoints/test_ops_v1` and restarting under the same name was refused; `test_ops_v2` re-read every
file and stored 0 new events.

What was not saved. Line 3 says the scripts' own output (`job_status.sh`, `stop_job.sh`) "is in
the session": that output was not kept. What covers it:

- the job's log in this file, which records every start, every refusal and batch 0's one commit;
- `evidence/reconcile/test_ops_20261217T135949Z.txt`, both streams reconciled (RECONCILED);
- the same scripts' output, saved in full, in the drill 1 rehearsal
  (`evidence/drill1_rehearsal/step_outputs.txt`, `step_outputs_container_kill.txt`) and the
  refusal check (`evidence/drill1_rehearsal/refusal_check_20261220.txt`).
