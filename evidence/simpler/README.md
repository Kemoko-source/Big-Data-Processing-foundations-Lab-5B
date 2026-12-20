# evidence/simpler/: index

`compare_engines_dev_feed.txt`, 18 Dec 13:31Z: are the Spark job and the plain-Python poller
(`jobs/poller.py`) storing exactly the same rows from the same 459 files of the frozen dev feed?
Spark container 2 CPU / 4 GB. Command:
`./scripts/dc.sh exec -T spark python3 /opt/kloudkart/jobs/tests/compare_engines.py test_ops test_ops_v1 test_poller test_poller_v1` (as run then; the tool now imports the kloudkart package, so it runs as a module: see README.md, "Spark job against the poller").
Result: SAME ROWS in all five tables. Cited in ADR-002 and ADR-005.

Which code. The header says "current code". The Spark side is schema `test_ops`, written on
17 Dec 13:50Z to 13:58Z by the job of that day (`evidence/runbook_test/`). The poller side and
the comparison ran on 18 Dec, on the working tree after commit f92b0f1; the poller was committed
in 9bdba30. All of this predates the 20 Dec refactor (11c3160). `evidence/refactor_live/` shows
that the refactored job stores the same rows as the code before it (commit 9eb947e).

## Re-run on 20 Dec, after the code review fixes

`compare_engines_r20_*.txt`: the refactored Spark job (schema `test_job_r20`) and the refactored
poller (schema `test_poller_r20`) each read the same 459 dev-feed files again. Three comparisons,
each SAME ROWS in all five tables (35,519 events, 35,797 sources, 203 quarantine rows, 393
scoreboard cells):
- refactored job against the 17 Dec job (`test_ops`);
- refactored poller against the 18 Dec poller (`test_poller`);
- refactored job against refactored poller.

Both new schemas reconciled (`evidence/reconcile/test_job_r20_*`, `test_poller_r20_*`). Spark
container 2 CPU / 4 GB. compare_engines now checks first that each table's primary key is unique
on both sides.
