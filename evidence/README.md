# evidence/: index

The saved output behind every number in the documents. Each folder has its own `README.md` that
lists its files, the command or run that wrote each one, its status and where it is cited.

Rules for every file here:
- Records stay as they were written. A correction goes in the folder's README, an `INVALID.txt`
  or a dated note at the end of the record, never into the recorded lines. `load/README.md`
  ("Hand corrections to records") lists the few records edited by hand before this rule.
- Every timed figure states the CPU and memory it was measured on: the Spark container's pinned
  2 CPU / 4 GB (local[2]) unless the file says otherwise. Times are UTC.
- A file is valid unless its folder README says superseded, invalid or deliberate failure.

| folder | what it holds | main documents citing it |
|---|---|---|
| `diagnosis/` | read-only feed checks D01 to D14, the purchase bridge, checkout in purchases | `data_findings.md`, ADR-002, ADR-003 |
| `feed/` | generator logs of every run, quarantine by reason | `data_findings.md`, `latency_report.md` |
| `job/` | the job's first runs on the dev feed (17 Dec) | supporting only |
| `runbook_test/` | start/stop/status scripts and the checkpoint deletion test (17 Dec) | `runbook.md` |
| `live/`, `live2/`, `live3/`, `live4/` | live runs 1 to 4 at today's volume, one change per run | `latency_report.md`, ADR-001, ADR-004 |
| `replay_live/` | the whole re-upload during live run 1 | `data_findings.md`, ADR-002 |
| `listing/` | folder-listing cost, bind mount against a container folder | ADR-004 |
| `load/` | load test steps, `results.md` (derived), `invalid/` | `latency_report.md`, ADR-005 |
| `reconcile/` | every reconcile run (files on disk against every table) | `latency_report.md`, `runbook.md` |
| `simpler/` | Spark job against the plain-Python poller, row for row | ADR-002, ADR-005 |
| `alert/` | the freshness alert shown firing and clearing | `latency_report.md` |
| `drill1_rehearsal/` | drill 1 rehearsal (19 Dec) | `postmortem.md`, `runbook.md` |
| `drill1_container_kill_write/` | container kill during a write (postmortem action 4) | `postmortem.md`, ADR-006 |
| `drill2/` | Drill 2 tooling tests | `runbook.md` |
| `supervisor_drill/` | the automatic-restart drill, plus the simulated Docker-down drill | ADR-006, README |
| `tests/` | test suite runs | README, ADR-001, ADR-002 |
| `fresh_clone/` | the fresh-clone check, and the real stack unchanged after it | README |
| `refactor_live/` | the refactored job run live, compared row for row with the previous code | README |
| `env/` | image digests, versions, limits, host (`images_and_host.txt`, with dated notes at the end) | README |

## Names used over time

- Stamps: most files use `YYYYMMDDTHHMMSSZ` (for example `reconcile/live4_20261217T163654Z.txt`,
  `alert/20261219T185918Z/`). A few early or hand-named files use other forms:
  - minutes only: `alert/smoke_live4_20261219T1857Z.log`, `alert/20261219T185918Z/mailpit_inbox_1949Z.png`;
  - a date only: `drill1_rehearsal/refusal_check_20261220.txt`, `drill2/tooling_test_20261219.md`,
    `load/ladder_2026-12-18.log`;
  - no stamp: files inside a run folder, whose folder name or header carries the time.

  Tools changed on 20 Dec stamp their files to the second.
- Re-runs: a load step run again got `_b`, then `_c` (18 Dec), or `_r2`, `_r3` (the flash sale).
  Both styles mean "the same step again", and the earlier run is never overwritten.
  `load/README.md` says which re-run supersedes which.
- Probe error logs are `probe_<stream>.stderr.log` in `live/` and `probe.stderr.log` elsewhere.
  All of them are empty.
