# evidence/tests/: index

Four test suites:

| suite | what it checks | where it runs |
|---|---|---|
| `jobs/tests/test_pipeline.py` | invented rows that make every quarantine reason and normalisation rule fire; then the PostgreSQL write, including a re-upload | in the Spark container (2 CPU / 4 GB, local[2]), against a throwaway schema |
| `jobs/tests/test_freshness_alert.py` | the alert's firing, reminder and clearing rules, with a fake clock | no database, no mail |
| `jobs/tests/test_supervisor_rules.py` | the supervisor's restart rules, with a fake clock | no Docker, no database |
| `jobs/tests/test_recount_in_sync.py` | `sql/recount/scoreboard_minute.sql` and `jobs/kloudkart/recount.py` hold the same recount query (added 20 Dec 15:27Z) | on the host, no database |

## Since 20 Dec 11:42Z: one stamped file per suite and run

`./scripts/run_tests.sh [schema] [out_dir]` runs the suites: the first three in the Spark
container, the recount check on the host (from 15:27Z; the 11:42Z run had the first three only). Each suite
writes `<suite>_<UTC stamp>.txt`, so no run overwrites another; test_pipeline also writes
`<suite>_<stamp>.stderr.log`, Spark's stderr. Each file starts with the limits and the container's
Python version.

| file | run |
|---|---|
| `test_pipeline_20261220T114253Z.txt` (+ `.stderr.log`) | 37 checks, `# ALL PASSED`; schema test_unit; Python 3.10.12 |
| `test_freshness_alert_20261220T114253Z.txt` | 8/8 passed |
| `test_supervisor_rules_20261220T114253Z.txt` | 19/19 passed |
| the four `test_*_20261220T152709Z.txt` files (+ the pipeline's `.stderr.log`) | 39/39, 8/8, 19/19, 1/1 passed: the first run after the 20 Dec review fixes (two pipeline checks added) |
| the same four files stamped `154934Z` | 39/39, 8/8, 19/19, 1/1 passed, after further fixes that day |
| the same four files stamped `155145Z` | 39/39, 8/8, 19/19, 1/1 passed, after the last code change of the commit 4e5f961 |
| the same four files stamped `161321Z` | 39/39, 8/8, 19/19, 1/1 passed, during the final sloppiness fixes (some test files were still being edited) |
| the same four files stamped `161505Z` | 39/39, 8/8, 19/19, 1/1 passed, after the last code change of the final sloppiness fixes; **the run the ADRs cite** |
| `test_supervisor_rules_host_20261220T114336Z.txt` | the supervisor rules on the host (Windows 11, Git Bash), Python 3.14.10 and 3.15.2: 19/19 each; `scripts/supervise.sh` runs them with the host Python |

These ran on the working tree of 20 Dec. The commit that adds these files holds the code they tested.

## Before 20 Dec 11:42Z: fixed names, overwritten by each run

Each older run overwrote these files. Earlier versions are in git history (`git log -p -- <file>`).
They are superseded by the stamped files above. They are kept because documents written before
20 Dec cite them.

| file | run | cited in |
|---|---|---|
| `test_pipeline.txt`, `test_pipeline.stderr.log` | 2026-12-20T11:06:30Z, 37 checks, ALL PASSED, code of 11c3160; test feed in a random `/tmp` folder (now fixed: `/tmp/kloudkart_test_<schema>`) | ADR-001 and ADR-002 cited it until 20 Dec 15:53Z; they now cite `test_pipeline_20261220T161505Z.txt` |
| `test_freshness_alert.txt` | 2026-12-20T01:57:42Z, in the Spark container, 8/8; printed output saved by redirecting it | README |
| `test_supervisor_rules.txt` | 2026-12-20T01:57:42Z, host Python 3.15.2, 19/19, on commit 5d28b08 plus uncommitted changes (its header says so). The stamped runs above re-ran the same 19 checks, in the container and on the host | README |

A fresh-clone run of test_pipeline is kept separately: `evidence/fresh_clone/20261220T001145Z/test_pipeline.txt`.

The run cited in the ADRs is the last one of 20 Dec, `*_20261220T161505Z.txt` (39 + 8 + 19 + 1
checks, all passed), made after the last code change of the day. The earlier 20 Dec runs
(`114253Z`, `152709Z`, `154934Z`, `155145Z`, `161321Z`) passed too, on earlier states of the same
day's changes.
