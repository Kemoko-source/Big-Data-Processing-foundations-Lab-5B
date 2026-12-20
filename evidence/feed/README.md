# evidence/feed/: index

Generator logs: the output of the provided `event_generator.py`, through `scripts/generate.sh`,
in its own container. Each log's first line was added by us. It gives the run, the start time
(UTC), the options and what else was running. The rest is the generator's own output, which names
the folder it wrote to. Two files are read-only query outputs.

| file | run | cited in |
|---|---|---|
| `normal_run_1.log` | normal run 1, 17 Dec 09:17Z, defaults (20 min, 3 s interval), cohort_1, nothing else running | `data_findings.md`, ADR-005, `latency_report.md` |
| `replay_test.log` | 17 Dec 10:35Z, `--replay ./landing --out ./landing/replay_test`: a whole re-upload of the dev run and normal run 1 | `data_findings.md` |
| `live_run_1.log` | live run 1, 17 Dec 14:25Z, into `./landing/live` with the job running | `latency_report.md` |
| `replay_live_1.log` | 17 Dec 15:06Z, `--replay ./landing/live --out ./landing/live`: the re-upload during live run 1 | `data_findings.md`, ADR-003, `latency_report.md` |
| `live_run_2.log`, `live_run_3.log`, `live_run_4.log` | live runs 2 to 4 (17 Dec 15:22Z, 15:49Z, 16:16Z), into `/opt/kloudkart/landing/live2` to `live4` on the landing volume | not cited by name: they are the feed behind `evidence/live2/` to `live4/`, kept as a record of each run |
| `quarantine_by_reason.txt` | read-only query on `shopper.quarantine`, 20 Dec 01:37Z; the header explains the split | `data_findings.md` |

The generator prints absolute host paths for some runs (for example in `live_run_1.log` and
`normal_run_1.log`). These are the author's local folders. They are left as the generator wrote them.
