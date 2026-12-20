# evidence/replay_live/: the whole re-upload during live run 1 (17 Dec, 15:06Z)

The generator re-uploaded all 199 files of `landing/live` into the same folder, under new names,
while the job ran (`evidence/feed/replay_live_1.log`). Spark container 2 CPU / 4 GB, local[2].

| file | written by | cited in |
|---|---|---|
| `counts.txt` | `scripts/counts.sh shopper` before and after the replay. Its last line is a byte-for-byte check of the 199 (original, copy) pairs listed in `evidence/feed/replay_live_1.log`: for each pair, `cmp -s landing/live/<original> landing/live/<copy>`; 0 differ | `data_findings.md`, ADR-002, `latency_report.md` |
| `probe_live_v1_replay.csv` | `jobs/ops/probe.py` on `landing/live` during the replay: every file in the folder | input |
| `probe_replay_files_only.csv` | rows of the CSV above with a landed time at or after 15:06:34Z (the re-uploaded files only), selected with `awk -F, 'NR==1 \|\| $2 >= "2026-12-17T15:06:34"'` | input of the summary; not cited by name |
| `latency_summary_replay.txt` | `jobs/ops/latency_summary.py probe_replay_files_only.csv <live_v1 job log> --slice-minutes 1` | `latency_report.md` |
| `probe.stderr.log` | the probe's errors: empty | |

The reconcile after the replay is `evidence/reconcile/shopper_20261217T150840Z.txt` (RECONCILED).
