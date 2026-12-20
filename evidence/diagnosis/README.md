# evidence/diagnosis/: index

Read-only checks of the feed (D01 to D14 in `data_findings.md`). The Spark-based checks ran in the
Spark container (2 CPU / 4 GB, local[2], driver 2g; the second line of each file). Each `.stderr.log` is
Spark's stderr for the same run.

## Folder name at the time

On 17 Dec the repo's `landing/` (dev run and normal run 1) was mounted at `/opt/kloudkart/landing`,
the folder these files name. Later that day the job's landing folder moved to a Docker volume
(ADR-004), and the repo's `landing/` is now mounted read-only at `/opt/kloudkart/landing_host`. The
scripts default to that folder. To reproduce a file today, use `/opt/kloudkart/landing_host` where
its header says `/opt/kloudkart/landing`.

| file | command (from its header) | cited in |
|---|---|---|
| `dev_run_seq002-061.txt` | `./scripts/diagnose.sh dev_run_seq002-061` with folder `/opt/kloudkart/landing`, `--min-seq 2 --max-seq 61` (17 Dec 10:26Z) | `data_findings.md` (folder) |
| `normal_run_1_seq062-461.txt` | `./scripts/diagnose.sh normal_run_1_seq062-461` with folder `/opt/kloudkart/landing`, `--min-seq 62 --max-seq 461` (10:24Z) | ADR-003, `data_findings.md` |
| `cross_run_dev_vs_run1.txt` | `./scripts/cross_run.sh cross_run_dev_vs_run1` with folder `/opt/kloudkart/landing`, `--runs dev:2-61,run1:63-461` (10:23Z) | `data_findings.md` |
| `key_check_run1_vs_replay.txt` | `./scripts/key_check.sh key_check_run1_vs_replay`: `--run-folder /opt/kloudkart/landing --run-seq 63-461 --replay-folder /opt/kloudkart/landing/replay_test --window-seq 233-461` (11:08Z) | ADR-002 |
| `purchase_bridge.txt` | `python3 jobs/diagnosis/purchase_bridge.py landing/live 2 400` (19 Dec 23:10Z; Python standard library, no Spark, no database) | `data_findings.md`, README |
| `live_run_1_vs_normal_run_1.txt` | `python3 jobs/diagnosis/same_lines.py landing 63 461 landing/live 2 400` (19 Dec 23:10Z; standard library) | `data_findings.md`, README |
| `checkout_in_purchases.txt` | a read-only SQL query on schema `shopper` (20 Dec 02:14Z); the query's full text is line 3 of the file, now `sql/checks/checkout_in_purchases.sql` with schema and stream as variables and the job's spelling rule (run: `./scripts/psql.sh -v schema=shopper -v stream=live_v1 -f - < sql/checks/checkout_in_purchases.sql`; same row) | `data_findings.md` |

The `.stderr.log` files belong to the four Spark-based runs above, matched by name.

## Re-runs on 20 Dec, after the code review fixes

The diagnosis tools were changed on 20 Dec. They now use the job's own header rule, category rule,
price rule and K3 key, instead of their own copies, and some checks print in a different order.
All six were re-run under new names, so the 17 Dec files stay as recorded. Spark container 2 CPU /
4 GB, folder `/opt/kloudkart/landing_host`. Compared line by line, ignoring line order:

| re-run | command | result against the 17/19 Dec file |
|---|---|---|
| `dev_run_seq002-061_r2.txt` | `./scripts/diagnose.sh dev_run_seq002-061_r2 --min-seq 2 --max-seq 61` | identical |
| `normal_run_1_seq062-461_r2.txt` | `./scripts/diagnose.sh normal_run_1_seq062-461_r2 --min-seq 62 --max-seq 461` | identical |
| `cross_run_dev_vs_run1_r2.txt` | `./scripts/cross_run.sh cross_run_dev_vs_run1_r2 --runs dev:2-61,run1:63-461` | identical except D13e's value for two view types: productview GHS 1,014,373.35 → 1,014,613.35 and view GHS 3,853,852.28 → 3,855,052.28. D13e now reads prices with the job's price rule, which reads a "GHS"-prefixed price that the old plain cast missed. The purchase and checkout rows that `data_findings.md` finding 13 quotes (GHS 292,784.78 plus 38,690 pesewas) are unchanged. |
| `key_check_run1_vs_replay_r2.txt` | `./scripts/key_check.sh key_check_run1_vs_replay_r2` (defaults: the 17 Dec folders and ranges) | identical |
| `purchase_bridge_20261220T152757Z.txt` | `cd jobs && python -m diagnosis.purchase_bridge ../landing/live 2 400` (host, Python 3.15.2) | same figures: 867 purchases, GHS 1,893,949.02, steps add up |
| `live_run_1_vs_normal_run_1_20261220T152757Z.txt` | `cd jobs && python -m diagnosis.same_lines ../landing 63 461 ../landing/live 2 400` (host) | same: 31,538 data lines on each side; only the folder names in the header differ |

The two plain-Python tools now import the `kloudkart` package, so they run as modules from `jobs/`
(the commands above), not as `python3 jobs/diagnosis/<tool>.py` as on 19 Dec.
