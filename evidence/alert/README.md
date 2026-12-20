# evidence/alert/: index

The freshness alert (`jobs/ops/freshness_alert.py`, started by `scripts/start_alert.sh`; email to
Mailpit). Settings: threshold 30 s, a check every 30 s, fires after 2 late checks, clears after 2
on-time checks, a reminder every 30 min. The alert runs in its own one-off container from the Spark
image (same 2 CPU / 4 GB limit).

## `20261219T185918Z/`: the demo, shown firing and clearing (cited: `latency_report.md`, README)

Written by `./scripts/alert_demo.sh 5 33 6`: 5 min fresh, a 33 min outage (the job stopped),
6 min after recovery. Schema `alert_demo`, stream `alert_demo_v1`, folder
`/opt/kloudkart/landing/alert_demo`. The folder name is the start time (UTC). Since 20 Dec,
`alert_demo.sh` gives each demo its own schema, stream and folder, named from its start time
(`alert_<stamp>`). A second demo can no longer resume this one's checkpoint or mix its rows into
the `alert_demo` schema. This demo is the only one, and it used the fixed name `alert_demo`.

| file | what it is |
|---|---|
| `meta.txt` | settings, limits, the other containers running, and every step with its UTC time |
| `alert.log` | the alert's own log: one line per check, with the FIRING, reminder and CLEARED events |
| `emails.txt` | the three emails as Mailpit received them: [FIRING], the 30-minute reminder ([STILL FIRING, 31 min 00 s]) and [CLEARED] after 34 min 30 s |
| `mailpit_messages.json` | Mailpit's message list (API), the same three messages |
| `mailpit_inbox_1949Z.png` | screenshot of the Mailpit inbox at 19:49Z |
| `status_before_outage.txt`, `status_at_firing.txt`, `status_at_cleared.txt` | `scripts/job_status.sh` at those three moments |
| `job.log` | the job's log lines (`# ` lines) |
| `generator.log` | the provided generator's output (normal pace) |
| `reconcile.txt` | `scripts/reconcile.sh` after the demo: RECONCILED (same run as `evidence/reconcile/alert_demo_20261219T194628Z.txt`) |

## `smoke_live4_20261219T1857Z.log`: a smoke test, not cited

The alert started once against the stopped run 4 (`live4`) to check that it starts, connects and
logs, before the demo: `./scripts/start_alert.sh live4 live4_v1 /opt/kloudkart/landing/live4
--interval 5 --checks 3`. It ran 3 checks, 5 s apart, so it does **not** use the defended 30 s
interval. It is supporting only and no figure comes from it. The stamp has minutes only
(`T1857Z`); later files use seconds.

`smoke_module_20261220T153814Z.log`: 20 Dec smoke test after the alert was made a module of the
`ops` package (`start_alert.sh` now runs `python3 -m ops.freshness_alert`): it started, ran 2
checks against the scratch schema `test_job_r20` and exited. Interval 5 s for the smoke test only.
