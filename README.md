# Kloud Kart live shopper activity (DE05 Lab 5B)

A streaming job that reads the shopper-event CSV files the web team's generator drops into a
folder, and lands raw events, a quarantine of unusable lines, and a per-category, per-minute
view / cart / purchase scoreboard in PostgreSQL. It is duplicate-safe against a whole-afternoon
re-upload and late files, stores a file's rows within 30 s of the file landing on today's
volume, alerts when it does not, and was measured against a plain-Python alternative.
The brief is `brief.md`.

## Read the deliverables in this order

| # | Brief deliverable | Where |
|---|---|---|
| 1 | Feed problems, detection, effect, reconciliation, ranking, decoys | `data_findings.md` |
| 2 | The streaming job | `jobs/stream_events.py`, with the shared code in `jobs/kloudkart/` |
| 2 | The SQL for every table it writes | `sql/` (numbered files, applied in order by `scripts/apply_sql.sh`) |
| 2 | Reproduced from a fresh clone | `evidence/fresh_clone/` |
| 3 | Key decisions | the six ADRs, listed below |
| 3 | Landed-to-queryable time | `latency_report.md` ("Real runs at today's volume") |
| 4 | Load test and "Is Spark justified?" | `latency_report.md` ("Load test"), `evidence/load/results.md`, `decisions/ADR-005-is-spark-justified.md` |
| 5 | Freshness alert: settings and why | `latency_report.md` ("Freshness alert"), `runbook.md` section 4 |
| 5 | Freshness alert, shown firing and clearing | `evidence/alert/20261219T185918Z/` (emails, log, inbox screenshot) |
| 6 | Runbook | `runbook.md` (drill 1 rehearsed: section 10, `evidence/drill1_rehearsal/`) |
| 6 | Post-mortem (drill 1 rehearsal) | `postmortem.md` |
| 7 | Memo to Nana | `client_memo.md` |
| 8 | Improvement beyond the brief: automatic restart | `decisions/ADR-006-automatic-restart.md` |
| 8 | Operating it, and its drill | `runbook.md` section 11, `evidence/supervisor_drill/` |

Every ADR, in one place. Each answers one question:

| ADR | Question |
|---|---|
| `decisions/ADR-001-writing-to-postgresql.md` | How is a batch written? (one transaction from `foreachBatch`) |
| `decisions/ADR-002-duplicate-safety.md` | What makes raw events and scoreboard counts duplicate-safe? (the K3 content key and `event_sources`) |
| `decisions/ADR-003-late-data.md` | What happens to late rows? |
| `decisions/ADR-004-landing-and-checkpoint-volumes.md` | Where do the feed and checkpoints live? (a changed setting) |
| `decisions/ADR-005-is-spark-justified.md` | Is Spark justified at this volume? |
| `decisions/ADR-006-automatic-restart.md` | Why does the job restart itself after a crash? |

They share one source of truth: the `events` table. The scoreboard is always a recount of it
(reconcile check R8).

## Improvement beyond the brief: the job restarts itself

Nana asked for a system that copes without her calling anyone. Without this, a crashed job
stays down until a person reads the alert and follows the runbook: the alert's minute or so,
plus their reaction time, plus about two minutes to catch up. A supervisor on the host now
restarts the job, and the Spark container if it was killed, after any stop nobody asked for.
In a drill on the real stack (`evidence/supervisor_drill/`, Spark 2 CPU / 4 GB), the job was
running again about 24 to 26 s after a kill, with no person involved. Every reconcile passed
across six restarts. The longest any file waited:

| Situation | Longest wait | Evidence |
|---|---|---|
| A single crash, restarted automatically | 53.4 s | `evidence/supervisor_drill/` |
| The deliberate crash loop, while it restarted | 64.6 s | `evidence/supervisor_drill/` |
| After it gave up and the on-call restarted it | 86.4 s | `evidence/supervisor_drill/` |
| The later container kill during a write (on battery) | 74.4 s | `evidence/drill1_container_kill_write/` |

It never restarts a stop someone asked for. After 3 restarts in 15 minutes it gives up, so the
alert brings a person: a fault that keeps coming back needs one. Reasoning and alternatives:
ADR-006. Operating it: `runbook.md` section 11.

Every number in the documents comes from a file under `evidence/`, stamped with the CPU and
memory it was measured on and the UTC time.

## What you need

- Docker Desktop with Docker Compose v2 or later (tested: Docker 29.9.2, Compose v5.6.1, Windows
  11 with the WSL2 back end), and Git Bash.
- Python 3.10 or later on the host, standard library only. The supervisor, the load harness's
  summaries and one test run there. 3.10 is the lowest version tested (3.10.12, the Python in the
  Spark container); the host was tested with 3.14 and 3.15.
- Nothing else: Spark, PostgreSQL, the JDBC driver and psycopg are in the provided containers.

Versions are pinned by the provided bundle (`resources Module 5B/`, kept unmodified). They were
recorded in `evidence/env/images_and_host.txt`: the Spark and PostgreSQL images on 17 Dec 2026,
and Mailpit on 20 Dec.

| Component | Version | Image digest |
|---|---|---|
| Spark | 4.1.3 (`apache/spark:4.1.3-scala2.13-java17-python3-ubuntu`) | base image `sha256:9b0a6c2c860f5e7d18dd5270286fef32a09c7f5a7e2b0dbe5642de8a3a02ab3e`; local build `kloudkart-spark:4.1.3`, see note 1 |
| PostgreSQL | 16.16 (`postgres:16`) | `sha256:a58e0deb74f7f4e9241cabc21dc18b9ba9d1e6d311fe099edbfd52fc8692c811` |
| PostgreSQL JDBC | 42.7.13 | in the Spark image |
| psycopg | 3.3.6 | in the Spark image |
| Mailpit (alert inbox) | v1.31.3 | `sha256:ed9b00c609e77e99c79b93f1178255ebc271868920f2c69a8d166bd5634ed10d` |

The provided compose file tags images without digests and may not be edited; the digests
above are the record of what was measured.

Note 1, the local Spark build. Image id `sha256:48d7177d6ed63fee97ef2916abf33214edcbc02428714adbb90b0cf6a3c68a09`
was used until 20 Dec 00:20 UTC. Since then the id has been
`sha256:6496b89c1e85d0dd93f3c53bff14323a68999b2741450f5601d4e6ea29d35db4`. This is the same build,
re-tagged when the fresh-clone check ran `./scripts/dc.sh up -d --build` from Docker's cache. It
has the same creation time and the same versions inside. The command, times and checks are
recorded in `evidence/env/images_and_host.txt` (section "Spark image re-tagged by the
fresh-clone check").

## Set up from a fresh clone

All commands run from the repo root in Git Bash.

```bash
./scripts/setup_env.sh cohort_1        # creates .env: random password (never shown), cohort, volumes
./scripts/dc.sh up -d --build          # PostgreSQL and the Spark container (2 CPU / 4 GB)
./scripts/run_tests.sh                 # 4 test suites (39 pipeline checks); must end "4/4 suites passed"
```

- `.env` holds the only copy of the password and is git-ignored. No command in this repo prints
  it; `scripts/psql.sh` connects inside the database container without it.
- `scripts/dc.sh` runs Docker Compose on the provided, unmodified compose file plus
  `docker/compose.override.yml`: the Spark image's build context, and read-only mounts of the
  provided generator and of the repo's `landing/` (the earlier runs).
- The feed and the checkpoints live on Docker volumes (`spark_landing`, `spark_checkpoints`).
  Never run `./scripts/dc.sh down -v` or `docker volume rm`: it deletes the feed, which is
  evidence.

## Run it

```bash
./scripts/generate.sh --cohort cohort_1 --out /opt/kloudkart/landing/live   # the feed (provided generator, own container)
./scripts/start_supervised.sh shopper live_v1 /opt/kloudkart/landing/live   # the streaming job, restarted after a crash (or start_job.sh: unsupervised)
./scripts/start_alert.sh shopper live_v1 /opt/kloudkart/landing/live        # the freshness alert; inbox http://localhost:8025
./scripts/job_status.sh shopper live_v1 /opt/kloudkart/landing/live         # running? fresh?
./scripts/reconcile.sh shopper live_v1=/opt/kloudkart/landing/live --grace 30   # files on disk vs every table
./scripts/stop_alert.sh live_v1; ./scripts/stop_supervised.sh live_v1
```

`runbook.md` is the full operating guide: healthy vs stuck vs dead, the alert, both drills,
when a checkpoint may be deleted.

## Reproduce the measurements

Each row is the command that wrote the evidence named. A script that saves evidence refuses a
label or file that already exists, so a re-run needs a new label (for example `_r2`). Every
folder under `evidence/` has a `README.md` naming each file, its run and its status.

| What | Command | Output |
|---|---|---|
| Tests (four suites, each to its own UTC-stamped file) | `./scripts/run_tests.sh` | `evidence/tests/test_*_<UTC>.txt` |
| Feed diagnosis, dev run | `./scripts/diagnose.sh dev_run_seq002-061_r2 --min-seq 2 --max-seq 61` | `evidence/diagnosis/dev_run_seq002-061_r2.txt` |
| Feed diagnosis, normal run 1 | `./scripts/diagnose.sh normal_run_1_seq062-461_r2 --min-seq 62 --max-seq 461` | `evidence/diagnosis/normal_run_1_seq062-461_r2.txt` |
| Dev run copied into normal run 1 (D13) | `./scripts/cross_run.sh cross_run_dev_vs_run1_r2 --runs dev:2-61,run1:63-461` | `evidence/diagnosis/cross_run_dev_vs_run1_r2.txt` |
| K3 key against the replay (D14) | `./scripts/key_check.sh key_check_run1_vs_replay_r2` | `evidence/diagnosis/key_check_run1_vs_replay_r2.txt` |
| Raw purchases (D11) to stored purchases, step by step | `cd jobs && python -m diagnosis.purchase_bridge ../landing/live 2 400 > ../evidence/diagnosis/purchase_bridge_<UTC>.txt` | `evidence/diagnosis/purchase_bridge_20261220T152757Z.txt` |
| Live run 1 carries normal run 1's rows | `cd jobs && python -m diagnosis.same_lines ../landing 63 461 ../landing/live 2 400 > ../evidence/diagnosis/live_run_1_vs_normal_run_1_<UTC>.txt` | `evidence/diagnosis/live_run_1_vs_normal_run_1_20261220T152757Z.txt` |
| Per-file processing cost of two load steps | `PYTHONPATH=jobs python -m ops.per_file_cost evidence/load/r1000/job.log evidence/load/r1000_c/job.log > evidence/load/per_file_cost_<UTC>.txt` | `evidence/load/per_file_cost.txt` (19 Dec, run by path: `python3 jobs/ops/per_file_cost.py …`, same code) |
| One load step (a new label each time) | `./scripts/load_step.sh x3_r2 79` (options: `--flash-sale`, `--engine poller`, `--interval S`, `--defender`) | a new folder `evidence/load/x3_r2/` and a row in `evidence/load/results.md` |
| A ladder of steps, stopping at the first break | `./scripts/load_ladder.sh x3flash_r4:158:flash r400_r2:400` | same, one folder per step |
| Steady-state table | `PYTHONPATH=jobs python -m ops.steady_state` | the steady-state section of `evidence/load/results.md` |
| Spark job against the poller, row for row | `./scripts/dc.sh exec -T -w /opt/kloudkart/jobs spark python3 -m tests.compare_engines test_job_r20 test_job_r20_v1 test_poller_r20 test_poller_r20_v1 > evidence/simpler/compare_engines_<UTC>.txt` | `evidence/simpler/compare_engines_r20_20261220T153523Z.txt`; first run (17/18 Dec code, by path): `evidence/simpler/compare_engines_dev_feed.txt` |
| Alert firing and clearing (new schema each time) | `./scripts/alert_demo.sh 5 33 6` (fresh, outage and after minutes) | `evidence/alert/<UTC>/` |
| Drill 2 tooling | the commands in `evidence/drill2/tooling_test_20261219.md` (for example `./scripts/scoreboard_switch.sh verify --schema live4 --table scoreboard --recount-sql sql/recount/scoreboard_minute.sql`) | `evidence/drill2/` |
| Supervisor drill | `./scripts/start_supervised.sh supdrill supdrill_v1 /opt/kloudkart/landing/supdrill`, then the kills listed in `evidence/supervisor_drill/README.md` ("Commands") | `evidence/supervisor_drill/` (steps in `timeline.txt`) |
| Supervisor: Docker not answering, stack removed (simulated) | `./scripts/drill_supervisor_docker.sh` | `evidence/supervisor_drill/docker/` |
| Database outage during a supervised run | `./scripts/drill_db_outage.sh 120` | `evidence/drill_db_outage/<UTC>/` |
| Container kill during a write, attempt 1 (instructor side, job running on schema `ckill`) | `./scripts/drill_container_kill.sh ckill ckill_v1 120 > evidence/drill1_container_kill_write/instructor_container_kill.txt` | `evidence/drill1_container_kill_write/` |
| Container kill during a write, attempt 2 (lock held so the kill lands inside the write) | `sql/drills/hold_events_lock.sql` in the background, then `./scripts/drill_container_kill.sh ckill ckill_v1 60`; both full commands, with their redirects, in the folder's `README.md` | `evidence/drill1_container_kill_write/` |
| Fresh clone, end to end (real stack down first, never `-v`) | in a new clone: `KK05B_PROJECT=kk05bclone ./scripts/fresh_clone_check.sh cohort_1` (see its header) | `evidence/fresh_clone/` |

Script settings that are not arguments: `load_step.sh` reads `CATCHUP_MAX_S` (600),
`PROBE_EXTRA_MINUTES` (15) and `JOB_UP_MAX_S` (60) from the environment, and `alert_demo.sh`
reads `FIRING_WAIT_S` (600) and `CLEARED_WAIT_S` (900); the defaults in brackets are the values
every recorded run used. `./scripts/clock_skew.sh [samples]` takes the number of readings
(default 3, as in `evidence/live/clock_skew.txt`). `alert_demo.sh` and `drill_db_outage.sh` clean
up if stopped early (Ctrl-C or an error): they stop the alert, the job and the generator they
started, and the drill starts the database again if it is down. Nothing is deleted.

Load numbers are only valid on a quiet host. Windows CPU and the Docker VM's load
(`host_load.csv`) are recorded from step r1000_c on, and in every poller step; the earlier Spark
steps (x1, x2, x3, x3flash_r2, r400, r1000, r1600) have no host record. Steps disturbed by the host
are kept under `evidence/load/invalid/` with the reason.

## Layout

```
brief.md                  the client brief
data_findings.md          feed problems, ranked; reconciliation; decoys
latency_report.md         landed-to-queryable, load test, alert settings
runbook.md                operating guide for the on-call teammate
postmortem.md             drill 1 rehearsal post-mortem
client_memo.md            one-page memo to Nana
decisions/                ADR-001 to ADR-006
jobs/
  stream_events.py        the streaming job (Spark Structured Streaming, foreachBatch)
  kloudkart/              shared code: feed contract, stage columns, feed reading, normalisation,
                          K3 key, the per-batch write, writer, recount, UTC clock helpers
  poller.py               the simpler design: the same writer, plain Python, no Spark
  reconcile.py            files on disk vs every table (checks R1-R8)
  diagnosis/              read-only feed checks (D01-D14)
  ops/                    status check, freshness alert, latency probe and summaries, load
                          results, Drill 2 tooling, drill 1 rehearsal kill helper, supervisor rules
                          (a package: tools run as modules from jobs/, e.g. python -m ops.steady_state)
  tests/                  pipeline tests, alert and supervisor rule tests, recount sync test,
                          Spark-vs-poller comparison (run by scripts/run_tests.sh)
sql/01_tables.sql         every table the job writes (created by committed SQL only)
sql/02_scoreboard_checks.sql   CHECK rules on the scoreboard (counts not negative, category not empty)
sql/recount/              recount queries used by the Drill 2 tooling
scripts/                  every command above (Git Bash); scripts/lib.sh holds their shared helpers
docker/compose.override.yml   our compose additions: build context, read-only generator and landing/ mounts
resources Module 5B/      the provided bundle, unmodified
evidence/                 the saved output behind every number:
  diagnosis/ feed/          feed checks and generator logs
  live/ live2/ live3/ live4/   real runs 1-4 at today's volume
  replay_live/              the re-upload during a live run
  listing/                  folder-listing cost, bind mount vs volume
  load/                     load test steps, results.md, invalid/ (disturbed runs, with reasons)
  simpler/                  Spark vs plain-Python poller, row for row
  alert/                    freshness alert demo
  drill1_rehearsal/ drill2/   drill rehearsal and Drill 2 tooling tests
  drill1_container_kill_write/   container kill during a write (postmortem action 4)
  supervisor_drill/         the automatic-restart drill (ADR-006); docker/: Docker not answering (simulated)
  drill_db_outage/          the database stopped during a supervised run
  fresh_clone/              fresh clone reproduced end to end; real stack unchanged after
  refactor_live/            the refactored job run live, compared row for row with the previous code
  reconcile/ tests/ runbook_test/ job/ env/   reconcile outputs, test runs, runbook tests, job logs, versions
landing/                  (git-ignored) the dev feed and early runs, mounted read-only in the container
```

## Known exposure

The provided compose file publishes PostgreSQL (5432), the Spark UI (4042) and Mailpit
(8025, 1025) on all network interfaces, not only on this machine. The bundle may not be edited;
on a shared network, block these ports at the host firewall.

## Use of AI

AI use: Claude (Claude Code) built the pipeline code, tests, tooling and measurement harnesses
with me and ran the measurements; it drafted the evidence in `data_findings.md` (detection,
scale, reconciliation) and, at my request, the conclusions and freshness-alert section of
`latency_report.md` and ADR-001 to ADR-005 (context, alternatives, decision and reasoning) from
the code and evidence in this repository. It also built the automatic-restart supervisor
(scripts, rules and their tests, and the description in `runbook.md` section 11) and ran its
drill (`evidence/supervisor_drill/`). I checked them against the evidence; the ranking,
severities and handling in `data_findings.md`, the conclusions and the decisions are mine.
