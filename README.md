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
| 2 | The streaming job and the SQL for every table it writes | `jobs/stream_events.py` (with `jobs/kloudkart/`), `sql/01_tables.sql`; reproduced from a fresh clone: `evidence/fresh_clone/` |
| 3 | Key decisions | `decisions/ADR-001-writing-to-postgresql.md`, `decisions/ADR-002-duplicate-safety.md`, `decisions/ADR-003-late-data.md`, `decisions/ADR-004-landing-and-checkpoint-volumes.md` (a changed setting) |
| 3 | Landed-to-queryable time | `latency_report.md` ("Real runs at today's volume") |
| 4 | Load test and "Is Spark justified?" | `latency_report.md` ("Load test"), `evidence/load/results.md`, `decisions/ADR-005-is-spark-justified.md` |
| 5 | Freshness alert, shown firing and clearing | `latency_report.md` ("Freshness alert"), `runbook.md` section 4, `evidence/alert/20261219T185918Z/` (emails, log, inbox screenshot) |
| 6 | Runbook | `runbook.md` (drill 1 rehearsed: section 10, `evidence/drill1_rehearsal/`) |
| 6 | Post-mortem (drill 1 rehearsal) | `postmortem.md` |
| 7 | Memo to Nana | `client_memo.md` |
| 8 | Improvement beyond the brief: automatic restart | `decisions/ADR-006-automatic-restart.md`, `runbook.md` section 11, `evidence/supervisor_drill/` |

Each ADR answers one question: ADR-001 how a batch is written (one transaction from
`foreachBatch`); ADR-002 what makes raw events and scoreboard counts duplicate-safe (the K3
content key and `event_sources`); ADR-003 what happens to late rows; ADR-004 where the feed
and checkpoints live; ADR-005 whether Spark is needed at this volume; ADR-006 why the job
restarts itself after a crash. They share one source of
truth: the `events` table; the scoreboard is always a recount of it (reconcile check R8).

## Improvement beyond the brief: the job restarts itself

Nana asked for a system that copes without her calling anyone. Without this, a crashed job
stays down until a person reads the alert and follows the runbook: the alert's minute or so,
plus their reaction time, plus about two minutes to catch up. A supervisor on the host now
restarts the job, and the Spark container if it was killed, after any stop nobody asked for.
In a drill on the real stack (`evidence/supervisor_drill/`, Spark 2 CPU / 4 GB) the job was
running again about 24 to 26 s after a kill with no person involved, after a single crash no file
waited longer than 53.4 s (64.6 s while it restarted in the deliberate crash loop; 86.4 s after
it gave up and the on-call restarted it; 74.4 s in the later container kill during a write, on
battery, `evidence/drill1_container_kill_write/`), and every reconcile passed
across six restarts. It never restarts a stop someone asked
for, and after 3 restarts in 15 minutes it gives up so the alert brings a person, because a
fault that keeps coming back needs one. Reasoning and alternatives: ADR-006; operating it:
`runbook.md` section 11.

Every number in the documents comes from a file under `evidence/`, stamped with the CPU and
memory it was measured on and the UTC time.

## What you need

- Docker Desktop (tested on Windows 11 with the WSL2 back end), Git Bash.
- Python 3 on the host, standard library only (a few report scripts run there; tested with 3.15).
- Nothing else: Spark, PostgreSQL, the JDBC driver and psycopg are in the provided containers.

Versions, as pinned by the provided bundle (`resources Module 5B/`, kept unmodified) and as
recorded on 17 Dec 2026, Mailpit and the re-tagged Spark image on 20 Dec
(`evidence/env/images_and_host.txt`):

| Component | Version | Image digest |
|---|---|---|
| Spark | 4.1.3 (`apache/spark:4.1.3-scala2.13-java17-python3-ubuntu`) | built locally: `kloudkart-spark:4.1.3`, `sha256:48d7177d6ed63fee97ef2916abf33214edcbc02428714adbb90b0cf6a3c68a09` until 20 Dec 00:20, then `sha256:6496b89c1e85d0dd93f3c53bff14323a68999b2741450f5601d4e6ea29d35db4` (the same build re-tagged by the fresh-clone check; same creation time and versions); base image index digest `sha256:9b0a6c2c860f5e7d18dd5270286fef32a09c7f5a7e2b0dbe5642de8a3a02ab3e` |
| PostgreSQL | 16.16 (`postgres:16`) | `sha256:a58e0deb74f7f4e9241cabc21dc18b9ba9d1e6d311fe099edbfd52fc8692c811` |
| PostgreSQL JDBC | 42.7.13 | in the Spark image |
| psycopg | 3.3.6 | in the Spark image |
| Mailpit (alert inbox) | v1.31.3 | `sha256:ed9b00c609e77e99c79b93f1178255ebc271868920f2c69a8d166bd5634ed10d` |

The provided compose file tags images without digests and may not be edited; the digests
above are the record of what was measured.

## Set up from a fresh clone

All commands run from the repo root in Git Bash.

```bash
./scripts/setup_env.sh cohort_1        # creates .env: random password (never shown), cohort, volumes
./scripts/dc.sh up -d --build          # PostgreSQL and the Spark container (2 CPU / 4 GB)
./scripts/run_tests.sh                 # 37 pipeline checks; must end "# ALL PASSED"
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

| What | Command | Output |
|---|---|---|
| Feed diagnosis (read-only) | `./scripts/diagnose.sh <label>`, `./scripts/cross_run.sh ...`, `./scripts/key_check.sh <label>` | `evidence/diagnosis/` |
| Raw purchases (D11) to stored purchases, step by step | `python jobs/diagnosis/purchase_bridge.py landing/live 2 400` | `evidence/diagnosis/purchase_bridge.txt` |
| Live run 1 carries normal run 1's rows | `python jobs/diagnosis/same_lines.py landing 63 461 landing/live 2 400` | `evidence/diagnosis/live_run_1_vs_normal_run_1.txt` |
| Per-file processing cost of two load steps | `python jobs/ops/per_file_cost.py evidence/load/<a>/job.log evidence/load/<b>/job.log` | `evidence/load/per_file_cost.txt` |
| One load step | `./scripts/load_step.sh <label> <events/s> [--flash-sale] [--engine spark\|poller]` | `evidence/load/<label>/`, a row in `evidence/load/results.md` |
| A ladder of steps, stopping at the first break | `./scripts/load_ladder.sh x1:26 x3:79 x3flash:158:flash ...` | same |
| Steady-state table | `python jobs/ops/steady_state.py` | `evidence/load/results.md` |
| Spark vs poller, row for row | `./scripts/dc.sh exec -T spark python3 /opt/kloudkart/jobs/tests/compare_engines.py <schema A> <stream A> <schema B> <stream B>` | `evidence/simpler/` |
| Alert firing and clearing | `./scripts/alert_demo.sh [fresh min] [outage min] [after min]` | `evidence/alert/<UTC>/` |
| Alert rules | `./scripts/dc.sh exec -T spark python3 /opt/kloudkart/jobs/tests/test_freshness_alert.py` | prints 8 checks; `evidence/tests/test_freshness_alert.txt` |
| Drill 2 tooling | `./scripts/scoreboard_switch.sh cutover\|rebuild\|verify ...` | `evidence/drill2/` |
| Supervisor rules | `python jobs/tests/test_supervisor_rules.py` | `evidence/tests/test_supervisor_rules.txt` |
| Supervisor drill (instructor kills: `jobs/ops/drill_kill.py` in the Spark container, `docker kill`) | `./scripts/start_supervised.sh <schema> <stream> <folder>`, then the steps in `evidence/supervisor_drill/timeline.txt` | `evidence/supervisor_drill/` |
| Container kill during a write (instructor side) | `./scripts/drill_container_kill.sh <schema> <stream> [timeout_s]` | `evidence/drill1_container_kill_write/` |

Load numbers are only valid on a quiet host: each step records Windows CPU and the Docker VM's
load (`host_load.csv`); steps disturbed by the host are kept under `evidence/load/invalid/` with
the reason.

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
  kloudkart/              shared code: schema contract, stage columns, feed reading, normalisation,
                          K3 key, writer
  poller.py               the simpler design: the same writer, plain Python, no Spark
  reconcile.py            files on disk vs every table (checks R1-R8)
  diagnosis/              read-only feed checks (D01-D14)
  ops/                    status check, freshness alert, latency probe and summaries, load
                          results, Drill 2 tooling, drill 1 rehearsal kill helper, supervisor rules
  tests/                  pipeline tests, alert rule tests, Spark-vs-poller comparison
sql/01_tables.sql         every table the job writes (created by committed SQL only)
sql/recount/              recount queries used by the Drill 2 tooling
scripts/                  every command above (Git Bash)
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
  supervisor_drill/         the automatic-restart drill (ADR-006)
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
