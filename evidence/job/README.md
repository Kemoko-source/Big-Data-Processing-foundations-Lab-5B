# evidence/job/: index

The streaming job's first runs on the dev feed, 17 Dec, before `scripts/start_job.sh` existed. Each run
was started with `./scripts/submit.sh stream_events.py --folder <folder> --schema test_root
--stream-name <stream> > evidence/job/<stream>.log 2> evidence/job/<stream>.stderr.log`. Spark
container 2 CPU / 4 GB, local[2].

| file | run |
|---|---|
| `test_root_v1.log`, `.stderr.log` | 11:12Z, folder `/opt/kloudkart/landing` (dev run and normal run 1) |
| `test_replay_v1.log`, `.stderr.log` | 11:13Z, folder `/opt/kloudkart/landing/replay_test` (the whole re-upload of the same files), same schema |

Two later logs, 20 Dec, are the runs behind `evidence/simpler/compare_engines_r20_20261220T153523Z.txt`
(copied here from `logs/<stream>.log`; same 2 CPU / 4 GB container, frozen dev feed
`/opt/kloudkart/landing_host`, 459 files):

| file | run |
|---|---|
| `test_job_r20_v1.log` | 15:33Z, the refactored Spark job: `./scripts/start_job.sh test_job_r20 test_job_r20_v1 /opt/kloudkart/landing_host`; reconciled in `evidence/reconcile/test_job_r20_20261220T153536Z.txt` |
| `test_poller_r20_v1.log` | 15:34Z, the refactored plain-Python poller, `poller.py --once` on schema `test_poller_r20`; reconciled in `evidence/reconcile/test_poller_r20_20261220T153605Z.txt` |
| `start_job_db_down_20261220T161802Z.txt` | 16:18Z, `start_job.sh` with the database container stopped: exits 1 with a message (before the fix it passed on psql's own exit code, and a SQL error gave 3, "already running"); database started again and healthy 10 s later; no job started |

The 17 Dec logs are not cited by name; supporting only. Both streams were reconciled together in
`evidence/reconcile/test_root_20261217T140057Z.txt` (RECONCILED). The re-upload added no events
there, the first sign of what ADR-002 later measured on the live run (`evidence/replay_live/`).
