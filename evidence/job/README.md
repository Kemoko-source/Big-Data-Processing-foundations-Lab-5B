# evidence/job/: index

The streaming job's first runs on the dev feed, 17 Dec, before `scripts/start_job.sh` existed. Each run
was started with `./scripts/submit.sh stream_events.py --folder <folder> --schema test_root
--stream-name <stream> > evidence/job/<stream>.log 2> evidence/job/<stream>.stderr.log`. Spark
container 2 CPU / 4 GB, local[2].

| file | run |
|---|---|
| `test_root_v1.log`, `.stderr.log` | 11:12Z, folder `/opt/kloudkart/landing` (dev run and normal run 1) |
| `test_replay_v1.log`, `.stderr.log` | 11:13Z, folder `/opt/kloudkart/landing/replay_test` (the whole re-upload of the same files), same schema |

Not cited by name; supporting only. Both streams were reconciled together in
`evidence/reconcile/test_root_20261217T140057Z.txt` (RECONCILED). The re-upload added no events
there, the first sign of what ADR-002 later measured on the live run (`evidence/replay_live/`).
