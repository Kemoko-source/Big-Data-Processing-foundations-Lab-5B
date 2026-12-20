# evidence/env/: index

The environment every measurement ran in. One file.

| file | what it is | cited in |
|---|---|---|
| `images_and_host.txt` | recorded 17 Dec 2026 09:12Z, with sections added later under their own dates | `README.md`, `evidence/fresh_clone/README.md` |

What `images_and_host.txt` holds, section by section:

- **Images:** the digests of `postgres:16` and of the Spark base image, and the local build
  `kloudkart-spark:4.1.3`. The provided compose file pins tags only, so the digests are
  recorded here instead of being added to the file we may not edit.
- **Versions checked inside the running containers (17 Dec):** Spark 4.1.3, PostgreSQL 16.16,
  the JDBC driver 42.7.13 and psycopg 3.3.6, read inside the containers rather than taken from
  the Dockerfile.
- **Spark container limits:** the cgroup values read inside the container (2 CPU / 4 GB,
  driver memory 2g), the limits every throughput and latency figure states. `nproc` shows the
  VM's 8 CPUs, which is why the jobs set `local[2]` explicitly.
- **Docker** and **Host:** Docker Desktop on WSL2 (8 CPU / 15.5 GiB VM) on an Intel i7-10510U,
  4 cores / 8 threads, 31.8 GiB, Windows 11.
- **Other containers running at record time:** none besides the Spark and database containers.
- **Mailpit** (added 20 Dec 01:37Z): the alert inbox's image and digest.
- **Spark image re-tagged by the fresh-clone check** (added 20 Dec 11:29Z): the rebuild in
  `evidence/fresh_clone/20261220T001145Z/fresh_clone.log` came from Docker's cache and gave the
  same build a new image id; both ids are listed with the time the container moved to the new
  one.
- **Notes added 20 Dec:** the line saying `landing/` and `checkpoints/` are bind mounts was true
  when recorded; the same day both moved to Docker volumes
  (`decisions/ADR-004-landing-and-checkpoint-volumes.md`). The original lines are left as
  recorded and corrected only in the notes.

Each run's own limits and other containers are also in its evidence (`meta.txt`, latency
summary headers, test file headers); this file is the shared baseline.
