# Load test results

Spark container 2 CPU / 4 GB (cgroup), local[2], trigger 5 s; landing and checkpoints on Docker volumes; generator in its own one-off container (own 2 CPU / 4 GB). PostgreSQL 16 container (no limit set). Host i7-10510U 4C/8T, 31.8 GiB; Docker Desktop WSL2 VM 8 CPU / 15.5 GiB. Latency from the outside probe (1 s polls). CPU from docker stats every 2 s while the generator ran, in % of one core (Spark's limit is 200 %; it is bursty: idle between batches, up to 200 % while one runs, so the mean is the sustained load). The first files of each step wait for the job's first trigger (warm-up): see 'max s after 1st min'. Each step: evidence/load/<step>/.

| step | rate asked (ev/s) | flash | achieved (ev/s) | files | rows | median s | p95 s | p99 s | max s | max s after 1st min | files > 30 s | catch-up s | Spark CPU % mean / p95 / max | PostgreSQL CPU % mean / p95 / max | Spark mem max | triggers > 5 s | reconciled | flags |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| x2 | 53 | no | 53 | 203 | 15,940 | 4.0 | 6.5 | 9.6 | 11.4 | 7.1 | 0 | 1 | 35 / 171 / 191 | 2 / 11 / 14 | 1.381GiB | 1 | yes | none |
| x3 | 79 | no | 79 | 300 | 23,766 | 4.2 | 6.6 | 11.3 | 12.6 | 7.5 | 0 | 4 | 38 / 164 / 202 | 4 / 13 / 30 | 1.368GiB | 1 | yes | none |
| x3flash_r2 | 158 | yes | 158 | 272 | 47,410 | 5.7 | 10.1 | 19.4 | 21.8 | 10.5 | 0 | 6 | 83 / 186 / 201 | 9 / 30 / 98 | 1.27GiB | 3 | yes | none |
| r400 | 400 | no | 400 | 1,488 | 120,080 | 6.3 | 18.9 | 28.1 | 30.8 | 9.1 | 5 | 6 | 100 / 197 / 209 | 9 / 33 / 70 | 1.532GiB | 4 | yes | none |
| r1000 | 1000 | no | 1,000 | 3,716 | 300,027 | 19.8 | 43.4 | 48.3 | 51.4 | 41.0 | 911 | 12 | 150 / 199 / 204 | 21 / 93 / 103 | 1.493GiB | 23 | yes | p99 over 30 s |
| r1000_c | 1000 | no | 1,000 | 3,716 | 300,027 | 5.5 | 9.9 | 15.6 | 18.5 | 8.8 | 0 | 4 | 71 / 182 / 199 | 10 / 38 / 114 | 1.441GiB | 2 | yes | host CPU mean 31 % of 8 threads, VM load mean 1.9 |
| r1600 | 1600 | no | 1,600 | 5,928 | 480,062 | 19.2 | 80.4 | 90.9 | 93.7 | 73.2 | 2386 | 8 | 116 / 197 / 205 | 17 / 94 / 123 | 1.51GiB | 9 | yes | p99 over 30 s |
| r1600_b | 1600 | no | 1,600 | 5,928 | 480,062 | 7.3 | 19.5 | 25.0 | 26.5 | 12.0 | 0 | 5 | 106 / 196 / 199 | 16 / 64 / 83 | 1.34GiB | 8 | yes | host CPU mean 40 % of 8 threads, VM load mean 1.2 |
| r2500 | 2500 | no | 2,500 | 9,266 | 750,044 | 9.0 | 27.7 | 33.2 | 35.0 | 20.1 | 295 | 10 | 135 / 195 / 201 | 17 / 82 / 103 | 1.532GiB | 26 | yes | p99 over 30 s; host CPU mean 40 % of 8 threads, VM load mean 2.1 |
| r5000 | 5000 | no | 5,000 | 18,547 | 1,500,012 | 186.4 | 311.6 | 323.5 | 326.5 | 326.5 | 18282 | 243 | 146 / 197 / 212 | 18 / 101 / 115 | 2.215GiB | 6 | yes | p99 over 30 s; host CPU mean 44 % of 8 threads, VM load mean 1.9 |
| r10000 | 10000 | no | 10,000 | 37,163 | 3,000,072 | 265.1 | 307.2 | 310.9 | 311.9 | 275.5 | 11368 | 603 | 141 / 198 / 205 | 21 / 100 / 109 | 2.306GiB | 3 | NO | p99 over 30 s; did not catch up in 600 s; host CPU mean 46 % of 8 threads, VM load mean 2.2 |
| x1 | 26 | no | 26 | 99 | 7,805 | 4.3 | 8.9 | 18.1 | 18.1 | 7.7 | 0 | 0 | 39 / 185 / 200 | 3 / 10 / 37 | 1.097GiB | 1 | yes | none |
| p5_x1 | 26 | no | 26 | 99 | 7,805 | 2.8 | 5.4 | 5.5 | 5.5 | 5.5 | 0 | 1 | 1 / 5 / 20 | 2 / 7 / 9 | 123.9MiB | 0 | yes | host CPU mean 20 % of 8 threads, VM load mean 0.3 |
| p5_x3 | 79 | no | 79 | 300 | 23,766 | 2.9 | 5.3 | 5.4 | 5.5 | 5.5 | 0 | 3 | 1 / 6 / 7 | 3 / 9 / 33 | 170.9MiB | 0 | yes | host CPU mean 19 % of 8 threads, VM load mean 0.4 |
| p5_x3flash | 158 | yes | 158 | 272 | 47,410 | 3.1 | 5.3 | 5.5 | 5.5 | 5.5 | 0 | 4 | 2 / 8 / 28 | 3 / 10 / 54 | 171.8MiB | 0 | yes | host CPU mean 21 % of 8 threads, VM load mean 0.3 |
| p5_r400 | 400 | no | 400 | 1,488 | 120,080 | 3.0 | 5.2 | 5.4 | 5.5 | 5.5 | 0 | 4 | 3 / 14 / 36 | 4 / 13 / 40 | 175.8MiB | 0 | yes | host CPU mean 19 % of 8 threads, VM load mean 0.4 |
| p60_x1 | 26 | no | nan | 0 | 0 | 30.3 | 57.8 | 60.8 | 60.8 | 60.8 | 50 | 53 | 1 / 6 / 24 | 3 / 14 / 19 | 176.4MiB | 0 | yes | p99 over 30 s; host CPU mean 53 % of 8 threads, VM load mean 0.5; generator log lost (load_step.sh edited mid-run): achieved and files/rows not recorded, 99 files landed per probe.csv, see meta.txt |
| p5_r1000_b | 1000 | no | 1,000 | 3,716 | 300,027 | 4.4 | 6.7 | 7.5 | 8.5 | 7.7 | 0 | 7 | 18 / 70 / 78 | 21 / 81 / 117 | 177.2MiB | 0 | yes | host CPU mean 73 % of 8 threads, VM load mean 0.4 |
| p5_r2500 | 2500 | no | 2,500 | 9,266 | 750,044 | 6.4 | 8.8 | 9.5 | 9.9 | 9.9 | 0 | 7 | 34 / 103 / 110 | 42 / 114 / 144 | 182.1MiB | 0 | yes | host CPU mean 76 % of 8 threads, VM load mean 1.4 |
| p5_r5000 | 5000 | no | 5,000 | 18,547 | 1,500,012 | 106.6 | 242.0 | 254.1 | 257.1 | 257.1 | 15701 | 184 | 59 / 111 / 116 | 60 / 145 / 192 | 186.3MiB | 0 | yes | p99 over 30 s; host CPU mean 83 % of 8 threads, VM load mean 1.6 |
| p5_r5000_b | 5000 | no | 5,000 | 18,547 | 1,500,012 | 19.8 | 39.9 | 47.6 | 50.7 | 50.7 | 4050 | 30 | 50 / 105 / 110 | 58 / 120 / 208 | 65.71MiB | 0 | yes | p99 over 30 s; host CPU mean 56 % of 8 threads, VM load mean 1.4 |
| x3flash_r3 | 158 | yes | 158 | 272 | 47,410 | 4.8 | 8.4 | 19.2 | 20.5 | 7.6 | 0 | 5 | 58 / 189 / 204 | 8 / 24 / 72 | 1.244GiB | 1 | yes | host CPU mean 39 % of 8 threads, VM load mean 0.4 |

## Steady state: files that landed 2 minutes or more after the generator started

The first minutes of each step include the job's first trigger (warm-up) and the backlog it builds; this table leaves them out. Same probe data.

| step | rate asked (ev/s) | files | median s | p95 s | p99 s | max s | files > 30 s |
|---|---|---|---|---|---|---|---|
| p5_x1 | 26 | 60 | 2.7 | 5.4 | 5.5 | 5.5 | 0 |
| p60_x1 | 26 | 61 | 28.4 | 56.2 | 58.8 | 58.8 | 30 |
| x1 | 26 | 61 | 3.8 | 5.9 | 6.8 | 6.8 | 0 |
| x2 | 53 | 124 | 3.8 | 6.3 | 6.6 | 6.7 | 0 |
| p5_x3 | 79 | 183 | 2.9 | 5.3 | 5.4 | 5.5 | 0 |
| x3 | 79 | 182 | 4.2 | 6.5 | 6.9 | 7.5 | 0 |
| p5_x3flash | 158 | 172 | 3.2 | 5.3 | 5.5 | 5.5 | 0 |
| x3flash_r2 | 158 | 171 | 5.4 | 7.9 | 10.1 | 10.5 | 0 |
| x3flash_r3 | 158 | 171 | 4.4 | 6.8 | 7.5 | 7.5 | 0 |
| p5_r400 | 400 | 897 | 3.0 | 5.3 | 5.4 | 5.5 | 0 |
| r400 | 400 | 902 | 5.7 | 8.0 | 8.2 | 9.1 | 0 |
| p5_r1000_b | 1000 | 2266 | 4.3 | 6.6 | 7.3 | 7.7 | 0 |
| r1000 | 1000 | 2275 | 16.5 | 22.2 | 25.0 | 26.9 | 0 |
| r1000_c | 1000 | 2250 | 5.3 | 7.6 | 7.9 | 8.8 | 0 |
| r1600 | 1600 | 3605 | 7.7 | 26.7 | 31.3 | 33.2 | 63 |
| r1600_b | 1600 | 3592 | 6.5 | 9.0 | 9.6 | 10.6 | 0 |
| p5_r2500 | 2500 | 5697 | 6.5 | 8.8 | 9.6 | 9.9 | 0 |
| r2500 | 2500 | 5591 | 7.8 | 10.1 | 10.7 | 11.3 | 0 |
| p5_r5000 | 5000 | 11367 | 157.8 | 248.0 | 255.3 | 257.1 | 11367 |
| p5_r5000_b | 5000 | 11255 | 26.7 | 42.8 | 48.8 | 50.7 | 4050 |
| r5000 | 5000 | 11238 | 244.1 | 317.5 | 324.8 | 326.5 | 11238 |
| r10000 | 10000 | 0 | n/a | n/a | n/a | n/a | n/a (none of the files that landed after minute 2 was stored before the job was stopped) |
