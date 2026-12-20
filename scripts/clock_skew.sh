#!/usr/bin/env bash
# clock_skew.sh: compare the host clock (which stamps landed files) with the Spark container's
# and PostgreSQL's clocks (which stamp commits). Prints host-minus-container offsets in seconds;
# each is uncertain by half the round trip of its docker exec call, also printed.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
for i in 1 2 3; do
    h1=$(date +%s.%N); c=$(./scripts/dc.sh exec -T spark date +%s.%N); h2=$(date +%s.%N)
    p1=$(date +%s.%N); d=$(./scripts/psql.sh -Atc "SELECT extract(epoch FROM clock_timestamp())"); p2=$(date +%s.%N)
    awk -v h1="$h1" -v c="$c" -v h2="$h2" -v p1="$p1" -v d="$d" -v p2="$p2" 'BEGIN {
        printf "host-spark %+.3fs (+/- %.3fs)   host-postgres %+.3fs (+/- %.3fs)\n",
               (h1+h2)/2 - c, (h2-h1)/2, (p1+p2)/2 - d, (p2-p1)/2 }'
done
