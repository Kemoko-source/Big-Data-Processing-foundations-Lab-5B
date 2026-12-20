#!/usr/bin/env bash
# stop_alert.sh <stream>: stop the freshness alert of one stream (started by start_alert.sh).
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
[ $# -eq 1 ] || { echo "usage: ./scripts/stop_alert.sh <stream>" >&2; exit 2; }
name="${KK_PROJECT}-alert-${1//_/-}"
if [ -n "$(docker ps -q --filter "name=^${name}\$")" ]; then
    docker stop -t 5 "$name" > /dev/null && echo "alert for $1 stopped ($name)"
else
    echo "no alert running for $1"
fi
