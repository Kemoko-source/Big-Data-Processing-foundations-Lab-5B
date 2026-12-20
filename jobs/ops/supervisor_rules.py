"""supervisor_rules.py: what the job supervisor (scripts/supervise.sh) does when it finds the
streaming job of its stream not running. Pure rules, no I/O: decide() takes what the
supervisor observed and returns one Decision. Kept apart so it can be tested with a fake clock
and no Docker (jobs/tests/test_supervisor_rules.py), like freshness_alert.py's Alerter.

Plain Python 3.8+, standard library only: it runs on the host (Windows, Linux or Mac), not in
the Spark container, because the supervisor must still decide when that container is down.

    python jobs/ops/supervisor_rules.py decide --now 1766232000 --since 1766231000 \
        --container running [--stop-requested-at EPOCH] [--restarts "EPOCH EPOCH"] \
        [--backoff 10] [--max-restarts 3] [--window 900]

prints one line, tab-separated: ACTION, seconds to wait before acting, reason.

Actions, checked in this order:
  STOP         an operator asked to stop this stream (stop_job.sh or stop_supervised.sh wrote
               logs/stop_requested_<stream> at or after the supervisor started): never restart
  WAIT         Docker itself could not be asked (daemon unreachable): change nothing, look again
               at the next poll; not counted as a restart
  STAND_DOWN   the Spark container no longer exists (removed, e.g. ./scripts/dc.sh down): an
               operator took the stack down; do not bring it back
  GIVE_UP      the job stopped again after --max-restarts restarts within --window seconds:
               crash loop; stay down, the freshness alert fires
  CONTAINER_UP the Spark container exists but is stopped (killed): wait --backoff, bring it up
               with ./scripts/dc.sh up -d spark, then restart under the same stream name
  RESTART      the job stopped and nobody asked: wait --backoff, restart under the same name
"""
import argparse
import datetime as dt
import sys
from typing import Iterable, NamedTuple, Optional

DEFAULT_BACKOFF_S = 10
DEFAULT_MAX_RESTARTS = 3
DEFAULT_WINDOW_S = 900

CONTAINER_STATES = ("running", "stopped", "missing", "unknown")


def utc(t: float) -> str:
    return dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Decision(NamedTuple):
    action: str
    wait_s: float
    reason: str


def decide(now: float, supervised_since: float, container: str,
           stop_requested_at: Optional[float] = None, restarts: Iterable[float] = (),
           backoff_s: float = DEFAULT_BACKOFF_S, max_restarts: int = DEFAULT_MAX_RESTARTS,
           window_s: float = DEFAULT_WINDOW_S) -> Decision:
    """The job of this stream was found not running at `now` (epoch seconds).

    supervised_since: when this supervisor started (a stop request older than this belongs to
        an earlier run and is ignored).
    container: the Spark container's state: running, stopped (exists, not running), missing
        (does not exist) or unknown (Docker did not answer).
    stop_requested_at: time in the stop-request marker, or None if there is none.
    restarts: times of the restarts this supervisor already attempted.
    """
    if container not in CONTAINER_STATES:
        raise ValueError(f"container must be one of {CONTAINER_STATES}, got {container!r}")
    if stop_requested_at is not None and stop_requested_at >= supervised_since:
        return Decision("STOP", 0, "an operator asked to stop this stream "
                        f"(stop request at {utc(stop_requested_at)}); not restarting")
    if container == "unknown":
        return Decision("WAIT", 0, "Docker did not answer, so the container state is unknown; "
                        "changing nothing, looking again at the next poll")
    if container == "missing":
        return Decision("STAND_DOWN", 0, "the Spark container does not exist (removed, for "
                        "example by ./scripts/dc.sh down): an operator took the stack down; "
                        "not bringing it back")
    recent = sorted(t for t in restarts if now - t < window_s)
    if len(recent) >= max_restarts:
        return Decision("GIVE_UP", 0, f"stopped again after {len(recent)} restarts within "
                        f"{window_s / 60:g} min (crash loop); staying down, the freshness "
                        "alert will fire; on-call: runbook section 5")
    n = len(recent) + 1
    what = (f"restart {n} of {max_restarts} allowed in {window_s / 60:g} min, "
            f"after {backoff_s:g} s back-off")
    if container == "stopped":
        return Decision("CONTAINER_UP", backoff_s, "unexpected stop: the Spark container is "
                        f"not running and nobody asked; bringing it up, then {what}")
    return Decision("RESTART", backoff_s, f"unexpected stop: the job is not running, the "
                    f"container is, and nobody asked to stop it; {what}")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Restart rules of the job supervisor.")
    sub = p.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("decide", help="print ACTION<TAB>wait_s<TAB>reason")
    d.add_argument("--now", type=float, required=True)
    d.add_argument("--since", type=float, required=True, help="supervisor start time")
    d.add_argument("--container", choices=CONTAINER_STATES, required=True)
    d.add_argument("--stop-requested-at", type=float, default=None)
    d.add_argument("--restarts", default="", help="space-separated epoch times")
    d.add_argument("--backoff", type=float, default=DEFAULT_BACKOFF_S)
    d.add_argument("--max-restarts", type=int, default=DEFAULT_MAX_RESTARTS)
    d.add_argument("--window", type=float, default=DEFAULT_WINDOW_S)
    a = p.parse_args(argv)
    restarts = [float(x) for x in a.restarts.split()]
    dec = decide(a.now, a.since, a.container, a.stop_requested_at, restarts,
                 a.backoff, a.max_restarts, a.window)
    print(f"{dec.action}\t{dec.wait_s:g}\t{dec.reason}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
