"""supervisor_rules.py: what the job supervisor (scripts/supervise.sh) does when it finds the
streaming job of its stream not running. Pure rules, no I/O: decide() takes what the
supervisor observed and returns one Decision. Kept apart so it can be tested with a fake clock
and no Docker (jobs/tests/test_supervisor_rules.py), like freshness_alert.py's Alerter.

Plain Python 3.10+ (tested with 3.10.12 in the Spark container, 3.14 and 3.15 on the host),
standard library only, and run as a script (scripts/supervise.sh), so it imports nothing from
the repository. It runs on the host (Windows, Linux or Mac), not in the Spark container,
because the supervisor must still decide when that container is down.

    python jobs/ops/supervisor_rules.py decide --now 1797768000 --since 1797767000 \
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


def epoch_list(text: str) -> list:
    """argparse type for --restarts: space-separated epoch seconds; anything else is a usage
    error (exit 2, no traceback)."""
    try:
        return [float(at) for at in text.split()]
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"expected space-separated epoch seconds, got {text!r}") from None


def utc_stamp_of_epoch(seconds: float) -> str:
    """Epoch seconds as 2026-12-20T12:00:00Z."""
    return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Decision(NamedTuple):
    """What the supervisor does next (module docstring: the actions)."""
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
        return Decision("STOP", 0, "an operator asked to stop this stream (stop request at "
                        f"{utc_stamp_of_epoch(stop_requested_at)}); not restarting")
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
    restart_number = len(recent) + 1
    what = (f"restart {restart_number} of {max_restarts} allowed in {window_s / 60:g} min, "
            f"after {backoff_s:g} s back-off")
    if container == "stopped":
        return Decision("CONTAINER_UP", backoff_s, "unexpected stop: the Spark container is "
                        f"not running and nobody asked; bringing it up, then {what}")
    return Decision("RESTART", backoff_s, f"unexpected stop: the job is not running, the "
                    f"container is, and nobody asked to stop it; {what}")


def main(argv=None) -> int:
    """Print decide()'s Decision for the observations given on the command line."""
    parser = argparse.ArgumentParser(description="Restart rules of the job supervisor.")
    sub = parser.add_subparsers(dest="cmd", required=True)
    decide_parser = sub.add_parser("decide", help="print ACTION<TAB>wait_s<TAB>reason")
    decide_parser.add_argument("--now", type=float, required=True, help="now, epoch seconds")
    decide_parser.add_argument("--since", type=float, required=True,
                               help="supervisor start time, epoch seconds")
    decide_parser.add_argument("--container", choices=CONTAINER_STATES, required=True,
                               help="state of the Spark container")
    decide_parser.add_argument("--stop-requested-at", type=float, default=None,
                               help="epoch seconds of the stop request file, if there is one")
    decide_parser.add_argument("--restarts", type=epoch_list, default=[],
                               help="space-separated epoch times of earlier restarts")
    decide_parser.add_argument("--backoff", type=float, default=DEFAULT_BACKOFF_S,
                               help=f"seconds to wait before acting (default {DEFAULT_BACKOFF_S})")
    decide_parser.add_argument("--max-restarts", type=int, default=DEFAULT_MAX_RESTARTS,
                               help="restarts allowed within --window "
                                    f"(default {DEFAULT_MAX_RESTARTS})")
    decide_parser.add_argument("--window", type=float, default=DEFAULT_WINDOW_S,
                               help=f"seconds (default {DEFAULT_WINDOW_S})")
    args = parser.parse_args(argv)
    decision = decide(args.now, args.since, args.container, args.stop_requested_at, args.restarts,
                      args.backoff, args.max_restarts, args.window)
    print(f"{decision.action}\t{decision.wait_s:g}\t{decision.reason}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
