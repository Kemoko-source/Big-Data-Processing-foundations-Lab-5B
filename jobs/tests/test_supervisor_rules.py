"""test_supervisor_rules.py: the job supervisor's restart rules (supervisor_rules.decide), with
a fake clock: no Docker, no database. Run as a module from jobs/ (Python 3.10+), on the host or
in the Spark container:
    cd jobs && python -m tests.test_supervisor_rules
    ./scripts/dc.sh exec -T -w /opt/kloudkart/jobs spark python3 -m tests.test_supervisor_rules
or all four test suites, each to a UTC-stamped file: ./scripts/run_tests.sh
Defaults under test: back-off 10 s, give up after 3 restarts within 15 min.
"""
import datetime as dt
import io
import sys
from contextlib import redirect_stdout

from ops import supervisor_rules as sr
from tests.report import Results

T0 = dt.datetime(2026, 12, 20, 12, 0, tzinfo=dt.timezone.utc).timestamp()   # epoch seconds
RESULTS = Results()


def act(**kw):
    """decide() with these arguments, as the pair (action, wait in seconds) the tests
    compare."""
    decision = sr.decide(**kw)
    return (decision.action, decision.wait_s)


def crash_loop(stop_times, container="running"):
    """Feed unexpected stops at the given offsets (s); the supervisor restarts whenever told
    to. Returns the actions in order."""
    restarts, out = [], []
    for offset in stop_times:
        decision = sr.decide(now=T0 + offset, supervised_since=T0, container=container,
                             restarts=restarts)
        out.append(decision.action)
        if decision.action in ("RESTART", "CONTAINER_UP"):
            restarts.append(T0 + offset + decision.wait_s)
        if decision.action == "GIVE_UP":
            break
    return out


def main() -> int:
    """Every supervisor-rule check. Exit code 0 only if all passed."""
    # (a) the job's processes killed, container up, nobody asked
    RESULTS.expect("process kill: restart after the 10 s back-off",
                   act(now=T0 + 60, supervised_since=T0, container="running"), ("RESTART", 10))
    # (b) the whole container killed
    RESULTS.expect("container killed: bring it up, then restart",
                   act(now=T0 + 60, supervised_since=T0, container="stopped"), ("CONTAINER_UP", 10))
    # operator stops
    RESULTS.expect("stop_job.sh after the supervisor started: never restarted",
                   act(now=T0 + 60, supervised_since=T0, container="running",
                       stop_requested_at=T0 + 55),
                   ("STOP", 0))
    RESULTS.expect("stop request in the same second the supervisor started still counts",
                   act(now=T0 + 5, supervised_since=T0, container="running", stop_requested_at=T0),
                   ("STOP", 0))
    RESULTS.expect("an old stop request (before this supervisor) is ignored: restart",
                   act(now=T0 + 60, supervised_since=T0, container="running",
                       stop_requested_at=T0 - 3600),
                   ("RESTART", 10))
    RESULTS.expect("operator stop wins even with the container down",
                   act(now=T0 + 60, supervised_since=T0, container="stopped",
                       stop_requested_at=T0 + 50),
                   ("STOP", 0))
    RESULTS.expect("operator stop wins even in a crash loop",
                   act(now=T0 + 60, supervised_since=T0, container="running",
                       stop_requested_at=T0 + 50, restarts=[T0 + 10, T0 + 20, T0 + 30]),
                   ("STOP", 0))
    # the container removed, or Docker not answering
    RESULTS.expect("container removed (dc.sh down): stand down, do not bring it back",
                   act(now=T0 + 60, supervised_since=T0, container="missing"), ("STAND_DOWN", 0))
    RESULTS.expect("Docker not answering: wait, nothing counted",
                   act(now=T0 + 60, supervised_since=T0, container="unknown",
                       restarts=[T0 + 10, T0 + 20, T0 + 30]), ("WAIT", 0))
    # crash loop
    RESULTS.expect("4th stop within 15 min: 3 restarts, then give up",
                   crash_loop([60, 120, 180, 240]), ["RESTART", "RESTART", "RESTART", "GIVE_UP"])
    RESULTS.expect("container crash loop gives up the same way",
                   crash_loop([60, 120, 180, 240], container="stopped"),
                   ["CONTAINER_UP", "CONTAINER_UP", "CONTAINER_UP", "GIVE_UP"])
    RESULTS.expect("stops 20 min apart never give up (window slides)",
                   crash_loop([0, 1200, 2400, 3600, 4800]), ["RESTART"] * 5)
    RESULTS.expect("a restart exactly 15 min old has left the window",
                   act(now=T0 + 900, supervised_since=T0, container="running",
                       restarts=[T0, T0 + 600, T0 + 700]), ("RESTART", 10))
    RESULTS.expect("restarts older than the window are forgotten",
                   act(now=T0 + 2000, supervised_since=T0, container="running",
                       restarts=[T0, T0 + 10, T0 + 20, T0 + 1500]), ("RESTART", 10))
    give_up = sr.decide(now=T0 + 60, supervised_since=T0, container="running",
                        restarts=[T0 + 10, T0 + 20, T0 + 30])
    RESULTS.expect("give-up reason names the count, the window and the runbook",
                   all(part in give_up.reason
                       for part in ("3 restarts", "15 min", "alert", "runbook section 5")), True)
    restart = sr.decide(now=T0 + 60, supervised_since=T0, container="running", restarts=[T0 + 10])
    RESULTS.expect("restart reason says which restart it is",
                   "restart 2 of 3" in restart.reason, True)
    # settings
    RESULTS.expect("settings change the rules (back-off 30 s, give up after 1 restart in 5 min)",
                   [act(now=T0 + 60, supervised_since=T0, container="running", backoff_s=30),
                    act(now=T0 + 60, supervised_since=T0, container="running", restarts=[T0 + 10],
                        max_restarts=1, window_s=300)],
                   [("RESTART", 30), ("GIVE_UP", 0)])
    # the command line the supervisor calls
    buf = io.StringIO()
    with redirect_stdout(buf):
        sr.main(["decide", "--now", str(T0 + 60), "--since", str(T0), "--container", "running",
                 "--restarts", f"{T0 + 10} {T0 + 20}"])
    cols = buf.getvalue().rstrip("\n").split("\t")
    RESULTS.expect("command line prints ACTION, wait, reason on one tab-separated line",
                   (cols[0], cols[1], len(cols), "restart 3 of 3" in cols[2]),
                   ("RESTART", "10", 3, True))
    try:
        sr.decide(now=T0, supervised_since=T0, container="exited")
        RESULTS.expect("an unknown container state is refused", False, True)
    except ValueError:
        RESULTS.expect("an unknown container state is refused", True, True)

    return RESULTS.summary()


if __name__ == "__main__":
    sys.exit(main())
