"""test_supervisor_rules.py: the job supervisor's restart rules (supervisor_rules.decide), with
a fake clock: no Docker, no database. Runs on the host or in the Spark container:
    python jobs/tests/test_supervisor_rules.py
    ./scripts/dc.sh exec -T spark python3 /opt/kloudkart/jobs/tests/test_supervisor_rules.py
Defaults under test: back-off 10 s, give up after 3 restarts within 15 min.
"""
import io
import os
import sys
from contextlib import redirect_stdout

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ops"))
import supervisor_rules as sr  # noqa: E402

T0 = 1_766_232_000.0          # 2026-12-20T12:00:00Z
results = []


def expect(name, got, want):
    ok = got == want
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}: got {got}" + ("" if ok else f", want {want}"))


def act(**kw):
    decision = sr.decide(**kw)
    return (decision.action, decision.wait_s)


def crash_loop(stop_times, container="running"):
    """Feed unexpected stops at the given offsets (s); the supervisor restarts whenever told
    to. Returns the actions in order."""
    restarts, out = [], []
    for offset in stop_times:
        decision = sr.decide(now=T0 + offset, supervised_since=T0, container=container, restarts=restarts)
        out.append(decision.action)
        if decision.action in ("RESTART", "CONTAINER_UP"):
            restarts.append(T0 + offset + decision.wait_s)
        if decision.action == "GIVE_UP":
            break
    return out


# (a) the job's processes killed, container up, nobody asked
expect("process kill: restart after the 10 s back-off",
       act(now=T0 + 60, supervised_since=T0, container="running"), ("RESTART", 10))
# (b) the whole container killed
expect("container killed: bring it up, then restart",
       act(now=T0 + 60, supervised_since=T0, container="stopped"), ("CONTAINER_UP", 10))
# operator stops
expect("stop_job.sh after the supervisor started: never restarted",
       act(now=T0 + 60, supervised_since=T0, container="running", stop_requested_at=T0 + 55),
       ("STOP", 0))
expect("stop request in the same second the supervisor started still counts",
       act(now=T0 + 5, supervised_since=T0, container="running", stop_requested_at=T0),
       ("STOP", 0))
expect("an old stop request (before this supervisor) is ignored: restart",
       act(now=T0 + 60, supervised_since=T0, container="running", stop_requested_at=T0 - 3600),
       ("RESTART", 10))
expect("operator stop wins even with the container down",
       act(now=T0 + 60, supervised_since=T0, container="stopped", stop_requested_at=T0 + 50),
       ("STOP", 0))
expect("operator stop wins even in a crash loop",
       act(now=T0 + 60, supervised_since=T0, container="running", stop_requested_at=T0 + 50,
           restarts=[T0 + 10, T0 + 20, T0 + 30]), ("STOP", 0))
# the container removed, or Docker not answering
expect("container removed (dc.sh down): stand down, do not bring it back",
       act(now=T0 + 60, supervised_since=T0, container="missing"), ("STAND_DOWN", 0))
expect("Docker not answering: wait, nothing counted",
       act(now=T0 + 60, supervised_since=T0, container="unknown",
           restarts=[T0 + 10, T0 + 20, T0 + 30]), ("WAIT", 0))
# crash loop
expect("4th stop within 15 min: 3 restarts, then give up",
       crash_loop([60, 120, 180, 240]), ["RESTART", "RESTART", "RESTART", "GIVE_UP"])
expect("container crash loop gives up the same way",
       crash_loop([60, 120, 180, 240], container="stopped"),
       ["CONTAINER_UP", "CONTAINER_UP", "CONTAINER_UP", "GIVE_UP"])
expect("stops 20 min apart never give up (window slides)",
       crash_loop([0, 1200, 2400, 3600, 4800]), ["RESTART"] * 5)
expect("a restart exactly 15 min old has left the window",
       act(now=T0 + 900, supervised_since=T0, container="running",
           restarts=[T0, T0 + 600, T0 + 700]), ("RESTART", 10))
expect("restarts older than the window are forgotten",
       act(now=T0 + 2000, supervised_since=T0, container="running",
           restarts=[T0, T0 + 10, T0 + 20, T0 + 1500]), ("RESTART", 10))
give_up = sr.decide(now=T0 + 60, supervised_since=T0, container="running",
                    restarts=[T0 + 10, T0 + 20, T0 + 30])
expect("give-up reason names the count, the window and the runbook",
       all(s in give_up.reason for s in ("3 restarts", "15 min", "alert", "runbook section 5")), True)
restart = sr.decide(now=T0 + 60, supervised_since=T0, container="running", restarts=[T0 + 10])
expect("restart reason says which restart it is", "restart 2 of 3" in restart.reason, True)
# settings
expect("settings change the rules (back-off 30 s, give up after 1 restart in 5 min)",
       [act(now=T0 + 60, supervised_since=T0, container="running", backoff_s=30)[0:2],
        act(now=T0 + 60, supervised_since=T0, container="running", restarts=[T0 + 10],
            max_restarts=1, window_s=300)],
       [("RESTART", 30), ("GIVE_UP", 0)])
# the command line the supervisor calls
buf = io.StringIO()
with redirect_stdout(buf):
    sr.main(["decide", "--now", str(T0 + 60), "--since", str(T0), "--container", "running",
             "--restarts", f"{T0 + 10} {T0 + 20}"])
cols = buf.getvalue().rstrip("\n").split("\t")
expect("command line prints ACTION, wait, reason on one tab-separated line",
       (cols[0], cols[1], len(cols), "restart 3 of 3" in cols[2]), ("RESTART", "10", 3, True))
try:
    sr.decide(now=T0, supervised_since=T0, container="exited")
    expect("an unknown container state is refused", False, True)
except ValueError:
    expect("an unknown container state is refused", True, True)

print(f"# {sum(results)}/{len(results)} passed")
sys.exit(0 if all(results) else 1)
