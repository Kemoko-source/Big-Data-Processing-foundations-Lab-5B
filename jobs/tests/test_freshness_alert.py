"""test_freshness_alert.py: the alert's firing, reminder and clearing rules (Alerter), with a
fake clock: no database, no mail. Run as a module from jobs/ (Python 3.10+); in the container:
    ./scripts/dc.sh exec -T -w /opt/kloudkart/jobs spark python3 -m tests.test_freshness_alert
or all four test suites, each to a UTC-stamped file: ./scripts/run_tests.sh
Settings as chosen: check every 30 s, fire after 2 bad checks, clear after 2 good, remind 30 min.
"""
import datetime as dt
import sys

from ops.freshness_alert import Alerter
from tests.report import Results

T0 = dt.datetime(2026, 12, 19, 12, 0, tzinfo=dt.timezone.utc)
RESULTS = Results()
WORST_S = 40.0      # any delay over the 30 s threshold; the rules do not use it


def run(pattern: str, interval=30, remind_min=30):
    """pattern: one char per check, B = bad, g = good. Returns [(check index, kind)]."""
    alerter = Alerter(fire_after=2, clear_after=2, remind_s=remind_min * 60)
    sent = []
    for index, outcome in enumerate(pattern):
        checked_at = T0 + dt.timedelta(seconds=index * interval)
        for kind, _facts in alerter.step(checked_at, outcome == "B", WORST_S):
            sent.append((index, kind))
    return sent, alerter


def main() -> int:
    """Every alert-rule check. Exit code 0 only if all passed."""
    RESULTS.expect("one bad check (one slow batch) never fires", run("ggBggg")[0], [])
    RESULTS.expect("bad, good, bad (flapping) never fires", run("gBgBgBg")[0], [])
    RESULTS.expect("two bad in a row fire once, at the 2nd", run("gBBBB")[0], [(2, "FIRING")])
    RESULTS.expect("clears only after 2 good in a row", run("BBgBgg")[0],
                   [(1, "FIRING"), (5, "CLEARED")])
    sent, stale_alerter = run("BB" + "B" * 120 + "gg")          # 61 minutes stale, then recovered
    RESULTS.expect("61 min stale: FIRING, reminders at 30 and 60 min, one CLEARED",
                   sent, [(1, "FIRING"), (61, "REMINDER"), (121, "REMINDER"), (123, "CLEARED")])
    # flash-sale-like: stale most of the time with short good dips of 1 check
    RESULTS.expect("1-check dips do not clear and re-fire (no spam)",
                   run("BB" + "BBBBgBBBBgBBBBgBBBB" * 3)[0], [(1, "FIRING")])
    RESULTS.expect("incident start is the first bad check, not the firing one",
                   [stale_alerter.fired_at == T0], [True])
    RESULTS.expect("second incident after clearing fires again",
                   run("BBggBB")[0], [(1, "FIRING"), (3, "CLEARED"), (5, "FIRING")])
    return RESULTS.summary()


if __name__ == "__main__":
    sys.exit(main())
