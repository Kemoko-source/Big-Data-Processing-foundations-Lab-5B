"""test_freshness_alert.py: the alert's firing, reminder and clearing rules (Alerter), with a
fake clock: no database, no mail. Run with plain Python:
    python jobs/tests/test_freshness_alert.py
Settings as chosen: check every 30 s, fire after 2 bad checks, clear after 2 good, remind 30 min.
"""
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ops"))
from freshness_alert import Alerter  # noqa: E402

T0 = dt.datetime(2026, 12, 19, 12, 0, tzinfo=dt.timezone.utc)
results = []


def run(pattern: str, interval=30, remind_min=30):
    """pattern: one char per check, B = bad, g = good. Returns [(check index, kind)]."""
    alerter = Alerter(fire_after=2, clear_after=2, remind_s=remind_min * 60)
    sent = []
    for index, outcome in enumerate(pattern):
        for kind, facts in alerter.step(T0 + dt.timedelta(seconds=index * interval), outcome == "B", 40.0):
            sent.append((index, kind))
    return sent, alerter


def expect(name, got, want):
    ok = got == want
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}: got {got}" + ("" if ok else f", want {want}"))


expect("one bad check (one slow batch) never fires", run("ggBggg")[0], [])
expect("bad, good, bad (flapping) never fires", run("gBgBgBg")[0], [])
expect("two bad in a row fire once, at the 2nd", run("gBBBB")[0], [(2, "FIRING")])
expect("clears only after 2 good in a row", run("BBgBgg")[0], [(1, "FIRING"), (5, "CLEARED")])
sent, stale_alerter = run("BB" + "B" * 120 + "gg")          # 61 minutes stale, then recovered
expect("61 min stale: FIRING, reminders at 30 and 60 min, one CLEARED",
       sent, [(1, "FIRING"), (61, "REMINDER"), (121, "REMINDER"), (123, "CLEARED")])
# flash-sale-like: stale most of the time with short good dips of 1 check
expect("1-check dips do not clear and re-fire (no spam)",
       run("BB" + "BBBBgBBBBgBBBBgBBBB" * 3)[0], [(1, "FIRING")])
expect("incident start is the first bad check, not the firing one",
       [stale_alerter.fired_at == T0], [True])
expect("second incident after clearing fires again",
       run("BBggBB")[0], [(1, "FIRING"), (3, "CLEARED"), (5, "FIRING")])
print(f"# {sum(results)}/{len(results)} passed")
sys.exit(0 if all(results) else 1)
