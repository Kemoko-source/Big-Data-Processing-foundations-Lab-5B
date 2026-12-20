"""clock.py: UTC time helpers shared by the job, the poller, reconcile, the freshness alert and
the tests. Standard library only, so the Spark-free tools can import it too.

Tools that run as plain scripts without jobs/ on their path (ops/probe.py, ops/drill_kill.py,
ops/scoreboard_switch.py, and ops/supervisor_rules.py on the host) do not import the kloudkart
package and keep a one-line helper of their own, named as here. ops/status.py imports the
kloudkart package (feed_contract, and this module) although it is run by path: its callers set
PYTHONPATH=/opt/kloudkart/jobs.
"""
import datetime as dt

UTC = dt.timezone.utc


def utc_now() -> dt.datetime:
    """The current time, timezone-aware, in UTC."""
    return dt.datetime.now(UTC)


def utc_stamp(moment: dt.datetime = None) -> str:
    """2026-12-20T12:00:00Z: whole seconds, for reports and e-mails (default: now)."""
    return (moment or utc_now()).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def log_line(message: str) -> None:
    """One job log line: '# <UTC time to the microsecond>Z <message>'. The load harness,
    latency summary and status tools parse this format; do not change it."""
    print(f"# {utc_now():%Y-%m-%dT%H:%M:%S.%fZ} {message}", flush=True)
