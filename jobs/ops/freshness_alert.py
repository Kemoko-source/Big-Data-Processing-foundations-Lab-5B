"""freshness_alert.py: emails the on-call data engineer when the scoreboard's data is late.
Plain Python (no Spark). scripts/start_alert.sh runs it in its own one-off container from the
Spark image (like the generator), not inside the job's container, so it keeps watching when the
job's container is stopped, paused or out of memory. Delivered to the Mailpit container
(compose profile "alerts").

    python3 -u /opt/kloudkart/jobs/ops/freshness_alert.py --schema shopper --stream live_v1 \
            --folder /opt/kloudkart/landing/live [--interval 30] [--fire-after 2] \
            [--clear-after 2] [--remind-minutes 30] [--threshold 30]

Every --interval seconds it runs the same check as scripts/job_status.sh (jobs/ops/status.py):
a check is BAD when a file committed since the previous check took longer than --threshold
seconds from landing to stored, or a file still waiting has waited longer than that, or the
check itself failed (database or folder unreadable: the rows are not queryable either).
  - fires after --fire-after BAD checks in a row: one FIRING email
  - while still firing, one REMINDER email every --remind-minutes
  - clears after --clear-after good checks in a row: one CLEARED email with the duration
Each committed file is counted by exactly one check (status.check(since=, exclude=)), so one
slow batch cannot make two BAD checks on its own.
Settings chosen by the pipeline owner (latency_report.md / runbook.md section 4 defend them):
threshold 30 s, check every 30 s, fire after 2, remind every 30 min, first responder the
on-call data engineer. Clearing after 2 good checks is the same hysteresis as firing.

Mail: SMTP to ALERT_SMTP_HOST:ALERT_SMTP_PORT (default mailpit:1025, the address inside the
compose network), from ALERT_FROM to ALERT_TO (invented addresses by default; Mailpit accepts
any). No password is used or needed. A message that cannot be sent is logged and retried at
the next check; the alert never stops because mail failed.
Logs one line per check to stdout (scripts/start_alert.sh sends it to logs/alert_<stream>.log).
"""
import argparse
import datetime as dt
import os
import smtplib
import sys
import time
from email.message import EmailMessage

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import status  # noqa: E402  (jobs/ops/status.py, the same check as job_status.sh)

OVERLAP_S = 5.0   # windows overlap by this much; files already counted are excluded


def utc(t: dt.datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def minutes(seconds: float) -> str:
    m, s = divmod(int(round(seconds)), 60)
    return f"{m} min {s:02d} s" if m else f"{s} s"


class Alerter:
    """The firing / reminder / clearing rules, with no I/O: step() takes one check's outcome
    and returns the messages (kind, facts) to send. Kept apart so it can be tested with a
    fake clock (jobs/tests/test_freshness_alert.py)."""

    def __init__(self, fire_after: int, clear_after: int, remind_s: float):
        self.fire_after, self.clear_after, self.remind_s = fire_after, clear_after, remind_s
        self.firing = False
        self.bad_streak = self.good_streak = 0
        self.first_bad_at = None     # first BAD check of the current BAD streak
        self.fired_at = None         # first BAD check of the incident that is firing
        self.last_sent_at = None
        self.worst_s = 0.0           # worst landed-to-stored or waiting time in the incident

    def step(self, now: dt.datetime, bad: bool, worst_s: float) -> list:
        out = []
        if bad:
            self.good_streak = 0
            self.bad_streak += 1
            if self.bad_streak == 1:
                self.first_bad_at = now
            if self.firing:
                self.worst_s = max(self.worst_s, worst_s)
                if (now - self.last_sent_at).total_seconds() >= self.remind_s:
                    out.append(("REMINDER", {"since": self.fired_at, "now": now,
                                             "worst_s": self.worst_s}))
                    self.last_sent_at = now
            elif self.bad_streak >= self.fire_after:
                self.firing, self.fired_at, self.last_sent_at = True, self.first_bad_at, now
                self.worst_s = worst_s
                out.append(("FIRING", {"since": self.fired_at, "now": now,
                                       "worst_s": self.worst_s}))
        else:
            self.bad_streak = 0
            self.good_streak += 1
            if self.firing and self.good_streak >= self.clear_after:
                out.append(("CLEARED", {"since": self.fired_at, "now": now,
                                        "worst_s": self.worst_s}))
                self.firing = False
        return out


def compose(kind: str, facts: dict, last: dict, args) -> EmailMessage:
    since, now, worst = facts["since"], facts["now"], facts["worst_s"]
    late = (now - since).total_seconds()
    subject = {
        "FIRING": f"[FIRING] Shopper scoreboard is behind: data more than "
                  f"{args.threshold:g} s late ({args.stream})",
        "REMINDER": f"[STILL FIRING, {minutes(late)}] Shopper scoreboard is still behind "
                    f"({args.stream})",
        "CLEARED": f"[CLEARED] Shopper scoreboard is up to date again after {minutes(late)} "
                   f"({args.stream})",
    }[kind]
    if kind == "CLEARED":
        head = (f"The scoreboard is up to date again: new files are stored within "
                f"{args.threshold:g} s.\n"
                f"It was behind from {utc(since)} to {utc(now)} ({minutes(late)}); the worst "
                f"delay seen was {worst:.0f} s.\n"
                f"Next: tell Nana's analyst the window above, then note the incident "
                f"(runbook.md section 4, step 6).")
    else:
        head = (f"Shopper activity is reaching the scoreboard later than the "
                f"{args.threshold:g} s target since {utc(since)} ({minutes(late)} ago); the "
                f"worst delay so far is {worst:.0f} s.\n"
                f"Numbers on the scoreboard are missing the most recent activity until this "
                f"clears.\n\n"
                f"First responder: the on-call data engineer.\n"
                f"First action: run the status check and follow runbook.md section 4:\n"
                f"  ./scripts/job_status.sh {args.schema} {args.stream} {args.folder}\n"
                f"  NOT_RUNNING -> section 5 (restart); STALE with 'pending' not falling a "
                f"minute later -> section 3 (stuck); UNKNOWN -> database or containers "
                f"(section 2).")
    if last.get("error"):
        detail = f"last check: state=UNKNOWN error={last['error']}"
    else:
        rw = last["recent_worst"]
        slowest = "n/a" if rw is None else f"{rw:.0f} s"
        detail = (f"last check {utc(last['checked_at'])}: {last['pending']} file(s) waiting, oldest waiting "
                  f"{last['oldest_pending_wait_s']:.0f} s; {last['recent_files']} file(s) "
                  f"stored since the previous check, slowest {slowest}; "
                  f"last batch {last['last_batch']}")
    rules = (f"Rules: checked every {args.interval:g} s; fires after {args.fire_after} late "
             f"checks in a row, reminds every {args.remind_minutes:g} min while late, clears "
             f"after {args.clear_after} on-time checks in a row. schema={args.schema} "
             f"stream={args.stream}")
    msg = EmailMessage()
    msg["Subject"], msg["From"], msg["To"] = subject, args.mail_from, args.mail_to
    msg.set_content(f"{head}\n\n{detail}\n{rules}\n")
    return msg


def send(msg: EmailMessage, host: str, port: int) -> None:
    with smtplib.SMTP(host, port, timeout=10) as s:
        s.send_message(msg)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--schema", required=True)
    ap.add_argument("--stream", required=True)
    ap.add_argument("--folder", required=True)
    ap.add_argument("--threshold", type=float, default=30.0)
    ap.add_argument("--interval", type=float, default=30.0)
    ap.add_argument("--fire-after", type=int, default=2)
    ap.add_argument("--clear-after", type=int, default=2)
    ap.add_argument("--remind-minutes", type=float, default=30.0)
    ap.add_argument("--checks", type=int, default=0, help="stop after N checks (0 = run on)")
    args = ap.parse_args()
    args.mail_from = os.environ.get("ALERT_FROM", "freshness-alert@kloudkart.example")
    args.mail_to = os.environ.get("ALERT_TO", "oncall-data@kloudkart.example")
    host = os.environ.get("ALERT_SMTP_HOST", "mailpit")
    port = int(os.environ.get("ALERT_SMTP_PORT", "1025"))

    alerter = Alerter(args.fire_after, args.clear_after, args.remind_minutes * 60)
    print(f"# {utc(dt.datetime.now(dt.timezone.utc))} freshness alert started: "
          f"schema={args.schema} stream={args.stream} folder={args.folder} "
          f"threshold={args.threshold:g}s interval={args.interval:g}s "
          f"fire_after={args.fire_after} clear_after={args.clear_after} "
          f"remind={args.remind_minutes:g}min mail={host}:{port} to={args.mail_to}", flush=True)
    since, counted, outbox, n = None, frozenset(), [], 0
    next_at = time.monotonic()
    while True:
        now = dt.datetime.now(dt.timezone.utc)
        last = {}
        try:
            r = status.check(args.schema, args.stream, args.folder, args.threshold,
                             window=args.interval, since=since, exclude=counted)
            since = r["db_now"] - dt.timedelta(seconds=OVERLAP_S)
            counted = r["recent_names"]
            bad = r["state"] == "STALE"
            worst = max(r["oldest_pending_wait_s"], r["recent_worst_landed_to_commit_s"] or 0.0)
            last = {"checked_at": r["checked_at"],
                    "pending": r["pending"], "oldest_pending_wait_s": r["oldest_pending_wait_s"],
                    "recent_files": r["recent_files"],
                    "recent_worst": r["recent_worst_landed_to_commit_s"],
                    "last_batch": r["last_batch"]}
            state = r["state"]
        except Exception as exc:     # cannot check: never treat as fresh
            bad, worst, state = True, 0.0, "UNKNOWN"
            last = {"error": f"{type(exc).__name__}: {str(exc).splitlines()[0] if str(exc) else ''}"}
        for kind, facts in alerter.step(now, bad, worst):
            outbox.append((kind, compose(kind, facts, last, args)))
        if last.get("error"):
            desc = f"error={last['error']}"
        else:
            rw = last["recent_worst"]
            desc = (f"pending={last['pending']} "
                    f"oldest_wait_s={last['oldest_pending_wait_s']:.1f} "
                    f"stored_since_last={last['recent_files']} "
                    f"slowest_s={'n/a' if rw is None else f'{rw:.1f}'} "
                    f"last_batch={last['last_batch']}")
        print(f"# {utc(now)} check: state={state} bad_streak={alerter.bad_streak} "
              f"good_streak={alerter.good_streak} alert={'FIRING' if alerter.firing else 'OK'} "
              f"{desc}", flush=True)
        while outbox:
            kind, msg = outbox[0]
            try:
                send(msg, host, port)
            except Exception as exc:
                print(f"# {utc(dt.datetime.now(dt.timezone.utc))} SEND FAILED {kind}: "
                      f"{type(exc).__name__}: {exc}; retrying at the next check", flush=True)
                break
            print(f"# {utc(dt.datetime.now(dt.timezone.utc))} SENT {kind} to {args.mail_to}: "
                  f"{msg['Subject']}", flush=True)
            outbox.pop(0)
        n += 1
        if args.checks and n >= args.checks:
            return 0
        next_at += args.interval
        time.sleep(max(0.0, next_at - time.monotonic()))


if __name__ == "__main__":
    sys.exit(main())
