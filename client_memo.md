# Memo: live shopper activity, where the trial stands

**To:** Nana Adjei, Head of Operations · **From:** Kemoko · **Date:** 20 December 2026

**In short:** the system does what you asked, and it is bigger than you need.

All times and capacities below were measured on one ordinary laptop, with the system limited
to 2 processors and 4 GB of memory.

**Fresh within 30 seconds: yes.** In four real 20-minute runs at today's traffic, new activity
was typically queryable in 4 to 7 seconds; on the setup we kept, typically in about 4, 99 times
in 100 within 8 and never later than 16. One file in the first run, on an earlier setup, took 30.03 seconds. At three times
today's traffic plus a flash sale, within about 10 seconds once running, and never later than
22 seconds, even at start-up. The scoreboard updates every few seconds, not once a minute.

**Numbers you can trust: yes, with one question for Finance.** The feed would have misled you:
some prices are in pesewas, which read as cedis would triple a day's sales; purchases carry four
different labels, so counting the common one misses about four in ten; some events come twice,
some late. All of it is handled and every row is accounted for. On a 20-minute run, 893 rows
looked like purchases. 867 are counted, worth GHS 1,893,949.02. 10 were repeats, and 16 are set
aside for review. **Finance needs to confirm one thing:** whether a "checkout" is a sale; the
evidence says yes, and the 867 count 124 checkouts (GHS 213,902.60) as sales.

**Is a re-upload a risk? No**, for the raw records and the scoreboard alike. Every event is
recognised by its contents, so a file sent again under any name adds nothing. We re-sent 199
files mid-run: purchases, sales value and every scoreboard figure stayed exactly the same. A
late file is counted once, in the minute the activity happened.

**Copes without you: yes.** If the numbers fall more than 30 seconds behind, the on-call
engineer gets an email within about a minute and a half, a reminder each half hour, and an
all-clear when they are fresh. **Beyond what you asked for, it restarts itself after a crash:**
in every crash of the program we tested it was running again within about half a minute, with
nothing lost or counted twice, and after a single crash no activity was more than about a minute
and a quarter late. When we switched the database off for two minutes, it was running again a
second after the database came back, again with nothing lost or counted twice; activity was then
up to about two and a half minutes late, and the alert told the on-call engineer meanwhile. A fourth crash within 15 minutes means a fault that needs a person, so it stops trying and
the alert calls one.

**Is it the right size? No: it is bigger than you need.** A simple program applying the same
rules was faster at every level we tested with about an eighth of the memory. Once running, both
kept up with about 95 times today's traffic (the current system fell behind in its first minute
at that level), with no new hardware or cloud spending. The bigger engine never beat the simple
program in any test we ran; it is worth having only when one computer is no longer enough,
between about 95 and 190 times today's traffic, or if events move to a dedicated messaging
system. We recommend running the trial on the current system, the one tested for failures, and
switching once the simple program passes the same tests.

**What we could not verify yet:**
- whether "checkout" counts as a sale (Finance);
- a re-upload sent hours late: we proved one sent 22 to 31 minutes late;
- the two planned failure drills; we have rehearsed the first;
- whether Kloud Kart delivers to Lagos, which appears in the data.

**What we need from you:** Finance's answer on "checkout", and the name of the person who should
receive the alert emails and tell your analyst when the numbers were behind.
