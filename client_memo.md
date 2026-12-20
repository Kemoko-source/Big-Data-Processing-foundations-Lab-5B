# Memo: live shopper activity, where the trial stands

**To:** Nana Adjei, Head of Operations · **From:** Kemoko · **Date:** 20 December 2026

**In short:** the system does what you asked, and it is bigger than you need.

**Fresh within 30 seconds: yes.** On a real 20-minute run at today's traffic, new activity was
queryable in about 4 seconds, 99 times in 100 within 8, never later than 16. At three times
today's traffic plus a flash sale, within about 10 seconds once running, and never later than
22 seconds, even at start-up. The scoreboard updates every few seconds, not once a minute.

**Numbers you can trust: yes, with one question for Finance.** The feed would have misled you:
some prices are in pesewas, which read as cedis would triple a day's sales; purchases carry four
different labels, so counting the common one misses about four in ten; some events come twice,
some late. All of it is handled and every row is accounted for. On a 20-minute run, 893 rows
looked like purchases. 867 are counted, worth GHS 1,893,949.02. 10 were repeats, and 16 are set
aside for review, with a reason each. **Finance needs to confirm one thing:** whether a
"checkout" is a sale. The evidence says yes; only Finance can say for certain.

**Is a re-upload a risk? No**, for the raw records and the scoreboard alike. Every event is
recognised by its contents, so a file sent again under any name adds nothing. We re-sent 199
files mid-run: purchases, sales value and every scoreboard figure stayed exactly the same. A
late file is counted once, in the minute the activity happened.

**Copes without you: yes.** If the numbers fall more than 30 seconds behind, the on-call
engineer gets an email within about a minute and a half, a reminder each half hour (not each
minute), and an all-clear when they are fresh. **Beyond what you asked for, it restarts itself
after a crash**, so a crash no longer waits for someone to notice: after each crash we tested it was running
again within about 25 seconds, nothing was lost or counted twice, and after a single crash no
activity reached the scoreboard more than a minute late. After three crashes in 15 minutes it stops trying and the
alert brings a person, since a fault that keeps returning needs one.

**Is it the right size? No: it is bigger than you need.** It runs on an engine built for very
large data. A simple program applying the same rules, measured on the same ordinary computer,
was faster at every level we tested with about an eighth of the memory. Once running, both kept up with
about 95 times today's traffic, far beyond tripling plus a flash sale, with no new hardware or
cloud spending (at that level the current system fell behind in its first minute). We recommend running the trial on the current system, the one tested for failures, and
switching once the simple program passes the same tests. The bigger engine never beat it in our
tests; it becomes worth having only when one ordinary computer is no longer enough, somewhere between about 95 and 190 times today's traffic, or if events move to a
dedicated messaging system.

**What we could not verify yet:**
- whether "checkout" counts as a sale (Finance);
- a re-upload sent hours late: we proved one sent half an hour late;
- the flash-sale figure, which needs one repeat with the computer's own load recorded;
- the two planned failure drills, a crash and a change to how the scoreboard counts; we
  have rehearsed the first;
- whether Kloud Kart delivers to Lagos, which appears in the data.

**What we need from you:** Finance's answer on "checkout", and the name of the person who should
receive the alert emails and tell your analyst when the numbers were behind.
