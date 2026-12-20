# Data findings — Kloud Kart live shopper feed

Every number below comes from read-only checks on the files in `landing/`:
`jobs/diagnosis/diagnose.py` (checks D01–D12) and `jobs/diagnosis/cross_run.py` (D13),
Spark 4.1.3 in local[2] mode, Spark container limits 2 CPU / 4 GB (cgroup `cpu.max=200000
100000`, `memory.max=4294967296`), driver 2g. Outputs are in `evidence/diagnosis/`:

- `normal_run_1_seq062-461.txt`: normal run 1, cohort_1, files 63–461, 17 Dec 2026
  09:17:47–09:37:46 UTC (`evidence/feed/normal_run_1.log`). **All D01–D12 figures below are
  from this run unless stated.**
- `dev_run_seq002-061.txt`: the 3-minute development run, files 2–61, 08:29–08:32 UTC.
- `cross_run_dev_vs_run1.txt`: D13, rows of one run repeated in the next.

The checks read every file as text lines and split them with Spark's own CSV parser, so a line
with too few or too many fields is counted rather than padded or cut by a CSV reader.

## Summary

The feed delivered 31,538 rows in 20 minutes, and every one is accounted for below. Four
problems would change the day's purchase figures if the pipeline did not handle them. 364 rows
are priced in pesewas, not cedis: read as cedis, the 10 purchases among them add about
GHS 3.2 M to a day whose real purchases are about GHS 1.6 M. Purchases are written in four
ways (`purchase`, `PURCHASE`, `Purchase`, `checkout`), so counting only the most common
spelling misses about four in ten. The feed repeats itself: 230 rows are exact copies, 246 more
are copies under a new event id (104 of them with the event type or time written differently),
and 102 event ids are reused for different events, so neither "one row = one event" nor "one
id = one event" is safe. 1,462 rows arrive more than 30 seconds
after the event, 28 of them more than a day late, so a day's total depends on when it is
counted. Separately, our own 3-minute test run left 4,718 rows in `landing/` that reappear,
with new times, in the first three minutes of run 1: a test-harness artifact, not a feed
problem, handled by giving every run its own folder (see "Test-harness artifact").

Two questions for you: is `checkout` a purchase in Finance's books (the evidence says yes, but
only Finance can confirm it), and how late can a purchase arrive and still count for its day?

## Reconciliation

Raw side, from the feed. The table side, through the streaming job, follows it.

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Data lines in files 63–461 (399 files) | 31,538 | | D01a; equals the generator's "31538 row(s) written" (`normal_run_1.log`) |
| … with exactly 12 fields | 30,983 | | 817 in the 9 files with no header + 30,166 in files with the 12-column header (D02a) |
| … in the 6 files with an `ab_variant` column (13 fields) | 477 | | D02a, D02b |
| … with fewer than 12 fields | 78 | | 4 to 11 fields (D02a); to quarantine as `short_line` |
| Rows with all 12 fields readable | 31,460 | | 30,983 + 477; equals the D03 event-type total |
| Exact repeats in the same file | | −230 | 220 ids twice + 5 ids three times (D04b); 226 identical lines + 4 that differ only in `ab_variant` (D14b) |
| Same event under a new event id, written identically | | −142 | 133 pairs, 3 triples, 1 group of 4 (D04d) |
| Same event under a new event id, written differently | | −104 | 104 pairs, all views; type spelling or time format differs (D14d–D14d4) |
| Unreadable `event_time` | | −89 | 19 `not_a_date`, 19 blank, 51 impossible dates (D05c2); to quarantine as `bad_event_time` |
| Event ids used for two different events | (102 ids, 204 rows) | 0 | kept as separate events (D04b, D04c) |
| Repeated in a later run (dev run → run 1) | (4,718 rows of run 1; 29 more share an id by chance) | | D13b; inside the run-1 total above; a test-harness artifact, not a feed problem (see "Test-harness artifact") |
| Rows ⇒ raw table + quarantine | 31,538 | 0 | counted from the tables in the table side below: 31,357 usable + 181 quarantined |

The −230, −142, −104 and −89 rows can overlap (a repeated row can also have a bad time), so their
sum is not a reconciliation; the table side below is, because the job applies its rules in a
fixed order (quarantine first, then the key).

### Table side: the same rows through the streaming job

Each job run reads its own folder. Live run 1 (`landing/live`, 399 files, 17 Dec 14:25–14:45 UTC)
carries the same 31,538 data lines as normal run 1, identical apart from the event time
(`evidence/diagnosis/live_run_1_vs_normal_run_1.txt`, from `jobs/diagnosis/same_lines.py`), so its
tables account for the rows above.
Figures: the job's ledger for batches 0–207, the run before the re-upload
(`evidence/live/job_live_v1.log`); every reconcile check passed after the re-upload
(`evidence/reconcile/shopper_20261217T150840Z.txt`). Spark container 2 CPU / 4 GB, `local[2]`.

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Data lines read by the job | 31,538 | | equals the feed above (ledger `data`) |
| Quarantined, with a reason | | −181 | short lines, unreadable times and the job's other rules; checked before the key, so a malformed repeat is counted here, not below |
| Usable rows | 31,357 | | 31,538 − 181 |
| Exact repeats in the same file, kept as one source row with a copy count | | −228 | raw side: 230 exact repeats, before quarantine |
| Event copies stored (`event_sources`) | 31,129 | | |
| Same event under another id, or the same event in another file | | −242 | raw side: 246 ((b) 142 + (b′) 104), before quarantine |
| Events stored (`events`) | 30,887 | | one row per business key (ADR-002) |
| Scoreboard total: views + cart adds + purchases | 30,887 | 0 | 25,973 + 4,047 + 867; equals `events`, and 0 cells differ from a recount (R8) |
| Rows ⇒ raw table + quarantine | 31,538 | 0 | 31,357 usable (each event once in `events`, every copy in `event_sources`) + 181 quarantined; R3: 0 files whose data lines ≠ copies + quarantined |

The 181 quarantined lines by reason: 78 `short_line`, 89 `bad_event_time` (both as the raw side
predicts) and 14 `bad_quantity_or_price` (12 rows; identical lines in a file share a row)
(`evidence/feed/quarantine_by_reason.txt`, which also splits out the re-upload's 88). The
2 and 4 rows between the raw-side and table-side repeat counts are not broken down in the
evidence.

### Table side: the whole-afternoon re-upload through the job

`--replay` of live run 1 while its job ran: 199 files, byte-identical to their originals
(`evidence/feed/replay_live_1.log`, `evidence/replay_live/counts.txt`; ledger batches 208–216).

| Measure | Before | After | Change |
|---|---|---|---|
| Files stored | 399 | 598 | +199 |
| Data lines read | 31,538 | 47,437 | +15,899 |
| Quarantined lines (rows in `quarantine`, identical lines in a file sharing a row) | 181 (179) | 269 (265) | +88 (+86) |
| Event copies (`event_sources`) | 31,129 | 46,843 | +15,714 |
| Events (`events`) | 30,887 | 30,887 | 0 |
| Purchase events; purchase value | 867; GHS 1,893,949.02 | 867; GHS 1,893,949.02 | 0 |
| Scoreboard views / cart adds / purchases | 25,973 / 4,047 / 867 | 25,973 / 4,047 / 867 | 0 |

Every replayed row was recognised as an event already stored: the re-upload is recorded (files,
copies, quarantine) and counted nowhere. Reconcile: every check PASS, `# RECONCILED`.

### Purchases: from the raw rows (D11) to the stored total

D11 counts 893 purchase-like rows worth about GHS 1.88 M (GHp converted at 100 pesewas to the
cedi); the tables hold 867 purchases worth GHS 1,893,949.02. The bridge below applies the job's
own rules (`jobs/kloudkart/normalise.py`, `transform.py`, key K3) and D11's valuation row by
row, in plain Python over the raw files (`jobs/diagnosis/purchase_bridge.py`;
`evidence/diagnosis/purchase_bridge.txt`). Live run 1 and normal run 1 give the same bridge,
line for line.

| Step | Rows | GHS |
|---|---|---|
| D11: purchase-like rows with 12 or more fields, valued as D11 reads them (price plainly cast, quantity as written) | 893 | 1,878,841.04 |
| Quarantined `bad_quantity_or_price`: quantity below 1 or no price. D11 had counted the negative quantities as negative value, so leaving them out raises the total | −14 | +28,088.46 |
| Quarantined `bad_event_time`: the 2 undatable rows (finding 5) | −2 | −3,099.73 |
| Same purchase already stored (K3): copies not counted (finding 2) | −10 | −10,120.75 |
| One price D11's plain cast could not read (`GHS 240.00`), read by the job | 0 | +240.00 |
| = Purchases stored (`events`), quantity × price in GHS | 867 | 1,893,949.02 |

Both columns add up exactly, and the end figures equal the tables' (`evidence/replay_live/counts.txt`:
867 purchases, GHS 1,893,949.02). No purchase-like line had fewer than 12 fields. This is the
figure to set against Finance once Finance confirms that `checkout` is a purchase (finding 3);
the 16 quarantined purchase-like rows are the list to show Finance alongside it.

## Findings, ranked by danger to revenue

### 1. Prices in pesewas, labelled `GHp` — Severity: Critical

- **What it is:** 364 rows carry `currency = GHp` and a price 100× the cedi price. Appliances,
  for example, run from 1,987.63 to 6,083.35 in `GHS` and from 198,763 to 608,335 in `GHp`.
- **How I detected it:** D07 (currency values), D09a (price ranges by category and currency),
  D11 (purchase value by day and currency).
- **Scale:** 364 rows (1.2%), spread over every city (D07a). 10 purchases on 17 Dec, worth
  3,232,379 in pesewas (GHS 32,323.79), plus 2 checkouts (29,266 pesewas) (D11).
- **Effect on Nana's numbers:** added up as cedis, those 10 purchases put about GHS 3.2 M into
  17 Dec, on top of about GHS 1.6 M of real purchases written in cedis (D11). The day's value
  would be roughly three times the truth, and Finance would never match.
- **What to do:** divide `GHp` prices by 100 and store every value in cedis, keeping the
  currency as written in the raw table.
- **Residual risk:** assumes `GHp` always means pesewas. D09a's ranges line up exactly
  (100× the cedi range in every category), which supports it.

### 2. The same event sent more than once — Severity: High

- **What it is:** three different kinds of repetition. (a) Exact copies of a row in the same
  file. (b) The same event under a new event id: every field but the id is equal, including the
  time to the second. (b′) The same, but with the event type or the time written differently
  (`view` and `PAGE_VIEW`, or the same instant in two formats), so the raw text differs.
  (c) The opposite: one event id reused for a different event in another file, with a
  different time, session and usually product.
- **How I detected it:** D04b (repeated ids, same or different content), D04c (which fields
  differ), D04d/D04f (same content under different ids), D04e (examples), D04g (no constant
  sequence gap, so (c) is not a whole run repeated); D14b–D14d4 (`key_check_run1_vs_replay.txt`)
  for (b′), found only after normalising every field: D14d2 shows those groups differ in
  nothing but event_id, event-type spelling (93 groups) and time format (28 groups).
- **Scale:** (a) 225 ids, 230 extra rows (226 identical lines and 4 that differ only in
  `ab_variant`, D14b); (b) 137 groups, 142 extra rows; 104 of the groups lie within one file,
  33 across files, mostly views and 1 purchase (D04f); (b′) 104 groups, 104 extra rows, all
  views, 88 of the groups across files (D14d4); (c) 102 ids, 204 rows, every one with a
  different session and time (D04c).
- **Effect on Nana's numbers:** without handling (a), (b) and (b′), 476 rows are counted twice
  on the scoreboard, 1.5% of the run. Removing repeats by event id alone fixes (a) but not (b)
  or (b′), and wrongly deletes 102 real events under (c). This is the double counting Nana
  fears most.
- **What to do:** a business key built from the event itself, not from `event_id` alone. What
  each candidate key does, measured on run 1's 31,460 full rows (D14b, D14c):
  - K1, `event_id` alone: collapses 332 rows, that is (a), and merges each of the 102 (c)
    pairs into one event; keeps all (b) and (b′) copies as separate events.
  - K2, `event_id` + session + normalised event time + product + normalised event type:
    collapses 230 rows, that is (a) only; separates (c); keeps (b) and (b′), because their
    ids differ.
  - K3, every field except `event_id`, normalised: collapses 476 rows, (a) + (b) + (b′);
    separates (c).

  All three are stable across a re-upload (D14e–D14g): the replay's 229 files are line for
  line the same as their originals, all 18,233 replayed rows get a key that already exists,
  and none adds a new key. K1 also matches 36 replayed rows to events outside the replayed
  files, through the reused ids of (c).

  No key that includes the event time collapses a copy whose time was changed, such as the test
  run's copies (see "Test-harness artifact"); those are kept out by reading one run's folder.
  The choice of key, and proof that it is unique and stable across a re-upload, belong in the
  duplicate-safety ADR.
- **Residual risk:** with a key that collapses (b) and (b′), two genuine identical views in the
  same second (a double click) would be counted once; every (b′) group is a view (D14d4). For views that changes nothing Nana acts on; for the 1 purchase in (b) it is
  worth checking against Finance.

### 3. Purchases written four ways — Severity: High

- **What it is:** `event_type` has 11 spellings for three actions: views (`view`, `View`,
  `product_view`, `PAGE_VIEW`), cart adds (`add_to_cart`, `cart_add`, `AddToCart`) and
  purchases (`purchase`, `PURCHASE`, `Purchase`, `checkout`).
- **How I detected it:** D03 (values as written), D11 (purchase-like types by day), D11b
  (`checkout` and `purchase` never appear together for the same session and product: 751
  session–product pairs have only `purchase`, 129 only `checkout`), D12 (funnel per session).
- **Scale:** 762 purchase rows in three spellings plus 131 `checkout` (D03). On 17 Dec, the
  lower-case `purchase` is GHS 992,265.61 of GHS 1,627,673.85 in purchases written in cedis
  (61%), and `checkout` adds GHS 212,708.78 (D11).
- **Effect on Nana's numbers:** counting only `purchase` misses about 39% of purchase value;
  leaving `checkout` out, if Finance counts it, misses about another 13%. Views and cart adds
  are split the same way, so the abandoned-cart signal Nana wants would be understated.
- **What to do:** map the 11 spellings to `view`, `cart_add`, `purchase`; map `checkout` to
  `purchase` if Finance confirms it; quarantine any new spelling as `unknown_event_type` rather
  than guess.
- **What the pipeline does:** maps `checkout` to `purchase` now, on D11b's evidence, pending
  Finance (`jobs/kloudkart/normalise.py`). Each copy's raw line, spelling included, is kept in
  `event_sources`, so the mapping can be reversed and the tables recounted. In live run 1, 124 of
  the 867 stored purchases, GHS 213,902.60 of GHS 1,893,949.02, came from `checkout` rows; without
  them the day has 743 purchases and GHS 1,680,046.42 (`evidence/diagnosis/checkout_in_purchases.txt`).
- **Residual risk:** `checkout` as a purchase rests on D11b's pattern, not on a definition.

### 4. Events arriving late — Severity: High

- **What it is:** a row's event time can be well before the file it arrives in.
- **How I detected it:** D05d (landing time minus event time, by time format), D05e (rows by
  lateness band), D05f (range of event times), D11 (purchases by day).
- **Scale:** 29,909 rows (95.3% of the 31,371 timed rows) arrive within 30 s. 496 arrive 30 s–5 min
  late, 835 5 min–1 h, 103 1 h–1 day and 28 more than a day (the latest about 30 hours) (D05e).
  2 purchases on 17 Dec's files are dated 16 Dec (GHS 2,742.23) (D11).
- **Effect on Nana's numbers:** a scoreboard that stops accepting events 30 s after they happen
  would miss 4.7% of them (1,462 rows, D05e); one that ignores anything over an hour late would miss 131 rows, including those
  16 Dec purchases, so 16 Dec would never match Finance.
- **What to do:** keep every late row in the raw table (it is part of the day Finance counts),
  and set the scoreboard's lateness limit from D05e. The threshold and its cost belong in the
  late-data ADR.
- **Residual risk:** none of today's rows is later than about 30 hours, but a longer outage
  could produce later ones; the raw table still holds them, so a day can be recounted.

### 5. Event times written five ways, some unreadable — Severity: Medium

- **What it is:** `event_time` comes as `2026-12-17 09:17:37` (no zone), with `+00:00`, as epoch
  milliseconds, as `17/12/2026 09:07` (day first, minutes only), or not as a time at all.
- **How I detected it:** D05a–D05c2 (formats, what a plain cast cannot read, what is left after
  reading each format), D05b2 (day first: in all 515 rows the first number is above 12, never
  the second), D05b3 (the only zone written is `+00:00`).
- **Scale:** 25,113 no zone, 4,073 with `+00:00`, 1,721 epoch milliseconds, 515 day-first, 89
  unreadable: 19 `not_a_date`, 19 blank, 51 impossible such as `0000-00-00 00:00:00` and
  `2026-13-45 99:99:99` (D05a, D05c2). 1 purchase and 1 checkout cannot be dated (D11).
- **Effect on Nana's numbers:** a plain cast loses 2,325 rows (D05c), 7.4%, including
  purchases. The day-first rows are only accurate to the minute, so a few could land in the
  wrong minute on the scoreboard.
- **What to do:** read each format explicitly (Ghana is UTC+0 all year, and the only zone in the
  feed is `+00:00`); quarantine the 89 unreadable rows as `bad_event_time`.
- **Residual risk:** none for the day total. The 2 undatable purchase-like rows are kept in
  quarantine and listed for Finance.

### 6. File layout varies — Severity: Medium

- **What it is:** 9 files have no header line; 6 files have a 13th column, `ab_variant`; 78 lines
  have 4–11 fields.
- **How I detected it:** D01c/D01d (headers per file), D02a–D02d (fields per line and examples),
  D02e/D02f (113 lines contain double quotes: standard CSV quoting of 41 prices like
  `"1,240.00"` and 72 cities like `"Tema, Greater Accra"`).
- **Scale:** 817 rows in headerless files, 477 rows with `ab_variant` (A 167, B 152, blank 158),
  78 short lines (D02a, D02c).
- **Effect on Nana's numbers:** a reader that expects a header would treat the first event of
  each headerless file as a header and lose 9 events; one that pads short lines would invent
  blank values and count 78 partial events.
- **What to do:** read lines as text and parse with a fixed schema by position, as the checks
  do: header lines are recognised by their content, `ab_variant` is kept in its own column,
  short lines go to quarantine as `short_line`.
- **Residual risk:** a future header that reorders columns would be read in the wrong order.
  Handled: the job checks every header against the documented one and quarantines a file whose
  header differs, with all its rows, as `bad_header` (`jobs/kloudkart/transform.py`; tested in
  `jobs/tests/test_pipeline.py`).

### 7. Categories written several ways, often wrongly — Severity: Medium

- **What it is:** 9 spellings of 4 categories (case, `&` for `and`, trailing spaces), and most
  rows with an unusual spelling name the wrong category for their product.
- **How I detected it:** D07 (values as written), D10 (29 `Groceries` values with trailing
  spaces), D06b/D06c (products under several categories), D06e (rows whose category differs from
  their product's usual one), D06f (every product has a clear usual category, at least 99.2%).
- **Scale:** 157 rows with a non-standard spelling; 111 of them differ from their product's usual
  category, while the standard spellings match it in every row (D06e).
- **Effect on Nana's numbers:** the per-category scoreboard would show extra categories, and
  about 111 events would sit under the wrong one. Small (0.4%), but it is the scoreboard she
  watches during a promotion.
- **What to do:** normalise spelling (trim, case, `&` → `and`); decide whether to take the
  category from the product's usual category instead. That is a judgement for the
  scoreboard: the evidence says the product is right and the label is wrong.
- **What the pipeline does:** cleans the spelling only and keeps the label as written
  (`jobs/kloudkart/normalise.py`), so about 111 events (0.4%) count under their label's category,
  not their product's usual one.
- **Residual risk:** "usual category" is learned from the feed itself.

### 8. Prices and quantities that cannot be used as written — Severity: Low

- **What it is:** prices written with a thousands separator, a currency prefix, a placeholder
  word or nothing; quantities of zero or below.
- **How I detected it:** D08 (quantity by event type), D09 (price formats), D09c (the formats
  inside "other").
- **Scale:** 159 prices that are not plain numbers: 49 with a `GHS ` prefix (`GHS 240.00`), 41
  with a thousands separator (`1,240.00`), 35 the word `null`, 34 `N/A` (D09c); plus 41 blank
  (D09). 124 negative and 51 zero quantities, including 6 negative purchases (D08).
- **Effect on Nana's numbers:** a plain cast loses 200 prices; negative purchase quantities
  would subtract from the day.
- **What to do:** remove the thousands separator and the `GHS ` prefix before casting, and
  treat `null`, `N/A` and blank as no price; quarantine purchases with no price or a
  quantity below 1 as `bad_quantity_or_price`; for views and cart adds, where quantity does not
  enter any figure, keep the row and the event count.
- **Residual risk:** a negative quantity could be a return written as an event; nothing in the
  feed says so.

### 9. Product ids missing or too long — Severity: Low

- **What it is:** 125 blank product ids and 96 five-digit ids where the others have four.
- **How I detected it:** D06 (shapes), D06g (by event type), D09b (prices of rows with no
  product).
- **Scale:** 221 rows; the five-digit ids include 1 purchase and 1 checkout (D06g).
- **Effect on Nana's numbers:** they still count by category; they cannot be tied to a product.
- **What to do:** keep them, with the category as written; list the five-digit ids for the web
  team.

### 10. Two sequence numbers never written — Severity: Low

- **What it is:** files 000001 and 000062 do not exist; the generator numbers files from the
  highest one in the folder, and its log for run 1 starts at 000063.
- **How I detected it:** D01g on each run; `evidence/feed/normal_run_1.log`.
- **Effect on Nana's numbers:** none measurable; but a freshness check that expects every
  sequence number would report a gap that is not a lost file.
- **What to do:** do not treat a gap in sequence numbers as data loss; reconcile by rows.

## Test-harness artifact (not a feed problem)

### Our test run's events reappear in run 1

- **What it is:** the generator is seeded by the cohort name only, so every run under
  `cohort_1` writes the same events again: same event ids, sessions, products and prices, with
  the event times moved forward. Normal run 1 began by rewriting our 3-minute development run.
  Both runs are in `landing/`, and the raw feed may not be moved or deleted. This comes from how
  we ran the simulator, not from the web team's feed.
- **How I detected it:** D13a–D13e (`evidence/diagnosis/cross_run_dev_vs_run1.txt`): event ids
  shared between runs, whether only the time differs, the sequence and time shift.
- **Scale:** 4,718 rows of run 1, exactly the development run's 4,718 data lines, are the same
  apart from the time (D13b); 29 more share an id only through the id reuse in finding 2. The
  copy is 61 files later for 4,772 of the 4,825 id pairs (D13c), and the times are 2,842–4,707 s
  later, median 2,898 s (D13d). Among the copies are 107 purchases and 21 checkouts, GHS
  292,784.78 plus 38,690 pesewas (D13e).
- **Effect on Nana's numbers, if a job read both runs together:** those 4,718 rows would be
  counted twice, including GHS 0.3 M of purchases; no key built on the event time would catch
  them, because their times differ.
- **What we do:** every generator run gets its own folder. The root `landing/` is frozen as
  development (files 2–461); the live feed goes to `landing/live/` and each load-test step to
  `landing/load_<step>/`, each read by its own job run with its own checkpoint. A restarted
  generator gets a new folder, never the old one.
- **Residual risk:** in production the same pattern would look like a re-send with new times.
  A `--replay` re-upload sends the same lines with the same event times (D14e), so the keys
  catch it (D14f); a re-send that changed the times, like this one, would not be caught.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| 42% of `customer_id` blank | Missing values | Spread evenly over every event type (D06d), including 326 of 762 purchases: shoppers not signed in. Sessions never have two customers (D06a) |
| Lagos among Ghanaian cities | Not in Ghana | Steady share like every other city (D07), priced in GHS/GHp like everywhere else (D07a): nothing in the feed marks it as corrupt. Whether Kloud Kart delivers there is a business fact (see Could not verify; 05A left the same question open) |
| 113 lines with double quotes | Broken CSV | Standard CSV quoting of the 41 prices and 72 cities that contain a comma (D02e, D02f) |
| Files land up to 1 s after the time in their name | Clock problem | 0.005–1.0 s, median 0.5 s (D01i): the name's clock and the file system's agree to within a second |

## Could not verify

- **Whether `checkout` is a purchase.** D11b's pattern says so; only Finance can confirm it.
- **Whether Kloud Kart delivers to Lagos.** A business fact the feed cannot confirm.
- **Files arriving out of order.** None did in run 1 (D01h). The replay's files also arrive in
  sequence order (new numbers 462–690), but each copy landed 59–69 minutes after its original
  (originals 09:26:19–09:37:46, copies 10:35:37–10:37:12 UTC, `evidence/feed/replay_test.log`
  and D01a), so to the job its events are about an hour late. Files
  whose sequence numbers arrive out of order have not been seen.
- **Why some cities carry ", Greater Accra".** 72 rows name cities outside Greater Accra with
  that suffix (D07). Normalising to the city name is harmless for every figure Nana uses; the
  cause is unknown.
- **Whether the 51 impossible dates are test rows or a broken clock.**
