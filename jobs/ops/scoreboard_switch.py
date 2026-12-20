"""scoreboard_switch.py: tooling for drill 2 (runbook.md section 8), a change to how the
scoreboard is aggregated that the job cannot pick up from its existing checkpoint. Plain
Python + psycopg 3 (no Spark), run inside the Spark container by scripts/scoreboard_switch.sh.
It works whichever way the change is shipped (same stream name and checkpoint, or a new stream
name): it only reads `events` and `batch_ledger`, and fills a table that committed SQL created.

    python3 /opt/kloudkart/jobs/ops/scoreboard_switch.py <subcommand> --schema S ...

Subcommands
  cutover --schema S --stream N [--table T ...] [--out FILE]
      Record the cut-over point in one read-only REPEATABLE READ snapshot: max(batch_id) and
      max(committed_at) of stream N in batch_ledger, events in total and by type, the totals
      of every numeric column of each --table (default: scoreboard), and the database's now().
      Prints JSON; also writes it to FILE (a container path) when --out is given.
  rebuild --schema S --table T --recount-sql FILE
      In ONE transaction: LOCK TABLE events, batch_ledger IN SHARE MODE (no batch can be
      committed until this commit; run it with the job stopped, as runbook section 8 says), TRUNCATE T, INSERT INTO T the rows of the recount query, compare T with the
      recount again (as verify does) and COMMIT only if they are equal. Prints rows inserted,
      totals and the last batch of every stream at that moment, which is exactly what T now
      contains. T must already exist (created by a numbered sql/NN_*.sql file); this tool never
      creates a table, and refuses the job's own tables (events, event_sources, quarantine,
      batch_files, batch_ledger).
  verify --schema S --table T --recount-sql FILE [--keys col1,col2,...]
      The switch-over proof: compare T with the recount query in one REPEATABLE READ snapshot
      (the job writes events and the scoreboard in one transaction, so a snapshot sees them in
      step even while the job runs). FULL JOIN on the key columns; reports rows that differ
      (or exist on one side only; up to 10 shown), keys that are not unique, and the totals of
      every numeric column on both sides. Key columns default to every non-numeric column of
      the recount result.

The recount query (FILE; "-" reads it from stdin, which is how scripts/scoreboard_switch.sh
passes sql/recount/*.sql, as sql/ is not mounted in the container):
  - one SELECT over `events` (WITH ... allowed), trusted committed SQL written by us; a
    trailing semicolon is fine;
  - its column names are T's column names; T's other columns must have a DEFAULT (for the
    scoreboard: updated_at);
  - its key columns must be unique and never NULL (use coalesce, as '(blank)' for category);
  - the counted columns must be numeric (integer, bigint, numeric or float).

Times are printed in UTC (the session runs with TIME ZONE 'UTC').
Exit codes: 0 ok, 1 a difference was found (rebuild: rolled back), 2 usage or error.
"""
import argparse
import datetime as dt
import decimal
import json
import sys

import psycopg
from psycopg import sql

# Tables the streaming job itself writes: never truncated or rebuilt by this tool.
PROTECTED = {"events", "event_sources", "quarantine", "batch_files", "batch_ledger"}
# PostgreSQL type OIDs (pg_type.oid) treated as counted values: int2, int4, int8, float4,
# float8, numeric. Every other type (text, timestamptz, date, ...) is a key column.
NUMERIC_OIDS = {21, 23, 20, 700, 701, 1700}
SHOW = 10   # differing rows printed at most


class UsageError(Exception):
    """Bad arguments or a missing table: exit code 2."""


def say(msg: str = "") -> None:
    print(msg, flush=True)


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def plain(v):
    """JSON-friendly value: timestamps as ISO 8601 UTC, decimals as int or str."""
    if isinstance(v, dt.datetime):
        return v.astimezone(dt.timezone.utc).isoformat()
    if isinstance(v, decimal.Decimal):
        return int(v) if v == v.to_integral_value() else str(v)
    return v


def read_recount(path: str) -> str:
    """The recount query as text, ready to wrap as a subquery: trailing comment lines, blank
    lines and the final semicolon removed."""
    if path == "-":
        text = sys.stdin.read()
    else:
        with open(path, encoding="utf-8") as source:
            text = source.read()
    lines = text.rstrip().splitlines()
    while lines and (not lines[-1].strip() or lines[-1].strip().startswith("--")):
        lines.pop()
    body = "\n".join(lines).rstrip().rstrip(";").rstrip()
    if not body:
        raise UsageError(f"recount query in {path} is empty")
    return body


def connect(schema: str, read_only: bool) -> psycopg.Connection:
    """Connection from the PG* environment variables, search_path set to the schema.
    Read-only use runs in REPEATABLE READ: one snapshot for the whole transaction. The rebuild
    runs in READ COMMITTED, because a REPEATABLE READ snapshot would be taken before its lock
    is granted and could miss a batch committed while it waited."""
    conn = psycopg.connect()            # PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD
    conn.isolation_level = (psycopg.IsolationLevel.REPEATABLE_READ if read_only
                            else psycopg.IsolationLevel.READ_COMMITTED)
    conn.read_only = read_only
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
        cur.execute("SET TIME ZONE 'UTC'")
        cur.execute("SELECT to_regclass('events')")
        if cur.fetchone()[0] is None:
            raise UsageError(f"schema {schema} has no events table")
    conn.commit()                       # end the setup transaction; session settings stay
    return conn


def table_exists(cur, schema: str, table: str) -> None:
    cur.execute("SELECT 1 FROM information_schema.tables WHERE table_schema = %s "
                "AND table_name = %s", (schema, table))
    if cur.fetchone() is None:
        raise UsageError(f"table {schema}.{table} does not exist; create it with a numbered "
                         f"sql/NN_*.sql file and scripts/apply_sql.sh first")


def numeric_columns(cur, schema: str, table: str) -> list:
    cur.execute("""SELECT column_name FROM information_schema.columns
                   WHERE table_schema = %s AND table_name = %s
                     AND data_type IN ('smallint', 'integer', 'bigint', 'numeric', 'real',
                                       'double precision')
                   ORDER BY ordinal_position""", (schema, table))
    return [r[0] for r in cur.fetchall()]


def recount_shape(cur, recount: str, keys_arg):
    """(key columns, value columns) of the recount query, read from its result description
    without running it (LIMIT 0)."""
    cur.execute(sql.SQL("SELECT * FROM (\n{}\n) q LIMIT 0").format(sql.SQL(recount)))
    cols = [(d.name, d.type_code) for d in cur.description]
    names = [c for c, _ in cols]
    if len(set(names)) != len(names):
        raise UsageError(f"recount query has duplicate column names: {names}")
    if keys_arg:
        keys = [k.strip() for k in keys_arg.split(",") if k.strip()]
        missing = [k for k in keys if k not in names]
        if missing:
            raise UsageError(f"--keys {missing} are not columns of the recount query {names}")
    else:
        keys = [c for c, oid in cols if oid not in NUMERIC_OIDS]
    values = [c for c, oid in cols if c not in keys and oid in NUMERIC_OIDS]
    other = [c for c in names if c not in keys and c not in values]
    if not keys:
        raise UsageError("recount query has no key (non-numeric) column; give --keys")
    if not values:
        raise UsageError("recount query has no numeric column to compare")
    if other:
        raise UsageError(f"columns {other} are neither keys nor numeric; give --keys")
    return keys, values


def compare(cur, table: str, recount: str, keys: list, values: list) -> dict:
    """Compare table with the recount in the current transaction. Returns totals, counts of
    differing rows and non-unique keys, and up to SHOW differing rows."""
    ident = sql.Identifier
    kl = sql.SQL(", ").join(map(ident, keys))
    vl = sql.SQL(", ").join(map(ident, values))
    # r: the recount, t: the table, each with a marker column to see one-sided rows.
    ctes = sql.SQL("""WITH r AS (SELECT q.*, true AS in_recount__ FROM (
{recount}
) q),
t AS (SELECT {kl}, {vl}, true AS in_table__ FROM {table})
""").format(recount=sql.SQL(recount), kl=kl, vl=vl, table=ident(table))
    differs = sql.SQL(" OR ").join(
        [sql.SQL("r.in_recount__ IS NULL"), sql.SQL("t.in_table__ IS NULL")]
        + [sql.SQL("r.{v} IS DISTINCT FROM t.{v}").format(v=ident(v)) for v in values])
    side_cols = sql.SQL(", ").join(
        sql.SQL("r.{v}, t.{v}").format(v=ident(v)) for v in values)

    out = {}
    for side in ("r", "t"):
        cur.execute(ctes + sql.SQL("SELECT count(*), {} FROM {}").format(
            sql.SQL(", ").join(sql.SQL("coalesce(sum({}), 0)").format(ident(v)) for v in values),
            ident(side)))
        row = cur.fetchone()
        out[side] = {"rows": row[0], **{v: plain(x) for v, x in zip(values, row[1:])}}
        cur.execute(ctes + sql.SQL(
            "SELECT count(*) FROM (SELECT 1 FROM {} GROUP BY {} HAVING count(*) > 1) d"
        ).format(ident(side), kl))
        out[side]["duplicate_keys"] = cur.fetchone()[0]

    cur.execute(ctes + sql.SQL("SELECT count(*) FROM r FULL JOIN t USING ({}) WHERE {}")
                .format(kl, differs))
    out["differing_rows"] = cur.fetchone()[0]
    cur.execute(ctes + sql.SQL("""SELECT {kl}, r.in_recount__ IS NOT NULL,
                                         t.in_table__ IS NOT NULL, {side_cols}
                                  FROM r FULL JOIN t USING ({kl}) WHERE {differs}
                                  ORDER BY {kl} LIMIT {n}""").format(
        kl=kl, side_cols=side_cols, differs=differs, n=sql.Literal(SHOW)))
    out["sample"] = cur.fetchall()
    return out


def report(table: str, keys: list, values: list, comparison: dict) -> bool:
    """Print the comparison; True if the table equals the recount."""
    say(f"# key columns: {', '.join(keys)}; compared: {', '.join(values)}")
    for side, name in (("r", "recount of events"), ("t", f"table {table}")):
        side_totals = comparison[side]
        say(f"# {name}: rows {side_totals['rows']}, "
            + ", ".join(f"{value} {side_totals[value]}" for value in values)
            + f", non-unique keys {side_totals['duplicate_keys']}")
    equal = (comparison["differing_rows"] == 0 and comparison["r"]["duplicate_keys"] == 0
             and comparison["t"]["duplicate_keys"] == 0)
    say(f"{'PASS' if equal else 'FAIL'}  rows that differ between {table} and the recount: "
        f"{comparison['differing_rows']}")
    if comparison["sample"]:
        say("      (" + ", ".join(keys) + ", in recount, in table, "
            + ", ".join(f"{value} recount, {value} table" for value in values) + ")")
        for row in comparison["sample"]:
            say(f"      {tuple(plain(x) for x in row)}")
    return equal


def ledger(cur) -> list:
    """Last committed batch of every stream, as dicts."""
    cur.execute("""SELECT stream_name, max(batch_id), max(committed_at), count(*)
                   FROM batch_ledger GROUP BY 1 ORDER BY 1""")
    return [{"stream": s, "max_batch_id": b, "max_committed_at": plain(c), "batches": n}
            for s, b, c, n in cur.fetchall()]


def cmd_cutover(args) -> int:
    tables = args.table or ["scoreboard"]
    with connect(args.schema, read_only=True) as conn, conn.cursor() as cur:
        # One snapshot: every number below describes the same moment.
        cur.execute("""SELECT now(), max(batch_id), max(committed_at), count(*)
                       FROM batch_ledger WHERE stream_name = %s""", (args.stream,))
        now, max_batch, max_commit, batches = cur.fetchone()
        cur.execute("SELECT event_type, count(*) FROM events GROUP BY 1 ORDER BY 1")
        by_type = {table_name: count for table_name, count in cur.fetchall()}
        totals = {}
        for table_name in tables:
            table_exists(cur, args.schema, table_name)
            cols = numeric_columns(cur, args.schema, table_name)
            totals_query = sql.SQL("SELECT count(*){} FROM {}").format(
                sql.SQL("").join(sql.SQL(", coalesce(sum({}), 0)").format(sql.Identifier(column))
                                 for column in cols),
                sql.Identifier(table_name))
            cur.execute(totals_query)
            row = cur.fetchone()
            totals[table_name] = {"rows": row[0], **{column: plain(total) for column, total in zip(cols, row[1:])}}
        all_streams = ledger(cur)
        conn.rollback()                 # read-only: nothing to keep

    result = {
        "recorded_at_utc": plain(now),
        "schema": args.schema,
        "stream": args.stream,
        "max_batch_id": max_batch,
        "max_committed_at": plain(max_commit),
        "batches": batches,
        "events_total": sum(by_type.values()),
        "events_by_type": by_type,
        "table_totals": totals,
        "all_streams": all_streams,
    }
    text = json.dumps(result, indent=2, default=str)
    say(text)
    if max_batch is None:
        say(f"# warning: stream {args.stream} has no batch in batch_ledger")
    if args.out:
        with open(args.out, "w", encoding="utf-8", newline="\n") as f:
            f.write(text + "\n")
        say(f"# written to {args.out}")
    return 0


def cmd_rebuild(args) -> int:
    if args.table in PROTECTED:
        raise UsageError(f"refusing to rebuild {args.table}: it is one of the job's own tables")
    recount = read_recount(args.recount_sql)
    with connect(args.schema, read_only=False) as conn, conn.cursor() as cur:
        table_exists(cur, args.schema, args.table)
        cur.execute("SET LOCAL lock_timeout = '30s'")   # fail rather than hang behind the job
        # SHARE mode conflicts with the ROW EXCLUSIVE lock an INSERT takes: no batch can be
        # committed until this transaction ends (the job inserts into both tables in every
        # batch), so every statement after this line sees the same events and ledger.
        cur.execute("LOCK TABLE events, batch_ledger IN SHARE MODE")
        say(f"# {utc_now()} events and batch_ledger locked against writes")
        keys, values = recount_shape(cur, recount, args.keys)
        cols = sql.SQL(", ").join(map(sql.Identifier, keys + values))
        cur.execute(sql.SQL("TRUNCATE {}").format(sql.Identifier(args.table)))
        cur.execute(sql.SQL("INSERT INTO {t} ({c}) SELECT {c} FROM (\n{q}\n) q").format(
            t=sql.Identifier(args.table), c=cols, q=sql.SQL(recount)))
        inserted = cur.rowcount
        say(f"# rows inserted into {args.table}: {inserted}")
        comparison = compare(cur, args.table, recount, keys, values)
        equal = report(args.table, keys, values, comparison)
        streams = ledger(cur)
        if not equal:
            conn.rollback()
            say(f"# {utc_now()} ROLLED BACK: {args.table} is unchanged")
            return 1
        conn.commit()
    say(f"# {utc_now()} committed. {args.table} now holds every event of these batches:")
    for stream in streams:
        say(f"#   {stream['stream']}: batches up to {stream['max_batch_id']} "
            f"(last committed {stream['max_committed_at']})")
    return 0


def cmd_verify(args) -> int:
    recount = read_recount(args.recount_sql)
    with connect(args.schema, read_only=True) as conn, conn.cursor() as cur:
        table_exists(cur, args.schema, args.table)
        keys, values = recount_shape(cur, recount, args.keys)
        cur.execute("SELECT now()")
        say(f"# snapshot at {plain(cur.fetchone()[0])}")
        comparison = compare(cur, args.table, recount, keys, values)
        equal = report(args.table, keys, values, comparison)
        for stream in ledger(cur):
            say(f"#   {stream['stream']}: batches up to {stream['max_batch_id']} "
                f"(last committed {stream['max_committed_at']})")
        conn.rollback()
    return 0 if equal else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)

    cutover_parser = sub.add_parser("cutover", help="record the cut-over point (read-only)")
    cutover_parser.add_argument("--schema", required=True)
    cutover_parser.add_argument("--stream", required=True)
    cutover_parser.add_argument("--table", action="append",
                                help="table whose numeric columns to total (repeatable; default scoreboard)")
    cutover_parser.add_argument("--out", help="also write the JSON to this container path")

    for name, helptext in (("rebuild", "refill a table from the recount, in one transaction"),
                           ("verify", "compare a table with the recount (read-only)")):
        command_parser = sub.add_parser(name, help=helptext)
        command_parser.add_argument("--schema", required=True)
        command_parser.add_argument("--table", required=True)
        command_parser.add_argument("--recount-sql", required=True, help="file with the recount; - = stdin")
        command_parser.add_argument("--keys", help="key columns, comma-separated (default: non-numeric ones)")

    try:
        args = parser.parse_args()
    except SystemExit as e:              # argparse exits 2 on bad usage, 0 on --help
        return e.code if isinstance(e.code, int) else 2

    say(f"# scoreboard_switch {args.cmd}: started {utc_now()}")
    try:
        rc = {"cutover": cmd_cutover, "rebuild": cmd_rebuild, "verify": cmd_verify}[args.cmd](args)
    except UsageError as e:
        say(f"# error: {e}")
        rc = 2
    except (psycopg.Error, OSError) as e:
        say(f"# error: {type(e).__name__}: {e}")
        rc = 2
    say(f"# scoreboard_switch {args.cmd}: ended {utc_now()}, exit {rc}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
