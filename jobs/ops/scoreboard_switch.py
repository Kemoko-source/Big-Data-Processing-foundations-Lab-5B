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
      committed until this commit), TRUNCATE T, INSERT INTO T the rows of the recount query,
      compare T with the recount again (as verify does) and COMMIT only if they are equal.
      Refused while a stream is active (runbook section 8: stop the job first): a job or
      poller process in this container (stream_events.py, poller.py), or a batch committed
      to this schema in the last ACTIVE_WINDOW_S seconds (a job running elsewhere). Prints
      rows inserted, totals and the last batch of every stream at that moment, which is
      exactly what T now contains. T must already exist (created by a numbered
      sql/NN_*.sql file); this tool never creates a table, and refuses the job's own tables
      (events, event_sources, quarantine, batch_files, batch_ledger).
  verify --schema S --table T --recount-sql FILE [--keys col1,col2,...]
      The switch-over proof: compare T with the recount query in one REPEATABLE READ snapshot
      (the job writes events and the scoreboard in one transaction, so a snapshot sees them in
      step even while the job runs). First checks the key columns on both sides: a NULL key
      is refused (exit 2: it never matches in the join, so it would look like a difference);
      repeated keys give FAIL with their count and stop there (a join on repeated keys
      multiplies rows, so a row difference would mean nothing). Otherwise a FULL JOIN on the
      key columns reports rows that differ (or exist on one side only; up to 10 shown) and the
      totals of every numeric column on both sides. Key columns default to every non-numeric
      column of the recount result.

The recount query (FILE; "-" reads it from stdin, which is how scripts/scoreboard_switch.sh
passes sql/recount/*.sql, as sql/ is not mounted in the container):
  - one SELECT over `events` (WITH ... allowed), trusted committed SQL written by us; a
    trailing semicolon is fine;
  - its column names are T's column names; T's other columns must have a DEFAULT (for the
    scoreboard: updated_at);
  - its key columns must be unique and never NULL (checked; use coalesce, as '(blank)' for
    category);
  - the counted columns must be numeric (integer, bigint, numeric or float).

Times are printed in UTC (the session runs with TIME ZONE 'UTC').
Exit codes: 0 ok, 1 a difference was found (rebuild: rolled back), 2 usage or error.
"""
import argparse
import datetime as dt
import decimal
import json
import os
import sys

import psycopg
from psycopg import sql

# Tables the streaming job itself writes: never truncated or rebuilt by this tool.
PROTECTED = {"events", "event_sources", "quarantine", "batch_files", "batch_ledger"}
# PostgreSQL type OIDs (pg_type.oid) treated as counted values: int2, int4, int8, float4,
# float8, numeric. Every other type (text, timestamptz, date, ...) is a key column.
NUMERIC_OIDS = {21, 23, 20, 700, 701, 1700}
SHOW = 10   # differing rows printed at most
# rebuild refuses while a stream is active: these scripts running in this container, or a
# batch committed to the schema within this many seconds (the job commits every few seconds
# while files arrive; 60 s is twice the freshness threshold).
STREAM_SCRIPTS = ("stream_events.py", "poller.py")
ACTIVE_WINDOW_S = 60


class UsageError(Exception):
    """Bad arguments or a missing table: exit code 2."""


def say(msg: str = "") -> None:
    """Print one report line at once."""
    print(msg, flush=True)


def utc_stamp() -> str:
    """Now, as 2026-12-20T12:00:00Z."""
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def plain(value):
    """JSON-friendly value: timestamps as ISO 8601 UTC, decimals as int or str."""
    if isinstance(value, dt.datetime):
        return value.astimezone(dt.timezone.utc).isoformat()
    if isinstance(value, decimal.Decimal):
        return int(value) if value == value.to_integral_value() else str(value)
    return value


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
    try:
        conn.isolation_level = (psycopg.IsolationLevel.REPEATABLE_READ if read_only
                                else psycopg.IsolationLevel.READ_COMMITTED)
        conn.read_only = read_only
        with conn.cursor() as cur:
            cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
            cur.execute("SET TIME ZONE 'UTC'")
            cur.execute("SELECT to_regclass('events')")
            if cur.fetchone()[0] is None:
                raise UsageError(f"schema {schema} has no events table")
        conn.commit()                   # end the setup transaction; session settings stay
    except BaseException:
        conn.close()
        raise
    return conn


def require_table(cur, schema: str, table: str) -> None:
    """Raise UsageError unless schema.table exists."""
    cur.execute("SELECT 1 FROM information_schema.tables WHERE table_schema = %s "
                "AND table_name = %s", (schema, table))
    if cur.fetchone() is None:
        raise UsageError(f"table {schema}.{table} does not exist; create it with a numbered "
                         f"sql/NN_*.sql file and scripts/apply_sql.sh first")


def numeric_columns(cur, schema: str, table: str) -> list:
    """Names of the table's numeric columns, in table order."""
    cur.execute("""SELECT column_name FROM information_schema.columns
                   WHERE table_schema = %s AND table_name = %s
                     AND data_type IN ('smallint', 'integer', 'bigint', 'numeric', 'real',
                                       'double precision')
                   ORDER BY ordinal_position""", (schema, table))
    return [row[0] for row in cur.fetchall()]


def recount_shape(cur, recount: str, keys_arg):
    """(key columns, value columns) of the recount query, read from its result description
    without running it (LIMIT 0)."""
    cur.execute(sql.SQL("SELECT * FROM (\n{}\n) q LIMIT 0").format(sql.SQL(recount)))
    columns = [(column.name, column.type_code) for column in cur.description]
    names = [name for name, _ in columns]
    if len(set(names)) != len(names):
        raise UsageError(f"recount query has duplicate column names: {names}")
    if keys_arg:
        keys = [key.strip() for key in keys_arg.split(",") if key.strip()]
        missing = [key for key in keys if key not in names]
        if missing:
            raise UsageError(f"--keys {missing} are not columns of the recount query {names}")
    else:
        keys = [name for name, type_oid in columns if type_oid not in NUMERIC_OIDS]
    values = [name for name, type_oid in columns
              if name not in keys and type_oid in NUMERIC_OIDS]
    other = [name for name in names if name not in keys and name not in values]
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
    key_list = sql.SQL(", ").join(map(sql.Identifier, keys))
    value_list = sql.SQL(", ").join(map(sql.Identifier, values))
    # r: the recount, t: the table, each with a marker column to see one-sided rows.
    ctes = sql.SQL("""WITH r AS (SELECT q.*, true AS in_recount__ FROM (
{recount}
) q),
t AS (SELECT {keys}, {values}, true AS in_table__ FROM {table})
""").format(recount=sql.SQL(recount), keys=key_list, values=value_list,
            table=sql.Identifier(table))
    differs = sql.SQL(" OR ").join(
        [sql.SQL("r.in_recount__ IS NULL"), sql.SQL("t.in_table__ IS NULL")]
        + [sql.SQL("r.{column} IS DISTINCT FROM t.{column}").format(column=sql.Identifier(value))
           for value in values])
    side_by_side = sql.SQL(", ").join(
        sql.SQL("r.{column}, t.{column}").format(column=sql.Identifier(value))
        for value in values)
    any_key_null = sql.SQL(" OR ").join(
        sql.SQL("{} IS NULL").format(sql.Identifier(key)) for key in keys)

    out = {"differing_rows": None, "sample": []}
    for side in ("r", "t"):
        cur.execute(ctes + sql.SQL("SELECT count(*) FROM {} WHERE {}").format(
            sql.Identifier(side), any_key_null))
        null_keys = cur.fetchone()[0]
        if null_keys:
            name = "the recount" if side == "r" else f"table {table}"
            raise UsageError(f"{null_keys} rows of {name} have a NULL key column "
                             f"({', '.join(keys)}); a NULL key never matches: fix the query")
        cur.execute(ctes + sql.SQL("SELECT count(*), {} FROM {}").format(
            sql.SQL(", ").join(sql.SQL("coalesce(sum({}), 0)").format(sql.Identifier(value))
                               for value in values),
            sql.Identifier(side)))
        totals = cur.fetchone()
        out[side] = {"rows": totals[0],
                     **{value: plain(total) for value, total in zip(values, totals[1:])}}
        cur.execute(ctes + sql.SQL(
            "SELECT count(*) FROM (SELECT 1 FROM {} GROUP BY {} HAVING count(*) > 1) d"
        ).format(sql.Identifier(side), key_list))
        out[side]["duplicate_keys"] = cur.fetchone()[0]
    if out["r"]["duplicate_keys"] or out["t"]["duplicate_keys"]:
        return out                      # not compared: a join on repeated keys means nothing

    cur.execute(ctes + sql.SQL("SELECT count(*) FROM r FULL JOIN t USING ({}) WHERE {}")
                .format(key_list, differs))
    out["differing_rows"] = cur.fetchone()[0]
    cur.execute(ctes + sql.SQL("""SELECT {keys}, r.in_recount__ IS NOT NULL,
                                         t.in_table__ IS NOT NULL, {side_by_side}
                                  FROM r FULL JOIN t USING ({keys}) WHERE {differs}
                                  ORDER BY {keys} LIMIT {limit}""").format(
        keys=key_list, side_by_side=side_by_side, differs=differs, limit=sql.Literal(SHOW)))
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
    if comparison["differing_rows"] is None:
        say(f"FAIL  key ({', '.join(keys)}) not unique: repeated in the recount "
            f"{comparison['r']['duplicate_keys']}, in {table} "
            f"{comparison['t']['duplicate_keys']}; rows not compared (fix the recount query "
            "or give the right --keys)")
        return False
    equal = comparison["differing_rows"] == 0
    say(f"{'PASS' if equal else 'FAIL'}  rows that differ between {table} and the recount: "
        f"{comparison['differing_rows']}")
    if comparison["sample"]:
        say("      (" + ", ".join(keys) + ", in recount, in table, "
            + ", ".join(f"{value} recount, {value} table" for value in values) + ")")
        for row in comparison["sample"]:
            say(f"      {tuple(plain(value) for value in row)}")
    return equal


def ledger(cur) -> list:
    """Last committed batch of every stream, as dicts."""
    cur.execute("""SELECT stream_name, max(batch_id), max(committed_at), count(*)
                   FROM batch_ledger GROUP BY 1 ORDER BY 1""")
    return [{"stream": stream, "max_batch_id": max_batch, "max_committed_at": plain(last_commit),
             "batches": batches}
            for stream, max_batch, last_commit, batches in cur.fetchall()]


def cmd_cutover(args) -> int:
    """cutover: print (and with --out save) the JSON record of the cut-over point."""
    tables = args.table or ["scoreboard"]
    with connect(args.schema, read_only=True) as conn, conn.cursor() as cur:
        # One snapshot: every number below describes the same moment.
        cur.execute("""SELECT now(), max(batch_id), max(committed_at), count(*)
                       FROM batch_ledger WHERE stream_name = %(stream)s""",
                    {"stream": args.stream})
        recorded_at, max_batch, max_commit, batches = cur.fetchone()
        cur.execute("SELECT event_type, count(*) FROM events GROUP BY 1 ORDER BY 1")
        by_type = {event_type: count for event_type, count in cur.fetchall()}
        totals = {}
        for table_name in tables:
            require_table(cur, args.schema, table_name)
            numeric = numeric_columns(cur, args.schema, table_name)
            totals_query = sql.SQL("SELECT count(*){} FROM {}").format(
                sql.SQL("").join(sql.SQL(", coalesce(sum({}), 0)").format(sql.Identifier(column))
                                 for column in numeric),
                sql.Identifier(table_name))
            cur.execute(totals_query)
            row = cur.fetchone()
            totals[table_name] = {"rows": row[0],
                                  **{column: plain(total)
                                     for column, total in zip(numeric, row[1:])}}
        all_streams = ledger(cur)
        conn.rollback()                 # read-only: nothing to keep

    result = {
        "recorded_at_utc": plain(recorded_at),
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
        # "x": never overwrite an earlier cut-over record (FileExistsError: exit 2)
        with open(args.out, "x", encoding="utf-8", newline="\n") as out_file:
            out_file.write(text + "\n")
        say(f"# written to {args.out}")
    return 0


def stream_processes() -> list:
    """Job or poller processes running in this container, as 'pid: command line'."""
    found = []
    for pid in filter(str.isdigit, os.listdir("/proc")):
        if int(pid) == os.getpid():
            continue
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as cmdline_file:
                argv = cmdline_file.read().decode(errors="replace").split("\0")
        except OSError:                 # the process ended while we looked
            continue
        if any(arg.endswith(STREAM_SCRIPTS) for arg in argv):
            found.append(f"{pid}: {' '.join(argv).strip()[:160]}")
    return found


def recent_batches(cur) -> list:
    """Streams that committed a batch to this schema within ACTIVE_WINDOW_S seconds."""
    cur.execute("""SELECT stream_name, max(committed_at) FROM batch_ledger GROUP BY 1
                   HAVING max(committed_at) > now() - make_interval(secs => %s)""",
                (ACTIVE_WINDOW_S,))
    return [f"{stream} committed a batch at {plain(at)}" for stream, at in cur.fetchall()]


def cmd_rebuild(args) -> int:
    """rebuild: refill the table from the recount with writes locked; keep it only if it then
    equals the recount, else roll back (exit 1)."""
    if args.table in PROTECTED:
        raise UsageError(f"refusing to rebuild {args.table}: it is one of the job's own tables")
    recount = read_recount(args.recount_sql)
    with connect(args.schema, read_only=False) as conn, conn.cursor() as cur:
        require_table(cur, args.schema, args.table)
        active = stream_processes() + recent_batches(cur)
        if active:
            raise UsageError("refusing to rebuild while a stream is active (runbook section 8: "
                             "stop the job first): " + "; ".join(active))
        conn.rollback()                 # end the check's transaction before taking the lock
        cur.execute("SET LOCAL lock_timeout = '30s'")   # fail rather than hang behind the job
        # SHARE mode conflicts with the ROW EXCLUSIVE lock an INSERT takes: no batch can be
        # committed until this transaction ends (the job inserts into both tables in every
        # batch), so every statement after this line sees the same events and ledger.
        cur.execute("LOCK TABLE events, batch_ledger IN SHARE MODE")
        say(f"# {utc_stamp()} events and batch_ledger locked against writes")
        keys, values = recount_shape(cur, recount, args.keys)
        columns = sql.SQL(", ").join(map(sql.Identifier, keys + values))
        cur.execute(sql.SQL("TRUNCATE {}").format(sql.Identifier(args.table)))
        cur.execute(sql.SQL("INSERT INTO {table} ({columns}) "
                            "SELECT {columns} FROM (\n{recount}\n) q")
                    .format(table=sql.Identifier(args.table), columns=columns,
                            recount=sql.SQL(recount)))
        inserted = cur.rowcount
        say(f"# rows inserted into {args.table}: {inserted}")
        comparison = compare(cur, args.table, recount, keys, values)
        equal = report(args.table, keys, values, comparison)
        streams = ledger(cur)
        if not equal:
            conn.rollback()
            say(f"# {utc_stamp()} ROLLED BACK: {args.table} is unchanged")
            return 1
        conn.commit()
    say(f"# {utc_stamp()} committed. {args.table} now holds every event of these batches:")
    for stream in streams:
        say(f"#   {stream['stream']}: batches up to {stream['max_batch_id']} "
            f"(last committed {stream['max_committed_at']})")
    return 0


def cmd_verify(args) -> int:
    """verify: compare the table with the recount, read-only (exit 1 if they differ)."""
    recount = read_recount(args.recount_sql)
    with connect(args.schema, read_only=True) as conn, conn.cursor() as cur:
        require_table(cur, args.schema, args.table)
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
    """Run the chosen sub-command; a usage problem is exit 2."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)

    cutover_parser = sub.add_parser("cutover", help="record the cut-over point (read-only)")
    cutover_parser.add_argument("--schema", required=True, help="schema the job writes to")
    cutover_parser.add_argument("--stream", required=True,
                                help="the stream whose last batch marks the cut-over")
    cutover_parser.add_argument("--table", action="append",
                                help="table whose numeric columns to total "
                                     "(repeatable; default scoreboard)")
    cutover_parser.add_argument("--out", help="also write the JSON to this container path "
                                              "(a new file: an existing one is refused)")

    for name, helptext in (("rebuild", "refill a table from the recount, in one transaction"),
                           ("verify", "compare a table with the recount (read-only)")):
        command_parser = sub.add_parser(name, help=helptext)
        command_parser.add_argument("--schema", required=True, help="schema of the table")
        command_parser.add_argument("--table", required=True,
                                    help="the table to compare (and, for rebuild, refill)")
        command_parser.add_argument("--recount-sql", required=True,
                                    help="file with the recount; - = stdin")
        command_parser.add_argument("--keys", help="key columns, comma-separated "
                                                   "(default: non-numeric ones)")

    try:
        args = parser.parse_args()
    except SystemExit as exit_request:   # argparse exits 2 on bad usage, 0 on --help
        return exit_request.code if isinstance(exit_request.code, int) else 2

    say(f"# scoreboard_switch {args.cmd}: started {utc_stamp()}")
    try:
        commands = {"cutover": cmd_cutover, "rebuild": cmd_rebuild, "verify": cmd_verify}
        rc = commands[args.cmd](args)
    except UsageError as error:
        say(f"# error: {error}")
        rc = 2
    except (psycopg.Error, OSError) as error:
        say(f"# error: {type(error).__name__}: {error}")
        rc = 2
    say(f"# scoreboard_switch {args.cmd}: ended {utc_stamp()}, exit {rc}")
    return rc


if __name__ == "__main__":
    sys.exit(main())
