-- 01_tables.sql: every table the streaming job writes. Safe to re-run (IF NOT EXISTS).
-- Applied by scripts/apply_sql.sh <schema>; the schema name comes in as the psql variable
-- :schema, so each feed (live, each load-test step) can have its own set of tables.
--
-- Design (decisions/ and data_findings.md):
--   events         one row per shopper event, unique on the business key K3
--   event_sources  every (event, event_id, file) that arrived: the audit of what K3 merged
--   quarantine     every line the job could not use, with the reason; never dropped
--   batch_files    one row per file the job committed, with its landing time
--   batch_ledger   one row per committed micro-batch; written last, in the same transaction
--   scoreboard     views / cart adds / purchases per category per minute, raised only by
--                  events newly inserted in the same transaction (duplicate-safe)

\set ON_ERROR_STOP on
SET client_min_messages = warning;   -- no "already exists, skipping" notices on a re-run
CREATE SCHEMA IF NOT EXISTS :"schema";
SET search_path = :"schema";

CREATE TABLE IF NOT EXISTS events (
    event_key     char(64)      PRIMARY KEY,      -- K3: sha256 of every field but event_id, normalised
    event_id      text          NOT NULL,         -- an event_id from the first file it arrived in
    session_id    text,
    customer_id   text,                           -- blank for shoppers not signed in (a decoy, not an error)
    product_id    text,
    event_time    timestamptz   NOT NULL,         -- UTC, read from any of the four formats
    event_type    text          NOT NULL CHECK (event_type IN ('view', 'cart_add', 'purchase')),
    category      text,                           -- cleaned spelling of the label as written
    quantity      integer,
    unit_price    numeric(12,2),                  -- as written, in the row's currency
    currency      text,                           -- as written, unchecked; price_ghs only for GHS, GHp
    price_ghs     numeric(12,2),                  -- unit price in cedis (GHp / 100)
    device        text,
    city          text,
    stream_name   text          NOT NULL,         -- which job run first inserted it
    batch_id      bigint        NOT NULL,
    file_name     text          NOT NULL,         -- the file it first arrived in
    landed_at     timestamptz   NOT NULL,         -- that file's landing (modification) time
    loaded_at     timestamptz   NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS events_time_idx ON events (event_time);

CREATE TABLE IF NOT EXISTS event_sources (
    file_name     text          NOT NULL,
    event_key     char(64)      NOT NULL REFERENCES events (event_key),
    event_id      text          NOT NULL,
    copies        integer       NOT NULL CHECK (copies > 0),  -- rows in this file with this key and id
    line          text          NOT NULL,         -- one of those rows, exactly as written
    stream_name   text          NOT NULL,
    batch_id      bigint        NOT NULL,
    landed_at     timestamptz   NOT NULL,
    PRIMARY KEY (file_name, event_key, event_id)
);
CREATE INDEX IF NOT EXISTS event_sources_key_idx ON event_sources (event_key);

CREATE TABLE IF NOT EXISTS quarantine (
    file_name     text          NOT NULL,
    line_sha256   char(64)      NOT NULL,
    line          text          NOT NULL,         -- exactly as written
    reason        text          NOT NULL CHECK (reason IN (
                      'bad_header', 'short_line', 'bad_event_time', 'unknown_event_type',
                      'bad_quantity_or_price')),
    copies        integer       NOT NULL CHECK (copies > 0),  -- identical lines in this file
    stream_name   text          NOT NULL,
    batch_id      bigint        NOT NULL,
    landed_at     timestamptz   NOT NULL,
    quarantined_at timestamptz  NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (file_name, line_sha256)
);

CREATE TABLE IF NOT EXISTS batch_files (
    stream_name   text          NOT NULL,
    file_name     text          NOT NULL,
    batch_id      bigint        NOT NULL,
    landed_at     timestamptz   NOT NULL,
    lines         integer       NOT NULL,         -- every line: blank + header + data
    blank_lines   integer       NOT NULL,
    header_lines  integer       NOT NULL,
    data_lines    integer       NOT NULL,
    committed_at  timestamptz   NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (stream_name, file_name)
);

CREATE TABLE IF NOT EXISTS batch_ledger (
    stream_name   text          NOT NULL,         -- one per checkpoint: a feed folder and a job version
    batch_id      bigint        NOT NULL,         -- Spark's micro-batch id
    files         integer       NOT NULL,
    lines         integer       NOT NULL,
    data_lines    integer       NOT NULL,
    keyed_rows    integer       NOT NULL,         -- data lines that became (or matched) an event
    new_events    integer       NOT NULL,
    new_sources   integer       NOT NULL,
    quarantined_lines integer   NOT NULL,         -- data lines, and header lines of a bad_header file
    first_landed_at timestamptz,
    last_landed_at  timestamptz,
    started_at    timestamptz   NOT NULL,         -- when the job began writing this batch
    committed_at  timestamptz   NOT NULL DEFAULT clock_timestamp(),  -- written last, just before COMMIT
    PRIMARY KEY (stream_name, batch_id)
);

CREATE TABLE IF NOT EXISTS scoreboard (
    category      text          NOT NULL,         -- '(blank)' when the row had no category
    minute        timestamptz   NOT NULL,         -- event time, truncated to the minute (UTC)
    views         integer       NOT NULL DEFAULT 0,
    cart_adds     integer       NOT NULL DEFAULT 0,
    purchases     integer       NOT NULL DEFAULT 0,
    updated_at    timestamptz   NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (category, minute)
);
