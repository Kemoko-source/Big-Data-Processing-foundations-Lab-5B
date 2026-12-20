"""batch.py: what the streaming job does with one micro-batch (stream_events.py passes it to
foreachBatch). Kept here, not inline in the job, so jobs/tests/test_pipeline.py can call the
exact same function: including the case where a batch's database commit happened but Spark's
checkpoint did not record it (a crash between the two), and Spark runs the batch again.
"""
import time

from kloudkart.clock import log_line, utc_now
from kloudkart.columns import STAGE_COLUMNS
from kloudkart.transform import prepare
from kloudkart.writer import batch_log_message, is_committed, write_batch


def handle_batch(batch_df, batch_id: int, schema: str, stream: str):
    """Write one micro-batch in one transaction, unless batch_ledger already has it.
    Returns write_batch's result, or None when the batch was skipped as already committed.
    Logs one line either way."""
    if is_committed(schema, stream, batch_id):
        log_line(f"batch {batch_id}: already in batch_ledger, skipped (re-run after a restart)")
        return None
    started = utc_now()
    clock_start = time.monotonic()
    rows = (tuple(row) for row in prepare(batch_df).select(*STAGE_COLUMNS).toLocalIterator())
    result = write_batch(schema, stream, batch_id, rows, started)
    log_line(batch_log_message(batch_id, result, time.monotonic() - clock_start))
    return result
