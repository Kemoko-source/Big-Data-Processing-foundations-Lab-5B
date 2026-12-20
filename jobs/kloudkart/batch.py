"""batch.py: what the streaming job does with one micro-batch (stream_events.py passes it to
foreachBatch). Kept here, not inline in the job, so jobs/tests/test_pipeline.py can call the
exact same function: including the case where a batch's database commit happened but Spark's
checkpoint did not record it (a crash between the two), and Spark runs the batch again.
"""
import time

from kloudkart.clock import log_line, utc_now
from kloudkart.columns import STAGE_COLUMNS
from kloudkart.transform import prepare
from kloudkart.writer import is_committed, write_batch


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
    oldest = ((result["committed_at"] - result["first_landed_at"]).total_seconds()
              if result["first_landed_at"] else None)
    log_line(f"batch {batch_id}: files={result['files']} lines={result['lines']} "
             f"data={result['data_lines']} keyed={result['keyed_rows']} "
             f"new_events={result['new_events']} new_sources={result['new_sources']} "
             f"quarantined={result['quarantined_lines']} "
             f"scoreboard_cells={result['scoreboard_cells']} "
             f"took={time.monotonic() - clock_start:.2f}s oldest_landed_to_commit="
             f"{'n/a' if oldest is None else f'{oldest:.2f}s'}")
    return result
