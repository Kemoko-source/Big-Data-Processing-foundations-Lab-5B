"""Printing for the diagnosis tools: one heading per check, then its table or line, flushed
at once so the output is in order when it is piped into an evidence file."""
import argparse
import os
import sys

SHOW_ROWS = 60   # table rows shown per check unless the check asks for fewer or more


def say(line: str) -> None:
    """One line of output."""
    print(line, flush=True)


def show(code: str, title: str, df, rows: int = SHOW_ROWS) -> None:
    """A check's heading ('## <code> <title>') and its result table, untruncated."""
    say(f"\n## {code} {title}")
    df.show(rows, truncate=False)
    sys.stdout.flush()


def seq_range(text: str):
    """argparse type for 'min-max' (file sequence numbers): returns (min, max)."""
    try:
        low, high = (int(part) for part in text.split("-"))
    except ValueError:
        raise argparse.ArgumentTypeError(f"'{text}' is not min-max, e.g. 63-461") from None
    if low > high:
        raise argparse.ArgumentTypeError(f"'{text}': min is above max")
    return low, high


def landing_folder(folder):
    """The folder argument, or LANDING_DIR; an error if neither is set."""
    folder = folder or os.environ.get("LANDING_DIR")
    if not folder:
        raise SystemExit("no folder given and LANDING_DIR is not set")
    return folder.rstrip("/")
