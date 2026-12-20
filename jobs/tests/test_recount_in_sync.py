"""test_recount_in_sync.py: the scoreboard recount used by reconcile.py (check R8,
jobs/kloudkart/recount.py) and the one scoreboard_switch.sh uses (sql/recount/
scoreboard_minute.sql) must be the same query. Compared after removing comments, the final
semicolon and differences in spacing. Runs on the host, from the repository's jobs/ folder
(sql/ is not mounted in the Spark container):
    cd jobs && python -m tests.test_recount_in_sync
"""
import pathlib
import re
import sys

from kloudkart.recount import SCOREBOARD_RECOUNT
from tests.report import Results

RECOUNT_FILE = pathlib.Path(__file__).resolve().parents[2] / "sql/recount/scoreboard_minute.sql"


def normalised(query: str) -> str:
    """The query with -- comments, the final semicolon and runs of whitespace removed."""
    without_comments = re.sub(r"--[^\n]*", "", query)
    return re.sub(r"\s+", " ", without_comments).strip().rstrip(";").strip()


def main() -> int:
    """One check: the file's query and the code's query are the same. Exit code 0 if so."""
    from_file = normalised(RECOUNT_FILE.read_text(encoding="utf-8"))
    in_code = normalised(SCOREBOARD_RECOUNT)
    results = Results()
    results.check(f"{RECOUNT_FILE.name} and kloudkart/recount.py hold the same recount query",
                  from_file == in_code, f"file: {from_file} | code: {in_code}")
    return results.summary()


if __name__ == "__main__":
    sys.exit(main())
