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

RECOUNT_FILE = pathlib.Path(__file__).resolve().parents[2] / "sql/recount/scoreboard_minute.sql"


def normalised(query: str) -> str:
    """The query with -- comments, the final semicolon and runs of whitespace removed."""
    without_comments = re.sub(r"--[^\n]*", "", query)
    return re.sub(r"\s+", " ", without_comments).strip().rstrip(";").strip()


def main() -> int:
    from_file = normalised(RECOUNT_FILE.read_text(encoding="utf-8"))
    in_code = normalised(SCOREBOARD_RECOUNT)
    same = from_file == in_code
    print(f"{'PASS' if same else 'FAIL'}  {RECOUNT_FILE.name} and kloudkart/recount.py "
          "hold the same recount query")
    if not same:
        print(f"      file: {from_file}\n      code: {in_code}")
    print(f"# {int(same)}/1 passed")
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
