"""report.py: the PASS / FAIL lines and the summary shared by the four test suites run by
scripts/run_tests.sh (pipeline, freshness alert, supervisor rules and recount in sync), so every
suite prints the same way and run_tests.sh can read each one's result.
"""


class Results:
    """Prints one PASS or FAIL line per check and remembers which failed."""

    def __init__(self):
        """No checks yet."""
        self.total = 0
        self.failed = []

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        """PASS or FAIL for a condition; the detail is printed only on a failure."""
        self.total += 1
        shown = f"  ({detail})" if detail and not ok else ""
        print(f"{'PASS' if ok else 'FAIL'}  {name}{shown}",
              flush=True)
        if not ok:
            self.failed.append(name)

    def expect(self, name: str, got, want) -> None:
        """PASS if got == want; the value got is always printed, the wanted one on a failure."""
        self.total += 1
        ok = got == want
        print(f"{'PASS' if ok else 'FAIL'}  {name}: got {got}" + ("" if ok else f", want {want}"),
              flush=True)
        if not ok:
            self.failed.append(name)

    def summary(self) -> int:
        """Prints '# P/N passed' and '# ALL PASSED' or '# K FAILED: names'; returns the exit
        code (0 only if every check passed)."""
        print(f"# {self.total - len(self.failed)}/{self.total} passed", flush=True)
        print("# ALL PASSED" if not self.failed
              else f"# {len(self.failed)} FAILED: " + "; ".join(self.failed), flush=True)
        return 0 if not self.failed else 1
