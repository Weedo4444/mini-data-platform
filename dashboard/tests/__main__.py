"""Unit-test runner `python -m tests` (ADR 0007 s. 9): discover, run, exit 0/1.

`os._exit` after flushing, so a native teardown problem in a library (R1) can never change the exit code that
`make dashboard-test` and CI read.
"""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path


def main() -> int:
    here = Path(__file__).resolve().parent
    suite = unittest.defaultTestLoader.discover(start_dir=str(here), pattern="test_*.py", top_level_dir=str(here.parent))
    result = unittest.TextTestRunner(stream=sys.stdout, verbosity=2).run(suite)
    ok = result.wasSuccessful() and result.testsRun > 0
    print(f"dashboard tests: run={result.testsRun} failures={len(result.failures)} errors={len(result.errors)} "
          f"skipped={len(result.skipped)} result={'OK' if ok else 'FAILED'}")
    return 0 if ok else 1


if __name__ == "__main__":
    rc = main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(rc)
