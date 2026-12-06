"""The real page in Streamlit's AppTest against a local fixture lake (T7-AC8/AC9 offline; ADR 0007 s. 9)."""

from __future__ import annotations

import os
import tempfile
import unittest
from datetime import datetime, timezone
from unittest import mock

from dashboard import apptest_check
from tests.helpers import local_env, write_lake


def _clean_env(root: str) -> dict[str, str]:
    # Drop any S3 settings of the container so only the fixture lake can be read.
    env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "DASHBOARD_", "S3_", "GOLD_"))}
    env.update(local_env(root))
    return env


class AppTestCheck(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="t7app-")
        self.root = f"{self._tmp.name}/gold"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_full_lake_all_panels(self) -> None:
        write_lake(self.root, now=datetime.now(timezone.utc))
        with mock.patch.dict(os.environ, _clean_env(self.root), clear=True):
            ok, line = apptest_check.run_check(timeout=60)
        self.assertTrue(ok, line)
        self.assertIn("status=ok", line)
        self.assertIn("tiles=4", line)

    def test_empty_lake_waiting_texts(self) -> None:
        with mock.patch.dict(os.environ, _clean_env(self.root), clear=True):
            ok, line = apptest_check.run_check(timeout=60)
        self.assertTrue(ok, line)
        self.assertIn("status=waiting fact_orders=missing", line)


if __name__ == "__main__":
    unittest.main()
