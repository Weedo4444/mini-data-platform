"""Static rules of ADR 0007 s. 2/3/5 on the package source (tests may use writer APIs for fixtures, the package not)."""

from __future__ import annotations

import re
import unittest
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent.parent / "dashboard"
SOURCES = sorted(PACKAGE.glob("*.py"))

# The pyarrow read paths abort at exit (ADR 0005 D13); writer/maintenance APIs would break "strictly read-only" (F8).
FORBIDDEN = (
    "to_pyarrow_", "write_deltalake", "to_pandas", ".vacuum(", ".optimize", ".merge(", "create_checkpoint",
    "DeltaTable.create", "cleanup_metadata", "restore(",
)


class SourceRulesTest(unittest.TestCase):
    def test_package_found(self) -> None:
        names = {p.name for p in SOURCES}
        self.assertTrue({"__init__.py", "__main__.py", "config.py", "lake.py", "metrics.py", "model.py", "app.py",
                         "probe.py", "apptest_check.py"} <= names, names)

    def test_forbidden_delta_apis(self) -> None:
        hits = [f"{p.name}: {word}" for p in SOURCES for word in FORBIDDEN if word in p.read_text(encoding="utf-8")]
        self.assertEqual(hits, [])

    def test_no_select_star(self) -> None:
        # V1: projection only, so customer_name / city are never loaded.
        hits = [p.name for p in SOURCES if re.search(r"select\s+\*", p.read_text(encoding="utf-8"), re.IGNORECASE)]
        self.assertEqual(hits, [])

    def test_no_external_assets_or_funnel(self) -> None:
        # ADR 0007 s. 5: no st.map / pydeck (Mapbox tiles), no remote URL; Q4: never "funnel" in the UI.
        for path in SOURCES:
            text = path.read_text(encoding="utf-8")
            with self.subTest(file=path.name):
                self.assertNotIn("st.map", text)
                self.assertNotIn("pydeck", text)
                self.assertNotRegex(text, r"https?://[A-Za-z0-9.-]+\.[A-Za-z]{2,}")  # a public host name
                if path.name == "app.py":
                    self.assertNotIn("funnel", text.lower())

    def test_float_only_in_chart_adapter(self) -> None:
        # DR5: float() only for plotted axis values in app.py; never in the metric layer or the read path.
        for name in ("metrics.py", "lake.py", "model.py", "probe.py"):
            with self.subTest(file=name):
                self.assertNotRegex((PACKAGE / name).read_text(encoding="utf-8"), r"\bfloat\(")


if __name__ == "__main__":
    unittest.main()
