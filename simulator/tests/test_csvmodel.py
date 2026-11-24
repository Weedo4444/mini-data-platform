import tempfile
import unittest
from pathlib import Path

from simulator.csvmodel import CsvContractError, load_plan

REPO_DATA = Path(__file__).resolve().parents[2] / "data"


def write(dir_: Path, name: str, text: str) -> None:
    (dir_ / name).write_text(text, encoding="utf-8")


class SeedDataPlanTest(unittest.TestCase):
    """The real seed CSVs must give exactly the model in spec M2."""

    def setUp(self) -> None:
        self.plan = load_plan(str(REPO_DATA))
        self.by_name = {s.name: s for s in self.plan}

    def test_parent_first_order(self) -> None:
        names = [s.name for s in self.plan]
        self.assertEqual(names[-1], "orders")
        self.assertEqual(set(names), {"customers", "products", "orders"})

    def test_types_match_model(self) -> None:
        expected = {
            "customers": ["INTEGER", "TEXT", "TEXT", "TEXT", "TEXT", "TEXT", "BOOLEAN", "TIMESTAMPTZ"],
            "products": ["INTEGER", "TEXT", "TEXT", "TEXT", "NUMERIC(10,2)", "NUMERIC(10,3)", "INTEGER", "BOOLEAN",
                         "TIMESTAMPTZ"],
            "orders": ["INTEGER", "INTEGER", "INTEGER", "INTEGER", "NUMERIC(10,2)", "NUMERIC(10,2)", "TEXT", "TEXT",
                       "BOOLEAN", "TIMESTAMPTZ", "TIMESTAMPTZ"],
        }
        for table, types in expected.items():
            spec = self.by_name[table]
            self.assertEqual([spec.types[c].sql_type() for c in spec.columns], types, table)

    def test_only_city_nullable(self) -> None:
        nullable = [(s.name, c) for s in self.plan for c in s.columns if s.types[c].nullable]
        self.assertEqual(nullable, [("customers", "city")])

    def test_foreign_keys_and_identity(self) -> None:
        fks = {(fk.column, fk.ref_table, fk.ref_column) for fk in self.by_name["orders"].foreign_keys}
        self.assertEqual(fks, {("customer_id", "customers", "customer_id"), ("product_id", "products", "product_id")})
        self.assertEqual(self.by_name["customers"].foreign_keys, [])
        self.assertTrue(all(s.pk_is_identity for s in self.plan))

    def test_row_counts_and_null_conversion(self) -> None:
        self.assertEqual([len(self.by_name[t].raw_rows) for t in ("customers", "products", "orders")], [60, 40, 120])
        nulls = [r["customer_id"] for r in self.by_name["customers"].typed_dicts() if r["city"] is None]
        self.assertEqual(nulls, [26, 37, 50])


class ContractViolationTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_fk_cycle_fails(self) -> None:
        write(self.dir, "as.csv", "a_id,b_id\n1,1\n")
        write(self.dir, "bs.csv", "b_id,a_id\n1,1\n")
        with self.assertRaisesRegex(CsvContractError, "cycle"):
            load_plan(str(self.dir))

    def test_invalid_identifier_fails(self) -> None:
        write(self.dir, "things.csv", "thing_id,Bad Name\n1,x\n")
        with self.assertRaises(CsvContractError):
            load_plan(str(self.dir))

    def test_duplicate_or_empty_pk_fails(self) -> None:
        write(self.dir, "things.csv", "thing_id,name\n1,a\n1,b\n")
        with self.assertRaisesRegex(CsvContractError, "duplicate"):
            load_plan(str(self.dir))
        write(self.dir, "things.csv", "thing_id,name\n,a\n")
        with self.assertRaisesRegex(CsvContractError, "empty"):
            load_plan(str(self.dir))

    def test_ragged_row_fails(self) -> None:
        write(self.dir, "things.csv", "thing_id,name\n1,a,extra\n")
        with self.assertRaisesRegex(CsvContractError, "line 2"):
            load_plan(str(self.dir))

    def test_empty_dir_fails(self) -> None:
        with self.assertRaises(CsvContractError):
            load_plan(str(self.dir))

    def test_alphabetical_order_not_used(self) -> None:
        write(self.dir, "a_children.csv", "a_child_id,z_parent_id\n1,1\n")
        write(self.dir, "z_parents.csv", "z_parent_id,name\n1,x\n")
        self.assertEqual([s.name for s in load_plan(str(self.dir))], ["z_parents", "a_children"])


if __name__ == "__main__":
    unittest.main()
