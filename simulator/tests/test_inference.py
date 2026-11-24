import unittest
from datetime import datetime, timezone
from decimal import Decimal

from simulator.inference import ColumnType, InferenceError, convert_value, infer_column


class InferColumnTest(unittest.TestCase):
    def test_integer(self) -> None:
        self.assertEqual(infer_column("c", ["1", "20", "-3"]), ColumnType("integer", False))

    def test_bigint_and_numeric_fallback_by_range(self) -> None:
        self.assertEqual(infer_column("c", ["1", str(2**31)]).kind, "bigint")
        big = infer_column("c", [str(2**63)])
        self.assertEqual((big.kind, big.precision, big.scale), ("numeric", 19, 0))

    def test_leading_zero_is_text(self) -> None:
        self.assertEqual(infer_column("c", ["007", "008"]).kind, "text")

    def test_zero_one_is_integer_not_boolean(self) -> None:
        self.assertEqual(infer_column("c", ["0", "1"]).kind, "integer")

    def test_decimal_precision_scale(self) -> None:
        self.assertEqual(infer_column("c", ["24.99", "229.00"]).sql_type(), "NUMERIC(10,2)")
        self.assertEqual(infer_column("c", ["0.095", "12.500"]).sql_type(), "NUMERIC(10,3)")
        # Integer and decimal mixed -> decimal.
        self.assertEqual(infer_column("c", ["5", "4.50"]).sql_type(), "NUMERIC(10,2)")
        self.assertEqual(infer_column("c", ["123456789012.5"]).sql_type(), "NUMERIC(13,1)")

    def test_decimal_too_wide_fails(self) -> None:
        with self.assertRaises(InferenceError) as ctx:
            infer_column("t.c", ["1" * 30 + "." + "1" * 10])
        self.assertIn("t.c", str(ctx.exception))

    def test_boolean_case_insensitive(self) -> None:
        self.assertEqual(infer_column("c", ["true", "FALSE", "True"]).kind, "boolean")

    def test_timestamp(self) -> None:
        self.assertEqual(infer_column("c", ["2024-01-08 09:12:44"]).kind, "timestamptz")
        # Right shape, impossible date -> not a timestamp.
        self.assertEqual(infer_column("c", ["2025-02-30 10:00:00"]).kind, "text")

    def test_nullability(self) -> None:
        city = infer_column("c", ["Warsaw", "", "Berlin"])
        self.assertEqual((city.kind, city.nullable, city.mixed), ("text", True, False))
        self.assertTrue(infer_column("c", ["1", ""]).nullable)
        self.assertEqual(infer_column("c", ["", ""]), ColumnType("text", True))

    def test_mixed_values(self) -> None:
        self.assertTrue(infer_column("c", ["12", "abc"]).mixed)
        self.assertFalse(infer_column("c", ["de Vries", "Nowak"]).mixed)

    def test_no_nulls_markers(self) -> None:
        self.assertEqual(infer_column("c", ["1", "NULL"]).kind, "text")


class ConvertValueTest(unittest.TestCase):
    def test_conversions(self) -> None:
        self.assertEqual(convert_value(ColumnType("integer", False), "42"), 42)
        num = convert_value(ColumnType("numeric", False, 10, 2), "4.50")
        self.assertIsInstance(num, Decimal)
        self.assertEqual(num, Decimal("4.50"))
        self.assertIs(convert_value(ColumnType("boolean", False), "TRUE"), True)
        ts = convert_value(ColumnType("timestamptz", False), "2024-01-08 09:12:44")
        self.assertEqual(ts, datetime(2024, 1, 8, 9, 12, 44, tzinfo=timezone.utc))
        self.assertIsNone(convert_value(ColumnType("text", True), ""))
        self.assertEqual(convert_value(ColumnType("text", False), "de Vries"), "de Vries")


if __name__ == "__main__":
    unittest.main()
