"""Wire-format header and Schema Registry client (AC17: header, cache, 404, SR unreachable -> retry)."""

from __future__ import annotations

import logging
import unittest
import urllib.error

from consumer.registry import SchemaRegistryClient, StopRequested
from consumer.wire import DecodeError, parse_header

from .helpers import ORDERS_KEY_SCHEMA, SR_URL, FakeRegistry


class HeaderTest(unittest.TestCase):
    def test_big_endian_unsigned_schema_id(self) -> None:
        schema_id, payload = parse_header(b"\x00\x00\x00\x01\x02body")
        self.assertEqual(schema_id, 258)  # 0x00000102, not little-endian 0x02010000
        self.assertEqual(payload, b"body")

    def test_large_id_is_unsigned(self) -> None:
        self.assertEqual(parse_header(b"\x00\xff\xff\xff\xff")[0], 4294967295)

    def test_wrong_magic_byte_reason(self) -> None:
        with self.assertRaises(DecodeError) as ctx:
            parse_header(b"not-avro")
        self.assertEqual(ctx.exception.reason, "magic byte 110 != 0")  # K9: 'n' = 110

    def test_too_short(self) -> None:
        for data, n in ((b"", 0), (b"\x00\x00\x00\x01", 4)):
            with self.assertRaises(DecodeError) as ctx:
                parse_header(data)
            self.assertEqual(ctx.exception.reason, f"message too short ({n} bytes)")


class RegistryTest(unittest.TestCase):
    def make(self, fake: FakeRegistry, **kwargs) -> SchemaRegistryClient:
        return SchemaRegistryClient(SR_URL + "/", fetch=fake, sleep=lambda s: None, **kwargs)

    def test_one_http_call_per_id(self) -> None:
        fake = FakeRegistry({5: ORDERS_KEY_SCHEMA})
        client = self.make(fake)
        first = client.get_schema(5)
        for _ in range(10):
            self.assertIs(client.get_schema(5), first)
        self.assertEqual(fake.calls, [SR_URL + "/schemas/ids/5"])  # trailing '/' stripped

    def test_unknown_id_is_decode_error_and_not_cached(self) -> None:
        fake = FakeRegistry({})
        client = self.make(fake)
        with self.assertRaises(DecodeError) as ctx:
            client.get_schema(99)
        self.assertEqual(ctx.exception.reason, "unknown schema id 99")
        fake.schemas[99] = ORDERS_KEY_SCHEMA  # registered later -> must be seen
        client.get_schema(99)
        self.assertEqual(len(fake.calls), 2)

    def test_unreachable_retries_with_backoff_instead_of_skipping(self) -> None:
        fake = FakeRegistry({5: ORDERS_KEY_SCHEMA})
        fake.failures = [urllib.error.URLError(ConnectionRefusedError(111, "refused")), 503, TimeoutError(), 429]
        sleeps: list[float] = []
        beats: list[int] = []
        client = SchemaRegistryClient(SR_URL, fetch=fake, sleep=sleeps.append, on_wait=lambda: beats.append(1))
        with self.assertLogs("consumer.registry", logging.WARNING) as logs:
            schema = client.get_schema(5)
        self.assertEqual(schema["name"], "shop.public.orders.Key")
        self.assertEqual(len(fake.calls), 5)
        self.assertAlmostEqual(sum(sleeps), 1 + 2 + 4 + 8)  # exponential backoff
        self.assertTrue(all(s <= 0.5 for s in sleeps))  # sliced: stop flag + heartbeat checked often
        self.assertGreaterEqual(len(beats), len(sleeps))  # heartbeat touched while waiting
        self.assertIn("schema registry unreachable (URLError: [Errno 111] refused), retry in 1 s", logs.output[0])
        self.assertIn("(HTTP 503), retry in 2 s", logs.output[1])

    def test_backoff_caps_at_30_seconds(self) -> None:
        fake = FakeRegistry({5: ORDERS_KEY_SCHEMA})
        fake.failures = [503] * 8
        sleeps: list[float] = []
        client = SchemaRegistryClient(SR_URL, fetch=fake, sleep=sleeps.append)
        with self.assertLogs("consumer.registry", logging.WARNING) as logs:
            client.get_schema(5)
        delays = [line.rsplit("retry in ", 1)[1] for line in logs.output]
        self.assertEqual(delays, ["1 s", "2 s", "4 s", "8 s", "16 s", "30 s", "30 s", "30 s"])

    def test_stop_during_outage_raises_stop_requested(self) -> None:
        fake = FakeRegistry({5: ORDERS_KEY_SCHEMA})
        fake.failures = [503] * 100
        state = {"stop": False}

        def sleep(_: float) -> None:
            state["stop"] = True  # SIGTERM arrives during the first wait

        client = SchemaRegistryClient(SR_URL, fetch=fake, sleep=sleep, should_stop=lambda: state["stop"])
        with self.assertLogs("consumer.registry", logging.WARNING), self.assertRaises(StopRequested):
            client.get_schema(5)
        self.assertEqual(len(fake.calls), 1)

    def test_other_4xx_and_non_avro_are_decode_errors(self) -> None:
        fake = FakeRegistry({7: ("JSON", "{}")})
        fake.failures = [422]
        client = self.make(fake)
        with self.assertRaises(DecodeError) as ctx:
            client.get_schema(7)
        self.assertEqual(ctx.exception.reason, "avro decode error (HTTPError422)")
        with self.assertRaises(DecodeError) as ctx:
            client.get_schema(7)
        self.assertEqual(ctx.exception.reason, "avro decode error (UnsupportedSchemaType)")


if __name__ == "__main__":
    unittest.main()
