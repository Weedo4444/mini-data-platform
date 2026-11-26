"""Env-only configuration (exit 2 path), client properties, exit-at-end tracking and the run loop with a fake client."""

from __future__ import annotations

import io
import logging
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from confluent_kafka import TopicPartition

from consumer.app import (
    EXIT_FAIL,
    EXIT_OK,
    EndTracker,
    LibrdkafkaLog,
    RepeatLimiter,
    Runner,
    Runtime,
    client_config,
    make_error_cb,
)
from consumer.config import ConfigError, load_config
from consumer.processor import MessageProcessor
from consumer.registry import SchemaRegistryClient

from .helpers import ORDERS_KEY_ID, ORDERS_KEY_SCHEMA, ORDERS_VALUE_ID, ORDERS_VALUE_SCHEMA, SR_URL, FakeMessage, FakeRegistry, order_row, orders_message

BASE = {"KAFKA_BOOTSTRAP_SERVERS": "broker.test:1234", "SCHEMA_REGISTRY_URL": SR_URL + "/"}


class ConfigTest(unittest.TestCase):
    def test_defaults(self) -> None:
        cfg = load_config(BASE)
        self.assertEqual(cfg.topic_pattern, r"^shop\.public\..+")
        self.assertEqual((cfg.group_id, cfg.effective_group_id, cfg.mode), ("shop-cdc-printer", "shop-cdc-printer", "group"))
        self.assertEqual((cfg.auto_offset_reset, cfg.output, cfg.on_error, cfg.log_level), ("earliest", "pretty", "skip", "INFO"))
        self.assertEqual((cfg.from_beginning, cfg.exit_at_end, cfg.mask_pii, cfg.max_messages, cfg.max_seconds),
                         (False, False, False, 0, 0))
        self.assertEqual(cfg.schema_registry_url, SR_URL)

    def test_empty_means_unset(self) -> None:
        cfg = load_config({**BASE, "CONSUMER_OUTPUT": "", "CONSUMER_GROUP_ID": "  ", "CONSUMER_MAX_MESSAGES": ""})
        self.assertEqual((cfg.output, cfg.group_id, cfg.max_messages), ("pretty", "shop-cdc-printer", 0))

    def test_on_demand_uses_placeholder_group(self) -> None:
        cfg = load_config({**BASE, "CONSUMER_FROM_BEGINNING": "TRUE", "CONSUMER_GROUP_ID": "g"})
        self.assertEqual((cfg.mode, cfg.effective_group_id), ("on-demand", "g.adhoc"))

    def test_required_and_invalid_values_name_the_variable(self) -> None:
        cases = {
            "KAFKA_BOOTSTRAP_SERVERS": {"KAFKA_BOOTSTRAP_SERVERS": ""},
            "SCHEMA_REGISTRY_URL": {"SCHEMA_REGISTRY_URL": "sr.test:1"},
            "CONSUMER_TOPIC_PATTERN": {"CONSUMER_TOPIC_PATTERN": "shop.public.orders"},
            "CONSUMER_AUTO_OFFSET_RESET": {"CONSUMER_AUTO_OFFSET_RESET": "smallest"},
            "CONSUMER_FROM_BEGINNING": {"CONSUMER_FROM_BEGINNING": "yes"},
            "CONSUMER_MAX_SECONDS": {"CONSUMER_MAX_SECONDS": "-1"},
            "CONSUMER_OUTPUT": {"CONSUMER_OUTPUT": "xml"},
            "CONSUMER_ON_ERROR": {"CONSUMER_ON_ERROR": "ignore"},
            "LOG_LEVEL": {"LOG_LEVEL": "TRACE"},
        }
        for name, override in cases.items():
            with self.subTest(name), self.assertRaises(ConfigError) as ctx:
                load_config({**BASE, **override})
            self.assertIn(name, str(ctx.exception))
        with self.assertRaises(ConfigError) as ctx:
            load_config({"SCHEMA_REGISTRY_URL": SR_URL})
        self.assertEqual(str(ctx.exception), "KAFKA_BOOTSTRAP_SERVERS is required but not set")

    def test_client_properties(self) -> None:
        group = client_config(load_config(BASE), Runtime())
        self.assertEqual(group["enable.auto.offset.store"], False)  # store only after print (N4)
        self.assertEqual((group["enable.auto.commit"], group["group.protocol"], group["allow.auto.create.topics"]),
                         (True, "classic", False))
        adhoc = client_config(load_config({**BASE, "CONSUMER_FROM_BEGINNING": "true"}), Runtime())
        self.assertEqual((adhoc["enable.auto.commit"], adhoc["group.id"]), (False, "shop-cdc-printer.adhoc"))


class FakeConsumer:
    """Just enough of confluent_kafka.Consumer for Runner: a scripted poll() and call recording."""

    def __init__(self, messages: list, watermarks: dict[tuple[str, int], tuple[int, int]]) -> None:
        self.messages = list(messages)
        self.watermarks = watermarks
        self.stored: list[int] = []
        self.commits = 0
        self.closed = False
        self.assigned: list[TopicPartition] = []
        self.subscribed: list[str] = []
        self.on_assign = None

    def subscribe(self, topics, on_assign=None, on_revoke=None) -> None:
        self.subscribed, self.on_assign = topics, on_assign

    def list_topics(self, timeout: float):
        class Topic:
            def __init__(self, parts):
                self.partitions, self.error = {p: None for p in parts}, None

        class Meta:
            topics = {"shop.public.orders": Topic([0]), "__debezium-heartbeat.shop": Topic([0]), "_schemas": Topic([0])}

        return Meta()

    def assign(self, partitions) -> None:
        self.assigned = partitions

    def get_watermark_offsets(self, tp, timeout: float):
        return self.watermarks[(tp.topic, tp.partition)]

    def committed(self, partitions, timeout: float):
        return [TopicPartition(tp.topic, tp.partition, -1001) for tp in partitions]

    def position(self, partitions):
        return [TopicPartition(tp.topic, tp.partition, -1001) for tp in partitions]

    def poll(self, timeout: float):
        if self.on_assign is not None:  # group mode: deliver the assignment on the first poll, like librdkafka
            callback, self.on_assign = self.on_assign, None
            callback(self, [TopicPartition("shop.public.orders", 0)])
            return None
        return self.messages.pop(0) if self.messages else None

    def store_offsets(self, message) -> None:
        self.stored.append(message.offset())

    def commit(self, asynchronous: bool = True) -> None:
        self.commits += 1

    def close(self) -> None:
        self.closed = True


class RunnerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = TemporaryDirectory()
        self.runtime = Runtime(heartbeat_path=Path(self.tmp.name) / "heartbeat")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_with(self, env: dict[str, str], messages: list, high: int) -> tuple[int, FakeConsumer, MessageProcessor, str]:
        cfg = load_config({**BASE, **env})
        fake_sr = FakeRegistry({ORDERS_KEY_ID: ORDERS_KEY_SCHEMA, ORDERS_VALUE_ID: ORDERS_VALUE_SCHEMA})
        proc = MessageProcessor(SchemaRegistryClient(SR_URL, fetch=fake_sr), cfg.output, cfg.mask_pii)
        consumer = FakeConsumer(messages, {("shop.public.orders", 0): (0, high)})
        out = io.StringIO()
        with redirect_stdout(out), self.assertLogs("consumer", logging.INFO):
            code = Runner(cfg, consumer, proc, self.runtime).run()  # type: ignore[arg-type]
        return code, consumer, proc, out.getvalue()

    def msgs(self) -> list:
        return [orders_message(0, "r", None, order_row()), FakeMessage("shop.public.orders", 1, None, b"bad"),
                orders_message(2, "u", order_row(), order_row(status="SHIPPED"))]

    def test_on_demand_exit_at_end_never_stores(self) -> None:
        code, consumer, proc, out = self.run_with(
            {"CONSUMER_FROM_BEGINNING": "true", "CONSUMER_EXIT_AT_END": "true", "CONSUMER_OUTPUT": "json"}, self.msgs(), 3)
        self.assertEqual(code, EXIT_OK)
        self.assertEqual([tp.topic for tp in consumer.assigned], ["shop.public.orders"])  # heartbeat/internal excluded
        self.assertEqual(consumer.assigned[0].offset, -2)  # OFFSET_BEGINNING
        self.assertEqual((consumer.stored, consumer.commits, consumer.closed), ([], 0, True))
        self.assertEqual(len(out.splitlines()), 2)
        self.assertEqual(proc.stats.summary(),
                         "summary consumed=3 printed=2 errors=1 tombstones=0 key_warnings=0 per_topic=shop.public.orders:3")
        self.assertTrue(self.runtime.heartbeat_path.exists())

    def test_group_mode_stores_after_print_and_commits_on_stop(self) -> None:
        code, consumer, proc, _ = self.run_with({"CONSUMER_MAX_MESSAGES": "3"}, self.msgs(), 3)
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(consumer.subscribed, [r"^shop\.public\..+"])
        self.assertEqual(consumer.stored, [0, 1, 2])  # skipped error is stored too (not re-read forever)
        self.assertGreaterEqual(consumer.commits, 1)
        self.assertTrue(consumer.closed)

    def test_group_mode_exit_at_end(self) -> None:
        code, consumer, proc, _ = self.run_with({"CONSUMER_EXIT_AT_END": "true"}, self.msgs(), 3)
        self.assertEqual((code, proc.stats.consumed), (EXIT_OK, 3))

    def test_on_error_fail_exits_1_without_storing_the_bad_message(self) -> None:
        code, consumer, proc, _ = self.run_with({"CONSUMER_ON_ERROR": "fail"}, self.msgs(), 3)
        self.assertEqual(code, EXIT_FAIL)
        self.assertEqual(consumer.stored, [0])
        self.assertEqual(proc.stats.errors, 1)

    def test_stop_flag_ends_loop(self) -> None:
        self.runtime.stop_requested = True
        code, consumer, proc, _ = self.run_with({}, self.msgs(), 3)
        self.assertEqual((code, proc.stats.consumed, consumer.closed), (EXIT_OK, 0, True))

    def test_empty_partition_is_done_at_once(self) -> None:
        tracker = EndTracker(load_config({**BASE, "CONSUMER_FROM_BEGINNING": "true", "CONSUMER_EXIT_AT_END": "true"}))
        tracker.add([TopicPartition("t", 0)])
        self.assertFalse(tracker.all_done())
        with self.assertLogs("consumer", logging.INFO):
            tracker.resolve(FakeConsumer([], {("t", 0): (5, 5)}))  # type: ignore[arg-type]
        self.assertTrue(tracker.all_done())


class FakeKafkaError:
    def __init__(self, code: int, text: str, fatal: bool = False) -> None:
        self._code, self._text, self._fatal = code, text, fatal

    def code(self) -> int:
        return self._code

    def str(self) -> str:
        return self._text

    def fatal(self) -> bool:
        return self._fatal


class ClientErrorLoggingTest(unittest.TestCase):
    """Review B1: a dead broker must give a few WARNING lines, never ERROR, and never a flood."""

    def test_dead_broker_flood_is_rate_limited_and_never_error(self) -> None:
        now = [0.0]
        limiter = RepeatLimiter(window_sec=60, clock=lambda: now[0])
        on_error = make_error_cb(Runtime(), limiter)
        transport = FakeKafkaError(-195, "kafka.test:29999/bootstrap: Connect failed: Connection refused")
        all_down = FakeKafkaError(-187, "1/1 brokers are down")
        with self.assertLogs(level=logging.DEBUG) as logs:
            for _ in range(120):  # ~8 s of librdkafka retries (15/s per code, measured)
                on_error(transport)
                on_error(all_down)
                now[0] += 0.066
            now[0] = 61.0
            on_error(transport)  # after the window: one line again, with the suppressed count
        levels = [r.levelname for r in logs.records]
        self.assertNotIn("ERROR", levels)
        self.assertEqual(levels, ["WARNING"] * 3)
        self.assertEqual(logs.records[0].getMessage(), "kafka client error: " + transport.str())
        self.assertIn("(119 similar suppressed in the last 60 s)", logs.records[2].getMessage())

    def test_fatal_error_sets_flag_without_warning(self) -> None:
        runtime = Runtime()
        on_error = make_error_cb(runtime, RepeatLimiter())
        with self.assertNoLogs("consumer", logging.WARNING):
            on_error(FakeKafkaError(-150, "fenced", fatal=True))
        self.assertEqual(runtime.fatal_error, "fenced")

    def test_librdkafka_log_lines_go_to_debug_only(self) -> None:
        rdlog = LibrdkafkaLog()
        with self.assertLogs("librdkafka", logging.DEBUG) as logs:
            # How confluent-kafka calls it for a refused connection: syslog level 3 mapped to logging.ERROR (40).
            rdlog.log(logging.ERROR, "%s [%s] %s", "FAIL", "rdkafka#consumer-1", "Connect failed: Connection refused")
        self.assertEqual([r.levelname for r in logs.records], ["DEBUG"])
        self.assertEqual(logs.records[0].getMessage(), "FAIL [rdkafka#consumer-1] Connect failed: Connection refused")
        self.assertIsInstance(client_config(load_config(BASE), Runtime())["logger"], LibrdkafkaLog)


if __name__ == "__main__":
    unittest.main()
