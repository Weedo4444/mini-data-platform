"""Config parsing (exit-2 cases), Schema Registry client behaviour, healthcheck logic - no Spark needed."""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest

from app.config import ConfigError, load_config, load_gold_config, redact
from app.healthcheck import check
from app.registry import RegistryUnavailable, SchemaRegistryClient, StopRequested

BASE = {
    "KAFKA_BOOTSTRAP_SERVERS": "kafka:29092",
    "SCHEMA_REGISTRY_URL": "http://schema-registry:8081/",
    "LAKE_ROOT": "/data/lake",
    "CHECKPOINT_ROOT": "/data/checkpoints",
}


class ConfigTest(unittest.TestCase):
    def test_defaults_and_empty_means_unset(self) -> None:
        cfg = load_config({**BASE, "SPARK_TOPICS": "", "SPARK_TRIGGER_INTERVAL_SEC": " ", "SPARK_LOG_LEVEL": ""})
        self.assertEqual(cfg.topics, ("shop.public.customers", "shop.public.products", "shop.public.orders"))
        self.assertEqual((cfg.trigger, cfg.trigger_interval_sec, cfg.starting_offsets), ("processingTime", 10, "earliest"))
        self.assertEqual((cfg.window, cfg.watermark, cfg.console_rows, cfg.master), ("1 minute", "2 minutes", 5, "local[2]"))
        self.assertEqual(cfg.schema_registry_url, "http://schema-registry:8081")
        self.assertIn("start spark=3.5.9 topics=shop.public.customers,", cfg.summary("3.5.9"))

    def test_required_variables_named(self) -> None:
        for name in BASE:
            with self.assertRaises(ConfigError) as ctx:
                load_config({**BASE, name: ""})
            self.assertIn(name, str(ctx.exception))

    def test_invalid_values(self) -> None:
        bad = {
            "KAFKA_BOOTSTRAP_SERVERS": "kafka",
            "SCHEMA_REGISTRY_URL": "schema-registry:8081",
            "SPARK_TOPICS": "t4test.public.invoices",
            "SPARK_TRIGGER": "once",
            "SPARK_TRIGGER_INTERVAL_SEC": "0",
            "SPARK_WINDOW": "1m",
            "SPARK_LOG_LEVEL": "TRACE",
            "SPARK_OUTPUT_FORMAT": "parquet",
        }
        for name, value in bad.items():
            with self.assertRaises(ConfigError, msg=name) as ctx:
                load_config({**BASE, name: value})
            self.assertIn(name, str(ctx.exception))
        with self.assertRaises(ConfigError):
            load_config({**BASE, "SPARK_TOPICS": "a.public.orders,b.public.orders"})

    def test_delta_default_and_s3a_credentials_present_but_never_in_config(self) -> None:
        s3 = {**BASE, "LAKE_ROOT": "s3a://lake/", "CHECKPOINT_ROOT": "s3a://lake/_checkpoints",
              "AWS_ACCESS_KEY_ID": "spark-lake", "AWS_SECRET_ACCESS_KEY": "s3cr3t-value"}
        cfg = load_config(s3)
        self.assertEqual((cfg.output_format, cfg.lake_root), ("delta", "s3a://lake"))
        line = cfg.summary("3.5.9")
        self.assertIn("lake_root=s3a://lake checkpoint_root=s3a://lake/_checkpoints format=delta", line)
        self.assertNotIn("s3cr3t-value", repr(cfg) + line)
        self.assertNotIn("spark-lake", repr(cfg) + line)
        for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
            with self.assertRaises(ConfigError) as ctx:
                load_config({**s3, name: " "})
            self.assertIn(name, str(ctx.exception))
            self.assertNotIn("s3cr3t-value", str(ctx.exception))
        load_config(BASE)  # local roots (tests) need no credentials

    def test_redact(self) -> None:
        self.assertEqual(redact("url=http://user:pa55@sr:8081/x"), "url=http://***@sr:8081/x")
        self.assertEqual(redact("fs.s3a.secret.key=abc password: xyz lake_root=s3a://lake"),
                         "fs.s3a.secret.key=*** password: *** lake_root=s3a://lake")
        cfg = load_config({**BASE, "SCHEMA_REGISTRY_URL": "http://u:p4ss@schema-registry:8081"})
        self.assertNotIn("p4ss", cfg.summary("3.5.9"))

    def test_gold_config(self) -> None:
        env = {"LAKE_ROOT": "s3a://lake", "AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s3cr3t-value"}
        cfg = load_gold_config(env)
        self.assertEqual((cfg.interval_sec, cfg.run_timeout_sec, cfg.master), (300, 240, "local[2]"))
        self.assertEqual(cfg.summary("3.5.9"), "gold start spark=3.5.9 lake_root=s3a://lake interval_sec=300")
        bad = [({"GOLD_INTERVAL_SEC": "29"}, "GOLD_INTERVAL_SEC"),
               ({"GOLD_INTERVAL_SEC": "x"}, "GOLD_INTERVAL_SEC"),
               ({"GOLD_RUN_TIMEOUT_SEC": "300"}, "GOLD_RUN_TIMEOUT_SEC"),
               ({"GOLD_INTERVAL_SEC": "60", "GOLD_RUN_TIMEOUT_SEC": "60"}, "GOLD_RUN_TIMEOUT_SEC"),
               ({"LAKE_ROOT": ""}, "LAKE_ROOT"),
               ({"AWS_SECRET_ACCESS_KEY": ""}, "AWS_SECRET_ACCESS_KEY")]
        for override, name in bad:
            with self.assertRaises(ConfigError, msg=name) as ctx:
                load_gold_config({**env, **override})
            self.assertIn(name, str(ctx.exception))
        self.assertEqual(load_gold_config({**env, "GOLD_INTERVAL_SEC": "120", "GOLD_RUN_TIMEOUT_SEC": "90"})
                         .run_timeout_sec, 90)

    def test_scratch_topic_and_available_now(self) -> None:
        cfg = load_config({**BASE, "SPARK_TOPICS": "t4test.public.orders", "SPARK_TRIGGER": "availablenow"})
        self.assertTrue(cfg.available_now)
        self.assertEqual(cfg.topics, ("t4test.public.orders",))


class FakeSR:
    def __init__(self, answers: dict[str, list]) -> None:
        self.answers = answers  # path -> list of (status, body) or Exception, consumed in order
        self.calls: list[str] = []

    def __call__(self, url: str, timeout: float) -> tuple[int, bytes]:
        path = url.split("8081", 1)[1]
        self.calls.append(path)
        queue = self.answers[path]
        item = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(item, Exception):
            raise item
        status, body = item
        return status, json.dumps(body).encode()


class RegistryTest(unittest.TestCase):
    def client(self, fake: FakeSR, **kw) -> SchemaRegistryClient:
        clock = [0.0]

        def sleep(s: float) -> None:
            clock[0] += s

        return SchemaRegistryClient("http://sr:8081", fetch=fake, sleep=sleep, clock=lambda: clock[0], **kw)

    def test_waits_for_subject_then_reads_all_versions(self) -> None:
        fake = FakeSR(
            {
                "/subjects/t-value/versions": [ConnectionRefusedError(), (404, {}), (200, [1, 2])],
                "/subjects/t-value/versions/1": [(200, {"version": 1, "id": 6, "schema": "{}"})],
                "/subjects/t-value/versions/2": [(200, {"version": 2, "id": 9, "schema": "{}"})],
            }
        )
        with self.assertLogs("spark_job.registry", "WARNING") as logs:
            versions = self.client(fake).wait_for_versions("t-value")
        self.assertEqual([(v.version, v.schema_id) for v in versions], [(1, 6), (2, 9)])
        text = "\n".join(logs.output)
        self.assertIn("schema registry unreachable (ConnectionRefusedError", text)
        self.assertIn("waiting for schema registry subject t-value", text)

    def test_stop_during_wait(self) -> None:
        fake = FakeSR({"/subjects/t-value/versions": [(404, {})]})
        with self.assertRaises(StopRequested), self.assertLogs("spark_job.registry", "WARNING"):
            self.client(fake, should_stop=lambda: len(fake.calls) >= 2).wait_for_versions("t-value")

    def test_runtime_id_lookup(self) -> None:
        fake = FakeSR(
            {
                "/schemas/ids/9/versions": [(200, [{"subject": "t-value", "version": 2}])],
                "/schemas/ids/99/versions": [(404, {})],
                "/schemas/ids/7/versions": [(503, {})],
            }
        )
        c = self.client(fake)
        self.assertEqual(c.subjects_of_id(9), ["t-value"])
        self.assertIsNone(c.subjects_of_id(99))
        with self.assertRaises(RegistryUnavailable), self.assertLogs("spark_job.registry", "WARNING") as logs:
            c.subjects_of_id(7)
        self.assertEqual(len(logs.output), 5)  # 5 retries (1+2+4+8+16 s), then fail -> exit 1 -> restart


class HealthcheckTest(unittest.TestCase):
    def test_states(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            now = time.time()
            self.assertFalse(check(d, now)[0])  # nothing at all
            open(os.path.join(d, "starting"), "w").close()
            self.assertTrue(check(d, now)[0])  # start-up / SR wait is healthy
            self.assertFalse(check(d, now + 120)[0])  # stale start-up heartbeat, no expected list
            with open(os.path.join(d, "expected"), "w") as fh:
                fh.write("changes_orders\norder_flow_1m\n")
            os.utime(os.path.join(d, "starting"), (now - 300, now - 300))
            for q in ("changes_orders", "order_flow_1m"):
                open(os.path.join(d, q), "w").close()
                os.utime(os.path.join(d, q), (now, now))
            self.assertTrue(check(d, now + 30)[0])  # every expected query fresh
            os.utime(os.path.join(d, "order_flow_1m"), (now - 300, now - 300))
            ok, msg = check(d, now + 30)
            self.assertFalse(ok)
            self.assertIn("order_flow_1m", msg)  # ONE hung query is enough to be unhealthy


if __name__ == "__main__":
    unittest.main()
