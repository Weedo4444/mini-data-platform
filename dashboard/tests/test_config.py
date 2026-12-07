"""Configuration parser (N7: invalid value -> exit 2 naming the variable)."""

from __future__ import annotations

import contextlib
import io
import os
import unittest
from unittest import mock

from dashboard import config as config_mod
from dashboard.config import ConfigError, load_config

S3_ENV = {
    "AWS_ENDPOINT_URL": "http://minio:9000",
    "AWS_ACCESS_KEY_ID": "dash-abcdefghijklmn",
    "AWS_SECRET_ACCESS_KEY": "s3cr3t-value-never-printed",
}


class ConfigTest(unittest.TestCase):
    def test_defaults(self) -> None:
        cfg = load_config(S3_ENV)
        self.assertEqual(cfg.bucket, "lake")
        self.assertEqual(cfg.gold_uri, "s3://lake/gold")
        self.assertEqual((cfg.refresh_sec, cfg.flow_minutes, cfg.gold_interval_sec), (30, 60, 300))
        self.assertEqual(cfg.gold_threshold_sec, 660)
        self.assertEqual(cfg.region, "us-east-1")
        self.assertTrue(cfg.allow_http)
        self.assertEqual(cfg.log_level, "INFO")
        self.assertEqual(cfg.table_uri("fact_orders"), "s3://lake/gold/fact_orders")
        self.assertEqual(cfg.storage_options(), {
            "AWS_ENDPOINT_URL": "http://minio:9000", "AWS_REGION": "us-east-1", "AWS_ALLOW_HTTP": "true",
            "AWS_ACCESS_KEY_ID": "dash-abcdefghijklmn", "AWS_SECRET_ACCESS_KEY": "s3cr3t-value-never-printed",
        })

    def test_empty_string_means_default(self) -> None:
        # compose passes `${VAR:-}` for every optional key (ADR 0007 s. 8).
        env = dict(S3_ENV, DASHBOARD_REFRESH_SEC="", DASHBOARD_FLOW_MINUTES="", GOLD_INTERVAL_SEC="",
                   DASHBOARD_LOG_LEVEL="", S3_BUCKET="", AWS_REGION="")
        cfg = load_config(env)
        self.assertEqual((cfg.refresh_sec, cfg.flow_minutes, cfg.gold_interval_sec, cfg.bucket), (30, 60, 300, "lake"))

    def test_bucket_drives_uri_and_threshold(self) -> None:
        cfg = load_config(dict(S3_ENV, S3_BUCKET="other-lake", GOLD_INTERVAL_SEC="60", DASHBOARD_LOG_LEVEL="debug"))
        self.assertEqual(cfg.gold_uri, "s3://other-lake/gold")
        self.assertEqual(cfg.gold_threshold_sec, 180)
        self.assertEqual(cfg.log_level, "DEBUG")

    def test_invalid_values_name_the_variable(self) -> None:
        cases = {
            "DASHBOARD_REFRESH_SEC": ["9", "abc", "-5", "30.5"],
            "DASHBOARD_FLOW_MINUTES": ["4", "1441"],
            "GOLD_INTERVAL_SEC": ["29", "5m"],
            "DASHBOARD_LOG_LEVEL": ["TRACE"],
            "S3_BUCKET": ["Lake", "a", "bad_name"],
            "AWS_ALLOW_HTTP": ["yes"],
            "AWS_ENDPOINT_URL": ["minio:9000"],
            "DASHBOARD_GOLD_URI": ["relative/path", "s3://"],
        }
        for variable, values in cases.items():
            for value in values:
                with self.subTest(variable=variable, value=value):
                    with self.assertRaises(ConfigError) as ctx:
                        load_config(dict(S3_ENV, **{variable: value}))
                    self.assertEqual(ctx.exception.variable, variable)

    def test_s3_requires_endpoint_and_keys(self) -> None:
        for missing in ("AWS_ENDPOINT_URL", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
            with self.subTest(missing=missing):
                env = {k: v for k, v in S3_ENV.items() if k != missing}
                with self.assertRaises(ConfigError) as ctx:
                    load_config(env)
                self.assertEqual(ctx.exception.variable, missing)

    def test_local_path_needs_no_credentials(self) -> None:
        cfg = load_config({"DASHBOARD_GOLD_URI": "file:///tmp/lake/gold/"})
        self.assertEqual(cfg.gold_uri, "/tmp/lake/gold")
        self.assertTrue(cfg.is_local)
        self.assertIsNone(cfg.storage_options())

    def test_secret_never_in_repr_start_line_or_cache_key(self) -> None:
        cfg = load_config(S3_ENV)
        for text in (repr(cfg), cfg.start_line(), cfg.cache_key()):
            self.assertNotIn("s3cr3t", text)
        self.assertEqual(cfg.start_line(),
                         "dashboard start lake=s3://lake/gold refresh_sec=30 flow_minutes=60 gold_interval_sec=300")

    def test_exit_2_with_variable_name(self) -> None:
        err = io.StringIO()
        with mock.patch.dict(os.environ, dict(S3_ENV, DASHBOARD_REFRESH_SEC="3"), clear=True):
            with contextlib.redirect_stderr(err), self.assertRaises(SystemExit) as ctx:
                config_mod.load_config_or_exit()
        self.assertEqual(ctx.exception.code, 2)
        self.assertTrue(err.getvalue().startswith("dashboard config error: DASHBOARD_REFRESH_SEC "), err.getvalue())

    def test_probe_and_apptest_exit_2(self) -> None:
        from dashboard import apptest_check, probe

        with mock.patch.dict(os.environ, {"DASHBOARD_GOLD_URI": "/tmp/x", "GOLD_INTERVAL_SEC": "1"}, clear=True):
            for module in (probe, apptest_check):
                with self.subTest(module=module.__name__):
                    err = io.StringIO()
                    with contextlib.redirect_stderr(err):
                        self.assertEqual(module.main(), 2)
                    self.assertIn("GOLD_INTERVAL_SEC", err.getvalue())


if __name__ == "__main__":
    unittest.main()
