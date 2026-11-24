import unittest

from simulator.config import ConfigError, load_config

BASE = {"POSTGRES_USER": "app", "POSTGRES_PASSWORD": "secret"}


def env(**overrides: str) -> dict[str, str]:
    return {**BASE, **overrides}


class ConfigDefaultsTest(unittest.TestCase):
    def test_normal_defaults(self) -> None:
        cfg = load_config(env())
        self.assertEqual(cfg.mode, "normal")
        self.assertEqual(cfg.interval_sec, 1.0)
        self.assertEqual(cfg.purge_after_sec, 300.0)
        self.assertEqual(cfg.max_events, 0)
        self.assertFalse(cfg.reset_data)
        self.assertIsNone(cfg.seed)
        self.assertEqual((cfg.pg_host, cfg.pg_port, cfg.pg_db, cfg.data_dir), ("postgres", 5432, "shop", "/data"))

    def test_demo_defaults(self) -> None:
        cfg = load_config(env(SIM_MODE="demo"))
        self.assertEqual((cfg.interval_sec, cfg.purge_after_sec), (0.2, 60.0))

    def test_explicit_values_override_mode(self) -> None:
        cfg = load_config(env(SIM_MODE="demo", SIM_INTERVAL_SEC="0.5"))
        self.assertEqual((cfg.interval_sec, cfg.purge_after_sec), (0.5, 60.0))
        cfg = load_config(env(SIM_MODE="normal", SIM_PURGE_AFTER_SEC="10"))
        self.assertEqual((cfg.interval_sec, cfg.purge_after_sec), (1.0, 10.0))

    def test_empty_strings_mean_unset(self) -> None:
        # Compose always passes these, as "" when the user did not set them.
        cfg = load_config(
            env(SIM_MODE="demo", SIM_INTERVAL_SEC="", SIM_PURGE_AFTER_SEC="", SIM_SEED="", SIM_MAX_EVENTS="",
                RESET_DATA="", POSTGRES_DB="", POSTGRES_HOST="", POSTGRES_PORT="", DATA_DIR="")
        )
        self.assertEqual((cfg.interval_sec, cfg.purge_after_sec, cfg.seed, cfg.max_events), (0.2, 60.0, None, 0))
        self.assertFalse(cfg.reset_data)
        self.assertEqual((cfg.pg_host, cfg.pg_port, cfg.pg_db, cfg.data_dir), ("postgres", 5432, "shop", "/data"))

    def test_empty_mode_is_normal(self) -> None:
        self.assertEqual(load_config(env(SIM_MODE="")).mode, "normal")

    def test_max_events_zero_is_unlimited_and_positive_kept(self) -> None:
        self.assertEqual(load_config(env(SIM_MAX_EVENTS="0")).max_events, 0)
        self.assertEqual(load_config(env(SIM_MAX_EVENTS="50")).max_events, 50)

    def test_seed_and_reset(self) -> None:
        cfg = load_config(env(SIM_SEED="42", RESET_DATA="TRUE"))
        self.assertEqual(cfg.seed, 42)
        self.assertTrue(cfg.reset_data)

    def test_summary_line_has_no_password(self) -> None:
        line = load_config(env(SIM_MODE="demo")).summary()
        self.assertTrue(line.startswith("config: mode=demo interval=0.2s purge_after=60s max_events=0 "
                                        "reset_data=false seed=None"), line)
        self.assertNotIn("secret", line)
        line = load_config(env(SIM_MODE="demo", SIM_INTERVAL_SEC="0.5")).summary()
        self.assertIn("mode=demo interval=0.5s purge_after=60s", line)
        self.assertIn("mode=normal interval=1.0s purge_after=300s", load_config(env()).summary())


class ConfigValidationTest(unittest.TestCase):
    def assertConfigError(self, var: str, **overrides: str) -> None:
        with self.assertRaises(ConfigError) as ctx:
            load_config(env(**overrides))
        self.assertIn(var, str(ctx.exception))

    def test_unknown_mode_names_allowed_values(self) -> None:
        with self.assertRaises(ConfigError) as ctx:
            load_config(env(SIM_MODE="fast"))
        msg = str(ctx.exception)
        self.assertIn("SIM_MODE", msg)
        self.assertIn("demo", msg)
        self.assertIn("normal", msg)

    def test_invalid_numbers(self) -> None:
        self.assertConfigError("SIM_INTERVAL_SEC", SIM_INTERVAL_SEC="0")
        self.assertConfigError("SIM_INTERVAL_SEC", SIM_INTERVAL_SEC="-1")
        self.assertConfigError("SIM_INTERVAL_SEC", SIM_INTERVAL_SEC="abc")
        self.assertConfigError("SIM_INTERVAL_SEC", SIM_INTERVAL_SEC="nan")
        self.assertConfigError("SIM_PURGE_AFTER_SEC", SIM_PURGE_AFTER_SEC="-5")
        self.assertConfigError("SIM_MAX_EVENTS", SIM_MAX_EVENTS="-1")
        self.assertConfigError("SIM_MAX_EVENTS", SIM_MAX_EVENTS="1.5")
        self.assertConfigError("SIM_SEED", SIM_SEED="x")
        self.assertConfigError("POSTGRES_PORT", POSTGRES_PORT="70000")

    def test_non_boolean_reset(self) -> None:
        self.assertConfigError("RESET_DATA", RESET_DATA="yes")

    def test_required_credentials(self) -> None:
        with self.assertRaises(ConfigError) as ctx:
            load_config({"POSTGRES_PASSWORD": "x"})
        self.assertIn("POSTGRES_USER", str(ctx.exception))
        with self.assertRaises(ConfigError) as ctx:
            load_config({"POSTGRES_USER": "app", "POSTGRES_PASSWORD": ""})
        self.assertIn("POSTGRES_PASSWORD", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
