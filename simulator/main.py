"""Startup sequence and main loop (spec block 2 "Startup behaviour"; ADR 0001 section 3).

Exit codes: 0 = stopped by SIGTERM/SIGINT, 1 = DB unavailable or lost (restart policy retries),
2 = configuration or CSV contract error (a restart would not help).
"""

from __future__ import annotations

import logging
import os
import random
import sys
import time

import psycopg

from . import db
from .config import Config, ConfigError, load_config
from .csvmodel import CsvContractError, load_plan
from .runtime import Runtime
from .simulation import Simulator, validate_plan

EXIT_OK = 0
EXIT_DB = 1
EXIT_CONFIG = 2
IDLE_SLEEP_SEC = 1.0

log = logging.getLogger("simulator")


def setup_logging() -> None:
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    formatter.converter = time.gmtime  # ADR 3.8: log timestamps in UTC, same as the DB session
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)


def run_loop(sim: Simulator, cfg: Config, runtime: Runtime) -> None:
    events = 0
    idle = False
    while not runtime.stop_requested:
        if cfg.max_events and events >= cfg.max_events:
            if not idle:
                log.info("reached SIM_MAX_EVENTS=%d, simulation stopped", cfg.max_events)
                idle = True
            # Stay alive and healthy: exiting would make `restart: unless-stopped` start another N events.
            runtime.sleep(IDLE_SLEEP_SEC)
            continue
        started = time.monotonic()
        if sim.tick():
            events += 1
        runtime.heartbeat()
        # Subtract the event's own duration so the rate stays close to 1 / SIM_INTERVAL_SEC.
        runtime.sleep(max(0.0, cfg.interval_sec - (time.monotonic() - started)))


def main() -> int:
    setup_logging()
    runtime = Runtime()
    runtime.install_signal_handlers()
    runtime.heartbeat(force=True)

    try:
        cfg = load_config(os.environ)
    except ConfigError as exc:
        log.error("invalid configuration: %s", exc)
        return EXIT_CONFIG
    log.info(cfg.summary())

    try:
        plan = load_plan(cfg.data_dir)
        validate_plan(plan)
    except CsvContractError as exc:
        log.error("CSV contract error: %s", exc)
        return EXIT_CONFIG
    log.info("table plan (parent first): %s", ", ".join(spec.name for spec in plan))

    try:
        conn = db.connect_with_retry(cfg, runtime)
    except db.DatabaseUnavailable as exc:
        if runtime.stop_requested:
            log.info("stopped")
            return EXIT_OK
        log.error("%s", exc)
        return EXIT_DB

    try:
        with conn:
            if cfg.reset_data:
                db.reset_tables(conn, plan)
            for spec in plan:
                try:
                    db.ensure_table(conn, spec)
                except (psycopg.errors.DataError, psycopg.errors.IntegrityError) as exc:
                    # The seed itself violates the DB rules (e.g. FK to a missing parent): fix the CSV, not a restart.
                    log.error("seed load failed for %s: %s", spec.name, exc)
                    return EXIT_CONFIG
            if not db.has_identity(conn, "orders", "order_id"):
                log.error("orders.order_id has no identity; recreate the tables with RESET_DATA=true")
                return EXIT_CONFIG
            rng = random.Random(cfg.seed)
            sim = Simulator(conn, plan, rng, cfg.purge_after_sec)
            log.info("simulation started")
            run_loop(sim, cfg, runtime)
    except psycopg.OperationalError as exc:
        # ADR 3.2: no in-loop reconnect; exit and let the restart policy run the idempotent startup again.
        log.error("lost database connection: %s", exc)
        return EXIT_DB
    except psycopg.Error as exc:
        log.exception("database error: %s", exc)
        return EXIT_DB
    log.info("stopped")
    return EXIT_OK
