"""Server entry point `python -m dashboard` (ADR 0007 s. 4): validate, log the start line, become Streamlit.

`execvp` replaces this process, so Streamlit is PID 1 and receives SIGTERM from `docker compose stop` directly
(probe P7: exit 0 in < 1 s, no init needed). The page re-reads the already validated config with the same parser.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from dashboard.config import load_config_or_exit, setup_logging

APP_PATH = str(Path(__file__).resolve().with_name("app.py"))  # /app/dashboard/app.py in the image


def main() -> None:
    cfg = load_config_or_exit()
    log = setup_logging(cfg.log_level)
    log.info(cfg.start_line())
    for handler in log.handlers:
        handler.flush()
    sys.stdout.flush()
    os.execvp(sys.executable, [sys.executable, "-m", "streamlit", "run", APP_PATH])


if __name__ == "__main__":
    main()
