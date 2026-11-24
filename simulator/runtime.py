"""Process plumbing: stop flag for SIGTERM/SIGINT, heartbeat file, interruptible sleep (ADR 0001, 3.6/3.7)."""

from __future__ import annotations

import logging
import signal
import time
from pathlib import Path
from types import FrameType

log = logging.getLogger(__name__)

# Fixed path: the compose healthcheck reads exactly this file (not configurable on purpose).
HEARTBEAT_PATH = Path("/tmp/heartbeat")
# Sleep in slices so a stop request is seen quickly and the heartbeat stays fresh (<= 5 s, ADR 3.7).
SLEEP_SLICE_SEC = 1.0


class Runtime:
    def __init__(self, heartbeat_path: Path = HEARTBEAT_PATH) -> None:
        self.stop_requested = False
        self.heartbeat_path = heartbeat_path
        self._last_beat = 0.0

    def install_signal_handlers(self) -> None:
        # Python as PID 1 would otherwise ignore SIGTERM and `docker compose stop` would SIGKILL after 10 s.
        signal.signal(signal.SIGTERM, self._on_signal)
        signal.signal(signal.SIGINT, self._on_signal)

    def _on_signal(self, signum: int, _frame: FrameType | None) -> None:
        if not self.stop_requested:
            log.info("received %s, stopping after the current event", signal.Signals(signum).name)
        self.stop_requested = True

    def heartbeat(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self._last_beat < SLEEP_SLICE_SEC:
            return
        try:
            self.heartbeat_path.touch()
        except OSError as exc:  # a broken heartbeat must not kill the simulator; the healthcheck will report it
            log.warning("cannot touch heartbeat file %s: %s", self.heartbeat_path, exc)
        self._last_beat = now

    def sleep(self, seconds: float) -> None:
        """Sleep up to `seconds`, waking early on a stop request and touching the heartbeat on the way."""
        deadline = time.monotonic() + seconds
        while not self.stop_requested:
            self.heartbeat()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(remaining, SLEEP_SLICE_SEC))
