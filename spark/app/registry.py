"""Schema Registry REST client on the driver, stdlib only (ADR 0004 section 3, O4.1).

Three GETs are used:
- `/subjects/{s}/versions` and `/subjects/{s}/versions/{v}` at start-up: every registered writer schema of a topic
  becomes a decode branch, the highest version becomes the target (reader) schema;
- `/schemas/ids/{id}/versions` at runtime, only for an id that was not known at start (fail fast vs. quarantine).

Two failure classes are kept apart, because they must behave differently (F4, S7):
- the registry answers "not found" (404) -> a fact about the data (subject not there yet / unknown id);
- the registry cannot be reached (refused, DNS, timeout, 5xx, 429) -> never a quarantine reason, never a skip:
  retry (forever at start-up, bounded at runtime, then fail and let Docker restart the job).
"""

from __future__ import annotations

import json
import logging
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable

log = logging.getLogger("spark_job.registry")

HTTP_TIMEOUT_SEC = 5.0
STARTUP_BACKOFF_SEC = (1, 2, 4, 8, 16, 30)  # then 30 s forever (ADR 0004 section 3)
RUNTIME_BACKOFF_SEC = (1, 2, 4, 8, 16)  # 5 attempts, ~31 s, then raise -> exit 1 -> restart
SUBJECT_POLL_SEC = 5.0
SUBJECT_LOG_EVERY_SEC = 30.0
WAIT_SLICE_SEC = 0.5

# (status, body); raises OSError for transport errors. Injectable for the offline tests.
Fetch = Callable[[str, float], "tuple[int, bytes]"]


class RegistryUnavailable(Exception):
    """The registry could not be reached or answered with a transient error."""


class StopRequested(Exception):
    """SIGTERM arrived while waiting for the registry at start-up."""


@dataclass(frozen=True)
class SchemaVersion:
    version: int
    schema_id: int
    schema_json: str

    @property
    def parsed(self) -> Any:
        return json.loads(self.schema_json)


def http_get(url: str, timeout: float) -> tuple[int, bytes]:
    request = urllib.request.Request(url, headers={"Accept": "application/vnd.schemaregistry.v1+json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 (URL from config)
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        # urllib raises for every non-2xx; the status decides. Close the error object, it holds the socket.
        exc.close()
        return exc.code, b""


class SchemaRegistryClient:
    def __init__(
        self,
        base_url: str,
        *,
        fetch: Fetch = http_get,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        should_stop: Callable[[], bool] = lambda: False,
        on_wait: Callable[[], None] = lambda: None,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._fetch = fetch
        self._sleep = sleep
        self._clock = clock
        self._should_stop = should_stop
        self._on_wait = on_wait

    # ---- single requests -------------------------------------------------------------------------------------------
    def _get(self, path: str) -> Any | None:
        """JSON body, or None on 404. Raises RegistryUnavailable for anything transient."""
        try:
            status, body = self._fetch(self._base + path, HTTP_TIMEOUT_SEC)
        except OSError as exc:  # URLError, ConnectionRefused, socket.timeout, DNS are all OSError
            raise RegistryUnavailable(type(exc).__name__ + (f": {exc.reason}" if hasattr(exc, "reason") else "")) from None
        except Exception as exc:  # http.client.HTTPException (e.g. RemoteDisconnected is OSError, others are not)
            raise RegistryUnavailable(type(exc).__name__) from None
        if status == 404:
            return None
        if status != 200:
            raise RegistryUnavailable(f"HTTP {status}")
        try:
            return json.loads(body)
        except ValueError:
            raise RegistryUnavailable("invalid JSON answer") from None

    # ---- start-up --------------------------------------------------------------------------------------------------
    def _sleep_sliced(self, seconds: float) -> None:
        end = self._clock() + seconds
        while True:
            if self._should_stop():
                raise StopRequested()
            self._on_wait()
            left = end - self._clock()
            if left <= 0:
                return
            self._sleep(min(WAIT_SLICE_SEC, left))

    def _startup_call(self, path: str) -> Any | None:
        attempt = 0
        while True:
            if self._should_stop():
                raise StopRequested()
            try:
                return self._get(path)
            except RegistryUnavailable as exc:
                delay = STARTUP_BACKOFF_SEC[min(attempt, len(STARTUP_BACKOFF_SEC) - 1)]
                log.warning("schema registry unreachable (%s), retry in %d s", exc, delay)
                attempt += 1
                self._sleep_sliced(delay)

    def wait_for_versions(self, subject: str) -> list[SchemaVersion]:
        """All versions of `subject`, oldest first. Waits (healthy) while the subject does not exist yet: on a clean
        start the connector registers it with its first record, so the topic exists by then (AC15)."""
        started = self._clock()
        last_log: float | None = None
        while True:
            versions = self._startup_call(f"/subjects/{subject}/versions")
            if versions:
                break
            now = self._clock()
            if last_log is None or now - last_log >= SUBJECT_LOG_EVERY_SEC:
                log.warning("waiting for schema registry subject %s (%.0f s)", subject, now - started)
                last_log = now
            self._sleep_sliced(SUBJECT_POLL_SEC)
        result = []
        for v in sorted(int(x) for x in versions):
            body = self._startup_call(f"/subjects/{subject}/versions/{v}")
            if body is None:
                # Soft-deleted between the two calls; it can no longer be the target, but messages written with it
                # still decode through the id lookup below if it reappears. Skip it here.
                continue
            result.append(SchemaVersion(int(body["version"]), int(body["id"]), body["schema"]))
        if not result:
            raise RegistryUnavailable(f"subject {subject} has no readable version")
        return result

    # ---- runtime ---------------------------------------------------------------------------------------------------
    def subjects_of_id(self, schema_id: int) -> list[str] | None:
        """Subjects that use `schema_id`, or None when the registry does not know the id (404). Bounded retries,
        then RegistryUnavailable propagates (the batch fails before any write; the restart waits for SR)."""
        attempt = 0
        while True:
            try:
                body = self._get(f"/schemas/ids/{schema_id}/versions")
                return None if body is None else [str(item["subject"]) for item in body]
            except RegistryUnavailable as exc:
                if attempt >= len(RUNTIME_BACKOFF_SEC):
                    raise
                delay = RUNTIME_BACKOFF_SEC[attempt]
                log.warning("schema registry unreachable (%s), retry in %d s", exc, delay)
                attempt += 1
                self._sleep(delay)
