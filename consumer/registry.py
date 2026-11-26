"""Minimal Schema Registry client: writer schema by id, cached, with retry on outages (ADR 0003 section 2).

Only `GET /schemas/ids/{id}` is used. Ids are immutable in Schema Registry, so a fetched schema is cached for the
life of the process (no eviction, a handful of ids). The client separates two cases that must behave differently
(spec F8):
- the registry answers "no such id" (404) or with a non-AVRO / broken schema -> a decode error of this message;
- the registry cannot be reached (refused, DNS, timeout, 5xx, 429) -> not a message error: wait and retry the
  same id forever, so nothing is skipped while the registry restarts (AC22).
"""

from __future__ import annotations

import http.client
import json
import logging
import time
import urllib.error
import urllib.request
from typing import Any, Callable

import fastavro

from .wire import DecodeError

log = logging.getLogger("consumer.registry")

HTTP_TIMEOUT_SEC = 5.0
BACKOFF_SEC = (1, 2, 4, 8, 16, 30)  # then 30 s forever (ADR 0003 section 2)
WAIT_SLICE_SEC = 0.5  # stop flag and heartbeat are checked at this granularity while waiting

# (status, body); raises OSError / http.client.HTTPException when the registry cannot be reached.
Fetch = Callable[[str, float], tuple[int, bytes]]


class StopRequested(Exception):
    """A stop signal arrived while waiting for the registry; the current message must not be stored."""


class RegistryUnavailable(Exception):
    """Transient: the registry did not answer usefully (used internally to trigger the retry)."""


def http_get(url: str, timeout: float) -> tuple[int, bytes]:
    request = urllib.request.Request(url, headers={"Accept": "application/vnd.schemaregistry.v1+json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 (URL comes from config)
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        # urllib raises for every non-2xx answer; the status is what decides between "skip" and "retry". The
        # error object holds the open response: close it, or every 404/503 leaks a socket until GC.
        exc.close()
        return exc.code, b""


class SchemaRegistryClient:
    def __init__(
        self,
        base_url: str,
        *,
        fetch: Fetch = http_get,
        should_stop: Callable[[], bool] = lambda: False,
        on_wait: Callable[[], None] = lambda: None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._fetch = fetch
        self._should_stop = should_stop
        self._on_wait = on_wait
        self._sleep = sleep
        self._cache: dict[int, Any] = {}
        self.http_calls = 0  # visible for tests (AC17: one call per id)

    def get_schema(self, schema_id: int) -> Any:
        """Return the parsed writer schema for `schema_id` (raises DecodeError, StopRequested)."""
        cached = self._cache.get(schema_id)
        if cached is not None:
            return cached
        parsed = self._fetch_with_retry(schema_id)
        self._cache[schema_id] = parsed
        return parsed

    def _fetch_with_retry(self, schema_id: int) -> Any:
        url = f"{self._base_url}/schemas/ids/{schema_id}"
        attempt = 0
        while True:
            if self._should_stop():
                raise StopRequested()
            try:
                result = self._fetch_once(url, schema_id)
            except RegistryUnavailable as exc:
                delay = BACKOFF_SEC[min(attempt, len(BACKOFF_SEC) - 1)]
                log.warning("schema registry unreachable (%s), retry in %d s", exc, delay)
                attempt += 1
                self._wait(delay)
                continue
            if attempt:
                log.info("schema registry reachable again after %d failed attempt(s)", attempt)
            return result

    def _fetch_once(self, url: str, schema_id: int) -> Any:
        self.http_calls += 1
        try:
            status, body = self._fetch(url, HTTP_TIMEOUT_SEC)
        except (OSError, http.client.HTTPException) as exc:
            # URLError, ConnectionRefusedError, socket.timeout and RemoteDisconnected are all OSError subclasses.
            raise RegistryUnavailable(_short(exc)) from None
        if status == 404:
            # Not cached: a later registration of the id would otherwise never be seen.
            raise DecodeError(f"unknown schema id {schema_id}")
        if status >= 500 or status == 429:
            raise RegistryUnavailable(f"HTTP {status}")
        if status != 200:
            raise DecodeError(f"avro decode error (HTTPError{status})")
        try:
            document = json.loads(body)
            schema_type = document.get("schemaType", "AVRO")
            if schema_type != "AVRO":
                raise DecodeError("avro decode error (UnsupportedSchemaType)")
            return fastavro.parse_schema(json.loads(document["schema"]))
        except DecodeError:
            raise
        except Exception as exc:  # broken JSON / schema text: this message cannot be decoded, the next one may
            raise DecodeError(f"avro decode error ({type(exc).__name__})") from None

    def _wait(self, seconds: float) -> None:
        # Counted in slices instead of a monotonic deadline so tests can inject a fake sleep; the drift is a few
        # milliseconds per slice, irrelevant for a backoff.
        remaining = float(seconds)
        while remaining > 0:
            # Touch the heartbeat while waiting: an SR outage is a wait, not a stuck loop (ADR 0003 section 5).
            self._on_wait()
            if self._should_stop():
                raise StopRequested()
            step = min(WAIT_SLICE_SEC, remaining)
            self._sleep(step)
            remaining -= step


def _short(exc: BaseException) -> str:
    reason = getattr(exc, "reason", None)  # URLError wraps the socket error in .reason
    text = f"{type(exc).__name__}: {reason if reason is not None else exc}"
    return text if len(text) <= 160 else text[:157] + "..."
