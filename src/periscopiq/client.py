"""Zero-ID server SDK with a bounded in-memory background sender."""

from __future__ import annotations

import atexit
import email.utils
import json
import math
import os
import random
import re
import threading
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping
from urllib.parse import urlsplit

VERSION = "0.1.0"
_APP_ID = re.compile(r"^app_[A-Za-z0-9_-]{8,64}$")
_SEMVER = re.compile(
    r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    r"(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
    r"(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$"
)
_NAME = re.compile(r"^[a-z][a-z0-9_.]{0,63}$")
_PARAM_KEY = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,31}$")
_UNIT = re.compile(r"^[a-z][a-z0-9_]{0,15}$")
_LANGUAGE = re.compile(r"^[A-Za-z]{2,3}$")
_SCRIPT = re.compile(r"^[A-Za-z]{4}$")
_REGION = re.compile(r"^[A-Za-z]{2}$")
_MAX_EVENTS = 100
_MAX_BATCH_BYTES = 64 * 1024
_MAX_ATTEMPTS = 5
_MAX_RETRY_AFTER = 60.0
_SHUTDOWN_TIMEOUT = 10.0


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


_HTTP_OPENER = urllib.request.build_opener(_NoRedirect())


@dataclass(frozen=True)
class ClientOptions:
    app_id: str
    ingest_key: str
    app_version: str
    endpoint: str = "https://ingest.periscopiq.com/v1/ingest"
    environment: str = "production"
    batch_size: int = 25
    locale: str = "und"
    os_major: int = 0
    device_class: str = "other"
    debug: bool = False


@dataclass(frozen=True)
class EventOptions:
    ts: int | None = None
    params: Mapping[str, str | int | float | bool] | None = None
    unit: str | None = None


@dataclass
class _WireEvent:
    type: str
    name: str
    ts: int
    params: Mapping[str, str | int | float | bool] | None = None
    value: int | float | None = None
    unit: str | None = None

    def as_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {"type": self.type, "name": self.name, "ts": self.ts}
        if self.params is not None:
            result["params"] = dict(self.params)
        if self.value is not None:
            result["value"] = self.value
        if self.unit is not None:
            result["unit"] = self.unit
        return result


class Client:
    """Records aggregate server outcomes and sends them in background batches."""

    def __init__(
        self,
        options: ClientOptions | None = None,
        *,
        app_id: str | None = None,
        ingest_key: str | None = None,
        app_version: str | None = None,
        endpoint: str = "https://ingest.periscopiq.com/v1/ingest",
        environment: str = "production",
        batch_size: int = 25,
        locale: str = "und",
        os_major: int = 0,
        device_class: str = "other",
        debug: bool = False,
    ) -> None:
        if options is None:
            if app_id is None or ingest_key is None or app_version is None:
                raise TypeError("app_id, ingest_key, and app_version are required")
            options = ClientOptions(
                app_id=app_id,
                ingest_key=ingest_key,
                app_version=app_version,
                endpoint=endpoint,
                environment=environment,
                batch_size=batch_size,
                locale=locale,
                os_major=os_major,
                device_class=device_class,
                debug=debug,
            )
        self._validate_options(options)
        self._options = options
        self._locale = self._normalize_locale(options.locale)
        self._events: list[_WireEvent] = []
        self._condition = threading.Condition()
        self._flush_requested = False
        self._in_flight = False
        self._stopped = False
        self._closing = False
        self._closed = False
        self._abort_send = False
        self._worker = threading.Thread(target=self._send_loop, name="periscopiq-sender", daemon=True)
        self._worker.start()
        atexit.register(self.shutdown, timeout=_SHUTDOWN_TIMEOUT)
        if hasattr(os, "register_at_fork"):
            os.register_at_fork(after_in_child=self._after_fork_child)

    @staticmethod
    def _validate_options(options: ClientOptions) -> None:
        if not isinstance(options, ClientOptions):
            raise TypeError("options must be ClientOptions")
        if not isinstance(options.app_id, str) or not _APP_ID.fullmatch(options.app_id):
            raise ValueError("invalid app_id")
        if not isinstance(options.ingest_key, str) or not options.ingest_key:
            raise ValueError("ingest_key required")
        if any(not 0x21 <= ord(character) <= 0x7E for character in options.ingest_key):
            raise ValueError("invalid ingest_key")
        if not isinstance(options.app_version, str) or not _SEMVER.fullmatch(options.app_version):
            raise ValueError("invalid app_version")
        if not isinstance(options.endpoint, str):
            raise ValueError("invalid endpoint")
        try:
            endpoint = urlsplit(options.endpoint)
            endpoint.port
            valid_endpoint = (
                endpoint.scheme == "https"
                and bool(endpoint.hostname)
                and not endpoint.netloc.endswith(":")
                and endpoint.username is None
                and endpoint.password is None
                and not endpoint.fragment
                and not any(
                    character.isspace() or ord(character) < 32
                    for character in options.endpoint
                )
            )
        except ValueError:
            valid_endpoint = False
        if not valid_endpoint:
            raise ValueError("invalid endpoint")
        if options.environment not in ("production", "testflight", "debug"):
            raise ValueError("invalid environment")
        if (
            not isinstance(options.batch_size, int)
            or isinstance(options.batch_size, bool)
            or not 1 <= options.batch_size <= _MAX_EVENTS
        ):
            raise ValueError("invalid batch_size")
        if (
            not isinstance(options.os_major, int)
            or isinstance(options.os_major, bool)
            or not 0 <= options.os_major <= 999
        ):
            raise ValueError("invalid os_major")
        if not isinstance(options.locale, str):
            raise ValueError("invalid locale")
        Client._normalize_locale(options.locale)
        if not isinstance(options.device_class, str) or options.device_class not in (
            "phone",
            "tablet",
            "desktop",
            "tv",
            "watch",
            "headset",
            "other",
        ):
            raise ValueError("invalid device_class")
        if not isinstance(options.debug, bool):
            raise ValueError("invalid debug")

    @staticmethod
    def _normalize_locale(locale: str) -> str:
        if locale == "und":
            return locale
        parts = locale.replace("_", "-").split("-")
        if not parts or not _LANGUAGE.fullmatch(parts[0]):
            raise ValueError("invalid locale")
        normalized = [parts[0].lower()]
        index = 1
        if index < len(parts) and _SCRIPT.fullmatch(parts[index]):
            normalized.append(parts[index].title())
            index += 1
        if index < len(parts) and _REGION.fullmatch(parts[index]):
            normalized.append(parts[index].upper())
            index += 1
        if index != len(parts):
            raise ValueError("invalid locale")
        return "-".join(normalized)

    def view(self, name: str, options: EventOptions | None = None) -> None:
        self._enqueue("view", name, options)

    def feature(self, name: str, options: EventOptions | None = None) -> None:
        self._enqueue("feature", name, options)

    def event(self, name: str, options: EventOptions | None = None) -> None:
        self._enqueue("event", name, options)

    def value(
        self, name: str, value: int | float, options: EventOptions | None = None
    ) -> None:
        if not self._valid_number(value):
            self._diagnostic("bad value")
            return
        self._enqueue("value", name, options, value=value)

    def opt_out(self) -> None:
        with self._condition:
            self._stopped = True
            self._events.clear()
            self._condition.notify_all()

    def opt_in(self) -> None:
        with self._condition:
            if not self._closing:
                self._stopped = False
                self._condition.notify_all()

    def flush(self, timeout: float | None = None) -> None:
        deadline = self._make_deadline(timeout)
        with self._condition:
            if self._options.debug:
                return
            self._flush_requested = True
            self._condition.notify_all()
            while self._events or self._in_flight:
                remaining = self._remaining(deadline)
                if remaining is not None and remaining <= 0:
                    self._events.clear()
                    self._abort_send = True
                    self._condition.notify_all()
                    self._diagnostic("flush deadline reached; pending events dropped")
                    return
                self._condition.wait(timeout=remaining)

    def shutdown(self, timeout: float | None = None) -> None:
        deadline = self._make_deadline(timeout)
        with self._condition:
            if self._closed:
                return
            self._closing = True
            self._flush_requested = True
            self._condition.notify_all()
        self._worker.join(timeout=self._remaining(deadline))
        with self._condition:
            if self._worker.is_alive():
                self._events.clear()
                self._abort_send = True
                self._condition.notify_all()
                self._diagnostic("shutdown deadline reached; pending events dropped")
            else:
                self._closed = True
                atexit.unregister(self.shutdown)

    close = shutdown

    def _after_fork_child(self) -> None:
        self._events = []
        self._condition = threading.Condition()
        self._flush_requested = False
        self._in_flight = False
        self._stopped = False
        self._closing = False
        self._closed = False
        self._abort_send = False
        self._worker = threading.Thread(target=self._send_loop, name="periscopiq-sender", daemon=True)
        self._worker.start()

    @staticmethod
    def _make_deadline(timeout: float | None) -> float | None:
        if timeout is None:
            return None
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
            raise ValueError("timeout must be a non-negative number or None")
        try:
            if not math.isfinite(timeout) or timeout < 0:
                raise ValueError("timeout must be a non-negative finite number or None")
        except OverflowError as error:
            raise ValueError("timeout must be a non-negative finite number or None") from error
        return time.monotonic() + timeout

    @staticmethod
    def _remaining(deadline: float | None) -> float | None:
        return None if deadline is None else max(0.0, deadline - time.monotonic())

    def _enqueue(
        self,
        event_type: str,
        name: str,
        options: EventOptions | None,
        *,
        value: int | float | None = None,
    ) -> None:
        if options is None:
            options = EventOptions()
        if not isinstance(options, EventOptions):
            self._diagnostic("bad event option")
            return
        if not isinstance(name, str) or not _NAME.fullmatch(name) or name.startswith("app."):
            self._diagnostic("bad name")
            return
        ts = options.ts
        if ts is None:
            ts = int(time.time()) // 60 * 60
        if isinstance(ts, bool) or not isinstance(ts, int) or not 0 <= ts <= 253402300799 or ts % 60:
            self._diagnostic("bad ts")
            return
        if options.params is not None:
            if not isinstance(options.params, Mapping) or len(options.params) > 10:
                self._diagnostic("bad params")
                return
            params = dict(options.params)
            for key, item in params.items():
                if (
                    not isinstance(key, str)
                    or not _PARAM_KEY.fullmatch(key)
                    or key.strip() != key
                    or (isinstance(item, str) and not self._valid_param_string(item))
                    or (
                        isinstance(item, (int, float))
                        and not isinstance(item, bool)
                        and not self._valid_number(item)
                    )
                    or not isinstance(item, (str, int, float, bool))
                ):
                    self._diagnostic("bad params")
                    return
        else:
            params = None
        if options.unit is not None and (
            not isinstance(options.unit, str)
            or event_type != "value"
            or not _UNIT.fullmatch(options.unit)
        ):
            self._diagnostic("bad unit")
            return
        wire_event = _WireEvent(event_type, name, ts, params, value, options.unit)
        with self._condition:
            if self._stopped or self._closing:
                return
            self._events.append(wire_event)
            queue_limit = self._options.batch_size * 10
            if len(self._events) > queue_limit:
                del self._events[: len(self._events) - queue_limit]
                self._diagnostic("oldest events dropped")
            if len(self._events) >= self._options.batch_size:
                self._condition.notify_all()

    @staticmethod
    def _valid_number(value: Any) -> bool:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        if isinstance(value, int):
            return abs(value) < 2**24
        return (
            math.isfinite(value)
            and abs(value) <= 1e12
            and (not value.is_integer() or abs(value) < 2**24)
        )

    @staticmethod
    def _valid_param_string(value: str) -> bool:
        try:
            return len(value.encode("utf-16-le")) // 2 <= 100
        except UnicodeEncodeError:
            return False

    def _send_loop(self) -> None:
        while True:
            try:
                with self._condition:
                    while self._stopped and not self._closing:
                        self._events.clear()
                        self._flush_requested = False
                        self._condition.notify_all()
                        self._condition.wait()
                    while not self._closing and not self._stopped and (
                        not self._events
                        or (
                            len(self._events) < self._options.batch_size
                            and not self._flush_requested
                        )
                    ):
                        if self._flush_requested and not self._events:
                            self._flush_requested = False
                            self._condition.notify_all()
                        self._condition.wait()
                    if self._closing and not self._events:
                        self._condition.notify_all()
                        return
                    if self._stopped or self._options.debug:
                        self._events.clear()
                        self._flush_requested = False
                        self._condition.notify_all()
                        continue
                    batch = self._make_batch()
                    self._events[: len(batch[0])] = []
                    body = batch[1]
                    self._in_flight = True
                    self._abort_send = False
                self._send_batch(body)
            except Exception:
                with self._condition:
                    if not self._in_flight and self._events:
                        self._events.pop(0)
                self._diagnostic("batch dropped")
            finally:
                with self._condition:
                    self._in_flight = False
                    if self._stopped:
                        self._events.clear()
                    if self._flush_requested and not self._events:
                        self._flush_requested = False
                    self._condition.notify_all()

    def _make_batch(self) -> tuple[list[_WireEvent], str]:
        selected = self._events[: self._options.batch_size]
        while selected:
            body = self._payload(selected)
            if len(body.encode("utf-8")) <= _MAX_BATCH_BYTES:
                return selected, body
            selected = selected[:-1]
        self._events.pop(0)
        self._diagnostic("event exceeds batch limit")
        return [], ""

    def _payload(self, events: list[_WireEvent]) -> str:
        envelope = {
            "v": 1,
            "appId": self._options.app_id,
            "env": self._options.environment,
            "sdk": {"name": "periscopiq-python", "version": VERSION},
            "privacyMode": "zero_id",
            "context": {
                "platform": "server",
                "osMajor": self._options.os_major,
                "deviceClass": self._options.device_class,
                "appVersion": self._options.app_version,
                "locale": self._locale,
            },
            "events": [item.as_dict() for item in events],
        }
        return json.dumps(envelope, separators=(",", ":"), ensure_ascii=False, allow_nan=False)

    def _post(self, body: str, idempotency_key: str) -> tuple[int, Mapping[str, str]]:
        request = urllib.request.Request(
            self._options.endpoint,
            data=body.encode("utf-8"),
            headers={
                "Authorization": f"Bearer {self._options.ingest_key}",
                "Content-Type": "application/json",
                "Idempotency-Key": idempotency_key,
            },
            method="POST",
        )
        try:
            with _HTTP_OPENER.open(request, timeout=10) as response:
                return response.status, response.headers
        except urllib.error.HTTPError as error:
            try:
                return error.code, error.headers
            finally:
                error.close()

    def _send_batch(self, body: str) -> None:
        idempotency_key = str(uuid.uuid4())
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            with self._condition:
                if self._stopped or self._abort_send:
                    return
            try:
                status, headers = self._post(body, idempotency_key)
            except (urllib.error.URLError, OSError, TimeoutError):
                if attempt < _MAX_ATTEMPTS:
                    self._sleep(self._retry_delay(attempt))
                    continue
                self._diagnostic("batch dropped")
                return
            if status == 202:
                return
            if status == 401:
                with self._condition:
                    self._stopped = True
                    self._events.clear()
                self._diagnostic("bad key")
                return
            if attempt < _MAX_ATTEMPTS and (status == 429 or status >= 500):
                delay = self._retry_after(headers) if status == 429 else None
                self._sleep(delay if delay is not None else self._retry_delay(attempt))
                continue
            self._diagnostic("batch dropped")
            return

    @staticmethod
    def _retry_delay(attempt: int) -> float:
        return random.uniform(0, min(0.5 * 2 ** (attempt - 1), 30))

    @staticmethod
    def _sleep(delay: float) -> None:
        time.sleep(delay)

    @staticmethod
    def _retry_after(headers: Mapping[str, str]) -> float | None:
        value = next((v for k, v in headers.items() if k.lower() == "retry-after"), None)
        if value is None:
            return None
        try:
            seconds = float(value)
            return min(seconds, _MAX_RETRY_AFTER) if math.isfinite(seconds) and seconds >= 0 else None
        except ValueError:
            try:
                parsed = email.utils.parsedate_to_datetime(value)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                return min(
                    max(0.0, (parsed - datetime.now(timezone.utc)).total_seconds()),
                    _MAX_RETRY_AFTER,
                )
            except (TypeError, ValueError, OverflowError):
                return None

    def _diagnostic(self, message: str) -> None:
        if self._options.debug:
            try:
                print(f"[PeriscopIQ] {message}")
            except (OSError, ValueError):
                pass


def create_client(**options: Any) -> Client:
    """Create one SDK client for a server application instance."""
    return Client(**options)


configure = create_client
