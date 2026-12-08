"""NextIoT for Python: a Linux computer (a Raspberry Pi, a gateway, a PC)
as a NextIoT device.

    import nextiot

    device = nextiot.Device(
        server="https://iot.example.org/api/v1",
        device_id="pi-001",
        device_secret="DEVICE_SECRET",
        state_dir="/var/lib/nextiot",
    )
    device.start()
    while True:
        device.add("temperature", 23.5, "C")
        device.send()
        time.sleep(30)

The library works in its own thread: it sends the outbox and waits for
NextIoT's receipt of every batch, heartbeats, sends logs, fetches and runs
commands and keeps MQTT connected. Every method may be called from any
thread. Only Python's standard library is used.
"""

from __future__ import annotations

import email.utils
import json
import logging
import os
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Optional

from . import protocol
from .mqtt import MqttClient, room

__version__ = "0.6.0"

LEVELS = ("debug", "info", "warn", "error")
SAMPLES_PER_REQUEST = 20
SAMPLES_PER_MESSAGE = 10
QUEUE_RETRY_S = 30.0
RECEIPT_WAIT_S = 1.5
LOG_FLUSH_S = 10.0
LOG_LINES = 30
ACK_RETRY_S = 5.0
CATALOG_RETRY_S = 60.0
REMEMBERED = 16
CLOCK_DRIFT_S = 2
HTTP_TIMEOUT_S = 15
MOST_RESPONSE_BYTES = 32 * 1024
SAVE_ERROR = "Could not save the outbox to disk"

_console = logging.getLogger("nextiot")
_UNREADABLE = object()


class CommandFailed(Exception):
    """Raise in a command handler to answer "error" with this message."""


@dataclass
class Response:
    status: int
    body: bytes = b""
    error: str = ""


class Command:
    """A command from the console or a dashboard."""

    def __init__(self, id: str, name: str, value: Any) -> None:
        self.id = id
        self.name = name
        self.value = value  # as JSON gave it: bool, number, str, dict, list or None
        self.failure = ""

    @property
    def value_json(self) -> str:
        return protocol.compact(self.value)

    def as_bool(self) -> bool:
        return protocol.as_bool(self.value)

    def as_number(self) -> float:
        return protocol.as_number(self.value)

    def as_string(self) -> str:
        return protocol.value_text(self.value)

    def fail(self, reason: str) -> bool:
        """`return command.fail("why")` answers "error" with the reason."""
        self.failure = reason
        return False

    def __repr__(self) -> str:
        return f"Command({self.name!r}, {self.value!r}, id={self.id!r})"


@dataclass
class _Output:
    key: str
    drive: Callable[[bool], Any]
    restore: bool
    state: bool = False


class _LogHandler(logging.Handler):
    def __init__(self, device: "Device", level: int) -> None:
        super().__init__(level)
        self.device = device

    def emit(self, record: logging.LogRecord) -> None:
        if record.name.split(".")[0] == "nextiot":  # the library's own console lines
            return
        try:
            message = self.format(record)
        except Exception:
            self.handleError(record)
            return
        if record.levelno >= logging.ERROR:
            level = "error"
        elif record.levelno >= logging.WARNING:
            level = "warn"
        elif record.levelno >= logging.INFO:
            level = "info"
        else:
            level = "debug"
        self.device.log(level, message, console=False)


class Device:
    def __init__(
        self,
        server: str,
        device_id: str,
        device_secret: str,
        *,
        ca_file: Optional[str] = None,
        state_dir: Optional[str] = None,
        heartbeat_interval: float = 60,
        queue_size: int = 1000,
        command_poll_interval: float = 5,
        allow_remote_restart: bool = False,
        log_to_console: bool = True,
        mqtt_host: Optional[str] = None,
        mqtt_port: int = 8883,
        mqtt_tls: Optional[bool] = None,
        mqtt_ca_file: Optional[str] = None,
        mqtt_topic_prefix: str = "nextiot/devices",
        mqtt_http_fallback: bool = False,
    ) -> None:
        """
        server         "https://iot.example.org/api/v1"
        device_id      Devices > the device > Credentials
        ca_file        the CA that signed the server's certificate (PEM file);
                       None: the computer's own CAs (public CAs). https is
                       always verified.
        state_dir      where the outbox, settings from the console and the
                       outputs' state are kept across restarts (a folder);
                       None: in memory only.
        heartbeat_interval   seconds; 0: no heartbeat
        queue_size     readings kept while NextIoT cannot be reached
        mqtt_host      a broker host turns MQTT on for data and commands
        mqtt_port      8883 (TLS); 1883 is not encrypted
        mqtt_tls       None: TLS on every port but 1883
        mqtt_ca_file   None: the same as ca_file
        mqtt_http_fallback   while the broker cannot be reached, send and
                       fetch over HTTP(S); off: the outbox waits for MQTT
        """
        if not server or not device_id or not device_secret:
            raise ValueError("server, device_id and device_secret are all needed")
        if not server.startswith(("https://", "http://")):
            raise ValueError("server starts with https:// (or http:// on a trusted network)")
        self.server = server.rstrip("/")
        self.device_id = device_id
        self._secret = device_secret
        self.ca_file = ca_file
        self.state_dir = state_dir
        self.heartbeat_interval = heartbeat_interval
        self.queue_size = max(1, int(queue_size))
        self.command_poll_interval = command_poll_interval or 5
        self.allow_remote_restart = allow_remote_restart
        self.log_to_console = log_to_console
        self.mqtt_host = mqtt_host
        self.mqtt_port = mqtt_port or 8883
        self.mqtt_tls = self.mqtt_port != 1883 if mqtt_tls is None else bool(mqtt_tls)
        self.mqtt_ca_file = mqtt_ca_file if mqtt_ca_file is not None else ca_file
        self.mqtt_prefix = mqtt_topic_prefix.strip("/") or "nextiot/devices"
        self.mqtt_http_fallback = mqtt_http_fallback

        self._lock = threading.RLock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._idle = threading.Condition(self._lock)
        self._thread: Optional[threading.Thread] = None
        self._started = False
        self._tls = self._tls_context(ca_file) if self.server.startswith("https://") else None

        # Data
        self._current: dict[str, Any] = {}
        self._current_units: dict[str, str] = {}
        self._current_at = 0.0
        self._units: dict[str, str] = {}
        self._queue: list[dict] = []
        self._pending_payload = ""
        self._pending_batch = ""
        self._pending_count = 0
        self._pending_sent_at = 0.0
        self._batch_sequence = 0
        self._dropped = 0
        self._queue_error = ""
        self._last_error = ""
        self._last_status = 0
        self._last_transport = ""
        self._flush_wanted = False
        self._retry_queue = False
        self._last_queue_retry = 0.0
        self._last_heartbeat = 0.0
        self._clock_offset = 0.0

        # Logs
        self._logs: list[tuple[str, float, str]] = []
        self._last_log_flush = 0.0

        # Commands
        self._handlers: dict[str, tuple[Callable[[Command], Any], str]] = {}
        self._outputs: dict[str, _Output] = {}
        self._config_handler: Optional[Callable[[str, Any], Any]] = None
        self._state_reporter: Optional[Callable[["Device"], Any]] = None
        self._seen: list[tuple[str, bool, str]] = []
        self._pending_acks: list[tuple[str, bool, str]] = []
        self._inbox: list[bytes] = []
        self._last_poll = 0.0
        self._last_ack_retry = 0.0
        self._catalog_sent = False
        self._last_catalog_attempt = 0.0
        self._states_reported = False
        self._config_memory: dict = {}

        self._mqtt: Optional[MqttClient] = None

    # ------------------------------------------------------------------
    # Life
    # ------------------------------------------------------------------

    def start(self) -> "Device":
        """Starts the library's thread. The outbox kept in state_dir is read first."""
        with self._lock:
            if self._started:
                raise RuntimeError("already started")
            if self.state_dir:
                os.makedirs(self.state_dir, exist_ok=True)
            self._restore_queue()
            for output in self._outputs.values():
                output.state = output.restore and self._stored_outputs().get(output.key) is True
            self._started = True
        for output in list(self._outputs.values()):
            self._drive(output)
        if self.mqtt_host:
            self._mqtt = MqttClient(
                self.mqtt_host,
                self.mqtt_port,
                client_id=self.device_id,
                username=self.device_id,
                password=self._secret,
                topics=[self._topic("commands"), self._topic("telemetry/ack")],
                tls=self._tls_context(self.mqtt_ca_file) if self.mqtt_tls else None,
                on_message=self._on_mqtt_message,
                on_connected=self._on_mqtt_connected,
                on_error=self._on_mqtt_error,
            )
            self._mqtt.start()
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="nextiot", daemon=True)
        self._thread.start()
        return self

    def stop(self, timeout: float = 5.0) -> None:
        """Sends what it can within `timeout`, keeps the rest and stops."""
        if not self._started:
            return
        self.flush(timeout)
        self._flush_logs(force=True)
        self._stop.set()
        self._wake.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=HTTP_TIMEOUT_S + 1)
        if self._mqtt is not None:
            self._mqtt.stop()
            self._mqtt = None
        with self._lock:
            self._stamp_current()
            self._save_queue()
            self._started = False

    def __enter__(self) -> "Device":
        return self.start()

    def __exit__(self, *exc: Any) -> None:
        self.stop()

    # ------------------------------------------------------------------
    # Data
    # ------------------------------------------------------------------

    def add(self, key: str, value: Any, unit: Optional[str] = None) -> None:
        """Queue a value (a number, a bool or a string), stamped now; send()
        puts everything added into the outbox. `unit` is optional: a
        different unit of the same quantity is converted by NextIoT."""
        if not key:
            raise ValueError("a reading needs a key")
        value = protocol.check_value(value)
        with self._lock:
            if not self._current:
                self._current_at = self._now()
            self._current[key] = value
            if unit:
                self._current_units[key] = unit

    def add_at(self, key: str, value: Any, measured_at: Any, unit: Optional[str] = None) -> None:
        """A value measured at `measured_at` (seconds since 1970 or a datetime):
        readings taken offline keep their real time. Goes into the outbox at once."""
        if not key:
            raise ValueError("a reading needs a key")
        value = protocol.check_value(value)
        at = protocol.seconds_of(measured_at)
        with self._lock:
            unit = unit or self._units.get(key, "")
            self._queue.append(protocol.sample(protocol.timestamp(at), {key: value}, {key: unit}))
            self._trim_queue()
            self._save_queue()

    def set_unit(self, key: str, unit: Optional[str]) -> None:
        """The unit every reading of `key` is in."""
        with self._lock:
            if unit:
                self._units[key] = unit
            else:
                self._units.pop(key, None)

    def send(self) -> bool:
        """Puts what was added into the outbox; the library's thread sends it.
        False when there is nothing to send."""
        with self._lock:
            self._stamp_current()
            if not self._queued():
                return False
            self._flush_wanted = True
        self._wake.set()
        return True

    def flush(self, timeout: float = 30.0) -> bool:
        """Waits until NextIoT confirmed everything in the outbox. False: it
        stays in the outbox."""
        self.send()
        deadline = time.monotonic() + timeout
        with self._idle:
            while self._queued():
                left = deadline - time.monotonic()
                if left <= 0 or not self._started:
                    return False
                self._idle.wait(min(left, 0.25))
        return True

    def heartbeat(self) -> None:
        self.add("heartbeat", True)
        self.send()

    def discard_queued(self) -> None:
        """Drops everything waiting in the outbox (counted as dropped)."""
        with self._lock:
            self._dropped += self._queued()
            self._current.clear()
            self._current_units.clear()
            self._queue.clear()
            self._clear_pending()
            self._retry_queue = False
            self._save_queue()

    def status(self) -> dict:
        with self._lock:
            return {
                "started": self._started,
                "queued": self._queued(),
                "dropped": self._dropped,
                "last_status": self._last_status,
                "last_error": self._last_error,
                "transport": self._last_transport,
                "mqtt_connected": bool(self._mqtt and self._mqtt.connected),
            }

    # ------------------------------------------------------------------
    # Logs
    # ------------------------------------------------------------------

    def log(self, level: str, message: str, *, console: bool = True) -> None:
        """A line on the device's Logs tab: "debug", "info", "warn" or "error"."""
        level = level if level in LEVELS else ("warn" if level == "warning" else "info")
        message = str(message)
        if console and self.log_to_console:
            _console.log(
                {"debug": logging.DEBUG, "info": logging.INFO, "warn": logging.WARNING, "error": logging.ERROR}[level],
                "%s",
                message,
            )
        # NextIoT refuses an empty line; a long one is cut where NextIoT cuts it.
        if not message:
            return
        with self._lock:
            self._logs.append((level, self._now(), protocol.log_length(message)))
            del self._logs[:-LOG_LINES]
            if level == "error":
                self._last_log_flush = 0.0  # sent at once, from the library's thread
        if level == "error":
            self._wake.set()

    def debug(self, message: str) -> None:
        self.log("debug", message)

    def info(self, message: str) -> None:
        self.log("info", message)

    def warning(self, message: str) -> None:
        self.log("warn", message)

    def error(self, message: str) -> None:
        self.log("error", message)

    def log_handler(self, level: int = logging.INFO) -> logging.Handler:
        """A logging.Handler that sends your program's log records to the Logs tab:
        logging.getLogger().addHandler(device.log_handler())"""
        return _LogHandler(self, level)

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    def on_command(self, name: str, handler: Optional[Callable[[Command], Any]] = None, description: str = ""):
        """Runs `handler(command)` for the command `name`. It worked unless it
        returns False (command.fail("why")) or raises. Usable as a decorator:

            @device.on_command("set_speed", description="Fan speed, 0-100")
            def set_speed(command):
                fan.speed = command.as_number()
        """
        if not name:
            raise ValueError("a command needs a name")

        def register(function: Callable[[Command], Any]) -> Callable[[Command], Any]:
            with self._lock:
                self._handlers[name] = (function, description)
                self._catalog_sent = False
            return function

        return register(handler) if handler is not None else register

    def bind_output(self, key: str, drive: Callable[[bool], Any], restore: bool = True) -> None:
        """An on/off output: a dashboard switch sends set_<key> (true, false,
        "toggle"), `drive(on)` sets the hardware and the state is reported
        back as `key`. With `restore` the last state is set again on start."""
        if not key:
            raise ValueError("an output needs a key")
        with self._lock:
            self._outputs[key] = _Output(key, drive, restore)
            self._catalog_sent = False

    def output_state(self, key: str) -> bool:
        with self._lock:
            output = self._outputs.get(key)
            return bool(output and output.state)

    def set_output(self, key: str, on: bool) -> None:
        """Sets an output from the program; the new state is reported."""
        self._set_output(key, on, report=True)

    def on_config(self, handler: Callable[[str, Any], Any]) -> Callable[[str, Any], Any]:
        """`handler(key, value)` for every value set_config saves."""
        with self._lock:
            self._config_handler = handler
        return handler

    def config(self, key: str, default: Any = None) -> Any:
        """A value set_config saved ({"key": value} from the console)."""
        return self._stored_config().get(key, default)

    def on_report_state(self, reporter: Callable[["Device"], Any]) -> Callable[["Device"], Any]:
        """`reporter(device)` adds values whenever the state is reported."""
        with self._lock:
            self._state_reporter = reporter
        return reporter

    def report_state(self) -> None:
        with self._lock:
            outputs = list(self._outputs.values())
            reporter = self._state_reporter
        for output in outputs:
            self.add(output.key, output.state)
        if reporter is not None:
            reporter(self)
        self.send()

    # ------------------------------------------------------------------
    # The library's thread
    # ------------------------------------------------------------------

    def _run(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(0.5)
            self._wake.clear()
            if self._stop.is_set():
                break
            try:
                self._pass()
            except Exception as exc:  # never let the thread die
                with self._lock:
                    self._last_error = f"Internal error: {exc!r}"
                _console.exception("nextiot pass failed")
                self._stop.wait(1)

    def _pass(self) -> None:
        self._control_online()
        now = time.monotonic()
        if self.heartbeat_interval and (not self._last_heartbeat or now - self._last_heartbeat >= self.heartbeat_interval):
            # Stamped first, so an unreachable server is tried again at the
            # next interval rather than on every pass.
            self._last_heartbeat = now
            self.heartbeat()
        with self._lock:
            wanted, self._flush_wanted = self._flush_wanted, False
            retry = self._retry_queue and now - self._last_queue_retry >= QUEUE_RETRY_S
        if wanted or retry:
            self._last_queue_retry = time.monotonic()
            self._flush_queue()
        self._flush_logs(force=False)

    # -- HTTP --------------------------------------------------------------

    @staticmethod
    def _tls_context(ca_file: Optional[str]) -> ssl.SSLContext:
        context = ssl.create_default_context(cafile=ca_file)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        return context

    def _http(self, path: str, body: Optional[str]) -> Response:
        # No body: a GET (/device-commands); NextIoT answers 405 to a POST there.
        data = None if body is None else body.encode("utf-8")
        request = urllib.request.Request(self.server + path, method="GET" if data is None else "POST", data=data)
        request.add_header("X-NextIoT-Device-Id", self.device_id)
        request.add_header("X-NextIoT-Device-Secret", self._secret)
        request.add_header("User-Agent", f"nextiot-python/{__version__}")
        if data is not None:
            request.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT_S, context=self._tls) as answer:
                data = answer.read(MOST_RESPONSE_BYTES + 1)
                self._take_server_time(answer.headers.get("Date"))
                if len(data) > MOST_RESPONSE_BYTES:
                    return Response(answer.status, b"", "The server's answer is too long")
                return Response(answer.status, data)
        except urllib.error.HTTPError as exc:
            self._take_server_time(exc.headers.get("Date") if exc.headers else None)
            try:
                data = exc.read(MOST_RESPONSE_BYTES)
            except OSError:
                data = b""
            return Response(exc.code, data)
        except (urllib.error.URLError, OSError, ValueError) as exc:
            reason = getattr(exc, "reason", exc)
            return Response(-1, b"", f"Could not reach the server ({reason})")

    def _post(self, path: str, body: Optional[str] = None) -> Response:
        response = self._http(path, body)
        with self._lock:
            self._last_status = response.status
            if 200 <= response.status < 300:
                if not self._queue_error:
                    self._last_error = ""
            elif response.status == 401:
                self._last_error = "NextIoT refused the device ID or secret"
            elif response.status == 429:
                self._last_error = "Sending too often: NextIoT asked to slow down"
            elif response.status < 0:
                self._last_error = response.error
            else:
                self._last_error = f"NextIoT answered {response.status}"
        return response

    def _take_server_time(self, date: Optional[str]) -> None:
        # The computer's clock is kept by the system (NTP); a clock that is
        # off, or not set yet, is corrected for the readings only.
        if not date:
            return
        try:
            server = email.utils.parsedate_to_datetime(date).timestamp()
        except (TypeError, ValueError):
            return
        if abs(self._now() - server) >= CLOCK_DRIFT_S:
            self._clock_offset = server - time.time()

    def _now(self) -> float:
        return time.time() + self._clock_offset

    # -- the outbox ----------------------------------------------------------

    def _queued(self) -> int:
        return len(self._queue) + self._pending_count + (1 if self._current else 0)

    def _stamp_current(self) -> None:
        if not self._current:
            return
        # A unit given with the value wins over the one set for the key.
        units = {key: self._current_units.get(key) or self._units.get(key, "") for key in self._current}
        self._queue.append(protocol.sample(protocol.timestamp(self._current_at or self._now()), self._current, units))
        self._current = {}
        self._current_units = {}
        self._current_at = 0.0
        self._trim_queue()
        self._save_queue()

    def _trim_queue(self) -> None:
        while self._queue and len(self._queue) + self._pending_count > self.queue_size:
            self._queue.pop(0)  # never a batch waiting for its receipt
            self._dropped += 1
            self._queue_error = "Outbox full: oldest unsent reading dropped"
            self._last_error = self._queue_error

    def _path(self, name: str) -> Optional[str]:
        return os.path.join(self.state_dir, name) if self.state_dir else None

    def _write_json(self, name: str, value: Any) -> bool:
        path = self._path(name)
        if path is None:
            return True
        # Replaced whole or not at all.
        temporary = f"{path}.tmp"
        try:
            with open(temporary, "w", encoding="utf-8") as handle:
                json.dump(value, handle, ensure_ascii=False, separators=(",", ":"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
            return True
        except OSError:
            return False

    def _read_json(self, name: str) -> Any:
        path = self._path(name)
        if path is None or not os.path.exists(path):
            return None
        try:
            with open(path, encoding="utf-8") as handle:
                return json.load(handle)
        except (OSError, ValueError):
            return _UNREADABLE

    def _save_queue(self) -> bool:
        if not self.state_dir or not self._started:
            return True
        saved = self._write_json(
            "outbox.json",
            {
                "device": self.device_id,
                "queue": self._queue,
                "pending": self._pending_payload,
                "count": self._pending_count,
                "batch": self._pending_batch,
                "dropped": self._dropped,
            },
        )
        if not saved:
            self._queue_error = SAVE_ERROR
            self._last_error = SAVE_ERROR
        elif self._queue_error == SAVE_ERROR:
            self._queue_error = ""
        return saved

    def _restore_queue(self) -> None:
        doc = self._read_json("outbox.json")
        if doc is None:
            return
        if not isinstance(doc, dict):
            self._queue_error = "Stored outbox is unreadable"
            return
        if doc.get("device") != self.device_id:
            self._queue_error = "Outbox belongs to another device identity"
            return
        # Readings added before start() go after the ones kept.
        self._queue = [entry for entry in doc.get("queue") or [] if isinstance(entry, dict)] + self._queue
        pending, batch, count = doc.get("pending"), doc.get("batch"), doc.get("count")
        if isinstance(count, int) and count >= 1 and isinstance(pending, str) and isinstance(batch, str):
            # The batch must still be what its count says, or it is not sent.
            try:
                payload = json.loads(pending)
            except ValueError:
                payload = None
            if (
                isinstance(payload, dict)
                and payload.get("batch_id") == batch
                and isinstance(payload.get("samples"), list)
                and len(payload["samples"]) == count
            ):
                self._pending_payload, self._pending_batch, self._pending_count = pending, batch, count
            else:
                self._queue_error = "Stored pending batch is unreadable"
        if isinstance(doc.get("dropped"), int):
            self._dropped = doc["dropped"]
        self._retry_queue = self._queued() > 0
        self._flush_wanted = self._retry_queue
        self._trim_queue()

    def _clear_pending(self) -> None:
        self._pending_payload = ""
        self._pending_batch = ""
        self._pending_count = 0
        self._pending_sent_at = 0.0

    def _accept_pending(self, transport: str) -> None:
        self._last_transport = transport
        self._clear_pending()
        self._retry_queue = bool(self._queue)
        self._queue_error = ""
        self._last_error = ""
        self._save_queue()
        self._idle.notify_all()

    def _refuse_pending(self) -> None:
        # NextIoT keeps the batch under Telemetry > Problems; sending it again
        # would bring the same answer and hold back everything after it.
        self._dropped += self._pending_count
        self._queue_error = (
            f"NextIoT refused batch {self._pending_batch} (see Telemetry > Problems); its readings are dropped"
        )
        self._last_error = self._queue_error
        self._clear_pending()
        self._retry_queue = bool(self._queue)
        self._save_queue()
        self._idle.notify_all()

    def _mqtt_connected(self) -> bool:
        return bool(self._mqtt and self._mqtt.connected)

    def _flush_queue(self) -> bool:
        """Sends what the outbox holds. True when NextIoT confirmed all of it."""
        with self._lock:
            self._stamp_current()
        over_mqtt = self._mqtt_connected()
        space = room(self._topic("telemetry")) if over_mqtt else 0
        with self._lock:
            # Finish an HTTP-sized batch over HTTP rather than wedge it in the
            # smaller MQTT message.
            if over_mqtt and self._pending_count and len(self._pending_payload.encode()) > space and self.mqtt_http_fallback:
                over_mqtt = False
            if self._mqtt is not None and not over_mqtt and not self.mqtt_http_fallback:
                why = self._mqtt.error
                self._last_error = why or "MQTT disconnected; the outbox waits for it"
                self._retry_queue = True
                return False
        per_message = SAMPLES_PER_MESSAGE if over_mqtt else SAMPLES_PER_REQUEST
        while True:
            with self._lock:
                if not self._pending_count and not self._queue:
                    break
                if not self._pending_count:
                    self._batch_sequence += 1
                    self._pending_batch = protocol.new_batch_id(self.device_id, self._batch_sequence)
                    head = '{"batch_id":' + protocol.compact(self._pending_batch) + ',"samples":['
                    size = len(head.encode()) + 2
                    texts: list[str] = []
                    for entry in self._queue[:per_message]:
                        text = protocol.compact(entry)
                        grow = len(text.encode()) + (1 if texts else 0)
                        if over_mqtt and size + grow > space:
                            break
                        size += grow
                        texts.append(text)
                    if not texts:
                        self._queue.pop(0)
                        self._dropped += 1
                        self._pending_batch = ""
                        self._queue_error = "A reading is larger than an MQTT message; dropped"
                        self._last_error = self._queue_error
                        self._retry_queue = bool(self._queue)
                        self._save_queue()
                        return False
                    self._pending_payload = head + ",".join(texts) + "]}"
                    self._pending_count = len(texts)
                    del self._queue[: len(texts)]
                    if not self._save_queue():
                        return False
                if over_mqtt and self._pending_sent_at and time.monotonic() - self._pending_sent_at < QUEUE_RETRY_S:
                    self._last_error = self._queue_error or "Waiting for NextIoT's MQTT receipt"
                    return False
                payload, batch = self._pending_payload, self._pending_batch

            if over_mqtt:
                assert self._mqtt is not None
                if self._mqtt.publish(self._topic("telemetry"), payload):
                    with self._lock:
                        self._pending_sent_at = time.monotonic()
                        self._last_error = self._queue_error or "Waiting for NextIoT's MQTT receipt"
                    # The receipt arrives on the MQTT thread.
                    deadline = time.monotonic() + RECEIPT_WAIT_S
                    with self._idle:
                        while self._pending_batch == batch and self._mqtt_connected():
                            left = deadline - time.monotonic()
                            if left <= 0:
                                break
                            self._idle.wait(left)
                        if self._pending_batch != batch:
                            continue
                else:
                    with self._lock:
                        self._last_error = self._mqtt.error or "MQTT publish failed; the batch is kept"
                with self._lock:
                    self._retry_queue = True
                    self._last_queue_retry = time.monotonic()
                return False

            response = self._post("/telemetry/ingest/http", payload)
            verdict = protocol.read_receipt(response.body, batch) if 200 <= response.status < 300 else None
            with self._lock:
                if self._pending_batch != batch:
                    continue  # settled meanwhile (MQTT came back)
                if verdict == protocol.REFUSED:
                    self._refuse_pending()
                    continue  # the readings after it go now
                if verdict != protocol.DELIVERED:
                    if 200 <= response.status < 300:
                        self._queue_error = "NextIoT did not confirm the batch; it is kept"
                    else:
                        self._queue_error = self._last_error
                    self._last_error = self._queue_error
                    self._retry_queue = True
                    self._last_queue_retry = time.monotonic()
                    return False
                self._accept_pending("https" if self.server.startswith("https://") else "http")
        with self._lock:
            self._retry_queue = False
            if not self._queue_error:
                self._last_error = ""
            self._idle.notify_all()
        return True

    # -- logs ----------------------------------------------------------------

    def _flush_logs(self, force: bool) -> None:
        with self._lock:
            if not self._logs:
                return
            urgent = self._logs[-1][0] == "error"
            if not force and not urgent and self._last_log_flush and time.monotonic() - self._last_log_flush < LOG_FLUSH_S:
                return
            entries = []
            for level, at, message in self._logs:
                entry = {"level": level, "message": message}
                stamp = protocol.timestamp(at)
                if stamp:
                    entry["at"] = stamp
                entries.append(entry)
            sent = len(self._logs)
        self._last_log_flush = time.monotonic()
        response = self._post("/device-logs", protocol.compact({"entries": entries}))
        if 200 <= response.status < 300 or protocol.refused_for_good(response.status):
            # Only what was sent: a line logged meanwhile goes next time. A batch
            # refused for good goes too, or it would hold back every log after.
            with self._lock:
                del self._logs[: min(sent, len(self._logs))]

    # -- MQTT ----------------------------------------------------------------

    def _topic(self, suffix: str) -> str:
        return f"{self.mqtt_prefix}/{self.device_id}/{suffix}"

    def _on_mqtt_message(self, topic: str, payload: bytes) -> None:
        if topic == self._topic("telemetry/ack"):
            with self._lock:
                if not self._pending_count:
                    return
                verdict = protocol.read_receipt(payload, self._pending_batch)
                if verdict == protocol.DELIVERED:
                    self._accept_pending("mqtt")
                elif verdict == protocol.REFUSED:
                    self._refuse_pending()
        elif topic == self._topic("commands"):
            # Run in the library's thread, not the MQTT thread: a handler may send.
            with self._lock:
                self._inbox.append(payload)
                del self._inbox[:-REMEMBERED]
            self._wake.set()

    def _on_mqtt_error(self, text: str) -> None:
        with self._lock:
            self._last_error = text

    def _on_mqtt_connected(self) -> None:
        # A batch waiting for its receipt goes again.
        with self._lock:
            self._pending_sent_at = 0.0
            self._flush_wanted = self._queued() > 0
        self._wake.set()

    # -- commands --------------------------------------------------------------

    def _control_online(self) -> None:
        now = time.monotonic()
        polling = self._mqtt is None or (self.mqtt_http_fallback and not self._mqtt_connected())
        if polling and (not self._last_poll or now - self._last_poll >= self.command_poll_interval):
            self._last_poll = now
            self._poll()
        self._retry_acks()
        while True:
            with self._lock:
                if not self._inbox:
                    break
                payload = self._inbox.pop(0)
            self._run_command(payload)
        if not self._catalog_sent and (
            not self._last_catalog_attempt or time.monotonic() - self._last_catalog_attempt >= CATALOG_RETRY_S
        ):
            self._last_catalog_attempt = time.monotonic()
            self._catalog_sent = self._send_catalog()
        if not self._states_reported and self._outputs:
            # So a dashboard shows what the outputs are after a restart.
            self._states_reported = True
            self.report_state()

    def _poll(self) -> None:
        response = self._post("/device-commands")
        if response.status != 200:
            return
        try:
            commands = json.loads(response.body).get("commands") or []
        except (ValueError, AttributeError):
            return
        for command in commands:
            self._run_command(command)

    def _catalog(self) -> dict:
        commands = []
        with self._lock:
            for name, (_, description) in self._handlers.items():
                commands.append({"name": name, "kind": "custom", **({"description": description} if description else {})})
            for key in self._outputs:
                commands.append(
                    {
                        "name": f"set_{key}",
                        "kind": "output",
                        "value": "bool",
                        "description": f'Turns "{key}" on or off (true, false, "toggle"); reports it back',
                    }
                )
        commands.append({"name": "report_state", "kind": "builtin", "description": "Reports the outputs' state now"})
        commands.append(
            {"name": "set_config", "kind": "builtin", "description": 'Saves settings on the device: {"key": value}'}
        )
        if self.allow_remote_restart:
            commands.append({"name": "restart", "kind": "builtin", "description": "Restarts the program"})
        # Which CA it verifies with, so the console can tell.
        trust = {"server": "http" if self.server.startswith("http://") else self._trust_of(self.ca_file)}
        if self._mqtt is not None and self.mqtt_tls:
            trust["mqtt"] = self._trust_of(self.mqtt_ca_file)
        return {"commands": commands, "trust": trust}

    @staticmethod
    def _trust_of(ca_file: Optional[str]) -> str:
        if not ca_file:
            return "bundle"
        try:
            with open(ca_file, encoding="utf-8") as handle:
                return protocol.pem_fingerprint(handle.read())
        except OSError:
            return "bundle"

    def _send_catalog(self) -> bool:
        response = self._post("/device-commands/catalog", protocol.compact(self._catalog()))
        return 200 <= response.status < 300

    def _remember(self, command_id: str, ok: bool, message: str) -> None:
        with self._lock:
            if not any(entry[0] == command_id for entry in self._seen):
                self._seen.append((command_id, ok, message))
                del self._seen[:-REMEMBERED]
            if any(entry[0] == command_id for entry in self._pending_acks):
                return
            self._pending_acks.append((command_id, ok, message))
            del self._pending_acks[:-REMEMBERED]
            self._last_ack_retry = 0.0
        self._retry_acks()

    def _retry_acks(self) -> None:
        with self._lock:
            if not self._pending_acks or (
                self._last_ack_retry and time.monotonic() - self._last_ack_retry < ACK_RETRY_S
            ):
                return
            self._last_ack_retry = time.monotonic()
            command_id, ok, message = self._pending_acks[0]
        body = {"id": command_id, "status": "ok" if ok else "error"}
        if message:
            body["message"] = message
        text = protocol.compact(body)
        if self._mqtt_connected():
            self._mqtt.publish(self._topic("commands/ack"), text)  # type: ignore[union-attr]
        # A QoS-0 MQTT write cannot prove NextIoT saved it: HTTP says so.
        status = self._post(f"/device-commands/{urllib.parse.quote(command_id, safe='')}/ack", text).status
        if 200 <= status < 300 or protocol.refused_for_good(status):
            # A 4xx other than those will never be taken (the command is gone):
            # dropped, or it would hold back every answer after it.
            with self._lock:
                if self._pending_acks and self._pending_acks[0][0] == command_id:
                    self._pending_acks.pop(0)

    def _run_command(self, raw: Any) -> None:
        if isinstance(raw, (bytes, str)):
            try:
                raw = json.loads(raw)
            except ValueError:
                return
        if not isinstance(raw, dict):
            return
        command_id, name = raw.get("id"), raw.get("name")
        if not isinstance(command_id, str) or not isinstance(name, str) or not command_id or not name:
            return
        with self._lock:
            earlier = next((entry for entry in self._seen if entry[0] == command_id), None)
        if earlier is not None:
            # Delivered twice: the same answer again, not a second run.
            self._remember(*earlier)
            return
        expires = raw.get("expires_at")
        now = self._now()
        if isinstance(expires, (int, float)) and not isinstance(expires, bool) and expires > 0:
            if protocol.clock_is_set(now) and now > expires:
                self._remember(command_id, False, "Arrived after it expired")
                return
        command = Command(command_id, name, raw.get("value"))
        answered = {"done": False}
        ok = False
        with self._lock:
            entry = self._handlers.get(name)
        try:
            if entry is not None:
                result = entry[0](command)
                ok = result is not False
            elif self._handle_output(command):
                ok = True
            elif self._builtin(command, answered):
                ok = not command.failure
            else:
                command.failure = f'This device has no command "{name}"'
        except Exception as exc:
            ok = False
            command.failure = str(exc) or type(exc).__name__
        if answered["done"]:
            return
        self._remember(command_id, ok, "" if ok else command.failure)
        if answered.get("restart"):
            self._restart()

    def _handle_output(self, command: Command) -> bool:
        with self._lock:
            output = next(
                (item for item in self._outputs.values() if command.name in (item.key, f"set_{item.key}")), None
            )
            if output is None:
                return False
            state = output.state
        toggle = isinstance(command.value, str) and command.value.strip().lower() == "toggle"
        self._set_output(output.key, (not state) if toggle else command.as_bool(), report=True)
        return True

    def _set_output(self, key: str, on: bool, report: bool) -> None:
        with self._lock:
            output = self._outputs.get(key)
            if output is None:
                raise KeyError(f"no output {key!r}")
            output.state = bool(on)
            if output.restore:
                stored = self._stored_outputs()
                stored[key] = output.state
                self._write_json("outputs.json", stored)
        self._drive(output)
        if report:
            self.add(key, output.state)
            self.send()

    def _drive(self, output: _Output) -> None:
        output.drive(output.state)

    def _builtin(self, command: Command, answered: dict) -> bool:
        if command.name == "report_state":
            self.report_state()
            return True
        if command.name == "set_config":
            if isinstance(command.value, dict):
                self._apply_config(command.value)
            else:
                command.failure = 'set_config needs {"key": value}'
            return True
        if command.name == "restart":
            if not self.allow_remote_restart:
                command.failure = "Remote restart is off on this device"
                return True
            answered["restart"] = True
            return True
        return False

    def _stored_config(self) -> dict:
        with self._lock:
            stored = self._read_json("config.json")
            if isinstance(stored, dict):
                return stored
            return dict(self._config_memory)

    def _stored_outputs(self) -> dict:
        stored = self._read_json("outputs.json")
        return stored if isinstance(stored, dict) else {}

    def _apply_config(self, values: dict) -> None:
        # Merged into what is stored: {key: JSON value}.
        with self._lock:
            stored = self._stored_config()
            stored.update(values)
            self._config_memory = stored
            self._write_json("config.json", stored)
            handler = self._config_handler
        if handler is not None:
            for key, value in values.items():
                handler(key, value)

    def _restart(self) -> None:
        # The answer is sent first; then the program starts again (under
        # systemd, a service with Restart=always would do the same on exit).
        self._flush_logs(force=True)
        with self._lock:
            self._stamp_current()
            self._save_queue()
        self._restart_process()

    def _restart_process(self) -> None:  # replaced in tests
        os.execv(sys.executable, [sys.executable, *sys.argv])
