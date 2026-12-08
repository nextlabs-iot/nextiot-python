"""A small MQTT 3.1.1 client on Python's socket and ssl modules.

Only what NextIoT needs: connect with the device's ID and secret, subscribe
to two topics, publish at QoS 0, take QoS 0 and 1 messages, keep alive.
Messages arrive on the client's own thread through `on_message`.
"""

from __future__ import annotations

import socket
import ssl
import struct
import threading
import time
from typing import Callable, Optional

CONNECT, CONNACK, PUBLISH, PUBACK, SUBSCRIBE, SUBACK, PINGREQ, PINGRESP, DISCONNECT = 1, 2, 3, 4, 8, 9, 12, 13, 14
# What NextIoT's broker takes in one message.
MAX_PACKET = 4096


class MqttError(Exception):
    pass


def _length(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value % 128
        value //= 128
        out.append(byte | (0x80 if value else 0))
        if not value:
            return bytes(out)


def _text(value: str) -> bytes:
    data = value.encode("utf-8")
    return struct.pack("!H", len(data)) + data


def packet(kind: int, flags: int, body: bytes) -> bytes:
    return bytes([(kind << 4) | flags]) + _length(len(body)) + body


def connect_packet(client_id: str, username: str, password: str, keepalive: int) -> bytes:
    # Clean session, user name and password.
    body = _text("MQTT") + bytes([4, 0xC2]) + struct.pack("!H", keepalive)
    return packet(CONNECT, 0, body + _text(client_id) + _text(username) + _text(password))


def subscribe_packet(packet_id: int, topics: list[str], qos: int = 1) -> bytes:
    body = struct.pack("!H", packet_id) + b"".join(_text(topic) + bytes([qos]) for topic in topics)
    return packet(SUBSCRIBE, 0x2, body)


def publish_packet(topic: str, payload: bytes) -> bytes:
    return packet(PUBLISH, 0, _text(topic) + payload)


def room(topic: str) -> int:
    """How many payload bytes fit next to `topic` in one message."""
    return max(0, MAX_PACKET - len(topic.encode("utf-8")) - 7)


class MqttClient:
    def __init__(
        self,
        host: str,
        port: int,
        *,
        client_id: str,
        username: str,
        password: str,
        topics: list[str],
        tls: Optional[ssl.SSLContext],
        on_message: Callable[[str, bytes], None],
        on_connected: Callable[[], None],
        on_error: Callable[[str], None] = lambda text: None,
        keepalive: int = 30,
    ) -> None:
        self.host, self.port, self.tls = host, port, tls
        self.client_id, self.username, self.password = client_id, username, password
        self.topics, self.keepalive = topics, keepalive
        self.on_message, self.on_connected, self.on_error = on_message, on_connected, on_error
        self.connected = False
        self.error = ""
        self._sock: Optional[socket.socket] = None
        self._write = threading.Lock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._last_sent = 0.0

    # -- life ------------------------------------------------------------

    def start(self) -> None:
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="nextiot-mqtt", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        sock = self._sock
        if sock is not None:
            try:
                with self._write:
                    sock.sendall(packet(DISCONNECT, 0, b""))
            except OSError:
                pass
            self._close()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=5)

    def publish(self, topic: str, payload: str) -> bool:
        data = payload.encode("utf-8")
        if not self.connected or len(data) > room(topic):
            return False
        return self._send(publish_packet(topic, data))

    # -- inside ----------------------------------------------------------

    def _send(self, data: bytes) -> bool:
        sock = self._sock
        if sock is None:
            return False
        try:
            with self._write:
                sock.sendall(data)
            self._last_sent = time.monotonic()
            return True
        except OSError as exc:
            self._fail(f"MQTT connection lost ({exc})")
            self._close()
            return False

    def _fail(self, text: str) -> None:
        self.error = text
        self.on_error(text)

    def _close(self) -> None:
        self.connected = False
        sock, self._sock = self._sock, None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def _read_exactly(self, sock: socket.socket, count: int) -> bytes:
        data = bytearray()
        while len(data) < count:
            try:
                chunk = sock.recv(count - len(data))
            except socket.timeout:
                if self._stop.is_set():
                    raise MqttError("stopped")
                self._ping_if_idle()
                continue
            if not chunk:
                raise MqttError("The broker closed the connection")
            data.extend(chunk)
        return bytes(data)

    def _read_packet(self, sock: socket.socket) -> tuple[int, int, bytes]:
        head = self._read_exactly(sock, 1)[0]
        length, shift = 0, 0
        while True:
            byte = self._read_exactly(sock, 1)[0]
            length += (byte & 0x7F) << shift
            if not byte & 0x80:
                break
            shift += 7
            if shift > 21:
                raise MqttError("Malformed MQTT packet")
        if length > 64 * 1024:
            raise MqttError("The broker sent a message larger than 64 KB")
        return head >> 4, head & 0x0F, self._read_exactly(sock, length)

    def _ping_if_idle(self) -> None:
        if self.connected and time.monotonic() - self._last_sent >= self.keepalive / 2:
            self._send(packet(PINGREQ, 0, b""))

    def _open(self) -> socket.socket:
        raw = socket.create_connection((self.host, self.port), timeout=15)
        try:
            sock = self.tls.wrap_socket(raw, server_hostname=self.host) if self.tls else raw
        except Exception:
            raw.close()
            raise
        sock.settimeout(1.0)
        return sock

    def _session(self) -> None:
        sock = self._open()
        self._sock = sock
        self._send(connect_packet(self.client_id, self.username, self.password, self.keepalive))
        kind, _, body = self._read_packet(sock)
        if kind != CONNACK or len(body) < 2:
            raise MqttError("The broker did not answer CONNECT")
        if body[1] != 0:
            raise MqttError(f"The broker refused the device ID or secret (code {body[1]})")
        self._send(subscribe_packet(1, self.topics))
        while not self._stop.is_set():
            kind, flags, body = self._read_packet(sock)
            if kind == SUBACK:
                if any(code == 0x80 for code in body[2:]):
                    raise MqttError("The broker refused this device's topics (check its MQTT access)")
                self.connected = True
                self.error = ""
                self.on_connected()
            elif kind == PUBLISH:
                qos = (flags >> 1) & 3
                (size,) = struct.unpack("!H", body[:2])
                topic = body[2 : 2 + size].decode("utf-8", errors="replace")
                rest = body[2 + size :]
                if qos:
                    packet_id, rest = rest[:2], rest[2:]
                    self._send(packet(PUBACK, 0, packet_id))
                try:
                    self.on_message(topic, rest)
                except Exception as exc:  # a handler's bug must not drop the connection
                    self._fail(f"Handling an MQTT message failed: {exc}")

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self._session()
            except (OSError, MqttError, ssl.SSLError, ValueError) as exc:
                if not self._stop.is_set():
                    self._fail(str(exc) if isinstance(exc, MqttError) else f"MQTT connection failed ({exc})")
            finally:
                self._close()
            self._stop.wait(5)
