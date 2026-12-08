"""A fake NextIoT (HTTP API) and a fake MQTT broker for the library tests.

Standard library only and independent of the libraries under test, so the
tests of NextIoT for Python and for MicroPython share them.
"""

from __future__ import annotations

import json
import socket
import struct
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

# MQTT 3.1.1 packet types the fake broker reads or sends.
CONNECT, CONNACK, PUBLISH, SUBSCRIBE, SUBACK, PINGREQ, PINGRESP = 1, 2, 3, 8, 9, 12, 13


def text(value: str) -> bytes:
    """An MQTT UTF-8 string: two-byte length, then the bytes."""
    data = value.encode("utf-8")
    return struct.pack("!H", len(data)) + data


def packet(kind: int, flags: int, body: bytes) -> bytes:
    """An MQTT packet: fixed header, remaining length, body."""
    length, encoded = len(body), bytearray()
    while True:
        byte, length = length % 128, length // 128
        encoded.append(byte | (0x80 if length else 0))
        if not length:
            break
    return bytes([(kind << 4) | flags]) + bytes(encoded) + body


DEVICE, SECRET = "pi-test", "s3cret"


def make_test_ca(folder):
    """A CA and a certificate it signed for 127.0.0.1, made now with the
    openssl command (no key is kept in the repository). None without openssl."""
    import shutil
    import subprocess

    if not shutil.which("openssl"):
        return None
    folder = Path(folder)

    def run(*args):
        subprocess.run(["openssl", *args], cwd=folder, check=True, capture_output=True)

    curve = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
    for name, cn in (("ca", "NextIoT test CA"), ("other", "Someone else's CA")):
        run("req", "-x509", *curve, "-keyout", f"{name}.key", "-out", f"{name}.pem", "-days", "2",
            "-subj", f"/CN={cn}", "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign")
    (folder / "san.cnf").write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n")
    run("req", *curve, "-keyout", "server.key", "-out", "server.csr", "-subj", "/CN=127.0.0.1")
    run("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
        "-out", "server.pem", "-days", "2", "-extfile", "san.cnf")
    files = {name: str(folder / f"{name}.pem") for name in ("ca", "other", "server")}
    files["key"] = str(folder / "server.key")
    return files


def server_tls(files):
    import ssl

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(files["server"], files["key"])
    return context


def wait_for(condition, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return condition()


class FakeNextIoT:
    """Records every request; answers the way NextIoT does unless told otherwise."""

    def __init__(self, tls=None):
        self.requests = []  # (path, headers, body)
        self.commands = []  # handed out once by /device-commands
        self.receipt = "accepted"  # None: 200 with no receipt
        self.status = {}  # path prefix -> status to answer
        self.lock = threading.Lock()
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.answer("GET", "")

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                self.answer("POST", self.rfile.read(length).decode("utf-8"))

            def answer(self, method, body):
                # The methods NextIoT's routes take.
                gets = self.path.endswith(("/device-commands", "/device-time", "/device-ca"))
                with fake.lock:
                    fake.requests.append((self.path, dict(self.headers), body))
                    status = next((code for prefix, code in fake.status.items() if self.path.startswith(prefix)), 200)
                    if (method == "GET") != gets:
                        status = 405
                    answer = {}
                    if status == 200 and self.path.endswith("/telemetry/ingest/http") and fake.receipt:
                        answer = {"external_batch_id": json.loads(body)["batch_id"], "ingestion_status": fake.receipt}
                    elif status == 200 and self.path.endswith("/device-commands"):
                        answer = {"commands": fake.commands}
                        fake.commands = []
                data = json.dumps(answer).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        if tls is not None:  # an ssl.SSLContext for the server side
            self.server.socket = tls.wrap_socket(self.server.socket, server_side=True)
        scheme = "https" if tls is not None else "http"
        self.url = f"{scheme}://127.0.0.1:{self.server.server_address[1]}/api/v1"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def bodies(self, suffix):
        with self.lock:
            return [json.loads(body) if body else None for path, _, body in self.requests if path.endswith(suffix)]

    def paths(self):
        with self.lock:
            return [path for path, _, _ in self.requests]


class FakeBroker:
    """Accepts one device: checks CONNECT, grants the subscriptions, answers
    every telemetry message with a receipt and can push a command."""

    def __init__(self, refuse_code=0):
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(1)
        self.port = self.listener.getsockname()[1]
        self.refuse_code = refuse_code
        self.published = []  # (topic, payload)
        self.login = None
        self.conn = None
        threading.Thread(target=self.serve, daemon=True).start()

    def read(self, conn):
        head = conn.recv(1)
        if not head:
            raise EOFError
        length, shift = 0, 0
        while True:
            byte = conn.recv(1)[0]
            length += (byte & 0x7F) << shift
            if not byte & 0x80:
                break
            shift += 7
        data = b""
        while len(data) < length:
            data += conn.recv(length - len(data))
        return head[0] >> 4, data

    def push(self, topic, payload):
        self.conn.sendall(packet(PUBLISH, 0x2, text(topic) + b"\x00\x07" + payload.encode()))

    def serve(self):
        conn, _ = self.listener.accept()
        self.conn = conn
        try:
            kind, body = self.read(conn)
            assert kind == CONNECT
            fields, at = [], 10
            while at < len(body):
                (size,) = struct.unpack("!H", body[at : at + 2])
                fields.append(body[at + 2 : at + 2 + size].decode())
                at += 2 + size
            self.login = fields  # client id, user name, password
            conn.sendall(packet(CONNACK, 0, bytes([0, self.refuse_code])))
            while True:
                kind, body = self.read(conn)
                if kind == SUBSCRIBE:
                    conn.sendall(packet(SUBACK, 0, body[:2] + b"\x01\x01"))
                elif kind == PUBLISH:
                    (size,) = struct.unpack("!H", body[:2])
                    topic, payload = body[2 : 2 + size].decode(), body[2 + size :].decode()
                    self.published.append((topic, payload))
                    if topic.endswith("/telemetry"):
                        receipt = {"external_batch_id": json.loads(payload)["batch_id"], "ingestion_status": "accepted"}
                        self.push(topic + "/ack", json.dumps(receipt))
                elif kind == PINGREQ:
                    conn.sendall(packet(PINGRESP, 0, b""))
        except (EOFError, OSError, IndexError):
            pass

    def close(self):
        for sock in (self.conn, self.listener):
            if sock is not None:
                sock.close()
