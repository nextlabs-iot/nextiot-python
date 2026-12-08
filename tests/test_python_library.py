"""Tests of NextIoT for Python (clients/python) against a fake NextIoT.

    python -m unittest discover -s services/nextiot/clients/tests -p "test_python_library.py"

Standard library only, like the library itself. The fake server speaks
NextIoT's HTTP API; the fake broker speaks just enough MQTT 3.1.1 (fakes.py).
The library is ../python in the NextLabs repository and .. in its own one.
"""

from __future__ import annotations

import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
LIBRARY = HERE.parent / "python" if (HERE.parent / "python" / "nextiot").is_dir() else HERE.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(LIBRARY))

import nextiot  # noqa: E402
from nextiot import protocol  # noqa: E402
from fakes import DEVICE, SECRET, FakeBroker, FakeNextIoT, make_test_ca, server_tls, wait_for  # noqa: E402


class ProtocolRules(unittest.TestCase):
    def test_only_final_4xx_answers_are_refused_for_good(self):
        for status in (400, 403, 404, 409, 413, 422):
            self.assertTrue(protocol.refused_for_good(status), status)
        for status in (200, 401, 408, 429, 500, 503, -1):
            self.assertFalse(protocol.refused_for_good(status), status)

    def test_a_log_line_is_cut_at_1000_bytes_between_characters(self):
        self.assertEqual(protocol.log_length("short"), "short")
        cut = protocol.log_length("a" + "ա" * 600)  # "ա" is two bytes
        self.assertEqual(len(cut.encode("utf-8")), 999)
        self.assertTrue(cut.endswith("ա"))

    def test_a_receipt_counts_only_for_its_own_batch(self):
        receipt = json.dumps({"external_batch_id": "b-1", "ingestion_status": "accepted_with_warnings"})
        self.assertEqual(protocol.read_receipt(receipt, "b-1"), protocol.DELIVERED)
        self.assertIsNone(protocol.read_receipt(receipt, "b-2"))
        refused = json.dumps({"external_batch_id": "b-1", "ingestion_status": "rejected"})
        self.assertEqual(protocol.read_receipt(refused, "b-1"), protocol.REFUSED)
        self.assertIsNone(protocol.read_receipt("{}", "b-1"))
        self.assertIsNone(protocol.read_receipt("not json", "b-1"))

    def test_a_ca_is_fingerprinted_the_way_nextiot_hashes_it(self):
        pem = "  -----BEGIN CERTIFICATE-----\r\nAAAA\n\n  BBBB  \n-----END CERTIFICATE-----"
        self.assertEqual(protocol.normalize_pem(pem), "-----BEGIN CERTIFICATE-----\nAAAA\nBBBB\n-----END CERTIFICATE-----")
        # What NextIoT's Certificates page compares: sha256 of certificates.normalize_pem.
        self.assertEqual(protocol.pem_fingerprint("-----BEGIN-----\nAAA\n-----END-----\n"), "cf156bea8699715d76feebb0c0813852b189b766ad13c36d946505e8da69524d")

    def test_command_values_read_the_usual_ways(self):
        for value in (True, 1, 2.5, "on", "TRUE", "yes", "1"):
            self.assertTrue(protocol.as_bool(value), value)
        for value in (False, 0, None, "off", "no", "0", ""):
            self.assertFalse(protocol.as_bool(value), value)
        self.assertEqual(protocol.as_number("21.5"), 21.5)
        self.assertEqual(protocol.as_number({"a": 1}), 0.0)
        self.assertEqual(protocol.value_text({"a": 1}), '{"a":1}')

    def test_times_are_rfc3339_with_the_offset_and_empty_before_the_clock_is_set(self):
        stamp = protocol.timestamp(1765200000)
        self.assertRegex(stamp, r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d[+-]\d\d:\d\d$")
        self.assertEqual(protocol.timestamp(1000), "")

    def test_readings_are_numbers_bools_or_strings(self):
        with self.assertRaises(TypeError):
            protocol.check_value([1])
        with self.assertRaises(ValueError):
            protocol.check_value(float("nan"))


class DeviceCase(unittest.TestCase):
    def setUp(self):
        self.fake = FakeNextIoT()
        self.dir = tempfile.TemporaryDirectory()
        self.devices = []

    def tearDown(self):
        for device in self.devices:
            device.stop(timeout=0.5)
        self.fake.close()
        self.dir.cleanup()

    def device(self, **options):
        options.setdefault("heartbeat_interval", 0)
        options.setdefault("log_to_console", False)
        options.setdefault("command_poll_interval", 0.2)
        device = nextiot.Device(self.fake.url, options.pop("device_id", DEVICE), SECRET, **options)
        self.devices.append(device)
        return device


class Data(DeviceCase):
    def test_a_reading_goes_with_its_unit_time_and_credentials_and_is_confirmed(self):
        device = self.device().start()
        device.set_unit("humidity", "%")
        device.add("temperature", 23.5, "C")
        device.add("humidity", 41)
        device.add("door", "open")
        self.assertTrue(device.flush(5))
        (request,) = [r for r in self.fake.requests if r[0].endswith("/telemetry/ingest/http")]
        headers = {key.lower(): value for key, value in request[1].items()}
        self.assertEqual(headers["x-nextiot-device-id"], DEVICE)
        self.assertEqual(headers["x-nextiot-device-secret"], SECRET)
        body = json.loads(request[2])
        self.assertTrue(body["batch_id"].startswith(DEVICE + "-"))
        (sample,) = body["samples"]
        self.assertEqual(sample["metrics"], {"temperature": 23.5, "humidity": 41, "door": "open"})
        self.assertEqual(sample["units"], {"temperature": "C", "humidity": "%"})
        self.assertIn("measured_at", sample)
        self.assertEqual(device.status()["queued"], 0)
        self.assertEqual(device.status()["transport"], "http")

    def test_an_unconfirmed_batch_is_kept_and_sent_again_with_the_same_id(self):
        self.fake.receipt = None
        device = self.device().start()
        device.add("temperature", 20)
        self.assertFalse(device.flush(1))
        self.assertEqual(device.status()["last_error"], "NextIoT did not confirm the batch; it is kept")
        self.fake.receipt = "accepted"
        self.assertTrue(device.flush(5))
        ids = [body["batch_id"] for body in self.fake.bodies("/telemetry/ingest/http")]
        self.assertGreaterEqual(len(ids), 2)
        self.assertEqual(len(set(ids)), 1)

    def test_a_refused_batch_is_dropped_and_does_not_hold_back_the_next(self):
        self.fake.receipt = "rejected"
        device = self.device().start()
        device.add("temperature", 20)
        self.assertTrue(device.flush(5))
        self.assertEqual(device.status()["dropped"], 1)
        self.assertIn("refused batch", device.status()["last_error"])
        self.fake.receipt = "accepted"
        device.add("temperature", 21)
        self.assertTrue(device.flush(5))

    def test_the_outbox_survives_a_restart_and_waits_while_nextiot_is_down(self):
        self.fake.status["/api/v1/telemetry"] = 503
        first = self.device(state_dir=self.dir.name).start()
        first.add_at("temperature", 19.5, 1765200000, "C")
        first.add("temperature", 20)
        self.assertFalse(first.flush(1))
        first.stop(timeout=0)
        self.devices.remove(first)
        self.assertEqual(json.loads(Path(self.dir.name, "outbox.json").read_text())["count"], 2)
        del self.fake.status["/api/v1/telemetry"]
        second = self.device(state_dir=self.dir.name).start()
        self.assertTrue(second.flush(5))
        samples = [s for body in self.fake.bodies("/telemetry/ingest/http") for s in body["samples"]]
        self.assertEqual(samples[-2]["measured_at"], protocol.timestamp(1765200000))
        self.assertEqual(samples[-1]["metrics"], {"temperature": 20})

    def test_an_outbox_of_another_device_is_not_sent(self):
        Path(self.dir.name, "outbox.json").write_text(
            json.dumps({"device": "someone-else", "queue": [{"metrics": {"x": 1}}], "pending": "", "count": 0, "batch": "", "dropped": 0})
        )
        device = self.device(state_dir=self.dir.name).start()
        self.assertEqual(device.status()["queued"], 0)

    def test_a_full_outbox_drops_the_oldest_reading(self):
        self.fake.status["/api/v1/telemetry"] = 503
        device = self.device(queue_size=3).start()
        for value in range(5):
            device.add_at("n", value, 1765200000 + value)
        self.assertEqual(device.status()["dropped"], 2)
        self.assertEqual(device.status()["queued"], 3)

    def test_a_heartbeat_goes_on_its_own(self):
        self.device(heartbeat_interval=60).start()
        self.assertTrue(wait_for(lambda: any(
            s["metrics"].get("heartbeat") is True
            for body in self.fake.bodies("/telemetry/ingest/http") for s in body["samples"]
        )))


class Commands(DeviceCase):
    def acks(self):
        return {body["id"]: body for body in self.fake.bodies("/ack")}

    def test_a_command_runs_once_and_is_answered(self):
        device = self.device()
        runs = []

        @device.on_command("set_speed", description="Fan speed")
        def set_speed(command):
            runs.append(command.as_number())

        self.fake.commands = [{"id": "c1", "name": "set_speed", "value": 40}]
        device.start()
        self.assertTrue(wait_for(lambda: "c1" in self.acks()))
        self.assertEqual(self.acks()["c1"], {"id": "c1", "status": "ok"})
        self.fake.commands = [{"id": "c1", "name": "set_speed", "value": 40}]  # delivered twice
        self.assertTrue(wait_for(lambda: len(self.fake.bodies("/c1/ack")) >= 2))
        self.assertEqual(runs, [40.0])
        catalog = self.fake.bodies("/device-commands/catalog")[0]
        self.assertEqual(catalog["trust"], {"server": "http"})
        self.assertIn({"name": "set_speed", "kind": "custom", "description": "Fan speed"}, catalog["commands"])

    def test_failures_are_answered_with_the_reason(self):
        device = self.device()
        device.on_command("refuse", lambda command: command.fail("not now"))

        @device.on_command("crash")
        def crash(command):
            raise nextiot.CommandFailed("sensor missing")

        self.fake.commands = [
            {"id": "a", "name": "refuse"},
            {"id": "b", "name": "crash"},
            {"id": "c", "name": "nothing_like_it"},
            {"id": "d", "name": "refuse", "expires_at": time.time() - 60},
            {"id": "e", "name": "restart"},
        ]
        device.start()
        self.assertTrue(wait_for(lambda: len(self.acks()) == 5))
        acks = self.acks()
        self.assertEqual(acks["a"]["message"], "not now")
        self.assertEqual(acks["b"]["message"], "sensor missing")
        self.assertEqual(acks["c"]["message"], 'This device has no command "nothing_like_it"')
        self.assertEqual(acks["d"]["message"], "Arrived after it expired")
        self.assertEqual(acks["e"]["message"], "Remote restart is off on this device")
        self.assertTrue(all(ack["status"] == "error" for ack in acks.values()))

    def test_an_answer_refused_for_good_is_not_sent_forever(self):
        self.fake.status["/api/v1/device-commands/gone/ack"] = 404
        device = self.device()
        device.on_command("noop", lambda command: True)
        self.fake.commands = [{"id": "gone", "name": "noop"}, {"id": "next", "name": "noop"}]
        device.start()
        self.assertTrue(wait_for(lambda: "next" in self.acks()))
        self.assertEqual(len(self.fake.bodies("/gone/ack")), 1)

    def test_an_output_follows_the_switch_is_reported_and_restored(self):
        states = []
        device = self.device(state_dir=self.dir.name)
        device.bind_output("relay", states.append)
        self.fake.commands = [{"id": "o1", "name": "set_relay", "value": True}, {"id": "o2", "name": "set_relay", "value": "toggle"}, {"id": "o3", "name": "set_relay", "value": "on"}]
        device.start()
        self.assertTrue(wait_for(lambda: "o3" in self.acks()))
        self.assertEqual(states, [False, True, False, True])  # restored off, then the three commands
        self.assertTrue(device.flush(5))
        reported = [s["metrics"]["relay"] for body in self.fake.bodies("/telemetry/ingest/http") for s in body["samples"] if "relay" in s["metrics"]]
        self.assertEqual(reported[-1], True)
        device.stop(timeout=1)
        self.devices.remove(device)
        again = []
        restarted = self.device(state_dir=self.dir.name)
        restarted.bind_output("relay", again.append)
        restarted.start()
        self.assertEqual(again[0], True)
        catalog = self.fake.bodies("/device-commands/catalog")[0]
        self.assertIn("set_relay", [command["name"] for command in catalog["commands"]])

    def test_set_config_is_saved_and_handed_to_the_program(self):
        seen = {}
        device = self.device(state_dir=self.dir.name)
        device.on_config(lambda key, value: seen.__setitem__(key, value))
        self.fake.commands = [{"id": "s1", "name": "set_config", "value": {"interval": 10, "mode": "eco"}}, {"id": "s2", "name": "set_config", "value": 5}]
        device.start()
        self.assertTrue(wait_for(lambda: "s2" in self.acks()))
        self.assertEqual(seen, {"interval": 10, "mode": "eco"})
        self.assertEqual(device.config("interval"), 10)
        self.assertEqual(self.acks()["s2"]["status"], "error")
        self.assertEqual(json.loads(Path(self.dir.name, "config.json").read_text()), {"interval": 10, "mode": "eco"})

    def test_a_remote_restart_answers_first(self):
        device = self.device(allow_remote_restart=True)
        restarted = threading.Event()
        device._restart_process = restarted.set
        self.fake.commands = [{"id": "r1", "name": "restart"}]
        device.start()
        self.assertTrue(restarted.wait(5))
        self.assertEqual(self.acks()["r1"]["status"], "ok")


class Logs(DeviceCase):
    def test_an_error_goes_at_once_and_a_long_line_is_cut(self):
        device = self.device().start()
        device.info("starting")
        device.log("info", "")
        device.error("x" * 1500)
        self.assertTrue(wait_for(lambda: self.fake.bodies("/device-logs")))
        entries = self.fake.bodies("/device-logs")[0]["entries"]
        self.assertEqual([entry["level"] for entry in entries], ["info", "error"])
        self.assertEqual(len(entries[1]["message"]), 1000)
        self.assertIn("at", entries[0])

    def test_a_batch_refused_for_good_is_dropped(self):
        self.fake.status["/api/v1/device-logs"] = 422
        device = self.device().start()
        device.error("bad")
        self.assertTrue(wait_for(lambda: self.fake.bodies("/device-logs")))
        self.assertTrue(wait_for(lambda: not device._logs))

    def test_python_logging_reaches_the_logs_tab(self):
        import logging

        device = self.device().start()
        logger = logging.getLogger("my-program")
        handler = device.log_handler()
        logger.addHandler(handler)
        try:
            logger.error("pump stalled")
        finally:
            logger.removeHandler(handler)
        self.assertTrue(wait_for(lambda: self.fake.bodies("/device-logs")))
        self.assertEqual(self.fake.bodies("/device-logs")[0]["entries"][0]["message"], "pump stalled")


class VerifiedServer(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.files = make_test_ca(self.dir.name)
        if self.files is None:
            self.skipTest("no openssl command to make a test CA")
        self.fake = FakeNextIoT(tls=server_tls(self.files))
        self.addCleanup(self.fake.close)

    def test_the_server_is_verified_with_the_given_ca_and_the_console_is_told_which(self):
        device = nextiot.Device(self.fake.url, DEVICE, SECRET, ca_file=self.files["ca"], heartbeat_interval=0,
                                log_to_console=False, command_poll_interval=0.2).start()
        self.addCleanup(device.stop, 0.5)
        device.add("temperature", 20)
        self.assertTrue(device.flush(5))
        self.assertEqual(device.status()["transport"], "https")
        self.assertTrue(wait_for(lambda: self.fake.bodies("/device-commands/catalog")))
        expected = protocol.pem_fingerprint(Path(self.files["ca"]).read_text())
        self.assertEqual(self.fake.bodies("/device-commands/catalog")[0]["trust"], {"server": expected})

    def test_a_certificate_another_ca_signed_is_refused(self):
        device = nextiot.Device(self.fake.url, DEVICE, SECRET, ca_file=self.files["other"], heartbeat_interval=0,
                                log_to_console=False).start()
        self.addCleanup(device.stop, 0)
        device.add("temperature", 20)
        self.assertFalse(device.flush(1))
        self.assertIn("CERTIFICATE_VERIFY_FAILED", device.status()["last_error"])
        self.assertEqual(self.fake.bodies("/telemetry/ingest/http"), [])


class Mqtt(DeviceCase):
    def test_data_and_commands_travel_over_mqtt_with_receipts(self):
        broker = FakeBroker()
        self.addCleanup(broker.close)
        device = self.device(mqtt_host="127.0.0.1", mqtt_port=broker.port, mqtt_tls=False)
        device.on_command("ping", lambda command: True)
        device.start()
        self.assertTrue(wait_for(lambda: device.status()["mqtt_connected"]))
        self.assertEqual(broker.login, [DEVICE, DEVICE, SECRET])
        device.add("temperature", 22)
        self.assertTrue(device.flush(5))
        self.assertEqual(device.status()["transport"], "mqtt")
        self.assertEqual(self.fake.bodies("/telemetry/ingest/http"), [])
        broker.push(f"nextiot/devices/{DEVICE}/commands", json.dumps({"id": "m1", "name": "ping"}))
        self.assertTrue(wait_for(lambda: any(t.endswith("/commands/ack") for t, _ in broker.published)))
        # Over HTTP too: a QoS-0 message cannot prove NextIoT saved the answer.
        self.assertTrue(wait_for(lambda: self.fake.bodies("/m1/ack")))
        self.assertNotIn("/api/v1/device-commands", self.fake.paths())  # no polling with MQTT

    def test_a_refused_login_is_reported_and_the_outbox_waits(self):
        broker = FakeBroker(refuse_code=5)
        self.addCleanup(broker.close)
        device = self.device(mqtt_host="127.0.0.1", mqtt_port=broker.port, mqtt_tls=False)
        device.start()
        device.add("temperature", 22)
        self.assertFalse(device.flush(1))
        self.assertTrue(wait_for(lambda: "refused the device ID or secret (code 5)" in device.status()["last_error"]))
        self.assertEqual(self.fake.bodies("/telemetry/ingest/http"), [])

    def test_mqtt_is_tls_on_every_port_but_1883(self):
        self.assertFalse(self.device(mqtt_host="h", mqtt_port=1883).mqtt_tls)
        self.assertTrue(self.device(mqtt_host="h", mqtt_port=8884).mqtt_tls)

    def test_the_catalog_names_the_brokers_ca(self):
        device = self.device(mqtt_host="127.0.0.1", mqtt_port=8883)
        self.assertEqual(device._catalog()["trust"], {"server": "http"})  # MQTT not started yet
        device._mqtt = object()
        self.assertEqual(device._catalog()["trust"], {"server": "http", "mqtt": "bundle"})
        device._mqtt = None


if __name__ == "__main__":
    unittest.main()
