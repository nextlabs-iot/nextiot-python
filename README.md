# NextIoT for Python

[![CI](https://github.com/nextlabs-iot/nextiot-python/actions/workflows/ci.yml/badge.svg)](https://github.com/nextlabs-iot/nextiot-python/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/nextlabs-iot/nextiot-python?sort=semver)](https://github.com/nextlabs-iot/nextiot-python/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A Python package that makes a computer running Python a NextIoT device: a
Raspberry Pi, an industrial gateway, a Linux box next to a machine, a PC.
It sends timestamped values, lets dashboard switches drive outputs, runs
commands, sends your program's logs and takes settings from the console.

It follows the same rules and wire protocol as NextIoT for Arduino and
ESP-IDF: nothing is taken out of the outbox until NextIoT's receipt says it
was stored, a batch is never stored twice, and a command delivered twice
runs once. It uses only Python's standard library (Python 3.8 or newer):
nothing else to install, not even for MQTT.

```python
import time
import nextiot

device = nextiot.Device(
    server="https://iot.example.org/api/v1",
    device_id="pi-001",
    device_secret="DEVICE-SECRET",
    state_dir="/var/lib/nextiot",        # the outbox survives restarts
)
device.bind_output("pump", lambda on: print("pump", on))   # a dashboard switch

@device.on_command("set_speed", description="Fan speed, 0-100")
def set_speed(command):
    fan.speed = command.as_number()

device.start()
while True:
    device.add("temperature", 23.5, "C")
    device.send()
    time.sleep(30)
```

## Contents

1. [How it works](#1-how-it-works)
2. [Install](#2-install)
3. [Quick start](#3-quick-start)
4. [Connecting: HTTPS or MQTT](#4-connecting-https-or-mqtt)
5. [The CA certificate](#5-the-ca-certificate)
6. [Sending data](#6-sending-data)
7. [Time](#7-time)
8. [Offline: the outbox](#8-offline-the-outbox)
9. [Commands and dashboard controls](#9-commands-and-dashboard-controls)
10. [Settings from the console](#10-settings-from-the-console)
11. [Logs](#11-logs)
12. [Running as a service](#12-running-as-a-service)
13. [API reference](#13-api-reference)
14. [Troubleshooting](#14-troubleshooting)
15. [Limits](#15-limits)

## 1. How it works

`Device.start()` starts one background thread. Your program adds values and
calls `send()`; the thread does the rest:

- sends the outbox in batches and keeps every batch until NextIoT's receipt
  says it was stored (or refused, see [section 8](#8-offline-the-outbox));
- sends a heartbeat every minute, so the console shows the device online;
- fetches commands every 5 seconds (at once with MQTT), runs them and
  answers each one;
- tells NextIoT which commands the device has (the console offers them) and
  which CA it verifies the server with;
- sends log lines every 10 seconds, an error at once.

Every method may be called from any thread. Command handlers run in the
library's thread and may call any method, `send()` included.

## 2. Install

From the public repository, at a release:

```bash
pip install "git+https://github.com/nextlabs-iot/nextiot-python@0.6.0"
```

Or download the zip from **Libraries > NextIoT for Python** in the console
(or from the [releases](https://github.com/nextlabs-iot/nextiot-python/releases)) and either install it:

```bash
pip install nextiot-python-0.6.0.zip
# offline, with the setuptools your Python already has:
pip install --no-build-isolation nextiot-python-0.6.0.zip
```

or copy the `nextiot` folder from the zip next to your program: it is plain
Python and needs nothing else.

On Raspberry Pi OS (Bookworm and newer) pip installs into a virtual
environment: `python3 -m venv ~/nextiot-env && ~/nextiot-env/bin/pip install ...`.

## 3. Quick start

1. In the console, **Devices > New device**, then **Credentials > Issue
   secret**. Keep the secret: it is shown once.
2. Run [examples/SendData](examples/SendData/main.py):

   ```bash
   export NEXTIOT_SERVER=https://iot.example.org/api/v1
   export NEXTIOT_DEVICE_ID=pi-001
   export NEXTIOT_DEVICE_SECRET=...
   python3 main.py
   ```

3. The device turns online and **Telemetry** shows `temperature` and
   `humidity`.

## 4. Connecting: HTTPS or MQTT

With only `server`, everything goes over HTTPS: data in batches, commands
fetched every `command_poll_interval` seconds (5).

With `mqtt_host` the data and the commands use one MQTT connection to
NextIoT's broker; commands arrive at once. The user name is the device ID
and the password the device secret. Port 8883 is TLS (the default); 1883 is
not encrypted (`mqtt_tls` decides when the broker uses another port).

```python
device = nextiot.Device(server, device_id, secret, mqtt_host="iot.example.org")
```

While the broker cannot be reached the outbox waits for it, unless
`mqtt_http_fallback=True`: then data goes over HTTPS and commands are
fetched until MQTT is back. Command answers always go over HTTPS too (a
QoS 0 MQTT message cannot prove that NextIoT saved it).

## 5. The CA certificate

https is always verified. With no `ca_file`, the computer's own CA store is
used: right for a NextIoT with a public certificate (Let's Encrypt and the
like). A NextIoT with a certificate of its own CA gives that CA as a PEM
file:

```python
nextiot.Device(server, device_id, secret, ca_file="/etc/nextiot/ca.pem")
```

The broker is checked against the same CA unless `mqtt_ca_file` names
another. The device tells NextIoT which CA it verifies with, so
**Settings > Certificates** shows each device as verifying with public CAs,
with the current CA or with an old one.

`http://` works on a trusted network only (a lab): the secret then travels
unencrypted.

## 6. Sending data

```python
device.add("temperature", 23.5, "C")   # a number, with its unit (optional)
device.add("door", "open")             # a string
device.add("alarm", False)             # a bool
device.send()                          # one reading of all three, stamped when the first was added
```

`add()` collects values into one reading; `send()` puts it in the outbox and
wakes the library's thread. `flush(timeout)` waits until NextIoT confirmed
everything (True) or the time is up (False: it stays in the outbox).

A value measured earlier keeps its own time:

```python
device.add_at("temperature", 19.5, measured_at=time.time() - 600, unit="C")
device.add_at("temperature", 19.5, datetime(2026, 12, 8, 14, 5))   # naive: local time
```

### Units (optional)

A unit given with the value wins; `set_unit(key, unit)` sets one for every
reading of a key. A different unit of the same quantity (F for C) is
converted by NextIoT.

## 7. Time

Readings are stamped with the computer's clock in its time zone, written
RFC 3339 (`2026-12-08T14:05:00+04:00`). If the clock is off by 2 seconds or
more from NextIoT's (a Raspberry Pi without network time keeps the time it
was shut down), readings are stamped with NextIoT's time instead; the
system clock itself is not changed. A clock before 2020 is never written:
NextIoT then stamps the reading when it arrives.

## 8. Offline: the outbox

Every reading goes into the outbox first. A batch (up to 20 readings, 10
over MQTT) gets an ID that stays the same across retries, so a batch whose
answer was lost is not stored twice. It leaves the outbox when NextIoT's
receipt says:

- **accepted**: stored; the next batch goes;
- **refused** (bad data, kept under **Telemetry > Problems**): dropped and
  counted in `status()["dropped"]`, or it would hold back everything after
  it.

Anything else (no network, a 5xx, no receipt) keeps the batch; it is sent
again at the next `send()` or after 30 seconds.

With `state_dir` the outbox is kept in `state_dir/outbox.json`, written
whole each time (a power cut leaves the old or the new file, never half of
one), so readings survive a restart of the program or of the computer. An
outbox saved by another device ID is not sent. Without `state_dir` it lives
in memory only.

`queue_size` (1000) readings are kept; when it is full the oldest unsent
reading is dropped (never a batch waiting for its receipt).
`discard_queued()` drops everything waiting.

## 9. Commands and dashboard controls

### Switches: `bind_output`

```python
device.bind_output("pump", drive_pump, restore=True)
```

A dashboard switch sends `set_pump` with `true`, `false` or `"toggle"`;
the library calls `drive_pump(on)`, reports the new state as `pump` and,
with `restore` and a `state_dir`, sets it again at the next start.
`set_output("pump", True)` sets it from your program. Once after start
the outputs' state is reported, so a dashboard shows it after a restart.

### Your own commands: `on_command`

```python
@device.on_command("set_speed", description="Fan speed, 0-100")
def set_speed(command):
    value = command.as_number()
    if not 0 <= value <= 100:
        return command.fail("speed is 0-100")   # answered "error" with the reason
    fan.speed = value                            # anything else: "ok"
```

A handler worked unless it returns `False` (`command.fail("why")` sets the
reason and returns False) or raises: the exception's text is the answer
(`raise nextiot.CommandFailed("sensor missing")`). The command:

| | |
|---|---|
| `command.value` | the value as JSON gave it: bool, number, str, dict, list or None |
| `command.as_bool()` | true/false, a number not 0, `"on"`, `"true"`, `"yes"`, `"1"` |
| `command.as_number()` | the value as a number (0 if it is not one) |
| `command.as_string()` | a string as it is, null as `""`, anything else as JSON |
| `command.id`, `command.name`, `command.value_json` | |

A command that arrives after its `expires_at` is answered "Arrived after it
expired" and not run; one delivered twice gets its first answer again and
does not run again; an unknown one is answered `This device has no command
"name"`.

### Built-in commands

| Command | |
|---|---|
| `report_state` | reports the outputs (and what `on_report_state` adds) now |
| `set_config` | saves settings: `{"key": value}` ([section 10](#10-settings-from-the-console)) |
| `restart` | starts the program again; only with `allow_remote_restart=True` |

## 10. Settings from the console

`set_config` with `{"interval": 10}` merges the values into
`state_dir/config.json`; `device.config("interval", 30)` reads one and
`@device.on_config` is called with each key and value as they arrive.
See [examples/RemoteConfig](examples/RemoteConfig/main.py).

## 11. Logs

```python
device.info("started")            # .debug(), .info(), .warning(), .error()
logging.getLogger().addHandler(device.log_handler(logging.INFO))   # Python's logging, too
```

Lines show on the device's **Logs** tab: every 10 seconds, an error at
once. The last 30 lines wait while NextIoT cannot be reached. A line longer
than 1000 bytes is cut there (between characters), the way NextIoT keeps
it; an empty line is not sent. With `log_to_console` (on) each line also
goes to the `nextiot` logger.

## 12. Running as a service

[examples/SystemStats](examples/SystemStats/) sends a Raspberry Pi's CPU
temperature, load, memory and disk use and comes with a systemd unit:
started with the computer, started again if it stops, run as its own user
with no rights, the secret in a file only root reads, the outbox in
`/var/lib/nextiot`.

## 13. API reference

```python
nextiot.Device(server, device_id, device_secret, *,
               ca_file=None, state_dir=None, heartbeat_interval=60,
               queue_size=1000, command_poll_interval=5,
               allow_remote_restart=False, log_to_console=True,
               mqtt_host=None, mqtt_port=8883, mqtt_tls=None,
               mqtt_ca_file=None, mqtt_topic_prefix="nextiot/devices",
               mqtt_http_fallback=False)
```

| Method | |
|---|---|
| `start()`, `stop(timeout=5)` | start the library's thread; send what it can, keep the rest, stop. `with Device(...) as device:` does both |
| `add(key, value, unit=None)` | a value for the next reading |
| `add_at(key, value, measured_at, unit=None)` | a reading with its own time, into the outbox at once |
| `set_unit(key, unit)` | the unit of every reading of `key` |
| `send()` | the reading into the outbox; False when there is nothing to send |
| `flush(timeout=30)` | wait for NextIoT's receipt of everything |
| `heartbeat()` | a heartbeat now |
| `discard_queued()` | drop the outbox |
| `status()` | `queued`, `dropped`, `last_status`, `last_error`, `transport`, `mqtt_connected` |
| `log(level, message)`, `debug/info/warning/error(message)` | a line on the Logs tab |
| `log_handler(level)` | a `logging.Handler` for the Logs tab |
| `on_command(name, handler=None, description="")` | a command (also a decorator) |
| `bind_output(key, drive, restore=True)`, `set_output(key, on)`, `output_state(key)` | switches |
| `on_report_state(reporter)`, `report_state()` | what is reported with the outputs |
| `on_config(handler)`, `config(key, default=None)` | settings from the console |

## 14. Troubleshooting

`device.status()["last_error"]` says what is wrong:

| `last_error` | |
|---|---|
| `NextIoT refused the device ID or secret` | a wrong or revoked secret: issue a new one |
| `Could not reach the server (...)` | no network, a wrong `server`, or `CERTIFICATE_VERIFY_FAILED`: see [section 5](#5-the-ca-certificate) |
| `NextIoT refused batch ... (see Telemetry > Problems)` | the readings broke a rule of the device's data model |
| `Outbox full: oldest unsent reading dropped` | offline longer than `queue_size` readings last |
| `The broker refused the device ID or secret (code 5)` | MQTT login; the same secret as HTTPS |
| `The broker refused this device's topics` | the broker's access rules; check `mqtt_topic_prefix` |
| `Could not save the outbox to disk` | `state_dir` is not writable or the disk is full |

## 15. Limits

- One `Device` per device ID and process.
- Over MQTT one message holds at most 4 KB (10 readings); a single reading
  larger than that is dropped. Over HTTPS a batch holds 20 readings.
- No updates over the air: a Python program is updated the way you deploy
  it (git, a package, a container).
