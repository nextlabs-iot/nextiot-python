# Changelog

The library is pre-1.0: the API can still change between minor versions.

## 0.6.0

- **MIT license, public repositories.** The library is MIT licensed and has a
  public repository under https://github.com/nextlabs-iot; pip can
  install it from there.
- **First release of NextIoT for Python**, with the rules of NextIoT for
  Arduino and ESP-IDF 0.6.0: timestamped values in an outbox kept on disk
  (`state_dir`) that leaves only on NextIoT's receipt, a batch ID kept across
  retries, refused batches dropped, HTTPS or MQTT (with or without a fallback
  to HTTPS), dashboard switches (`bind_output`) and commands, a command
  delivered twice run once, settings from the console (`set_config`), device
  logs from `device.info()` or Python's `logging`, and the trust report the
  console's Certificates page reads.
- Only Python's standard library, Python 3.8 or newer: MQTT 3.1.1 is built
  in. Runs on Linux (Raspberry Pi), macOS and Windows.
- Installs with pip from the zip, or copy the `nextiot` folder.
