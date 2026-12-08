"""Settings from the console: change the send interval with the set_config
command, no new code. On the device's Commands tab send

    set_config  {"interval": 10}

The value is kept in state_dir, so it holds after a restart too.
"""

import os
import random
import time

import nextiot

device = nextiot.Device(
    server=os.environ.get("NEXTIOT_SERVER", "https://iot.example.org/api/v1"),
    device_id=os.environ.get("NEXTIOT_DEVICE_ID", "pi-001"),
    device_secret=os.environ.get("NEXTIOT_DEVICE_SECRET", "DEVICE_SECRET"),
    state_dir=os.path.expanduser("~/.nextiot"),
)


@device.on_config
def changed(key, value):
    device.info(f"setting {key} is now {value!r}")


device.start()
while True:
    device.add("temperature", round(20 + random.random() * 5, 1), "C")
    device.send()
    interval = device.config("interval", 30)
    if not isinstance(interval, (int, float)) or not 5 <= interval <= 3600:
        interval = 30
    time.sleep(interval)
