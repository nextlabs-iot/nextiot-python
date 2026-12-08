"""Timestamps and offline buffer: every reading keeps the time it was
measured and waits on disk while NextIoT cannot be reached, across
restarts of the program and of the computer.
"""

import os
import random
import time

import nextiot

device = nextiot.Device(
    server=os.environ.get("NEXTIOT_SERVER", "https://iot.example.org/api/v1"),
    device_id=os.environ.get("NEXTIOT_DEVICE_ID", "pi-001"),
    device_secret=os.environ.get("NEXTIOT_DEVICE_SECRET", "DEVICE_SECRET"),
    state_dir=os.path.expanduser("~/.nextiot"),  # the outbox lives here
    queue_size=10000,  # readings kept while offline; the oldest go first
)
device.start()

while True:
    # Measured every 10 s, each with its own time...
    for _ in range(6):
        device.add_at("temperature", round(20 + random.random() * 5, 2), time.time(), "C")
        time.sleep(10)
    # ...and sent once a minute. Nothing leaves the outbox before NextIoT's
    # receipt says it was stored.
    device.send()
    status = device.status()
    print(f"waiting: {status['queued']}, dropped: {status['dropped']}, {status['last_error'] or 'ok'}")
