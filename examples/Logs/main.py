"""Device logs: your program's log lines on the device's Logs tab.

Python's logging module sends its records through device.log_handler();
device.info(), .warning() and .error() write a line directly. An error is
sent at once, the rest every 10 seconds.
"""

import logging
import os
import time

import nextiot

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("pump")

device = nextiot.Device(
    server=os.environ.get("NEXTIOT_SERVER", "https://iot.example.org/api/v1"),
    device_id=os.environ.get("NEXTIOT_DEVICE_ID", "pi-001"),
    device_secret=os.environ.get("NEXTIOT_DEVICE_SECRET", "DEVICE_SECRET"),
)
logging.getLogger().addHandler(device.log_handler(logging.INFO))
device.start()

log.info("started")
cycle = 0
while True:
    cycle += 1
    log.info("cycle %d", cycle)
    if cycle % 5 == 0:
        log.warning("pressure low in cycle %d", cycle)
    if cycle % 20 == 0:
        log.error("pump stalled in cycle %d", cycle)
    time.sleep(15)
