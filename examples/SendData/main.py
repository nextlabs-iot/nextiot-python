"""Send data: two values every 30 seconds, the smallest NextIoT program.

    export NEXTIOT_SERVER=https://iot.example.org/api/v1
    export NEXTIOT_DEVICE_ID=pi-001
    export NEXTIOT_DEVICE_SECRET=...        # Devices > the device > Credentials
    python3 main.py
"""

import os
import random
import time

import nextiot

device = nextiot.Device(
    server=os.environ.get("NEXTIOT_SERVER", "https://iot.example.org/api/v1"),
    device_id=os.environ.get("NEXTIOT_DEVICE_ID", "pi-001"),
    device_secret=os.environ.get("NEXTIOT_DEVICE_SECRET", "DEVICE_SECRET"),
)
device.start()

while True:
    # Your sensor here.
    device.add("temperature", round(20 + random.random() * 5, 1), "C")
    device.add("humidity", random.randint(35, 60), "%")
    device.send()
    print("sent;", device.status())
    time.sleep(30)
