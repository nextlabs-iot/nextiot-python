"""MQTT: data and commands over one MQTT connection instead of HTTPS
requests. Commands arrive at once instead of every few seconds.

The broker is NextIoT's (Devices > the device > Credentials shows its host);
the user name is the device ID and the password the device secret.
"""

import os
import random
import time

import nextiot

device = nextiot.Device(
    server=os.environ.get("NEXTIOT_SERVER", "https://iot.example.org/api/v1"),
    device_id=os.environ.get("NEXTIOT_DEVICE_ID", "pi-001"),
    device_secret=os.environ.get("NEXTIOT_DEVICE_SECRET", "DEVICE_SECRET"),
    mqtt_host=os.environ.get("NEXTIOT_MQTT_HOST", "iot.example.org"),
    mqtt_port=8883,  # TLS; 1883 is not encrypted
    # Send over HTTPS while the broker cannot be reached:
    mqtt_http_fallback=True,
)


@device.on_command("blink", description="Blinks the status light")
def blink(command):
    print("blink!")


device.start()
while True:
    device.add("temperature", round(20 + random.random() * 5, 1), "C")
    device.send()
    status = device.status()
    print("mqtt" if status["mqtt_connected"] else "mqtt down:", status["last_error"])
    time.sleep(30)
