"""Verified server (CA): https is always verified. With no ca_file the
computer's own CAs are used (a NextIoT with a public certificate, e.g. Let's
Encrypt). A NextIoT with a certificate of its own CA gives that CA here:
Settings > Certificates shows it, and whether each device verifies with it.
"""

import os
import time

import nextiot

device = nextiot.Device(
    server=os.environ.get("NEXTIOT_SERVER", "https://iot.example.org/api/v1"),
    device_id=os.environ.get("NEXTIOT_DEVICE_ID", "pi-001"),
    device_secret=os.environ.get("NEXTIOT_DEVICE_SECRET", "DEVICE_SECRET"),
    ca_file=os.environ.get("NEXTIOT_CA_FILE"),  # e.g. /etc/nextiot/ca.pem; None: public CAs
    # The broker is checked against the same CA unless mqtt_ca_file says otherwise.
    mqtt_host=os.environ.get("NEXTIOT_MQTT_HOST"),
)
device.start()

while True:
    device.heartbeat()
    status = device.status()
    # A certificate the CA did not sign shows here as
    # "Could not reach the server (... CERTIFICATE_VERIFY_FAILED ...)".
    print(status["last_error"] or "verified and connected")
    time.sleep(60)
