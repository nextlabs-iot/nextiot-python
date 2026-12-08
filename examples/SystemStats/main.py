"""Computer health: CPU temperature, load, memory and disk of a Raspberry Pi
(or any Linux computer) every minute, read from /proc and /sys.

Run it as a service that starts with the computer: see nextiot-stats.service
next to this file.
"""

import os
import shutil
import time

import nextiot

device = nextiot.Device(
    server=os.environ.get("NEXTIOT_SERVER", "https://iot.example.org/api/v1"),
    device_id=os.environ.get("NEXTIOT_DEVICE_ID", "pi-001"),
    device_secret=os.environ.get("NEXTIOT_DEVICE_SECRET", "DEVICE_SECRET"),
    state_dir=os.environ.get("NEXTIOT_STATE_DIR", os.path.expanduser("~/.nextiot")),
)


def cpu_temperature():
    try:
        with open("/sys/class/thermal/thermal_zone0/temp") as handle:
            return int(handle.read()) / 1000
    except (OSError, ValueError):
        return None


def memory_used_percent():
    values = {}
    with open("/proc/meminfo") as handle:
        for line in handle:
            name, amount = line.split(":", 1)
            values[name] = int(amount.split()[0])
    return round(100 * (1 - values["MemAvailable"] / values["MemTotal"]), 1)


def uptime_hours():
    with open("/proc/uptime") as handle:
        return round(float(handle.read().split()[0]) / 3600, 2)


device.start()
device.info("stats started")
while True:
    temperature = cpu_temperature()
    if temperature is not None:
        device.add("cpu_temperature", temperature, "C")
    device.add("load_1m", round(os.getloadavg()[0], 2))
    device.add("memory_used", memory_used_percent(), "%")
    disk = shutil.disk_usage("/")
    device.add("disk_used", round(100 * disk.used / disk.total, 1), "%")
    device.add("uptime", uptime_hours(), "h")
    device.send()
    if temperature is not None and temperature > 80:
        device.warning(f"CPU at {temperature:.0f} C")
    time.sleep(60)
