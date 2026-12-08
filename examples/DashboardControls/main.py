"""Dashboard controls: a switch turns an output on and off, a slider runs a
command of your own, and the state is reported back to the dashboard.

On the dashboard, add a Switch widget bound to the command set_pump and a
Slider bound to set_speed (0-100).
"""

import os
import time

import nextiot

device = nextiot.Device(
    server=os.environ.get("NEXTIOT_SERVER", "https://iot.example.org/api/v1"),
    device_id=os.environ.get("NEXTIOT_DEVICE_ID", "pi-001"),
    device_secret=os.environ.get("NEXTIOT_DEVICE_SECRET", "DEVICE_SECRET"),
    state_dir=os.path.expanduser("~/.nextiot"),  # the pump's last state survives a restart
)

speed = 0


def drive_pump(on):
    # Drive your hardware here (a relay on a GPIO, a smart plug, ...).
    print("pump", "on" if on else "off")


# set_pump: true, false or "toggle"; the new state is reported as "pump".
device.bind_output("pump", drive_pump)


@device.on_command("set_speed", description="Fan speed, 0-100")
def set_speed(command):
    global speed
    value = command.as_number()
    if not 0 <= value <= 100:
        return command.fail("speed is 0-100")
    speed = value
    device.add("speed", speed, "%")
    device.send()


@device.on_report_state
def report(device):
    # report_state (from the console, or after a restart) sends these too.
    device.add("speed", speed, "%")


device.start()
while True:
    time.sleep(60)
