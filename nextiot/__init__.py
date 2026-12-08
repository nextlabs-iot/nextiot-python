"""NextIoT for Python: send data, run commands and send logs from a Linux
computer (a Raspberry Pi, a gateway, a PC) to NextIoT.

Only Python's standard library is used (Python 3.8 or newer).
"""

from .device import Command, CommandFailed, Device, __version__

__all__ = ["Command", "CommandFailed", "Device", "__version__"]
