"""The "Resume after reboot" box of the window: whether Windows runs resume.pyw when the user logs on.

The registry is the only place where this is kept. Every folder with the program has a value of its own.
"""
import os
import sys
import winreg
import zlib
from contextlib import suppress
from pathlib import Path

from recorder.config import ROOT

KEY = r"Software\Microsoft\Windows\CurrentVersion\Run"          # of the current user


def name() -> str:
    return f"BinanceRecorder-{zlib.crc32(os.path.normcase(ROOT).encode()):08x}"


def command() -> str:
    return f'"{Path(sys.executable).with_name("pythonw.exe")}" "{ROOT / "resume.pyw"}"'


def enabled() -> bool:
    """A value that would start something else, such as a Python that is not used any more, does not count."""
    try:
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, KEY) as key:
            return os.path.normcase(str(winreg.QueryValueEx(key, name())[0])) == os.path.normcase(command())
    except FileNotFoundError:
        return False


def enable(on: bool) -> None:
    with winreg.CreateKeyEx(winreg.HKEY_CURRENT_USER, KEY, access=winreg.KEY_SET_VALUE) as key:
        if on:
            winreg.SetValueEx(key, name(), 0, winreg.REG_SZ, command())
        else:
            with suppress(FileNotFoundError):
                winreg.DeleteValue(key, name())
