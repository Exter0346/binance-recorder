"""Goes on with a recording that a reboot or a power cut has ended. Windows runs this at logon if the box in the window is ticked.

If the recording was stopped on purpose or is running already, nothing happens. There is no window and no console.
"""
from recorder.supervisor import resume

if __name__ == "__main__":
    resume()
