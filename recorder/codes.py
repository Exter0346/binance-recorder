"""The vocabulary of status.json: codes instead of sentences.

The recorder never writes display text and never makes a decision based on it. Whoever shows the state turns a code and
its parameters into words in whatever language is needed. Every code is unique across the enums below, so one flat
translation table is enough. The full contract, with parameters, is in docs/STATUS.md.

Standard library only: a user interface imports this module on its own.
"""
from enum import IntEnum, StrEnum

STATUS_FORMAT = 1       # status.json: format. Another number, or none: written by another version, the fields cannot be relied on


class State(StrEnum):
    """status.json: state."""
    STARTING = "starting"
    RECORDING = "recording"
    STOPPING = "stopping"
    STOPPED = "stopped"
    DISK = "disk"                                       # stopped by itself: too little free space
    ERROR = "error"                                     # stopped, but some data never reached the disk


class StopReason(StrEnum):
    """status.json: reason.code."""
    STOP_REQUESTED = "STOP_REQUESTED"                   # through the stop file
    INTERRUPTED = "INTERRUPTED"                         # Ctrl+C
    DISK_LOW = "DISK_LOW"                               # free_gb, limit_gb


class Trouble(StrEnum):
    """status.json: error.code, the latest trouble. It stays there after it has passed."""
    NO_INTERNET = "NO_INTERNET"
    EXCHANGE_TIMEOUT = "EXCHANGE_TIMEOUT"
    EXCHANGE_UNREACHABLE = "EXCHANGE_UNREACHABLE"
    REQUEST_REFUSED = "REQUEST_REFUSED"                 # status, body
    INSTRUMENTS_EMPTY = "INSTRUMENTS_EMPTY"
    CONNECTION_LOST = "CONNECTION_LOST"
    CONNECTION_REFUSED = "CONNECTION_REFUSED"           # status
    UNEXPECTED_ERROR = "UNEXPECTED_ERROR"               # error
    INTERNAL_ERROR = "INTERNAL_ERROR"                   # error
    DATA_STOPPED = "DATA_STOPPED"
    SUBSCRIPTION_REJECTED = "SUBSCRIPTION_REJECTED"
    SUBSCRIPTION_UNCONFIRMED = "SUBSCRIPTION_UNCONFIRMED"
    CONNECTION_DROPPED = "CONNECTION_DROPPED"
    REQUESTS_LIMITED = "REQUESTS_LIMITED"
    SNAPSHOT_FAILED = "SNAPSHOT_FAILED"                 # pair
    PAIRS_SILENT = "PAIRS_SILENT"                       # pairs
    OPEN_INTEREST_FAILED = "OPEN_INTEREST_FAILED"
    DISK_WRITE_FAILED = "DISK_WRITE_FAILED"
    DATA_LOST = "DATA_LOST"
    LIQ_FILE_BUSY = "LIQ_FILE_BUSY"
    DISK_TOO_SLOW = "DISK_TOO_SLOW"


class Action(StrEnum):
    """status.json: error.action, what the recorder does about the trouble."""
    CONNECTING_AGAIN = "CONNECTING_AGAIN"
    RECONNECTING = "RECONNECTING"
    REPLACING_CONNECTION = "REPLACING_CONNECTION"
    TRYING_AGAIN = "TRYING_AGAIN"
    RETRYING = "RETRYING"
    WRITING_LATER = "WRITING_LATER"


class Problem(StrEnum):
    """status.json: problems[].code, what is wrong right now. Recomputed every second, so a cured problem disappears."""
    REQUESTS_PAUSED = "REQUESTS_PAUSED"
    NO_SNAPSHOTS = "NO_SNAPSHOTS"                       # pairs
    NO_OPEN_INTEREST = "NO_OPEN_INTEREST"
    NO_MARK_PRICE = "NO_MARK_PRICE"                     # pairs
    NO_LIQUIDATIONS = "NO_LIQUIDATIONS"                 # minutes
    LIQ_ROWS_WAITING = "LIQ_ROWS_WAITING"


class Note(StrEnum):
    """status.json: notes[].code, what the recorder made of pairs.txt."""
    PAIRS_NOT_TRADING = "PAIRS_NOT_TRADING"             # pairs, more
    PAIRS_ADDED = "PAIRS_ADDED"                         # matched, added


class SourceCode(StrEnum):
    """status.json: sources[].code, one line per exchange."""
    PAIRS_LIVE = "PAIRS_LIVE"                           # live, total
    LIQUIDATIONS = "LIQUIDATIONS"                       # count
    CONNECTING = "CONNECTING"
    WAITING_FOR_FUTURES = "WAITING_FOR_FUTURES"
    NO_SUCH_PAIRS = "NO_SUCH_PAIRS"
    NO_CONNECTION = "NO_CONNECTION"                     # seconds
    RATE_LIMITED = "RATE_LIMITED"
    TASK_FAILED = "TASK_FAILED"
    NOT_SAVED = "NOT_SAVED"
    STATUS_FAILED = "STATUS_FAILED"


class ExitCode(IntEnum):
    """Exit code of the recorder process."""
    OK = 0                                              # stopped on request or for lack of disk space, everything is saved
    CRASH = 1                                           # traceback in _state/crash.txt
    USAGE = 2                                           # bad command line (argparse)
    ALREADY_RUNNING = 3                                 # another recorder is writing to the same data folder
    INCOMPLETE = 4                                      # stopped, but some data never reached the disk: State.ERROR
    NO_LIBRARY = 5                                      # a library from requirements.txt is not installed
