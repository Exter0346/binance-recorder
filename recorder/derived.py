"""The derived_* columns: what makes liquidations and instruments of different exchanges comparable."""
import re
from datetime import datetime, timedelta
from decimal import Context, Decimal, Inexact, InvalidOperation
from typing import NamedTuple

EXACT = Context(prec=100, Emin=-60, Emax=60, traps=[Inexact, InvalidOperation])


class Contract(NamedTuple):
    coin: str
    per: str | None                     # coins per unit of quantity; None: not constant
    pair: str                           # the same pair on Binance futures


def coin_of(base: str) -> tuple[str, int | None]:
    """Coin and multiplier from a name: 1000PEPE -> (PEPE, 1000). A single letter left over (1000X) is ambiguous -> ("", None)."""
    if base == "SHIB1000":              # the only name of this kind, on Bybit
        return "SHIB", 1000
    m = re.fullmatch(r"(1M|10{3,})(\D.*)", base)
    if not m:
        return base, 1
    return (m[2], 10 ** 6 if m[1] == "1M" else int(m[1])) if len(m[2]) > 1 else ("", None)


def times(*numbers: str) -> str:
    """The exact product of numbers given as strings, in plain notation; empty if it is not exact or they are not numbers."""
    try:
        x = Decimal(1)
        for n in numbers:
            x = EXACT.multiply(x, Decimal(n))
        return format(x.normalize(EXACT), "f") if x.is_finite() else ""
    except (ArithmeticError, ValueError, TypeError):
        return ""


def utc(ms: int) -> str:
    """Exchange time for the eye; empty if unusable, the number itself stays in its own column."""
    try:
        return (datetime(1970, 1, 1) + timedelta(milliseconds=ms)).isoformat(" ", "milliseconds")
    except OverflowError:
        return ""
