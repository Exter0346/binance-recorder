"""Exchange numbers are strings. What is stored has to be exactly the same number, or nothing at all."""
import random
from decimal import Decimal

import pytest

from recorder.derived import coin_of, times, utc
from recorder.tables import csv_line, scale


def assert_exact(strings, dp, integers):
    assert [Decimal(int(x)).scaleb(-dp) for x in integers] == [Decimal(s) for s in strings]


@pytest.mark.parametrize("strings, dp, integers", [
    (["49889.42", "0.01"], 2, [4988942, 1]),
    (["1.5", "0.125", "3"], 3, [1500, 125, 3000]),
    (["1.500", "20.250"], 2, [150, 2025]),                              # zeros at the end carry nothing
    (["100", "7"], 0, [100, 7]),
    (["0.00000", "0.00"], 0, [0, 0]),
    (["-0.00012300", "0.5"], 6, [-123, 500000]),
    (["1E-7", "2.5e3"], 7, [1, 25_000_000_000]),
    (["9223372036854775807"], 0, [2 ** 63 - 1]),
    (["92233720368547758.07", "1"], 2, [2 ** 63 - 1, 100]),
    (["0.000000000000000001"], 18, [1]),
    ([], 0, []),
])
def test_scale(strings, dp, integers):
    got_dp, got = scale(strings)
    assert (got_dp, got.tolist(), str(got.dtype)) == (dp, integers, "int64")


@pytest.mark.parametrize("strings", [
    ["9223372036854775808"], ["-9223372036854775809"],
    ["0.1", "1e18"],                                                    # each fits, but not with a common scale
    ["92233720368547758.07", "0.001"], ["1e-120"], ["12345678901234567890.5", "1"]])
def test_number_that_does_not_fit_into_int64_is_refused(strings):
    with pytest.raises(OverflowError):
        scale(strings)


@pytest.mark.parametrize("text", ["", "abc", "1.2.3", "nan", "inf", "1,5"])
def test_what_is_not_a_number_is_refused(text):
    with pytest.raises((ArithmeticError, ValueError)):
        scale(["1.5", text])


def test_scale_keeps_the_previous_count_of_digits_while_it_suffices():
    """Otherwise the scale of a pair would jump with every batch that happens to consist of round numbers."""
    assert scale(["10.00", "20.00"], keep=2)[0] == 2
    assert scale(["10.50"], keep=1)[0] == 1
    assert scale(["10.555"], keep=1)[0] == 3
    assert scale([], keep=4)[0] == 4


def test_scale_is_exact_on_random_numbers():
    rng = random.Random(20260101)

    def number(digits):
        whole = str(rng.randrange(10 ** rng.randrange(1, 13)))
        kind = rng.random()
        if kind < 0.05:
            return f"{rng.randrange(1, 1000)}E{rng.randrange(-6, 4)}"
        if kind < 0.1:
            return "0" + "." * (digits > 0) + "0" * digits
        return rng.choice(["", "", "", "-"]) + whole + (f".{rng.randrange(10 ** digits):0{digits}d}" if digits else "")

    for _ in range(3000):
        same, digits = rng.random() < 0.5, rng.randrange(7)
        strings = [number(digits if same else rng.randrange(7)) for _ in range(rng.randrange(1, 12))]
        keep = rng.randrange(6)
        dp, integers = scale(strings, keep)
        assert_exact(strings, dp, integers)
        needed = max(-Decimal(s).normalize().as_tuple().exponent for s in strings)
        assert max(needed, 0) <= dp <= max(needed, keep), (strings, keep)


# ---------------------------------------------------------------------------------------------------- derived columns
@pytest.mark.parametrize("base, coin, many", [
    ("BTC", "BTC", 1), ("1000PEPE", "PEPE", 1000), ("1000000MOG", "MOG", 1_000_000), ("1MBABYDOGE", "BABYDOGE", 1_000_000),
    ("SHIB1000", "SHIB", 1000), ("1INCH", "1INCH", 1), ("币安人生", "币安人生", 1), ("1000X", "", None)])
def test_coin_and_multiplier_from_a_name(base, coin, many):
    assert coin_of(base) == (coin, many)


@pytest.mark.parametrize("numbers, product", [
    (("13", "0.01"), "0.13"), (("2.50", "10000000", "1"), "25000000"), (("0.1", "3"), "0.3"),
    (("1e30", "1e29"), "1" + "0" * 59),
    (("1", None), ""), (("x", "1"), ""), (("inf", "1"), ""), (("1e61", "1"), ""), (("1e-200", "1"), "")])
def test_product_is_exact_or_empty(numbers, product):
    assert times(*numbers) == product


def test_time_for_the_eye():
    assert utc(1_767_225_599_999) == "2025-12-31 23:59:59.999"
    assert utc(10 ** 18) == ""


def test_csv_line_does_not_accept_a_line_break():
    """The file is read line by line, also after a power cut: a value must not span two of them."""
    assert csv_line(["a", None, 1, 'say "hi", all']) == 'a,,1,"say ""hi"", all"\n'
    with pytest.raises(ValueError):
        csv_line(["a\nb"])
