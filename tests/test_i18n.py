"""The texts of the window: both languages say the same, whatever the recorder may report has words, and the words fit the numbers."""
import re
from datetime import datetime
from string import Formatter

import pytest
from test_recording import SECTIONS, table

import reader
from gui_i18n import GB, LANGUAGES, MB, TEXTS, Translator
from recorder import codes

both_languages = pytest.mark.parametrize("language", LANGUAGES)

# An example of every parameter in docs/STATUS.md
PARAMETERS = {"free_gb": 29.8, "limit_gb": 30, "status": 451, "body": "restricted location", "error": "KeyError('x')", "pair": "BTCUSDT",
              "minutes": 12, "matched": 7, "added": 13, "more": 2, "live": 79, "total": 80, "count": 1234, "seconds": 95}


def placeholders(text: str) -> list[tuple[str, str]]:
    """(name, format). Word forms and dates are written differently in every language, everything else is the same."""
    return sorted((name, "forms" if "|" in spec else "date" if "%" in spec else spec)
                  for _, name, spec, _ in Formatter().parse(text) if name is not None)


# ---------------------------------------------------------------------------------------------------- the two languages
def test_both_languages_have_the_same_texts():
    assert set(TEXTS) == set(LANGUAGES) == {"ru", "en"}
    assert TEXTS["ru"].keys() == TEXTS["en"].keys()
    assert all(text for texts in TEXTS.values() for text in texts.values())
    assert not [key for key, text in TEXTS["en"].items() if re.search("[а-яё]", text, re.IGNORECASE)], "not translated"


def test_placeholders_are_the_same_in_both_languages():
    ru, en = ({key: placeholders(text) for key, text in TEXTS[language].items()} for language in ("ru", "en"))
    assert ru == en


# ---------------------------------------------------------------------------------------------------- codes of status.json
@both_languages
@pytest.mark.parametrize("enum", [enum for enum in SECTIONS if enum is not codes.State], ids=lambda enum: enum.__name__)
def test_every_code_has_a_text_and_the_documented_parameters_are_enough_for_it(language, enum):
    tr, documented = Translator(language), table(SECTIONS[enum])
    for code in enum:
        names = re.findall(r"`(\w+)`", documented[code][0])
        pairs = {"pairs": 3 if enum is codes.Problem else ["BTCUSDT", "ETHUSDT"]}       # a count there, names everywhere else
        text = tr.message({"code": str(code), **{name: (PARAMETERS | pairs)[name] for name in names}})
        assert text
        assert not set("{}[]") & set(text), text


@both_languages
def test_states_actions_and_sources_have_texts(language):
    titles = {"disk": "stopped_disk", "error": "stopped_error"}         # the window calls these two by names of its own
    states = {titles.get(state, str(state)) for state in codes.State}
    assert states | set(map(str, codes.Action)) | set(reader.SOURCES) <= TEXTS[language].keys()


def test_whole_error_is_the_cause_and_the_action():
    """The example of docs/STATUS.md."""
    error = {"code": "NO_INTERNET", "action": "CONNECTING_AGAIN"}
    assert Translator("en").trouble(error) == "no internet connection, connecting again"
    assert Translator("ru").trouble(error) == "нет интернета, подключаюсь снова"
    assert Translator("en").trouble(error | {"action": None}) == "no internet connection"


@pytest.mark.parametrize("language, more, text", [
    ("ru", 0, "пропущены (на бирже не торгуются): AUSDT, BUSDT"), ("ru", 3, "пропущены (на бирже не торгуются): AUSDT, BUSDT и ещё 3"),
    ("en", 0, "skipped (not trading on the exchange): AUSDT, BUSDT"),
    ("en", 3, "skipped (not trading on the exchange): AUSDT, BUSDT and 3 more")])
def test_long_list_is_cut_short(language, more, text):
    assert Translator(language).message({"code": "PAIRS_NOT_TRADING", "pairs": ["AUSDT", "BUSDT"], "more": more}) == text


# ---------------------------------------------------------------------------------------------------- words and numbers
HOURS_RU = "1 час, 2 часа, 5 часов, 11 часов, 12 часов, 21 час, 22 часа, 25 часов, 101 час, 111 часов"
HOURS_EN = "1 hour, 2 hours, 5 hours, 11 hours, 12 hours, 21 hours, 22 hours, 25 hours, 101 hours, 111 hours"
FORMS = {
    ("ru", "total"): HOURS_RU, ("ru", "total_days"): HOURS_RU, ("en", "total"): HOURS_EN, ("en", "total_days"): HOURS_EN,
    ("ru", "free_days"): "1 день, 2 дня, 5 дней, 11 дней, 12 дней, 21 день, 22 дня, 25 дней, 101 день, 111 дней",
    ("ru", "PAIRS_LIVE"): "1 пара, 2 пары, 5 пар, 11 пар, 12 пар, 21 пара, 22 пары, 25 пар, 101 пара, 111 пар",
    ("ru", "some_pairs_hint"): "1 пары, 2 пар, 5 пар, 11 пар, 12 пар, 21 пары, 22 пар, 25 пар, 101 пары, 111 пар",  # genitive
    ("en", "free_days"): "1 day, 2 days, 5 days, 11 days, 12 days, 21 days, 22 days, 25 days, 101 days, 111 days",
    ("en", "PAIRS_LIVE"): "1 pair, 2 pairs, 5 pairs, 11 pairs, 12 pairs, 21 pairs, 22 pairs, 25 pairs, 101 pairs, 111 pairs",
    ("en", "some_pairs_hint"): "1 pair, 2 pairs, 5 pairs, 11 pairs, 12 pairs, 21 pairs, 22 pairs, 25 pairs, 101 pairs, 111 pairs"}


@pytest.mark.parametrize("language, key", FORMS)
def test_word_agrees_with_its_number(language, key):
    tr = Translator(language)
    for expected in FORMS[language, key].split(", "):
        n = int(expected.split()[0])
        text = tr(key, days=n, hours=n, total=n, live=n, missing=1)
        assert re.search(rf"\b{expected}\b", text), text


def test_every_word_that_depends_on_a_number_is_checked_above():
    assert set(FORMS) == {(language, key) for language in LANGUAGES for key, text in TEXTS[language].items() if "|" in text}


@pytest.mark.parametrize("key, params, ru, en", [
    ("number", {"n": 0}, "0", "0"),
    ("number", {"n": 999}, "999", "999"),
    ("number", {"n": 1_234_567}, "1 234 567", "1,234,567"),
    ("LIQUIDATIONS", {"count": 5758}, "ликвидаций: 5 758", "liquidations: 5,758"),
    ("free_days", {"days": 1200}, "хватит на 1 200 дней", "enough for 1,200 days"),
    ("total_days", {"hours": 1201, "days": 50.04}, "Всего записано: 1 201 час (50,0 дня)", "Total recorded: 1,201 hours (50.0 days)"),
    ("clock_fast", {"seconds": 7.34}, "Часы ПК спешат на 7,3 с, на запись не влияет", "PC clock is 7.3 s fast, recording is not affected"),
    ("size", {"bytes": 0}, "0 МБ", "0 MB"),
    ("size", {"bytes": 700 * MB}, "700 МБ", "700 MB"),
    ("size", {"bytes": GB}, "1,0 ГБ", "1.0 GB"),
    ("size", {"bytes": 99.5 * GB}, "99,5 ГБ", "99.5 GB"),
    ("size", {"bytes": 668.3 * GB}, "668 ГБ", "668 GB"),
])
def test_numbers_and_sizes(key, params, ru, en):
    assert [Translator(language)(key, **params) for language in ("ru", "en")] == [ru, en]


@pytest.mark.parametrize("seconds, ru, en", [
    (0, "0:00:00", "0:00:00"), (59.9, "0:00:59", "0:00:59"), (60, "0:01:00", "0:01:00"), (7384, "2:03:04", "2:03:04"),
    (86_399, "23:59:59", "23:59:59"), (86_400, "1 д 0:00:00", "1 d 0:00:00"), (12 * 86_400 + 7384, "12 д 2:03:04", "12 d 2:03:04")])
def test_running_time(seconds, ru, en):
    assert [Translator(language)("timer", seconds=seconds) for language in ("ru", "en")] == [ru, en]


@pytest.mark.parametrize("seconds, ru, en", [
    (10, "10 с", "10 s"), (59, "59 с", "59 s"), (60, "1 мин", "1 min"), (3599, "59 мин", "59 min"), (3600, "1 ч", "1 h"),
    (90_000, "25 ч", "25 h")])
def test_time_without_connection_is_rough(seconds, ru, en):
    message = {"code": "NO_CONNECTION", "seconds": seconds}
    assert [Translator(language).message(message) for language in ("ru", "en")] == [f"нет связи {ru}", f"offline for {en}"]


def test_moment():
    when = datetime(2026, 1, 2, 3, 4)
    assert Translator("ru")("last_trouble", when=when, trouble="x") == "Последний сбой в 03:04: x"
    assert Translator("en")("last_trouble", when=when, trouble="x") == "Last problem at 03:04: x"
