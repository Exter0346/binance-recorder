"""Texts of the recorder window in Russian and English, with the number, duration and plural rules of each language.

TEXTS holds everything the window shows. Lower-case keys are parts of the window; upper-case keys are the codes of
status.json (recorder/codes.py, docs/STATUS.md), whose parameters fill the placeholders. A placeholder may carry a format
that depends on the language:

    {n:,}               thousands separated
    {n:.1f}             decimal comma or point
    {n:pair|pairs}      the form of the word that goes with the number (Russian has three: 1 пара, 2 пары, 5 пар)
    {bytes:size}        megabytes or gigabytes
    {seconds:timer}     1 d 2:03:04
    {seconds:span}      the same roughly, in one unit
    {when:%H:%M}        date and time
    {names}             a list is joined with commas
"""
import ctypes
from datetime import datetime
from string import Formatter
from typing import Any

GB, MB = 2 ** 30, 2 ** 20
LANGUAGES = ("ru", "en")
RUSSIAN = 0x19              # primary language id in Windows

TEXTS = {
    "ru": {
        "app": "Запись Binance",
        # ---------------------------------------------------------------- buttons and captions
        "start": "Старт",
        "stop": "Стоп",
        "force_stop": "Завершить принудительно",
        "open_data": "Папка с данными",
        "open_pairs": "Список пар",
        "open": "Открыть",
        "count": "Сколько пар писать",
        "count_next": "Пар со следующего старта",
        "resume": "Возобновлять после перезагрузки",
        "tile_pairs": "пар на связи",
        "tile_rate": "изменений в секунду",
        "tile_liq": "ликвидаций сегодня",
        "tile_oi": "открытый интерес",
        "tile_today": "записано сегодня",
        "tile_free": "свободно на диске",
        "binance_futures": "Binance фьючерсы",
        "binance_spot": "Binance спот",
        "bybit_futures": "Bybit",
        "okx_futures": "OKX",
        # ---------------------------------------------------------------- values
        "number": "{n:,}",
        "size": "{bytes:size}",
        "timer": "{seconds:timer}",
        "total": "Всего записано: {hours:,} {hours:час|часа|часов}",
        "total_days": "Всего записано: {hours:,} {hours:час|часа|часов} ({days:.1f} дня)",
        "total_counting": "Всего записано: …",
        "books_some": "стаканов собрано {n}",
        "books_all": "стаканы собраны",
        "delisted": "снято с торгов: {n}",
        "rate_note": "во всех стаканах",
        "liq_note": "из них Binance {n:,}",
        "oi_note": "замеров за запись",
        "today_note": "всего {bytes:size}",
        "free_stop": "стоп при {limit} ГБ",
        "free_days": "хватит на {days:,} {days:день|дня|дней}",
        "data_path": "Данные: {path}",
        "clock_unknown": "Сверяю часы с биржей",
        "clock_exact": "Часы ПК идут точно",
        "clock_fast": "Часы ПК спешат на {seconds:.1f} с, на запись не влияет",
        "clock_slow": "Часы ПК отстают на {seconds:.1f} с, на запись не влияет",
        "breaks": "Обрывов связи: {reconnects}, пропусков: {gaps}",
        "no_troubles": "Сбоев не было",
        "last_trouble": "Последний сбой в {when:%H:%M}: {trouble}",
        "last_run": "Последняя запись закончилась {when:%d.%m в %H:%M}, длилась {seconds:timer}",
        "notes": "Список пар: {notes}.",
        "low_space": "Мало места на диске. Когда останется {limit} ГБ, запись остановится сама.",
        # ---------------------------------------------------------------- state: titles and explanations
        "starting": "Запускаю…",
        "connecting": "Подключаюсь к бирже…",
        "connecting_hint": "обычно это несколько секунд",
        "offline": "Нет связи с биржей",
        "offline_hint": "Данные не пишутся уже {seconds:timer}, пробую переподключиться.",
        "offline_why": "Причина: {trouble}.",
        "recording": "Идёт запись",
        "recording_hint": "Окно можно закрыть: запись останется работать в фоне.",
        "first_books_hint": "Собираю начальные стаканы, это 2–3 минуты. Изменения уже пишутся.",
        "books_again_hint": "Обновляю стаканы после сбоя. Изменения уже пишутся.",
        "some_pairs": "Идёт запись, но не всех пар",
        "some_pairs_hint": "Нет данных по {missing} из {total} {total:пары|пар|пар}, восстанавливаю связь. Остальные пишутся.",
        "with_problem": "Идёт запись, но есть сбой",
        "with_problem_hint": "Изменения стаканов пишутся.",
        "not_saved": "Данные не сохраняются",
        "not_saved_hint": "Файлы не записываются: диск не принимает данные или в программе сбой. "
                          "Если не пройдёт само, нажмите «Стоп», затем «Старт».",
        "silent": "Запись не отвечает",
        "silent_hint": "Нет вестей {seconds} с. Если не оживёт, нажмите «Стоп», затем «Старт».",
        "hung_hint": "Вестей от неё нет уже {seconds:timer}, команда «Стоп» не выполнена. Зависшую запись можно завершить принудительно.",
        "restarting": "Перезапускаю после сбоя",
        "restarting_hint": "Запись неожиданно закрылась (код {code}) и запустится снова через {seconds} с. Попытка {attempt}. "
                           "Пока данные не пишутся.",
        "stopping": "Останавливаю…",
        "stopping_hint": "Дописываю последние данные на диск.",
        "stop_queued_hint": "Запись ещё запускается и остановится, как только ответит.",
        "stop_failed_hint": "Не удаётся передать команду «Стоп»: {error}. Пробую снова.",
        "not_stopping": "Запись не останавливается",
        "stop_ignored_hint": "Команда «Стоп» не выполнена уже {seconds:timer}. Запись можно завершить принудительно.",
        "stop_refused_hint": "Не удаётся передать команду «Стоп»: {error}. Запись можно завершить принудительно.",
        "stopped": "Остановлено",
        "stopped_hint": "Нажмите «Старт», и данные начнут сохраняться на диск.",
        "stopped_disk": "Остановлено: мало места",
        "stopped_error": "Остановлено с ошибкой",
        "stopped_error_hint": "Часть данных не записалась на диск.",
        "interrupted": "Запись прервалась",
        "interrupted_hint": "Программа записи неожиданно закрылась {when:%d.%m в %H:%M}: сбой или выключение ПК. "
                            "Сохранено всё, кроме последних минут. Нажмите «Старт», чтобы продолжить.",
        "crash_file": "Отчёт о сбое: {path}",
        # ---------------------------------------------------------------- what came of a button
        "killed": "Зависшая запись завершена. Всё, что она успела сохранить, цело.",
        "bad_count": "Число пар должно быть от 1 до {limit}.",
        "start_failed": "Запись не запустилась. Проверьте Python и его библиотеки в папке {folder} (код {code}).",
        "start_crashed": "Запись не запустилась. Подробности в файле {path}.",
        "start_busy": "Запись не запустилась: в эту папку уже писала другая. Нажмите «Старт» ещё раз.",
        # ---------------------------------------------------------------- questions
        "ok": "Понятно",
        "cancel": "Отмена",
        "close_title": "Запись идёт. Закрыть окно?",
        "close_text": "Если оставить запись в фоне, данные продолжат сохраняться. Остановить её можно, снова открыв это окно.",
        "close_keep": "Оставить запись в фоне",
        "close_stop": "Остановить запись и выйти",
        "kill_title": "Завершить зависшую запись?",
        "kill_text": "Она давно не отвечает. Уже сохранённые файлы останутся целыми, пропадёт только то, что ещё не попало на диск.",
        "kill_yes": "Завершить",
        "kill_wait": "Подождать ещё",
        "kill_failed_title": "Завершить не получилось",
        "kill_failed_text": "Не удалось убедиться, что этот процесс — запись, поэтому он не тронут. Перезагрузите ПК.",
        "no_pairs_title": "Списка пар ещё нет",
        "no_pairs_text": "Список пар появится после первого «Старт».",
        # ---------------------------------------------------------------- errors of the window itself
        "window_error": "В окне записи произошла ошибка. Если запись идёт, она продолжается.\n\n{error}",
        "window_error_import": "Нужны Python 3.11, 3.12 или 3.13 и библиотеки из requirements.txt.",
        "window_error_file": "Подробности в файле {path}",
        # ---------------------------------------------------------------- reason
        "STOP_REQUESTED": "остановлено кнопкой",
        "INTERRUPTED": "остановлено с клавиатуры (Ctrl+C)",
        "DISK_LOW": "На диске осталось меньше {limit_gb} ГБ. Запись остановлена, всё записанное цело. "
                    "Освободите место и нажмите «Старт».",
        # ---------------------------------------------------------------- error
        "NO_INTERNET": "нет интернета",
        "EXCHANGE_TIMEOUT": "биржа не отвечает",
        "EXCHANGE_UNREACHABLE": "нет связи с биржей",
        "REQUEST_REFUSED": "биржа отказала в запросе (код {status}): {body}",
        "INSTRUMENTS_EMPTY": "биржа прислала пустой справочник контрактов",
        "CONNECTION_LOST": "соединение с биржей оборвалось",
        "CONNECTION_REFUSED": "биржа отказала в подключении (код {status})",
        "UNEXPECTED_ERROR": "{error}",
        "INTERNAL_ERROR": "внутренняя ошибка: {error}",
        "DATA_STOPPED": "биржа перестала присылать данные",
        "SUBSCRIPTION_REJECTED": "подписка отклонена биржей",
        "SUBSCRIPTION_UNCONFIRMED": "подписка не подтверждена биржей",
        "CONNECTION_DROPPED": "связь с биржей обрывалась",
        "REQUESTS_LIMITED": "биржа ограничила запросы",
        "SNAPSHOT_FAILED": "не пришёл снимок стакана {pair}",
        "PAIRS_SILENT": "биржа перестала присылать {pairs}",
        "OPEN_INTEREST_FAILED": "не приходил открытый интерес",
        "DISK_WRITE_FAILED": "не удаётся записать на диск",
        "DATA_LOST": "часть данных не записалась и потеряна",
        "LIQ_FILE_BUSY": "файл ликвидаций открыт в другой программе",
        "DISK_TOO_SLOW": "диск не успевает, часть данных потеряна",
        # ---------------------------------------------------------------- error.action
        "CONNECTING_AGAIN": "подключаюсь снова",
        "TRYING_AGAIN": "пробую снова",
        "RECONNECTING": "переподключаюсь",
        "REPLACING_CONNECTION": "меняю соединение",
        "RETRYING": "повторяю",
        "WRITING_LATER": "допишу позже",
        # ---------------------------------------------------------------- problems
        "REQUESTS_PAUSED": "биржа ограничила запросы, снимки и открытый интерес на паузе",
        "NO_SNAPSHOTS": "не приходят снимки стакана, пар: {pairs}",
        "NO_OPEN_INTEREST": "не приходит открытый интерес",
        "NO_MARK_PRICE": "не приходит цена маркировки, пар: {pairs}",
        "NO_LIQUIDATIONS": "ликвидаций нет уже {minutes} мин",
        "LIQ_ROWS_WAITING": "файл ликвидаций не открывается на запись, строки ждут в памяти",
        # ---------------------------------------------------------------- notes
        "PAIRS_NOT_TRADING": "пропущены (на бирже не торгуются): {pairs}",
        "and_more": "{text} и ещё {more}",
        "PAIRS_ADDED": "в pairs.txt подошло пар: {matched}, добавлены самые торгуемые: {added}",
        # ---------------------------------------------------------------- sources
        "PAIRS_LIVE": "{live} / {total} {total:пара|пары|пар}",
        "LIQUIDATIONS": "ликвидаций: {count:,}",
        "CONNECTING": "подключаюсь",
        "WAITING_FOR_FUTURES": "после фьючерсов",
        "NO_SUCH_PAIRS": "этих пар нет",
        "NO_CONNECTION": "нет связи {seconds:span}",
        "RATE_LIMITED": "лимит запросов",
        "TASK_FAILED": "сбой, повторяю",
        "NOT_SAVED": "не пишется на диск",
        "STATUS_FAILED": "сбой показа",
    },
    "en": {
        "app": "Binance Recorder",
        # ---------------------------------------------------------------- buttons and captions
        "start": "Start",
        "stop": "Stop",
        "force_stop": "Force stop",
        "open_data": "Data folder",
        "open_pairs": "Pair list",
        "open": "Open",
        "count": "Pairs to record",
        "count_next": "Pairs from the next start",
        "resume": "Resume after reboot",
        "tile_pairs": "pairs live",
        "tile_rate": "updates per second",
        "tile_liq": "liquidations today",
        "tile_oi": "open interest",
        "tile_today": "recorded today",
        "tile_free": "free disk space",
        "binance_futures": "Binance futures",
        "binance_spot": "Binance spot",
        "bybit_futures": "Bybit",
        "okx_futures": "OKX",
        # ---------------------------------------------------------------- values
        "number": "{n:,}",
        "size": "{bytes:size}",
        "timer": "{seconds:timer}",
        "total": "Total recorded: {hours:,} {hours:hour|hours}",
        "total_days": "Total recorded: {hours:,} {hours:hour|hours} ({days:.1f} days)",
        "total_counting": "Total recorded: …",
        "books_some": "books complete: {n}",
        "books_all": "all books complete",
        "delisted": "delisted: {n}",
        "rate_note": "across all books",
        "liq_note": "{n:,} on Binance",
        "oi_note": "samples in this run",
        "today_note": "{bytes:size} in total",
        "free_stop": "stops at {limit} GB",
        "free_days": "enough for {days:,} {days:day|days}",
        "data_path": "Data: {path}",
        "clock_unknown": "Checking the clock against the exchange",
        "clock_exact": "PC clock is accurate",
        "clock_fast": "PC clock is {seconds:.1f} s fast, recording is not affected",
        "clock_slow": "PC clock is {seconds:.1f} s slow, recording is not affected",
        "breaks": "Disconnects: {reconnects}, gaps: {gaps}",
        "no_troubles": "No problems so far",
        "last_trouble": "Last problem at {when:%H:%M}: {trouble}",
        "last_run": "The last recording ended on {when:%d %b at %H:%M} and ran for {seconds:timer}",
        "notes": "Pair list: {notes}.",
        "low_space": "Disk space is low. Recording will stop by itself when {limit} GB are left.",
        # ---------------------------------------------------------------- state: titles and explanations
        "starting": "Starting…",
        "connecting": "Connecting to the exchange…",
        "connecting_hint": "this usually takes a few seconds",
        "offline": "No connection to the exchange",
        "offline_hint": "Nothing has been recorded for {seconds:timer}, trying to reconnect.",
        "offline_why": "Cause: {trouble}.",
        "recording": "Recording",
        "recording_hint": "You can close this window: recording continues in the background.",
        "first_books_hint": "Loading the initial order books, this takes 2–3 minutes. Updates are already being recorded.",
        "books_again_hint": "Refreshing the order books after a disruption. Updates are already being recorded.",
        "some_pairs": "Recording, but not all pairs",
        "some_pairs_hint": "No data for {missing} of {total} {total:pair|pairs}, reconnecting. The rest are being recorded.",
        "with_problem": "Recording, but there is a problem",
        "with_problem_hint": "Order book updates are being recorded.",
        "not_saved": "Data is not being saved",
        "not_saved_hint": "Files are not being written: the disk does not accept data or the program has failed. "
                          "If this does not pass, press Stop, then Start.",
        "silent": "The recorder is not responding",
        "silent_hint": "No news for {seconds} s. If it does not recover, press Stop, then Start.",
        "hung_hint": "It has been silent for {seconds:timer} and has not carried out the Stop command. You can force it to stop.",
        "restarting": "Restarting after a failure",
        "restarting_hint": "The recorder closed unexpectedly (exit code {code}) and will start again in {seconds} s. Attempt {attempt}. "
                           "Nothing is being recorded meanwhile.",
        "stopping": "Stopping…",
        "stopping_hint": "Writing the last data to disk.",
        "stop_queued_hint": "The recorder is still starting and will stop as soon as it responds.",
        "stop_failed_hint": "Cannot pass on the Stop command: {error}. Trying again.",
        "not_stopping": "The recorder does not stop",
        "stop_ignored_hint": "The Stop command has not been carried out for {seconds:timer}. You can force the recorder to stop.",
        "stop_refused_hint": "Cannot pass on the Stop command: {error}. You can force the recorder to stop.",
        "stopped": "Stopped",
        "stopped_hint": "Press Start to begin saving data to disk.",
        "stopped_disk": "Stopped: low disk space",
        "stopped_error": "Stopped with an error",
        "stopped_error_hint": "Some of the data could not be written to disk.",
        "interrupted": "Recording was interrupted",
        "interrupted_hint": "The recorder closed unexpectedly on {when:%d %b at %H:%M}: a crash or a PC shutdown. "
                            "Everything except the last few minutes is saved. Press Start to continue.",
        "crash_file": "Crash report: {path}",
        # ---------------------------------------------------------------- what came of a button
        "killed": "The hung recorder has been terminated. Everything it managed to save is intact.",
        "bad_count": "The number of pairs must be from 1 to {limit}.",
        "start_failed": "The recorder did not start. Check Python and its libraries in {folder} (exit code {code}).",
        "start_crashed": "The recorder did not start. Details are in {path}.",
        "start_busy": "The recorder did not start: another one was writing to this folder. Press Start again.",
        # ---------------------------------------------------------------- questions
        "ok": "OK",
        "cancel": "Cancel",
        "close_title": "Recording is on. Close the window?",
        "close_text": "In the background the recorder keeps saving data. To stop it, open this window again.",
        "close_keep": "Keep recording in the background",
        "close_stop": "Stop recording and exit",
        "kill_title": "Terminate the hung recorder?",
        "kill_text": "It has not responded for a long time. Saved files stay intact, only data that has not reached the disk is lost.",
        "kill_yes": "Terminate",
        "kill_wait": "Keep waiting",
        "kill_failed_title": "Could not terminate",
        "kill_failed_text": "The process could not be confirmed to be the recorder, so it was left alone. Restart the PC.",
        "no_pairs_title": "No pair list yet",
        "no_pairs_text": "The pair list appears after the first Start.",
        # ---------------------------------------------------------------- errors of the window itself
        "window_error": "The recorder window ran into an error. If recording is on, it continues.\n\n{error}",
        "window_error_import": "Python 3.11, 3.12 or 3.13 and the libraries from requirements.txt are required.",
        "window_error_file": "Details are in {path}",
        # ---------------------------------------------------------------- reason
        "STOP_REQUESTED": "stopped with the button",
        "INTERRUPTED": "stopped from the keyboard (Ctrl+C)",
        "DISK_LOW": "Less than {limit_gb} GB of disk space was left. Recording has stopped, everything recorded is intact. "
                    "Free up some space and press Start.",
        # ---------------------------------------------------------------- error
        "NO_INTERNET": "no internet connection",
        "EXCHANGE_TIMEOUT": "the exchange is not responding",
        "EXCHANGE_UNREACHABLE": "the exchange cannot be reached",
        "REQUEST_REFUSED": "the exchange refused a request (code {status}): {body}",
        "INSTRUMENTS_EMPTY": "the exchange sent an empty instrument list",
        "CONNECTION_LOST": "the connection to the exchange was lost",
        "CONNECTION_REFUSED": "the exchange refused the connection (code {status})",
        "UNEXPECTED_ERROR": "{error}",
        "INTERNAL_ERROR": "internal error: {error}",
        "DATA_STOPPED": "the exchange stopped sending data",
        "SUBSCRIPTION_REJECTED": "the exchange rejected the subscription",
        "SUBSCRIPTION_UNCONFIRMED": "the exchange did not confirm the subscription",
        "CONNECTION_DROPPED": "the connection to the exchange broke off",
        "REQUESTS_LIMITED": "the exchange limited requests",
        "SNAPSHOT_FAILED": "no order book snapshot for {pair}",
        "PAIRS_SILENT": "the exchange stopped sending {pairs}",
        "OPEN_INTEREST_FAILED": "open interest was not arriving",
        "DISK_WRITE_FAILED": "cannot write to disk",
        "DATA_LOST": "some of the data was not written and is lost",
        "LIQ_FILE_BUSY": "the liquidations file is open in another program",
        "DISK_TOO_SLOW": "the disk cannot keep up, some of the data is lost",
        # ---------------------------------------------------------------- error.action
        "CONNECTING_AGAIN": "connecting again",
        "TRYING_AGAIN": "trying again",
        "RECONNECTING": "reconnecting",
        "REPLACING_CONNECTION": "replacing the connection",
        "RETRYING": "retrying",
        "WRITING_LATER": "the rows will be added later",
        # ---------------------------------------------------------------- problems
        "REQUESTS_PAUSED": "the exchange limited requests, snapshots and open interest are paused",
        "NO_SNAPSHOTS": "order book snapshots are not arriving, pairs: {pairs}",
        "NO_OPEN_INTEREST": "open interest is not arriving",
        "NO_MARK_PRICE": "mark price is not arriving, pairs: {pairs}",
        "NO_LIQUIDATIONS": "no liquidations for {minutes} min",
        "LIQ_ROWS_WAITING": "the liquidations file cannot be opened for writing, the rows wait in memory",
        # ---------------------------------------------------------------- notes
        "PAIRS_NOT_TRADING": "skipped (not trading on the exchange): {pairs}",
        "and_more": "{text} and {more} more",
        "PAIRS_ADDED": "usable pairs in pairs.txt: {matched}, most traded pairs added: {added}",
        # ---------------------------------------------------------------- sources
        "PAIRS_LIVE": "{live} / {total} {total:pair|pairs}",
        "LIQUIDATIONS": "liquidations: {count:,}",
        "CONNECTING": "connecting",
        "WAITING_FOR_FUTURES": "after futures",
        "NO_SUCH_PAIRS": "no such pairs",
        "NO_CONNECTION": "offline for {seconds:span}",
        "RATE_LIMITED": "rate limited",
        "TASK_FAILED": "failed, retrying",
        "NOT_SAVED": "not being saved",
        "STATUS_FAILED": "status unavailable",
    },
}

# thousands separator, decimal separator, then units: gigabytes, megabytes, days, hours, minutes, seconds
UNITS = {"ru": (" ", ",", "ГБ", "МБ", "д", "ч", "мин", "с"), "en": (",", ".", "GB", "MB", "d", "h", "min", "s")}


def default_language() -> str:
    """Russian on a Russian Windows, English on any other."""
    return "ru" if ctypes.windll.kernel32.GetUserDefaultUILanguage() & 0x3FF == RUSSIAN else "en"


class Translator(Formatter):
    """tr("free_days", days=3) -> the text in the chosen language."""

    def __init__(self, language: str):
        self.language, self.texts = language, TEXTS[language]
        self.thousands, self.point, self.gb, self.mb, self.d, self.h, self.min, self.s = UNITS[language]

    def __call__(self, key: str, /, **params: Any) -> str:
        return self.format(self.texts[key], **params)

    def message(self, message: dict) -> str:
        """The text of a code with parameters from status.json, without its action."""
        text = self(message["code"], **message)
        return self("and_more", text=text, more=message["more"]) if message.get("more") else text

    def trouble(self, error: dict) -> str:
        """The whole error: what happened and what the recorder does about it."""
        return self.message(error) + (f", {self(error['action'])}" if error["action"] else "")

    @staticmethod
    def sentence(text: str) -> str:
        return text[0].upper() + text[1:].rstrip(".") + "."

    # ---------------------------------------------------------------- formats of the placeholders
    def format_field(self, value: Any, spec: str) -> str:
        if isinstance(value, list):
            return ", ".join(value)
        if isinstance(value, datetime):
            return value.strftime(spec)
        if "|" in spec:
            return spec.split("|")[self.plural(value)]
        if spec in ("size", "timer", "span"):
            return getattr(self, spec)(value)
        return super().format_field(value, spec).translate({ord(","): self.thousands, ord("."): self.point}) if spec else str(value)

    def plural(self, n: int) -> int:
        """Which of the word forms goes with the number."""
        if self.language == "en":
            return 0 if n == 1 else 1
        if n % 10 == 1 and n % 100 != 11:
            return 0
        return 1 if n % 10 in (2, 3, 4) and n % 100 not in (12, 13, 14) else 2

    def size(self, n: int) -> str:
        if n < GB:
            return f"{n / MB:.0f} {self.mb}"
        return f"{n / GB:.{0 if n >= 100 * GB else 1}f} {self.gb}".replace(".", self.point)

    def timer(self, seconds: float) -> str:
        days, s = divmod(int(seconds), 86400)
        return (f"{days} {self.d} " if days else "") + f"{s // 3600}:{s // 60 % 60:02}:{s % 60:02}"

    def span(self, s: int) -> str:
        return f"{s} {self.s}" if s < 60 else f"{s // 60} {self.min}" if s < 3600 else f"{s // 3600} {self.h}"
