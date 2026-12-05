# %% common
import csv
import json
import logging
import os
import platform
import re
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from datetime import UTC, date, datetime, time as midnight_time, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from statistics import median
from xml.etree import ElementTree as ET

log = logging.getLogger("prime.hw4")


def dates_for_variant(variant):
    if type(variant) is not int or variant < 1:
        raise ValueError("Номер варианта должен быть целым положительным числом.")
    first = date(2025, 4, 7) + timedelta(days=variant - 1)
    days = [first + timedelta(days=offset) for offset in range(7)]
    currency = ("USD", "CNY", "JPY")[(variant - 1) % 3]
    return days, currency


def configure_logging(path=None):
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
    handlers = [logging.StreamHandler()]
    if path:
        handlers.append(logging.FileHandler(path, encoding="utf-8"))
    formatter = logging.Formatter("%(asctime)sZ %(levelname)s %(message)s",
                                  datefmt="%Y-%m-%dT%H:%M:%S")
    formatter.converter = time.gmtime
    for handler in handlers:
        handler.setFormatter(formatter)
    for handler in log.handlers[:]:
        log.removeHandler(handler)
        handler.close()
    log.propagate = False
    log.setLevel(logging.INFO)
    for handler in handlers:
        log.addHandler(handler)


def load_settings(env_file=None):
    from dotenv import find_dotenv, load_dotenv

    if env_file is None:
        env_file = find_dotenv(usecwd=True)
    elif not Path(env_file).is_file():
        raise ValueError("Указанный файл настроек .env не найден.")
    if env_file:
        # Парсер .env не должен выводить содержимое некорректной строки.
        logging.getLogger("dotenv.main").setLevel(logging.ERROR)
        load_dotenv(env_file, interpolate=False)


# %% storage
PG_DAILY_SQL = """
SELECT (paid_at AT TIME ZONE 'UTC')::date AS day,
       count(*) AS attempts,
       count(*) FILTER (WHERE status = 'success') AS successful,
       (100 * coalesce(sum(amount) FILTER (WHERE status = 'success'), 0))::bigint
           AS revenue_kopecks
FROM prime.payments
WHERE paid_at >= %(start)s AND paid_at < %(stop)s
GROUP BY 1
ORDER BY 1
"""

CH_DAILY_SQL = """
SELECT toDate(paid_at, 'UTC') AS day,
       count() AS attempts,
       countIf(status = 'success') AS successful,
       toInt64(100 * sumIf(amount, status = 'success')) AS revenue_kopecks
FROM prime.payments
WHERE paid_at >= toDateTime64({start:String}, 9, 'UTC')
  AND paid_at <  toDateTime64({stop:String}, 9, 'UTC')
GROUP BY day
ORDER BY day
"""

VARIANT_SQL = """
SELECT variant,
       DATE '2025-04-07' + (variant::int - 1) AS first_day,
       DATE '2025-04-07' + (variant::int + 5) AS last_day,
       (ARRAY['USD', 'CNY', 'JPY'])[(variant::int - 1) % 3 + 1] AS currency
FROM prime.hw3_variants
WHERE login = current_user
"""

DB_NAMES = {"postgresql": "PostgreSQL", "clickhouse": "ClickHouse"}
DAILY_FIELDS = ("day", "attempts", "successful", "revenue_kopecks")


class StorageError(RuntimeError):
    """Ошибка хранилища с сообщением, пригодным для журнала."""


def setting(name):
    value = os.getenv(name)
    if not value:
        raise StorageError(f"В настройках отсутствует {name}.")
    return value


def db_error_reason(exc):
    # Сообщения драйверов могут содержать строку подключения.
    checks = (
        (("operation not permitted",), "сетевой доступ запрещён"),
        (("password authentication failed", "authentication failed", "unauthorized"), "ошибка аутентификации"),
        (("certificate verify failed",), "проверка сертификата TLS"),
        (("timeout", "timed out"), "тайм-аут"),
        (("connection refused",), "соединение отклонено"),
        (("could not translate host name", "name resolution"), "ошибка DNS"),
        (("permission denied", "access denied"), "доступ отклонён"),
    )
    message = str(exc).casefold()
    reason = next((label for tokens, label in checks if any(t in message for t in tokens)), None)
    sqlstate = getattr(exc, "sqlstate", None)
    code = getattr(exc, "code", None)
    details = [type(exc).__name__]
    if reason:
        details.append(reason)
    if isinstance(sqlstate, str) and re.fullmatch(r"[A-Z0-9]{5}", sqlstate):
        details.append(f"SQLSTATE {sqlstate}")
    if type(code) is int:
        details.append(f"код {code}")
    return ", ".join(details)


@contextmanager
def payment_connection(database):
    phase = "подключение"
    try:
        if database == "postgresql":
            import psycopg

            dsn = setting("PRIME_DSN")
            if dsn.startswith("postgresql+psycopg://"):
                dsn = dsn.replace("postgresql+psycopg://", "postgresql://", 1)
            connection = psycopg.connect(dsn, connect_timeout=10, autocommit=True)
        else:
            import clickhouse_connect

            try:
                port = int(setting("CH_PORT"))
            except ValueError:
                raise StorageError("CH_PORT должен быть номером порта.") from None
            connection = clickhouse_connect.get_client(
                host=setting("CH_HOST"), port=port, database=setting("CH_DATABASE"),
                username=setting("CH_USER"), password=setting("CH_PASSWORD"),
                secure=True, connect_timeout=10, send_receive_timeout=125,
                query_retries=0,
            )
        with closing(connection):
            phase = "запрос"
            yield connection
            phase = "закрытие соединения"
    except Exception as exc:
        reason = str(exc) if isinstance(exc, StorageError) else db_error_reason(exc)
        raise StorageError(f"{DB_NAMES[database]} ({phase}) — {reason}") from None


def account_variant():
    with payment_connection("postgresql") as connection:
        row = connection.execute(VARIANT_SQL).fetchone()
    if row is None:
        raise StorageError("Для текущего учебного логина вариант не найден.")
    variant, first, last, currency = row
    days, expected = dates_for_variant(variant)
    if (first, last, currency) != (days[0], days[-1], expected):
        raise StorageError("Даты или валюта варианта расходятся с формулой задания.")
    return variant, first, last, currency


def payment_parameters(database, days):
    start = datetime.combine(days[0], midnight_time.min, UTC)
    stop = datetime.combine(days[-1] + timedelta(days=1), midnight_time.min, UTC)
    if database == "postgresql":
        return {"start": start, "stop": stop}
    return {name: ts.strftime("%Y-%m-%d %H:%M:%S")
            for name, ts in (("start", start), ("stop", stop))}


def query_daily(connection, database, parameters):
    if database == "postgresql":
        return connection.execute(PG_DAILY_SQL, parameters).fetchall()
    return connection.query(CH_DAILY_SQL, parameters=parameters).result_rows


def complete_days(rows, days):
    values = {day: (int(attempts), int(successful), int(revenue))
              for day, attempts, successful, revenue in rows}
    return [dict(zip(DAILY_FIELDS, (day.isoformat(), *values.get(day, (0, 0, 0)))))
            for day in days]


def postgres_daily(days):
    with payment_connection("postgresql") as connection:
        rows = query_daily(connection, "postgresql", payment_parameters("postgresql", days))
    return complete_days(rows, days)


def verify_daily(left, right):
    for pg, ch in zip(left, right, strict=True):
        if pg != ch:
            raise StorageError(
                f"Расхождение за {pg['day']} (UTC). "
                f"PostgreSQL: {pg}; ClickHouse: {ch}."
            )


def peak_mib() -> float:
    """Пиковый RSS текущего процесса за всё время его работы, МиБ."""
    if sys.platform == "win32":
        import psutil

        return psutil.Process().memory_info().peak_wset / 2**20

    import resource

    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (2**20 if sys.platform == "darwin" else 2**10)


def benchmark_worker(database, variant, repeats):
    days, _ = dates_for_variant(variant)
    samples = []
    parameters = payment_parameters(database, days)
    with payment_connection(database) as connection:
        warm = query_daily(connection, database, parameters)
        for _ in range(repeats):
            start = time.perf_counter_ns()
            rows = query_daily(connection, database, parameters)
            duration_ms = (time.perf_counter_ns() - start) / 1e6
            samples.append(duration_ms)
            if rows != warm:
                raise StorageError("Результат запроса изменился после прогрева.")
    rss = peak_mib()
    return {
        "database": DB_NAMES[database],
        "samples_ms": samples,
        "median_ms": median(samples),
        "peak_mib": rss,
        "daily": complete_days(rows, days),
    }


def worker_entry(database, variant, repeats):
    # stdout — протокол обмена с родительским процессом.
    try:
        payload = benchmark_worker(database, int(variant), int(repeats))
    except StorageError as exc:
        payload = {
            "error": str(exc),
            "failed_at_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        }
    print(json.dumps(payload, ensure_ascii=True))


# %% comparison
def compare_week(variant, repeats=5, worker_source=None):
    if repeats < 3:
        raise ValueError("Для сравнения нужно минимум три повтора.")
    days, currency = dates_for_variant(variant)
    if worker_source is None:
        command = [sys.executable, str(Path(__file__).resolve()), "_worker"]
    else:
        script = worker_source + "\n\nworker_entry(*sys.argv[1:])\n"
        command = [sys.executable, "-c", script]
    results = []
    for database in DB_NAMES:
        run = subprocess.run(
            [*command, database, str(variant), str(repeats)],
            capture_output=True, encoding="utf-8", errors="replace", check=False,
        )
        # Вывод драйвера из дочернего процесса может содержать параметры подключения.
        try:
            result = json.loads(run.stdout)
        except json.JSONDecodeError:
            raise StorageError(
                f"{DB_NAMES[database]} — процесс не вернул результат (код {run.returncode})."
            ) from None
        if "error" in result:
            raise StorageError(f"{result['error']} в {result['failed_at_utc']}")
        results.append(result)
    verify_daily(results[0]["daily"], results[1]["daily"])
    return {
        "variant": variant,
        "first_day": days[0].isoformat(),
        "last_day": days[-1].isoformat(),
        "currency": currency,
        "python_location": f"локально, {platform.system()} {platform.release()}, "
                           f"{platform.machine()}, Python {platform.python_version()}",
        "database_location": "удалённые учебные серверы курса",
        "measured_at_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "results": results,
    }


# %% rates
CBR_URL = "https://www.cbr.ru/scripts/XML_daily.asp"
REQUEST_TIMEOUT = (3.05, 8)
BACKOFF = (0.5, 1.0)
CENT = Decimal("0.01")

RATE_SCHEMA = """
CREATE TABLE IF NOT EXISTS cbr_rates (
    request_date TEXT NOT NULL,
    currency TEXT NOT NULL,
    rate_date TEXT NOT NULL,
    rub_per_unit TEXT NOT NULL,
    PRIMARY KEY (request_date, currency)
)
"""


class RateError(ValueError):
    """Причина, по которой курс нельзя использовать."""


def cbr_number(text):
    return Decimal(text.strip().replace(",", "."))


def parse_rate(xml, day, currency):
    try:
        root = ET.fromstring(xml)
        rate_day = datetime.strptime(root.attrib["Date"], "%d.%m.%Y").date()
        if root.tag != "ValCurs" or rate_day > day:
            raise RateError("неожиданная дата или структура ответа ЦБ")
        for item in root.findall("Valute"):
            if item.findtext("CharCode", "").strip() != currency:
                continue
            unit = item.findtext("VunitRate", "").strip()
            if unit:
                rate = cbr_number(unit)
            else:
                value = cbr_number(item.findtext("Value", ""))
                nominal = cbr_number(item.findtext("Nominal", ""))
                if not nominal.is_finite() or nominal <= 0:
                    raise RateError("некорректный номинал ЦБ")
                rate = value / nominal
            if not rate.is_finite() or rate <= 0:
                raise RateError("некорректный курс ЦБ")
            return rate_day.isoformat(), rate
    except (ET.ParseError, KeyError, InvalidOperation) as exc:
        raise RateError("некорректный XML или число в ответе ЦБ") from exc
    except ValueError as exc:
        if isinstance(exc, RateError):
            raise
        raise RateError("некорректная дата в ответе ЦБ") from exc
    raise RateError(f"валюта {currency} отсутствует в ответе ЦБ")


def fetch_rate(day, currency, get, pause):
    import requests

    for attempt in range(1, len(BACKOFF) + 2):
        retry = False
        try:
            response = get(
                CBR_URL, params={"date_req": day.strftime("%d/%m/%Y")},
                timeout=REQUEST_TIMEOUT, allow_redirects=False,
            )
            status = response.status_code
            if status == 200:
                return parse_rate(response.content, day, currency), None
            reason = f"HTTP {status}"
            retry = status == 429 or 500 <= status < 600
        except requests.Timeout:
            reason, retry = "тайм-аут", True
        except (requests.ConnectionError, requests.exceptions.ChunkedEncodingError):
            reason, retry = "обрыв соединения", True
        except (requests.RequestException, RateError) as exc:
            reason = str(exc) if isinstance(exc, RateError) else type(exc).__name__

        log.warning("ЦБ %s %s, попытка %d/%d — %s",
                    day, currency, attempt, len(BACKOFF) + 1, reason)
        if not retry or attempt > len(BACKOFF):
            return None, reason
        pause(BACKOFF[attempt - 1])


def read_rates(connection, days, currency):
    rows = connection.execute(
        """SELECT request_date, rate_date, rub_per_unit
           FROM cbr_rates WHERE currency = ? AND request_date BETWEEN ? AND ?""",
        (currency, days[0].isoformat(), days[-1].isoformat()),
    )
    return {request_date: (rate_date, Decimal(rate))
            for request_date, rate_date, rate in rows}


def rates_for_week(cache_path, days, currency, get=None, pause=time.sleep):
    import requests

    cache = Path(cache_path)
    cache.parent.mkdir(parents=True, exist_ok=True)
    errors = {}
    with closing(sqlite3.connect(cache, timeout=10)) as connection, requests.Session() as session:
        connection.execute(RATE_SCHEMA)
        rates = read_rates(connection, days, currency)
        request = session.get if get is None else get
        for day in days:
            key = day.isoformat()
            if key in rates:
                continue
            rate, reason = fetch_rate(day, currency, request, pause)
            if rate is None:
                errors[key] = reason
                continue
            rate_date, value = rate
            with connection:
                connection.execute(
                    """INSERT INTO cbr_rates (request_date, currency, rate_date, rub_per_unit)
                       VALUES (?, ?, ?, ?) ON CONFLICT(request_date, currency) DO NOTHING""",
                    (key, currency, rate_date, str(value)),
                )
        # При параллельном запуске используем запись, которая первой попала в кэш.
        return read_rates(connection, days, currency), errors


REPORT_FIELDS = (*DAILY_FIELDS, "revenue_rub", "currency", "rate_date",
                 "rub_per_unit", "revenue_currency", "fx_issue")


def build_report(daily, variant, cache_path, get=None, pause=time.sleep):
    days, currency = dates_for_variant(variant)
    rates, errors = rates_for_week(cache_path, days, currency, get=get, pause=pause)
    report = []
    for row in daily:
        key = row["day"]
        rubles = (Decimal(row["revenue_kopecks"]) / 100).quantize(CENT)
        rate_date, rate = rates.get(key, (None, None))
        foreign = None if rate is None else (rubles / rate).quantize(CENT, rounding=ROUND_HALF_UP)
        report.append({
            **row, "revenue_rub": rubles, "currency": currency, "rate_date": rate_date,
            "rub_per_unit": rate, "revenue_currency": foreign,
            "fx_issue": errors[key] if rate is None else None,
        })
    return report


def write_report(rows, path):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=REPORT_FIELDS)
        writer.writeheader()
        writer.writerows(rows)


# %% checks
def check_rate_failures(daily, variant):
    from collections import Counter
    from tempfile import TemporaryDirectory
    from types import SimpleNamespace

    days, currency = dates_for_variant(variant)
    target = next(day for day in days if day.weekday() == 6)
    target_key = target.isoformat()
    calls = Counter()
    waits = []

    def fixture(status=None):
        def get(url, *, params, timeout, allow_redirects):
            assert url == CBR_URL and timeout == REQUEST_TIMEOUT and not allow_redirects
            day = datetime.strptime(params["date_req"], "%d/%m/%Y").date()
            calls[day] += 1
            if day == target and status is not None:
                return SimpleNamespace(status_code=status, content=b"")
            effective = day - timedelta(days=1) if day == target else day
            unit = "<VunitRate>12,3456</VunitRate>" if day == target else ""
            xml = f"""<ValCurs Date="{effective:%d.%m.%Y}">
                <Valute><CharCode>{currency}</CharCode><Nominal>100</Nominal>
                <Value>1234,56</Value>{unit}</Valute>
                </ValCurs>"""
            return SimpleNamespace(status_code=200, content=xml.encode())
        return get

    def run(cache, status, expected_calls, expected_waits, records, issue):
        calls.clear()
        waits.clear()
        report = build_report(daily, variant, cache, get=fixture(status), pause=waits.append)
        assert calls == expected_calls, calls
        assert waits == expected_waits, waits
        with closing(sqlite3.connect(cache)) as connection:
            saved = connection.execute("SELECT COUNT(*) FROM cbr_rates").fetchone()[0]
        assert saved == records
        assert len(report) == 7
        assert [tuple(row[k] for k in DAILY_FIELDS) for row in report] == [
            tuple(row[k] for k in DAILY_FIELDS) for row in daily
        ]
        assert [row["day"] for row in report if row["revenue_currency"] is None] == (
            [target_key] if issue else []
        )
        target_row = next(row for row in report if row["day"] == target_key)
        assert target_row["fx_issue"] == issue
        if issue is None:
            assert target_row["rate_date"] == (target - timedelta(days=1)).isoformat()
            assert target_row["rub_per_unit"] == Decimal("12.3456")
            expected = (target_row["revenue_rub"] / Decimal("12.3456")).quantize(
                CENT, rounding=ROUND_HALF_UP,
            )
            assert target_row["revenue_currency"] == expected
        summary = {
            "дата подмены": target_key,
            "запросов за дату": calls[target],
            "всего запросов": sum(calls.values()),
            "записей в SQLite": saved,
            "дней с рублёвыми суммами": len(report),
            "дней без курса": sum(row["rub_per_unit"] is None for row in report),
            "причина пропуска": issue,
        }
        return report, summary

    with TemporaryDirectory(prefix="prime-hw4-test-") as directory:
        cache = Path(directory) / "rates.sqlite3"
        once_each = Counter(days)
        on_503 = once_each + Counter({target: 2})
        _, first = run(cache, 503, on_503, list(BACKOFF), 6, "HTTP 503")
        fixed, second = run(cache, None, Counter({target: 1}), [], 7, None)
        repeated, third = run(cache, None, Counter(), [], 7, None)
        assert fixed == repeated
        fresh_cache = Path(directory) / "rates-403.sqlite3"
        _, fourth = run(fresh_cache, 403, once_each, [], 6, "HTTP 403")
    scenarios = ("503 и повторы", "Курс снова доступен", "Полный кэш", "403 без повтора")
    return [{"сценарий": name, **summary}
            for name, summary in zip(scenarios, (first, second, third, fourth), strict=True)]


# %% cli
def main(argv=None):
    import argparse

    parser = argparse.ArgumentParser(description="ДЗ-4 · Утренняя выручка ПРАЙМ")
    subcommands = parser.add_subparsers(dest="action", required=True)
    for action in ("variant", "report", "compare"):
        subparser = subcommands.add_parser(action)
        subparser.add_argument("--env", type=Path, help="Путь к локальному .env")
        subparser.add_argument("--log", type=Path, help="Файл журнала с временем UTC")
        if action != "variant":
            subparser.add_argument("--variant", type=int, required=True)
            subparser.add_argument("--output", type=Path)
        if action == "report":
            subparser.add_argument("--cache", type=Path, default=Path(".hw4/rates.sqlite3"))
            subparser.add_argument("--check-rates", action="store_true")
        if action == "compare":
            subparser.add_argument("--repeats", type=int, default=5)

    args = parser.parse_args(argv)
    configure_logging(args.log)
    try:
        load_settings(args.env)
        if args.action == "variant":
            variant, first, last, currency = account_variant()
            print(f"Вариант {variant}, {first} — {last}, {currency}")
            return 0
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
        if args.action == "report":
            days, _ = dates_for_variant(args.variant)
            daily = postgres_daily(days)
            rows = build_report(daily, args.variant, args.cache)
            if args.output:
                write_report(rows, args.output)
            else:
                writer = csv.DictWriter(sys.stdout, fieldnames=REPORT_FIELDS)
                writer.writeheader()
                writer.writerows(rows)
            if args.check_rates:
                print(json.dumps(check_rate_failures(daily, args.variant),
                                 ensure_ascii=False, indent=2))
        else:
            result = compare_week(args.variant, args.repeats)
            payload = json.dumps(result, ensure_ascii=False, indent=2)
            if args.output:
                args.output.write_text(payload + "\n", encoding="utf-8")
            print(payload)
    except (StorageError, ValueError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "_worker":
        worker_entry(*sys.argv[2:])
    else:
        sys.exit(main())
