"""Judges for INTERVAL arithmetic and AT TIME ZONE against vendor rules and live DuckDB."""

from __future__ import annotations

import calendar
import datetime as dt
import re
from collections import Counter
from dataclasses import dataclass
from itertools import product

import duckdb
import pytest
import sqlglot
from conftest import compile_request
from sqlglot import exp
from test_external_judges import (
    BatchEvaluatorClient,
    _assert_same_meaning,
    _evaluate_batch,
)

type Moment = dt.date | dt.datetime
type Operand = Moment | int | str | None

TARGETS = ("duckdb", "databricks", "spark", "snowflake")
SOURCES = (*TARGETS, "postgres", "trino", "mysql", "bigquery")
CALENDAR_MONTHS = {"YEAR": 12, "QUARTER": 3, "MONTH": 1}
CLOCK_STEPS = {
    "WEEK": dt.timedelta(weeks=1),
    "DAY": dt.timedelta(days=1),
    "HOUR": dt.timedelta(hours=1),
    "MINUTE": dt.timedelta(minutes=1),
    "SECOND": dt.timedelta(seconds=1),
    "MILLISECOND": dt.timedelta(milliseconds=1),
    "MICROSECOND": dt.timedelta(microseconds=1),
}
TEXT_ONLY_UNITS = {
    "postgres": frozenset({"WEEK", "MILLISECOND", "MICROSECOND"}),
    "snowflake": frozenset({"MILLISECOND", "MICROSECOND"}),
}
MISSING_UNITS = {
    "databricks": frozenset({"QUARTER"}),
    "mysql": frozenset({"MILLISECOND"}),
    "postgres": frozenset({"QUARTER"}),
    "spark": frozenset({"QUARTER"}),
    "trino": frozenset({"QUARTER", "MILLISECOND", "MICROSECOND"}),
}
UNITS = (*CALENDAR_MONTHS, *CLOCK_STEPS)
WHOLE_DAY_UNITS = frozenset({*CALENDAR_MONTHS, "WEEK", "DAY"})
ROWS = (
    (dt.date(2024, 1, 31), dt.datetime.fromisoformat("2024-01-31 22:30:05"), 1),
    (dt.date(2024, 2, 29), dt.datetime.fromisoformat("2024-02-29"), -13),
    (dt.date(1999, 12, 31), dt.datetime.fromisoformat("1999-12-31 23:59:59"), 400),
    (None, None, 2),
)
TEXT_UNIT_PATTERN = re.compile(r"INTERVAL '[^']*[A-Za-z]+'", re.IGNORECASE)


@dataclass(frozen=True)
class UndocumentedResult:
    """Shifted date whose result type differs between vendor documents and engines."""

    value: Moment


def _payload(
    text: str,
    source: str,
    target: str,
    column_types: dict[str, str] | None = None,
    mode: str = "expr",
) -> dict[str, object]:
    """Builds the request fields for one compilation.

    Args:
        text: Source SQL.
        source: Source dialect name.
        target: Target dialect name.
        column_types: Optional column types by name.
        mode: Fragment kind, either expr or stmt.
    """
    payload: dict[str, object] = {
        "mode": mode,
        "source_lang": source,
        "target_dialect": target,
        "text": text,
        "column_types": column_types or {},
    }
    if target not in {"databricks", "duckdb", "spark", "snowflake"}:
        payload["allow_unverified_target"] = True
    return payload


def _date_result_units(dialect: str, unit_in_text: bool) -> frozenset[str]:
    """Lists the units for which DATE plus an interval is proven to stay a DATE.

    Args:
        dialect: Dialect that evaluates the expression.
        unit_in_text: Whether the unit is written inside the interval text.
    """
    match dialect:
        case "databricks" | "spark" | "mysql" | "trino":
            return WHOLE_DAY_UNITS
        case "snowflake":
            return WHOLE_DAY_UNITS if unit_in_text else frozenset({"YEAR", "MONTH"})
        case _:
            return frozenset()


def _add_units(moment: Moment, amount: int, unit: str) -> Moment:
    """Shifts a moment on the calendar and clamps to the last day of the month.

    Args:
        moment: Date or timestamp to shift.
        amount: Signed number of units.
        unit: Uppercase singular unit name.
    """
    if unit in CLOCK_STEPS:
        return moment + CLOCK_STEPS[unit] * amount
    months = moment.year * 12 + moment.month - 1 + amount * CALENDAR_MONTHS[unit]
    year, month = months // 12, months % 12 + 1
    last_day = calendar.monthrange(year, month)[1]
    return moment.replace(year=year, month=month, day=min(moment.day, last_day))


def _as_timestamp(moment: Moment) -> dt.datetime:
    """Widens a date to midnight and keeps a timestamp.

    Args:
        moment: Date or timestamp.
    """
    if isinstance(moment, dt.datetime):
        return moment
    return dt.datetime.combine(moment, dt.time())


def _shift(
    dialect: str, base: Moment, amount: int, unit: str, unit_in_text: bool
) -> Moment | UndocumentedResult:
    """Adds an interval with the documented result type of one dialect.

    Args:
        dialect: Dialect that evaluates the expression.
        base: Date or timestamp operand.
        amount: Signed number of units.
        unit: Uppercase singular unit name.
        unit_in_text: Whether the unit is written inside the interval text.
    """
    if isinstance(base, dt.datetime):
        return _add_units(base, amount, unit)
    widened = _add_units(_as_timestamp(base), amount, unit)
    if unit in _date_result_units(dialect, unit_in_text):
        return dt.date(widened.year, widened.month, widened.day)
    is_undocumented = dialect == "snowflake" and unit in {"WEEK", "QUARTER"}
    if is_undocumented or (dialect == "trino" and unit not in WHOLE_DAY_UNITS):
        return UndocumentedResult(widened)
    return widened


def _evaluate(
    node: exp.Expr, dialect: str, row: dict[str, Operand], unit_in_text: bool
) -> Operand | UndocumentedResult:
    """Evaluates a temporal expression from the vendor rules, without bloodglot code.

    Args:
        node: Parsed expression.
        dialect: Dialect that evaluates the expression.
        row: Column values by name.
        unit_in_text: Whether interval units are written inside the interval text.
    """

    def value_of(child: exp.Expr) -> Operand | UndocumentedResult:
        return _evaluate(child, dialect, row, unit_in_text)

    match node:
        case exp.Paren():
            return value_of(node.this)
        case exp.Column():
            return row[node.name]
        case exp.Neg():
            operand = value_of(node.this)
            return None if operand is None else -int(operand)
        case exp.Literal():
            return int(node.this)
        case exp.Cast():
            operand = value_of(node.this)
            if isinstance(operand, UndocumentedResult):
                operand = operand.value
            if operand is None:
                return None
            widened = _as_timestamp(operand)
            return widened.date() if node.to.is_type("date") else widened
        case exp.Add() | exp.Sub():
            base, interval = node.this, node.expression
            if isinstance(base, exp.Interval):
                base, interval = interval, base
            sign = -1 if isinstance(node, exp.Sub) else 1
            unit = interval.unit.name.upper().removesuffix("S")
            operand, amount = value_of(base), value_of(interval.this)
        case exp.DateAdd() | exp.TimestampAdd() | exp.TsOrDsAdd() | exp.DatetimeAdd():
            sign, unit = 1, node.unit.name.upper()
            operand, amount = value_of(node.this), value_of(node.expression)
            if isinstance(operand, dt.date) and not isinstance(operand, dt.datetime):
                shifted = _shift("duckdb", operand, int(amount), unit, unit_in_text)
                return UndocumentedResult(shifted)
        case _:
            message = f"unexpected node in temporal judge: {node!r}"
            raise AssertionError(message)
    if operand is None or amount is None:
        return None
    return _shift(dialect, operand, sign * int(amount), unit, unit_in_text)


def _reference_values(sql: str, dialect: str) -> list[Operand | UndocumentedResult]:
    """Evaluates one expression for every sample row with the vendor rules.

    Args:
        sql: Expression over the columns d, ts and n.
        dialect: Dialect that evaluates the expression.
    """
    tree = sqlglot.parse_one(sql, read=dialect)
    unit_in_text = TEXT_UNIT_PATTERN.search(sql) is not None
    return [
        _evaluate(tree, dialect, {"d": day, "ts": moment, "n": count}, unit_in_text)
        for day, moment, count in ROWS
    ]


def _fetch_rows(query: str) -> list[tuple[Operand, ...]]:
    """Runs one query on a separate DuckDB connection.

    Args:
        query: DuckDB query text.
    """
    with duckdb.connect() as connection:
        return connection.execute(query).fetchall()


def _duckdb_values(expressions: list[str]) -> list[list[Operand]]:
    """Runs expressions for every sample row in live DuckDB and groups values by expression.

    Args:
        expressions: DuckDB expressions over the columns d, ts and n.
    """
    with duckdb.connect() as connection:
        connection.execute(
            "CREATE TABLE samples (row_id INTEGER, d DATE, ts TIMESTAMP, n INTEGER)"
        )
        connection.executemany(
            "INSERT INTO samples VALUES (?, ?, ?, ?)",
            [(index, *row) for index, row in enumerate(ROWS)],
        )
        rows = connection.execute(
            f"SELECT {', '.join(expressions)} FROM samples ORDER BY row_id"
        ).fetchall()
    return [list(values) for values in zip(*rows, strict=True)]


def _interval_spellings(dialect: str, amount: int, unit: str) -> list[str]:
    """Writes one interval in every form that the dialect accepts.

    Args:
        dialect: Dialect that reads the interval.
        amount: Signed number of units.
        unit: Uppercase singular unit name.
    """
    spellings: list[str] = []
    if unit in MISSING_UNITS.get(dialect, frozenset()):
        return spellings
    if unit not in TEXT_ONLY_UNITS.get(dialect, frozenset()):
        spellings.append(f"INTERVAL '{amount}' {unit}")
    if dialect in {"duckdb", "databricks", "spark", "snowflake", "postgres"}:
        spellings.append(f"INTERVAL '{amount} {unit.lower()}s'")
    if dialect in {"duckdb", "databricks", "spark", "mysql", "bigquery"} and amount > 0:
        spellings.append(f"INTERVAL {amount} {unit}")
    if dialect == "duckdb":
        spellings.append(f"INTERVAL (n) {unit}")
    if dialect in {"mysql", "bigquery"}:
        spellings.append(f"INTERVAL n {unit}")
    return spellings


def test_shifts_keep_value_and_type_on_every_target() -> None:
    """Compares every lowered shift with the source rules and with live DuckDB."""
    cases = [
        (source, target, f"{column} {operator} {interval}")
        for source, target in product(SOURCES, TARGETS)
        if source != target
        for amount, unit in product((1, 13, -2), UNITS)
        for interval in _interval_spellings(source, amount, unit)
        for column, operator in product(("d", "ts"), ("+", "-"))
    ]
    responses = _evaluate_batch(
        [
            _payload(
                sql,
                source,
                target,
                {
                    "d": "DATE",
                    "ts": "DATETIME" if source == "bigquery" else "TIMESTAMP",
                    "n": "INTEGER",
                },
            )
            for source, target, sql in cases
        ]
    )

    compiled: Counter[tuple[str, str]] = Counter()
    executed: list[tuple[str, list[Operand | UndocumentedResult]]] = []
    for (source, target, sql), response in zip(cases, responses, strict=True):
        expected = _reference_values(sql, source)
        is_documented = not any(
            isinstance(value, UndocumentedResult) for value in expected
        )
        label = f"{source} to {target}: {sql} became {response['sql']!r}"
        assert (response["status"] == "compiled") is is_documented, label
        if not is_documented:
            assert response["reason_code"] == "operator_ambiguous", label
            continue

        compiled[source, target] += 1
        assert _reference_values(response["sql"], target) == expected, label
        if target == "duckdb":
            executed.append((response["sql"], expected))

    live_values = _duckdb_values([sql for sql, _ in executed])
    for (sql, expected), values in zip(executed, live_values, strict=True):
        assert values == expected, sql
    assert set(compiled) == {
        (source, target)
        for source, target in product(SOURCES, TARGETS)
        if source != target
    }


def test_reference_rules_agree_with_live_duckdb() -> None:
    """Checks the calendar arithmetic of the reference against DuckDB itself."""
    expressions = [
        f"{column} {operator} {interval}"
        for amount, unit in product((1, 13, -2), UNITS)
        for interval in _interval_spellings("duckdb", amount, unit)
        for column, operator in product(("d", "ts"), ("+", "-"))
    ]
    for sql, values in zip(expressions, _duckdb_values(expressions), strict=True):
        assert values == _reference_values(sql, "duckdb"), sql


def test_reference_rules_reject_the_uncast_translation() -> None:
    """Checks that copying the source text would change the result type."""
    sql = "d + INTERVAL '5' DAY"
    assert _reference_values(sql, "duckdb") != _reference_values(sql, "spark")
    assert _reference_values(sql, "snowflake") != _reference_values(
        "d + INTERVAL '5 days'", "snowflake"
    )


def _assert_duckdb_result(
    evaluator: BatchEvaluatorClient, source: str, sql: str, expected: Moment
) -> None:
    """Compiles an expression to DuckDB and compares the live value and type.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Dialect of the expression.
        sql: Source expression.
        expected: Value that the source engine returns.
    """
    response = compile_request(evaluator, source, "duckdb", sql, "expr")
    assert response["status"] == "compiled", response["diagnostics"]

    [(actual,)] = _fetch_rows(f"SELECT {response['sql']}")
    assert (type(actual), actual) == (type(expected), expected)


@pytest.mark.parametrize(
    ("source", "sql", "expected"),
    [
        (
            "postgres",
            "date '2001-09-28' + interval '1 hour'",
            dt.datetime.fromisoformat("2001-09-28 01:00:00"),
        ),
        (
            "postgres",
            "timestamp '2001-09-28 01:00' + interval '23 hours'",
            dt.datetime.fromisoformat("2001-09-29"),
        ),
        (
            "postgres",
            "timestamp '2001-09-28 23:00' - interval '23 hours'",
            dt.datetime.fromisoformat("2001-09-28"),
        ),
        ("trino", "date '2012-08-08' + interval '2' day", dt.date(2012, 8, 10)),
        ("trino", "date '2012-08-08' - interval '2' day", dt.date(2012, 8, 6)),
        (
            "trino",
            "timestamp '2012-10-31 01:00' + interval '1' month",
            dt.datetime.fromisoformat("2012-11-30 01:00:00"),
        ),
        ("databricks", "DATE'2021-03-20' + INTERVAL '2' MONTH", dt.date(2021, 5, 20)),
        (
            "snowflake",
            "CAST('2023-04-15' AS DATE) + INTERVAL '1 year'",
            dt.date(2024, 4, 15),
        ),
        (
            "snowflake",
            "'2026-04-01'::DATE + INTERVAL '3' DAYS",
            dt.datetime.fromisoformat("2026-04-04"),
        ),
        (
            "mysql",
            "CAST('2018-05-01' AS DATE) + INTERVAL 1 DAY",
            dt.date(2018, 5, 2),
        ),
        (
            "mysql",
            "CAST('2018-12-31 23:59:59' AS DATETIME) + INTERVAL 1 SECOND",
            dt.datetime.fromisoformat("2019-01-01"),
        ),
    ],
)
def test_vendor_examples_return_the_documented_value(
    evaluator: BatchEvaluatorClient, source: str, sql: str, expected: Moment
) -> None:
    """Runs vendor documentation examples in DuckDB and compares value and type.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Dialect of the documentation example.
        sql: Example expression.
        expected: Documented result.
    """
    _assert_duckdb_result(evaluator, source, sql, expected)


@pytest.mark.parametrize(
    ("source", "sql", "expected"),
    [
        ("databricks", "DATE'2024-01-01' + INTERVAL '1' DAY", dt.date(2024, 1, 2)),
        ("databricks", "DATE'2024-01-01' + INTERVAL '1' WEEK", dt.date(2024, 1, 8)),
    ],
)
def test_warehouse_runs_return_the_observed_value(
    evaluator: BatchEvaluatorClient, source: str, sql: str, expected: Moment
) -> None:
    """Runs expressions from a live warehouse in DuckDB and compares value and type.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Dialect of the warehouse.
        sql: Expression that ran on the warehouse.
        expected: Result that the warehouse returned.
    """
    _assert_duckdb_result(evaluator, source, sql, expected)


@pytest.mark.parametrize(
    ("session_zone", "sql", "expected"),
    [
        (
            "America/Los_Angeles",
            "TIMESTAMP '2001-02-16 20:38:40' AT TIME ZONE 'America/Denver'",
            "2001-02-16 19:38:40-08",
        ),
        (
            "America/Los_Angeles",
            "CAST('2001-02-16 20:38:40-05' AS TIMESTAMPTZ) AT TIME ZONE 'America/Denver'",
            "2001-02-16 18:38:40",
        ),
        (
            "America/Los_Angeles",
            "TIMESTAMP '2001-02-16 20:38:40' AT TIME ZONE 'Asia/Tokyo' AT TIME ZONE 'America/Chicago'",
            "2001-02-16 05:38:40",
        ),
        (
            "America/Denver",
            "CAST('2005-04-02 12:00:00-07' AS TIMESTAMPTZ) + INTERVAL '1 day'",
            "2005-04-03 12:00:00-06",
        ),
        (
            "America/Denver",
            "CAST('2005-04-02 12:00:00-07' AS TIMESTAMPTZ) + INTERVAL '24 hours'",
            "2005-04-03 13:00:00-06",
        ),
    ],
)
def test_postgres_zone_examples_return_the_documented_value(
    evaluator: BatchEvaluatorClient, session_zone: str, sql: str, expected: str
) -> None:
    """Runs PostgreSQL time zone examples in DuckDB under the documented session zone.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        session_zone: Session time zone of the example.
        sql: Example expression.
        expected: Documented result as text.
    """
    response = compile_request(evaluator, "postgres", "duckdb", sql, "expr")
    assert response["status"] == "compiled", response["diagnostics"]

    with duckdb.connect() as connection:
        connection.execute(f"SET TimeZone = '{session_zone}'")
        query = f"SELECT CAST({response['sql']} AS VARCHAR)"
        assert connection.execute(query).fetchall() == [(expected,)]


@pytest.mark.parametrize(
    "sql",
    [
        "DATE '2024-01-31' + INTERVAL '1' MONTH",
        "DATE '2024-01-31' + INTERVAL 1 DAYS",
        "INTERVAL 1 DAY + DATE '2024-01-31'",
        "TIMESTAMP '2024-01-31 10:00:00' - INTERVAL '90 mins'",
        "TIMESTAMP '2024-01-31 10:00:00' - INTERVAL '30'",
        "CAST('10:00:00' AS TIME) + INTERVAL 15 HOUR",
        "INTERVAL '1.5 DAY'",
        "INTERVAL '1.5' DAY",
        "INTERVAL '-1.5 months'",
        "INTERVAL '3 yrs' + INTERVAL '2 mons'",
        "INTERVAL (1 + 2) WEEK",
        "2 * INTERVAL '3 hrs'",
        "DATE_ADD(DATE '2024-01-31', INTERVAL '250' MILLISECOND)",
        "TIMESTAMP '2001-02-16 20:38:40' AT TIME ZONE 'America/Denver'",
        "TIMESTAMP '2001-02-16 20:38:40' AT TIME ZONE 'Asia/Tokyo' AT TIME ZONE 'UTC'",
        "(TIMESTAMP '2001-02-16 20:38:40' + INTERVAL 1 DAY) AT TIME ZONE 'UTC'",
        "CAST('2001-02-16 20:38:40-05'::TIMESTAMPTZ AT TIME ZONE 'UTC' AS DATE)",
    ],
)
def test_duckdb_round_trip_returns_the_same_value(
    evaluator: BatchEvaluatorClient, sql: str
) -> None:
    """Runs DuckDB source text and its round trip and compares type and value.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: DuckDB expression.
    """
    response = compile_request(evaluator, "duckdb", "duckdb", sql, "expr")
    assert response["status"] == "compiled", response["diagnostics"]

    template = "SELECT typeof(({0})), CAST(({0}) AS VARCHAR)"
    source_rows = _fetch_rows(template.format(sql))
    assert _fetch_rows(template.format(response["sql"])) == source_rows
    _assert_same_meaning(
        f"SELECT {sql}", f"SELECT {response['sql']}", "duckdb", "round trip"
    )


@pytest.mark.parametrize(
    ("dialect", "sql", "expected"),
    [
        ("snowflake", "d + INTERVAL '3' DAYS", "d + INTERVAL '3' DAY"),
        ("snowflake", "d + INTERVAL '3 days'", "d + INTERVAL '3 DAY'"),
        ("postgres", "d + INTERVAL '1.5 days'", "d + INTERVAL '1.5 DAY'"),
        ("postgres", "d + INTERVAL '1.5' DAY", "d + INTERVAL '1.5' DAY"),
        ("mysql", "d - INTERVAL n + 1 DAY", "d - INTERVAL (n + 1) DAY"),
        ("trino", "ts + INTERVAL -'6' DAY", "ts + INTERVAL -'6' DAY"),
        ("tsql", "ts AT TIME ZONE 'UTC'", "ts AT TIME ZONE 'UTC'"),
        (
            "postgres",
            "(ts + INTERVAL '1 day') AT TIME ZONE z",
            "(ts + INTERVAL '1 DAY') AT TIME ZONE z",
        ),
        (
            "postgres",
            "ts AT TIME ZONE 'UTC' + INTERVAL '1 day'",
            "ts AT TIME ZONE 'UTC' + INTERVAL '1 DAY'",
        ),
    ],
)
def test_native_round_trip_keeps_the_interval_form(
    evaluator: BatchEvaluatorClient, dialect: str, sql: str, expected: str
) -> None:
    """Checks that a round trip keeps the interval form that decides the result type.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        dialect: Source and target dialect.
        sql: Source expression.
        expected: Emitted expression.
    """
    response = compile_request(evaluator, dialect, dialect, sql, "expr")
    assert (response["status"], response["sql"]) == ("compiled", expected)
    _assert_same_meaning(f"SELECT {sql}", f"SELECT {expected}", dialect, "round trip")


@pytest.mark.parametrize(
    ("source", "target", "sql", "column_types", "reason_code"),
    [
        ("duckdb", "duckdb", "INTERVAL '1 day 2 hours'", {}, "unsupported_construct"),
        ("duckdb", "duckdb", "INTERVAL n DAY", {}, "unsupported_construct"),
        ("spark", "spark", "INTERVAL (n) DAY", {}, "unsupported_construct"),
        ("spark", "spark", "INTERVAL 5 HOURS 30 MINUTES", {}, "unsupported_construct"),
        ("spark", "spark", "INTERVAL 1 QUARTER", {}, "unsupported_construct"),
        ("trino", "trino", "INTERVAL '1-2' YEAR TO MONTH", {}, "unsupported_construct"),
        ("postgres", "postgres", "INTERVAL '3' weeks", {}, "unsupported_construct"),
        ("tsql", "tsql", "INTERVAL '1' DAY", {}, "unsupported_construct"),
        ("duckdb", "spark", "INTERVAL '1' DAY", {}, "unsupported_construct"),
        ("duckdb", "spark", "2 * INTERVAL '1' DAY", {}, "unsupported_construct"),
        ("duckdb", "spark", "d + INTERVAL '1.5 days'", {"d": "DATE"}, "operator_ambiguous"),
        ("duckdb", "spark", "d + INTERVAL (n) DAY", {"d": "DATE"}, "operator_ambiguous"),
        ("duckdb", "spark", "s + INTERVAL 1 DAY", {"s": "VARCHAR"}, "operator_ambiguous"),
        ("duckdb", "snowflake", "d + INTERVAL 1 DAY", {}, "operator_ambiguous"),
        ("duckdb", "snowflake", "z + INTERVAL 1 DAY", {"z": "TIMESTAMPTZ"}, "unsupported_construct"),
        ("duckdb", "spark", "z + INTERVAL 48 HOUR", {"z": "TIMESTAMPTZ"}, "unsupported_construct"),
        ("spark", "duckdb", "d + INTERVAL 1 DAY", {}, "operator_ambiguous"),
        ("mysql", "duckdb", "d + INTERVAL 1 DAY", {}, "operator_ambiguous"),
        ("snowflake", "duckdb", "d + INTERVAL '1' WEEK", {"d": "DATE"}, "operator_ambiguous"),
        ("oracle", "duckdb", "d + INTERVAL '1' DAY", {"d": "DATE"}, "unsupported_construct"),
        ("duckdb", "spark", "ts AT TIME ZONE 'UTC'", {"ts": "TIMESTAMP"}, "unsupported_construct"),
        ("postgres", "duckdb", "ts AT TIME ZONE 'UTC'", {}, "unsupported_construct"),
        ("postgres", "duckdb", "ts AT TIME ZONE 'UTC+3'", {"ts": "TIMESTAMP"}, "unsupported_construct"),
        ("snowflake", "snowflake", "ts AT TIME ZONE 'UTC'", {}, "parse_incomplete"),
    ],
)
def test_unproven_forms_fail_closed(
    evaluator: BatchEvaluatorClient,
    source: str,
    target: str,
    sql: str,
    column_types: dict[str, str],
    reason_code: str,
) -> None:
    """Checks that forms without a proven meaning are rejected with a reason.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect name.
        target: Target dialect name.
        sql: Source expression.
        column_types: Column types by name.
        reason_code: Expected reason code.
    """
    response = compile_request(evaluator, source, target, sql, "expr", column_types)
    assert (response["status"], response["reason_code"]) == (
        "failed_closed",
        reason_code,
    )


def test_lineage_reports_columns_inside_temporal_nodes(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Compares the columns used inside intervals and zones with sqlglot."""
    sql = (
        "WITH x AS (SELECT a + INTERVAL (b + 1) DAY AS p, c AT TIME ZONE e AS q FROM t) "
        "SELECT p, q FROM x WHERE p > f - INTERVAL (g) HOUR"
    )
    payload = _payload(sql, "duckdb", "duckdb", mode="stmt")
    response = evaluator.evaluate({"id": "lineage", **payload})
    assert response["status"] == "compiled", response["diagnostics"]

    names = {column.name for column in sqlglot.parse_one(sql).find_all(exp.Column)}
    reported = {name.rsplit(".", 1)[-1] for name in response["used_columns"]}
    assert reported == names
    outputs = {entry["name"]: entry["inputs"] for entry in response["outputs"]}
    assert outputs == {"p": ["t.a", "t.b"], "q": ["t.c", "t.e"]}
