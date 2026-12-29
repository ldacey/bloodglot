"""Judges for EXTRACT and DATEPART units against calendar references and live DuckDB runs."""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Callable, Iterator
from decimal import Decimal

import duckdb
import pytest
import sqlglot
from conftest import compile_sql
from sqlglot import exp
from test_external_judges import BatchEvaluatorClient

START = dt.datetime.fromisoformat("2019-12-26T23:59:58.250001")
MOMENTS = [
    START + dt.timedelta(days=step * 9, seconds=step * 3607, milliseconds=step)
    for step in range(300)
] + [None]
DATABRICKS_UNITS: dict[str, Callable[[dt.datetime], int | Decimal]] = {
    "DAYOFWEEK": lambda moment: moment.isoweekday() % 7 + 1,
    "DOW": lambda moment: moment.isoweekday() % 7 + 1,
    "DAYOFWEEK_ISO": lambda moment: moment.isoweekday(),
    "DOW_ISO": lambda moment: moment.isoweekday(),
    "YEAROFWEEK": lambda moment: moment.isocalendar().year,
    "WEEK": lambda moment: moment.isocalendar().week,
    "DOY": lambda moment: moment.timetuple().tm_yday,
    "QTR": lambda moment: (moment.month + 2) // 3,
    "MINS": lambda moment: moment.minute,
    "SECOND": lambda moment: moment.second + Decimal(moment.microsecond) / 1_000_000,
}
DUCKDB_UNITS = [
    "YEAR",
    "YRS",
    "QUARTERS",
    "MON",
    "WEEK",
    "W",
    "WEEKOFYEAR",
    "DAY",
    "DAYOFMONTH",
    "HRS",
    "MIN",
    "SECS",
    "MILLISECOND",
    "MSEC",
    "MICROSECONDS",
    "US",
    "DOW",
    "WEEKDAY",
    "DAYOFWEEK",
    "ISODOW",
    "DOY",
    "DAYOFYEAR",
    "YEARWEEK",
    "ISOYEAR",
    "EPOCH",
    "ERA",
    "DECADE",
    "CENTURY",
    "MILLENNIUM",
    "JULIAN",
    "TIMEZONE",
    "TIMEZONE_HOUR",
    "TIMEZONE_MINUTE",
]
PORTABLE_DUCKDB_UNITS = [
    "DOW",
    "ISODOW",
    "ISOYEAR",
    "WEEK",
    "DOY",
    "QUARTER",
    "HOUR",
    "SECOND",
]
DUCKDB_NAMES = {
    "DAYOFWEEK_ISO": "ISODOW",
    "DAYOFWEEKISO": "ISODOW",
    "YEAROFWEEKISO": "ISOYEAR",
    "YEAROFWEEK": "ISOYEAR",
    "WEEKISO": "WEEK",
}


@pytest.fixture(scope="module")
def calendar() -> Iterator[duckdb.DuckDBPyConnection]:
    """Provides a DuckDB database with moments around several turns of the year."""
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    connection.execute("CREATE TABLE moments (row_id INT, ts TIMESTAMP)")
    connection.executemany(
        "INSERT INTO moments VALUES (?, ?)", list(enumerate(MOMENTS))
    )
    yield connection
    connection.close()


def _values(connection: duckdb.DuckDBPyConnection, sql: str) -> list[object]:
    """Returns the computed column in the order of the moments.

    Args:
        connection: DuckDB database with the moments.
        sql: Query with a row id and one value.
    """
    return [value for _, value in sorted(connection.execute(sql).fetchall())]


@pytest.mark.parametrize("source", ["databricks", "spark"])
@pytest.mark.parametrize("unit", DATABRICKS_UNITS)
def test_databricks_units_match_the_calendar_in_duckdb(
    evaluator: BatchEvaluatorClient,
    calendar: duckdb.DuckDBPyConnection,
    source: str,
    unit: str,
) -> None:
    """Verifies the documented numbering of each Databricks unit after lowering.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        calendar: DuckDB database with the moments.
        source: Source dialect.
        unit: Databricks EXTRACT unit.
    """
    response = compile_sql(
        evaluator, source, "duckdb", f"SELECT row_id, EXTRACT({unit} FROM ts) FROM moments"
    )
    assert response["status"] == "compiled", response["diagnostics"]
    reference = DATABRICKS_UNITS[unit]
    expected = [None if moment is None else reference(moment) for moment in MOMENTS]
    assert _values(calendar, response["sql"]) == expected, response["sql"]


@pytest.mark.parametrize("target", ["databricks", "spark", "snowflake"])
@pytest.mark.parametrize("unit", PORTABLE_DUCKDB_UNITS)
def test_duckdb_units_keep_their_value_on_other_targets(
    evaluator: BatchEvaluatorClient,
    calendar: duckdb.DuckDBPyConnection,
    target: str,
    unit: str,
) -> None:
    """Verifies the lowered arithmetic by reading each target unit by its documentation.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        calendar: DuckDB database with the moments.
        target: Target dialect.
        unit: DuckDB EXTRACT unit.
    """
    source_sql = f"SELECT row_id, EXTRACT({unit} FROM ts) FROM moments"
    response = compile_sql(evaluator, "duckdb", target, source_sql)
    assert response["status"] == "compiled", response["diagnostics"]
    assert sqlglot.parse_one(response["sql"], read=target).find(exp.Extract)

    readable = re.sub(
        r"EXTRACT\((\w+) ",
        lambda match: f"EXTRACT({DUCKDB_NAMES.get(match[1], match[1])} ",
        response["sql"],
    )
    if unit == "SECOND" and target != "snowflake":
        assert "FLOOR(EXTRACT(SECOND" in readable
    assert _values(calendar, readable) == _values(calendar, source_sql), readable


@pytest.mark.parametrize("unit", DUCKDB_UNITS)
def test_duckdb_units_round_trip_with_equal_values(
    evaluator: BatchEvaluatorClient, calendar: duckdb.DuckDBPyConnection, unit: str
) -> None:
    """Verifies that the emitted DuckDB unit returns what the source unit returns.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        calendar: DuckDB database with the moments.
        unit: DuckDB EXTRACT unit.
    """
    source_sql = f"SELECT row_id, EXTRACT({unit} FROM ts) FROM moments"
    response = compile_sql(evaluator, "duckdb", "duckdb", source_sql)
    assert response["status"] == "compiled", response["diagnostics"]
    assert _values(calendar, response["sql"]) == _values(calendar, source_sql)


@pytest.mark.parametrize(
    ("source", "target", "expression"),
    [
        ("tsql", "databricks", "DATEPART(weekday, ts)"),
        ("tsql", "duckdb", "DATEPART(week, ts)"),
        ("snowflake", "databricks", "EXTRACT(DAYOFWEEK FROM ts)"),
        ("snowflake", "duckdb", "EXTRACT(WEEK FROM ts)"),
        ("snowflake", "duckdb", "EXTRACT(YEAROFWEEK FROM ts)"),
        ("duckdb", "databricks", "EXTRACT(EPOCH FROM ts)"),
        ("duckdb", "postgres", "EXTRACT(MILLISECOND FROM ts)"),
        ("databricks", "tsql", "EXTRACT(DAYOFWEEK FROM ts)"),
        ("databricks", "snowflake", "EXTRACT(SECOND FROM ts)"),
    ],
)
def test_units_without_one_meaning_fail_closed(
    evaluator: BatchEvaluatorClient, source: str, target: str, expression: str
) -> None:
    """Verifies that session settings and unequal results stop a lowering.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        target: Target dialect.
        expression: Expression over the column ts.
    """
    sql = f"SELECT row_id, {expression} FROM moments"
    response = compile_sql(evaluator, source, target, sql)
    assert response["reason_code"] == "unsupported_construct", response["sql"]
    assert compile_sql(evaluator, source, source, sql)["status"] == "compiled"


def test_copied_day_of_week_would_change_the_value(
    calendar: duckdb.DuckDBPyConnection,
) -> None:
    """Verifies that the DuckDB unit of the same name counts from another day.

    Args:
        calendar: DuckDB database with the moments.
    """
    naive = _values(calendar, "SELECT row_id, EXTRACT(DOW FROM ts) FROM moments")
    reference = DATABRICKS_UNITS["DOW"]
    assert all(
        value == reference(moment) - 1
        for value, moment in zip(naive, MOMENTS, strict=True)
        if moment is not None
    )
