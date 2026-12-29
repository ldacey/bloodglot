"""Judges for the rounding, precision, and default text of T-SQL date and time types.

The rules come from the Microsoft Learn pages "datetime", "smalldatetime", "datetime2",
and "CAST and CONVERT". DATETIME rounds to .000, .003, or .007 seconds. SMALLDATETIME
rounds to minutes. Both convert to text with style 0, and newer types use style 121.
"""

from __future__ import annotations

import datetime as dt
import json
import re
from collections import Counter
from pathlib import Path

import duckdb
import pytest
from conftest import compile_sql
from test_external_judges import (
    BatchEvaluatorClient,
    _evaluate_batch,
    _pair_payload,
    _statement_payload,
)

PAIRS_PATH = (
    Path(__file__).parents[1] / "corpus" / "sql" / "sqlglot" / "sql_pairs.jsonl"
)
TYPE_NAMES = re.compile(
    r"\b(SMALLDATETIME|DATETIMEOFFSET|DATETIME2|DATETIME)\b(?!\s*\()", re.IGNORECASE
)
COLUMN_TYPES = {
    "legacy": "DATETIME",
    "small": "SMALLDATETIME",
    "modern": "DATETIME2",
    "clock": "TIME",
}
MOMENT = dt.datetime(2024, 1, 2, 3, 4, 5)
ROUND_TRIPS = (
    "SELECT CAST(CAST(d AS DATETIME) AS VARCHAR(30)) AS y FROM t",
    "SELECT CAST(CAST(d AS SMALLDATETIME) AS VARCHAR(30)) AS y FROM t",
    "SELECT CONVERT(VARCHAR(30), CAST(d AS DATETIME), 121) AS y FROM t",
    "SELECT CONVERT(SMALLDATETIME, s, 120) AS y FROM t",
    "SELECT TRY_CAST(s AS DATETIME) AS y, CAST(s AS DATETIME2) AS z FROM t",
    "SELECT CAST(s AS DATETIMEOFFSET) AS y FROM t",
)
CLOSED_QUERIES = (
    "SELECT CAST(legacy AS VARCHAR(30)) AS y FROM t",
    "SELECT CAST(small AS VARCHAR(30)) AS y FROM t",
    "SELECT CAST(modern AS VARCHAR(30)) AS y FROM t",
    "SELECT CAST(clock AS VARCHAR(16)) AS y FROM t",
    "SELECT UPPER(legacy) AS y FROM t",
    "SELECT CAST(legacy AS DATETIME2) AS y FROM t",
    "SELECT CAST(modern AS DATETIME) AS y FROM t",
    "SELECT CAST(untyped AS DATETIME) AS y FROM t",
    "SELECT 1 AS y FROM t WHERE legacy = modern",
    "SELECT 1 AS y FROM t WHERE legacy <= '2024-12-31 23:59:59.999'",
)


def _stored_datetime(moment: dt.datetime) -> dt.datetime:
    """Rounds a value to the 1/300 second ticks of DATETIME and shows milliseconds.

    Args:
        moment: Value with millisecond precision.
    """
    milliseconds = moment.microsecond // 1000
    ticks = (milliseconds * 3 + 5) // 10
    shown = (ticks * 10 + 1) // 3
    return moment.replace(microsecond=0) + dt.timedelta(milliseconds=shown)


def _stored_smalldatetime(moment: dt.datetime) -> dt.datetime:
    """Rounds a value to minutes, up from 29.999 seconds.

    Args:
        moment: Value with millisecond precision.
    """
    minute = moment.replace(second=0, microsecond=0)
    rounds_up = moment - minute >= dt.timedelta(seconds=29, milliseconds=999)
    return minute + dt.timedelta(minutes=1) if rounds_up else minute


def _legacy_text(moment: dt.datetime) -> str:
    """Formats a value with CONVERT style 0, the default of DATETIME.

    Args:
        moment: Stored value.
    """
    hour = moment.hour % 12 or 12
    return f"{moment:%b} {moment.day:>2} {moment.year} {hour:>2}:{moment:%M%p}"


def test_rounding_model_follows_the_documented_examples() -> None:
    """Checks the model against the increments and examples of the vendor pages."""
    endings = {
        _stored_datetime(MOMENT.replace(microsecond=value * 1000)).microsecond
        // 1000
        % 10
        for value in range(1000)
    }
    assert endings == {0, 3, 7}
    last = dt.datetime(2024, 1, 1, 23, 59, 59, 999000)
    assert _stored_datetime(last) == dt.datetime(2024, 1, 2)

    early = dt.datetime(2003, 5, 8, 12, 35, 29, 998000)
    late = early.replace(microsecond=999000)
    assert _stored_smalldatetime(early).minute == 35
    assert _stored_smalldatetime(late).minute == 36
    assert _legacy_text(MOMENT) == "Jan  2 2024  3:04AM"


def test_datetime_literals_compile_only_when_the_stored_value_is_equal() -> None:
    """Compares all milliseconds with the rounding model and runs the kept ones."""
    moments = [MOMENT.replace(microsecond=value * 1000) for value in range(1000)]
    texts = [moment.isoformat(" ", "milliseconds") for moment in moments]
    responses = _evaluate_batch(
        [
            _statement_payload(
                f"SELECT CAST('{text}' AS DATETIME) AS y", "tsql", "duckdb"
            )
            for text in texts
        ]
    )
    connection = duckdb.connect()

    for moment, text, response in zip(moments, texts, responses, strict=True):
        stored = _stored_datetime(moment)
        assert (response["status"] == "compiled") == (stored == moment), text
        if response["status"] == "compiled":
            assert connection.execute(response["sql"]).fetchall() == [(stored,)]


def test_smalldatetime_literals_compile_only_on_whole_minutes() -> None:
    """Compares seconds with the rounding model and runs the kept value."""
    moments = [MOMENT.replace(second=second) for second in range(60)]
    responses = _evaluate_batch(
        [
            _statement_payload(
                f"SELECT CAST('{moment.isoformat(' ')}' AS SMALLDATETIME) AS y",
                "tsql",
                "duckdb",
            )
            for moment in moments
        ]
    )
    for moment, response in zip(moments, responses, strict=True):
        stored = _stored_smalldatetime(moment)
        assert (response["status"] == "compiled") == (stored == moment)
        if response["status"] == "compiled":
            assert duckdb.execute(response["sql"]).fetchall() == [(stored,)]


@pytest.mark.parametrize("sql", ROUND_TRIPS)
def test_tsql_round_trips_keep_the_text(
    evaluator: BatchEvaluatorClient, sql: str
) -> None:
    """Verifies the exact text, because sqlglot writes DATETIME as DATETIME2.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: T-SQL query.
    """
    assert compile_sql(evaluator, "tsql", "tsql", sql, COLUMN_TYPES)["sql"] == sql


def test_corpus_round_trips_keep_every_date_and_time_type() -> None:
    """Counts the type names in every T-SQL corpus source and in its output."""
    pairs = [
        json.loads(line) for line in PAIRS_PATH.read_text(encoding="utf-8").splitlines()
    ]
    sources = sorted(
        {pair["source_sql"] for pair in pairs if pair["source_dialect"] == "tsql"}
    )
    responses = _evaluate_batch(
        [_pair_payload(source, "tsql", "tsql") for source in sources]
    )
    checked = 0
    for source, response in zip(sources, responses, strict=True):
        if response["status"] != "compiled":
            continue
        names = Counter(name.upper() for name in TYPE_NAMES.findall(source))
        emitted = Counter(name.upper() for name in TYPE_NAMES.findall(response["sql"]))
        assert emitted == names, source
        checked += bool(names)
    assert checked > 0


@pytest.mark.parametrize("sql", CLOSED_QUERIES)
def test_changed_values_and_texts_fail_closed(
    evaluator: BatchEvaluatorClient, sql: str
) -> None:
    """Verifies that rounding and default text never cross to DuckDB or Databricks.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: T-SQL query.
    """
    for target in ("duckdb", "databricks"):
        response = compile_sql(evaluator, "tsql", target, sql, COLUMN_TYPES)
        assert response["status"] == "failed_closed", (target, response["sql"])


@pytest.mark.parametrize("width", [4, 10, 16, 19])
def test_short_datetime2_text_equals_style_121(
    evaluator: BatchEvaluatorClient, width: int
) -> None:
    """Runs a DATETIME2 text cast that ends before the fraction digits.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        width: Length of the character type.
    """
    response = compile_sql(
        evaluator,
        "tsql",
        "duckdb",
        f"SELECT CAST(modern AS VARCHAR({width})) AS y FROM t",
        COLUMN_TYPES,
    )
    assert response["status"] == "compiled", response["diagnostics"]
    connection = duckdb.connect()
    connection.execute("CREATE TABLE t (modern TIMESTAMP)")
    moments = [MOMENT, MOMENT.replace(microsecond=120000)]
    connection.executemany("INSERT INTO t VALUES (?)", [[moment] for moment in moments])

    expected = [(f"{moment:%Y-%m-%d %H:%M:%S}"[:width],) for moment in moments]
    assert connection.execute(response["sql"]).fetchall() == expected
    assert _legacy_text(MOMENT)[:width] != expected[0][0]
