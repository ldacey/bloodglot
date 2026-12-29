"""Judges for NATURAL JOIN across engines, SQLite comma joins, output names, and CONVERT styles."""

from __future__ import annotations

import datetime as dt
import sqlite3
from typing import cast

import duckdb
import pytest
from test_external_judges import BatchEvaluatorClient, _statement_payload
from test_lineage_judges import OutputEntry

TABLES = {
    "s": ("k INT, x INT", [(1, 10), (2, 20)]),
    "t": ("k INT, a INT", [(1, 100), (3, 300), (4, None)]),
    "u": ("k INT, a INT, b INT", [(1, 100, 7), (2, 200, 8), (3, 9, 9), (4, None, 5)]),
}
SQLITE_QUERIES = (
    "SELECT x, a, b FROM s, t NATURAL JOIN u",
    "SELECT x, t.a, b FROM s, t RIGHT JOIN u ON t.k = u.k",
    "SELECT x, t.a, b FROM s, t FULL JOIN u ON t.k = u.k",
    "SELECT * FROM t NATURAL LEFT JOIN u",
)
PORTED_JOINS = (
    "SELECT k, a, b FROM t NATURAL JOIN u",
    "SELECT k, a, b FROM t NATURAL LEFT JOIN u",
    "SELECT k, a, b FROM t NATURAL RIGHT JOIN u",
    "SELECT k, a, b FROM t NATURAL FULL JOIN u",
)
NAMED_QUERIES = (
    "SELECT (a) FROM t",
    "SELECT ((t.a)), t.k FROM t",
    'SELECT ("A") FROM t',
    "SELECT (d.r.f), d.r.f AS g FROM (SELECT {'f': a} AS r FROM t) AS d",
)
MOMENTS = (
    dt.datetime(1753, 1, 1),
    dt.datetime(2024, 2, 29, 23, 59, 59, 997000),
    dt.datetime(2026, 12, 9, 7, 5, 3),
    dt.datetime(9999, 12, 31, 12),
    None,
)
STYLE_LAYOUTS = {
    20: "%Y-%m-%d %H:%M:%S",
    23: "%Y-%m-%d",
    112: "%Y%m%d",
    120: "%Y-%m-%d %H:%M:%S",
}
STYLED_CASTS = (
    ("DATETIME", "VARCHAR(10)", 120),
    ("DATETIME", "VARCHAR(7)", 120),
    ("DATETIME", "VARCHAR(19)", 120),
    ("DATETIME", "VARCHAR(16)", 20),
    ("DATETIME", "VARCHAR", 120),
    ("DATETIME", "NVARCHAR(30)", 23),
    ("DATETIME", "CHAR(8)", 112),
    ("DATETIME", "VARCHAR(6)", 112),
    ("DATE", "VARCHAR(10)", 120),
    ("DATE", "VARCHAR(30)", 23),
    ("DATE", "CHAR(4)", 112),
)

type Row = tuple[object, ...]


def _compiled(
    evaluator: BatchEvaluatorClient, source: str, target: str, sql: str
) -> tuple[str, list[OutputEntry]]:
    """Compiles one statement that must succeed and returns its SQL and lineage.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        target: Target dialect.
        sql: Source SQL.
    """
    response = evaluator.evaluate(
        {"id": "join", **_statement_payload(sql, source, target)}
    )
    assert response["status"] == "compiled", (sql, response["diagnostics"])
    return response["sql"], cast("dict[str, list[OutputEntry]]", response)["outputs"]


def _fill(connection: sqlite3.Connection | duckdb.DuckDBPyConnection) -> None:
    """Creates the sample tables.

    Args:
        connection: Empty SQLite or DuckDB database.
    """
    for name, (columns, rows) in TABLES.items():
        connection.execute(f"CREATE TABLE {name} ({columns})")
        markers = ", ".join("?" for _ in rows[0])
        connection.executemany(f"INSERT INTO {name} VALUES ({markers})", rows)


def _rows(
    connection: sqlite3.Connection | duckdb.DuckDBPyConnection, sql: str
) -> list[Row]:
    """Runs a query and returns its rows in a stable order.

    Args:
        connection: Database with the sample tables.
        sql: Query text.
    """
    return sorted(connection.execute(sql).fetchall(), key=repr)


@pytest.mark.parametrize("sql", SQLITE_QUERIES)
def test_sqlite_joins_a_comma_group_from_the_left(
    evaluator: BatchEvaluatorClient, sql: str
) -> None:
    """Verifies that the emitted SQLite join returns the rows of its source.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: SQLite query.
    """
    connection = sqlite3.connect(":memory:")
    _fill(connection)
    emitted, _ = _compiled(evaluator, "sqlite", "sqlite", sql)
    assert _rows(connection, emitted) == _rows(connection, sql)
    connection.close()


@pytest.mark.parametrize("sql", PORTED_JOINS)
def test_natural_joins_return_the_same_rows_in_duckdb_and_sqlite(
    evaluator: BatchEvaluatorClient, sql: str
) -> None:
    """Runs a natural join in DuckDB and its lowering in SQLite, and the reverse.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: Query that both engines accept.
    """
    lite = sqlite3.connect(":memory:")
    duck = duckdb.connect()
    _fill(lite)
    _fill(duck)
    to_sqlite, _ = _compiled(evaluator, "duckdb", "sqlite", sql)
    to_duckdb, _ = _compiled(evaluator, "sqlite", "duckdb", sql)

    assert _rows(lite, to_sqlite) == _rows(duck, sql)
    assert _rows(duck, to_duckdb) == _rows(lite, sql)
    lite.close()
    duck.close()


@pytest.mark.parametrize("sql", NAMED_QUERIES)
def test_output_names_match_duckdb(evaluator: BatchEvaluatorClient, sql: str) -> None:
    """Compares the reported output names with the names that DuckDB returns.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: DuckDB query.
    """
    connection = duckdb.connect()
    _fill(connection)
    _, outputs = _compiled(evaluator, "duckdb", "duckdb", sql)
    names = [column[0].lower() for column in connection.execute(sql).description]
    assert [output["name"] for output in outputs] == names


def test_output_names_match_sqlite(evaluator: BatchEvaluatorClient) -> None:
    """Compares the names of columns in parentheses with the names that SQLite returns.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sql = "SELECT (a), ((t.k)) FROM t"
    connection = sqlite3.connect(":memory:")
    _fill(connection)
    _, outputs = _compiled(evaluator, "sqlite", "sqlite", sql)
    names = [column[0] for column in connection.execute(sql).description]
    assert [output["name"] for output in outputs] == names
    connection.close()


def _styled_text(
    moment: dt.datetime | None, source_type: str, target_type: str, style: int
) -> str | None:
    """Formats a value by the documented T-SQL style table and cuts it to the type.

    Args:
        moment: Converted value.
        source_type: DATE or DATETIME.
        target_type: Character type with an optional length.
        style: CONVERT style number.
    """
    if moment is None:
        return None
    layout = STYLE_LAYOUTS[style]
    if source_type == "DATE":
        layout = layout.split(" ", maxsplit=1)[0]
    width = int(target_type.split("(")[1].rstrip(")")) if "(" in target_type else 30
    return moment.strftime(layout)[:width]


@pytest.mark.parametrize(("source_type", "target_type", "style"), STYLED_CASTS)
def test_convert_styles_return_the_documented_text(
    evaluator: BatchEvaluatorClient, source_type: str, target_type: str, style: int
) -> None:
    """Runs lowered CONVERT styles in DuckDB against the documented layouts.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source_type: DATE or DATETIME.
        target_type: Character type with an optional length.
        style: CONVERT style number.
    """
    sql = f"SELECT n, CONVERT({target_type}, d, {style}) AS y FROM m"
    payload = {"id": "style", **_statement_payload(sql, "tsql", "duckdb")}
    response = evaluator.evaluate({**payload, "column_types": {"d": source_type}})
    assert response["status"] == "compiled", response["diagnostics"]
    connection = duckdb.connect()
    connection.execute("CREATE TABLE m (n INT, d TIMESTAMP)")
    connection.executemany("INSERT INTO m VALUES (?, ?)", list(enumerate(MOMENTS)))

    expected = [
        (number, _styled_text(moment, source_type, target_type, style))
        for number, moment in enumerate(MOMENTS)
    ]
    assert sorted(connection.execute(response["sql"]).fetchall()) == expected
