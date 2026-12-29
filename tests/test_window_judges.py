"""Window frame, named window and aggregate FILTER judges on live DuckDB and SQLite."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator

import duckdb
import pytest
import sqlglot
from conftest import compile_sql
from sqlglot import exp
from sqlglot.optimizer.scope import find_all_in_scope
from test_external_judges import BatchEvaluatorClient

COLUMNS = ("id", "k", "d", "v", "p")
ROWS = (
    (1, 1, 1, 10, 1),
    (2, 1, 1, None, 0),
    (3, 1, 1, 30, None),
    (4, 1, 4, 5, 1),
    (5, 2, None, 7, 0),
    (6, 2, 3, 7, 1),
    (7, 2, 3, None, None),
    (8, None, 5, 2, 0),
    (9, None, 6, None, 0),
    (10, 3, 7, None, 1),
)
FRAMES = (
    "ROWS UNBOUNDED PRECEDING",
    "ROWS 1 PRECEDING",
    "ROWS CURRENT ROW",
    "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
    "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING",
    "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
    "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
)
QUERIES = (
    *(
        f"SELECT id, SUM(v) OVER (PARTITION BY k ORDER BY id {frame}) AS s, COUNT(v) OVER (PARTITION BY k ORDER BY id {frame}) AS n, MIN(v) OVER (ORDER BY id DESC {frame}) AS m FROM t"
        for frame in FRAMES
    ),
    "SELECT id, SUM(v) OVER w AS s, COUNT(*) OVER (w ORDER BY id ROWS 1 PRECEDING) AS n FROM t WINDOW w AS (PARTITION BY k)",
    "SELECT id, MAX(v) OVER x AS m, SUM(v) OVER y AS s FROM t WINDOW x AS (PARTITION BY k), y AS (x ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
    "SELECT id, SUM(v) OVER W AS s FROM t WHERE id > 1 WINDOW w AS (PARTITION BY k, p)",
    "SELECT k, SUM(SUM(v)) OVER w AS s FROM t GROUP BY k HAVING COUNT(*) > 1 WINDOW w AS (ORDER BY COUNT(*), MAX(id) ROWS UNBOUNDED PRECEDING)",
    "SELECT k, SUM(v) FILTER (WHERE p = 1) AS s, COUNT(*) FILTER (WHERE p = 1) AS n, COUNT(v) FILTER (WHERE p = 0) AS c, MIN(v) FILTER (WHERE v > 5) AS m FROM t GROUP BY k",
    "SELECT COUNT(DISTINCT v) FILTER (WHERE p = 1 OR k = 2) AS n, MAX(v) FILTER (WHERE id > 100) AS m, COUNT(*) FILTER (WHERE id > 100) AS z FROM t",
    "SELECT id, SUM(v) FILTER (WHERE p = 1) OVER (PARTITION BY k ORDER BY id ROWS 2 PRECEDING) AS s, COUNT(*) FILTER (WHERE v > 5) OVER w AS n FROM t WINDOW w AS (PARTITION BY k)",
    "SELECT id, v FROM t WINDOW w AS (PARTITION BY k) ORDER BY v DESC, id LIMIT 4",
    "SELECT o.id, o.s FROM (SELECT id, SUM(v) OVER w AS s FROM t WINDOW w AS (PARTITION BY k)) AS o WHERE o.s > 5",
)
RANGE_QUERIES = (
    "SELECT id, SUM(v) OVER (PARTITION BY k ORDER BY d RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM t",
    "SELECT id, COUNT(*) OVER (ORDER BY d DESC RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS n FROM t",
)
GROUP_QUERIES = (
    "SELECT id, SUM(v) OVER (ORDER BY d GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM t",
    "SELECT id, COUNT(*) OVER (PARTITION BY k ORDER BY d GROUPS 1 PRECEDING) AS n FROM t",
)
QUALIFY_QUERY = "SELECT id, k FROM t WINDOW w AS (PARTITION BY k ORDER BY id DESC) QUALIFY ROW_NUMBER() OVER w = 1"
FRAME_TARGETS = (
    "duckdb",
    "postgres",
    "databricks",
    "spark",
    "snowflake",
    "bigquery",
    "trino",
    "oracle",
    "sqlite",
    "hive",
)
RANGE_TARGETS = ("duckdb", "postgres", "databricks", "snowflake", "sqlite")
GROUP_TARGETS = ("duckdb", "postgres", "trino", "sqlite")
MUTATIONS = (
    (QUERIES[1], "ROWS 1 PRECEDING", ""),
    (QUERIES[4], "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING", "ROWS 2 PRECEDING"),
    (RANGE_QUERIES[0], "RANGE", "ROWS"),
    (GROUP_QUERIES[0], "GROUPS", "ROWS"),
    (QUERIES[7], "(w ORDER BY id ROWS 1 PRECEDING)", "w"),
    (QUERIES[11], "COUNT(*) FILTER (WHERE p = 1)", "COUNT(*)"),
    (
        QUERIES[12],
        "COUNT(*) FILTER (WHERE id > 100)",
        "SUM(CASE WHEN id > 100 THEN 1 END)",
    ),
)

type Row = tuple[object, ...]


@pytest.fixture(scope="module")
def warehouse() -> Iterator[duckdb.DuckDBPyConnection]:
    """Provides a DuckDB connection that holds the sample table."""
    connection = duckdb.connect()
    connection.execute("CREATE TABLE t (id INT, k INT, d INT, v INT, p INT)")
    connection.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?)", ROWS)
    yield connection
    connection.close()


def _compile_sql(
    evaluator: BatchEvaluatorClient, sql: str, source: str, target: str
) -> str:
    """Compiles one statement that must succeed and returns its SQL.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: Source SQL text.
        source: Source dialect.
        target: Target dialect.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "compiled", (target, sql, response["diagnostics"])

    return response["sql"]


def _duckdb_rows(warehouse: duckdb.DuckDBPyConnection, sql: str) -> list[Row]:
    """Runs a query in DuckDB and returns its rows in a stable order.

    Args:
        warehouse: DuckDB connection that holds the sample table.
        sql: DuckDB SQL text.
    """
    return sorted(warehouse.execute(sql).fetchall(), key=repr)


def _sqlite_rows(sql: str) -> list[Row]:
    """Runs a query in SQLite and returns its rows in a stable order.

    Args:
        sql: SQLite SQL text.
    """
    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE t (id INT, k INT, d INT, v INT, p INT)")
    connection.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?)", ROWS)
    rows = connection.execute(sql).fetchall()
    connection.close()

    return sorted(rows, key=repr)


def _target_cases() -> list[tuple[str, str]]:
    """Pairs every query with each target that supports it."""
    return [
        *((sql, target) for sql in QUERIES for target in FRAME_TARGETS),
        *((sql, target) for sql in RANGE_QUERIES for target in RANGE_TARGETS),
        *((sql, target) for sql in GROUP_QUERIES for target in GROUP_TARGETS),
        *((QUALIFY_QUERY, target) for target in FRAME_TARGETS if target != "hive"),
    ]


@pytest.mark.parametrize(("sql", "target"), _target_cases())
def test_lowered_windows_return_the_source_rows(
    evaluator: BatchEvaluatorClient,
    warehouse: duckdb.DuckDBPyConnection,
    sql: str,
    target: str,
) -> None:
    """Runs each lowering, read back by sqlglot, and compares it with the source query.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB connection that holds the sample table.
        sql: DuckDB source query.
        target: Target dialect.
    """
    emitted = _compile_sql(evaluator, sql, "duckdb", target)
    (statement,) = sqlglot.parse(emitted, read=target)
    assert isinstance(statement, exp.Query)

    translated = emitted if target == "duckdb" else statement.sql(dialect="duckdb")
    expected = _duckdb_rows(warehouse, sql)
    assert _duckdb_rows(warehouse, translated) == expected
    if target == "sqlite":
        assert _sqlite_rows(emitted) == expected


@pytest.mark.parametrize(("sql", "original", "replacement"), MUTATIONS)
def test_sample_rows_expose_wrong_window_lowerings(
    warehouse: duckdb.DuckDBPyConnection, sql: str, original: str, replacement: str
) -> None:
    """Checks that a lost frame, extension or filter changes the result.

    Args:
        warehouse: DuckDB connection that holds the sample table.
        sql: DuckDB source query.
        original: Text that a wrong lowering would lose.
        replacement: Text of the wrong lowering.
    """
    assert original in sql
    mutated = sql.replace(original, replacement)

    assert _duckdb_rows(warehouse, mutated) != _duckdb_rows(warehouse, sql)


@pytest.mark.parametrize(
    ("sql", "source", "target", "reason_code"),
    [
        (
            "SELECT SUM(v) OVER (ORDER BY d ROWS CURRENT ROW EXCLUDE TIES) FROM t",
            "duckdb",
            "duckdb",
            "unsupported_construct",
        ),
        (
            "SELECT SUM(v) OVER (ORDER BY d GROUPS 1 PRECEDING) FROM t",
            "duckdb",
            "snowflake",
            "unsupported_construct",
        ),
        (
            "SELECT SUM(v) OVER (ORDER BY d RANGE 1 PRECEDING) FROM t",
            "duckdb",
            "databricks",
            "unsupported_construct",
        ),
        (
            "SELECT SUM(v) OVER (ROWS 1 PRECEDING) FROM t",
            "duckdb",
            "tsql",
            "unsupported_construct",
        ),
        (
            "SELECT SUM(v) OVER (ORDER BY d DESC) FROM t",
            "duckdb",
            "teradata",
            "unsupported_construct",
        ),
        (
            "SELECT ARRAY_AGG(v) FILTER (WHERE p = 1) FROM t",
            "postgres",
            "snowflake",
            "unsupported_construct",
        ),
        (
            "SELECT BOOL_AND(v) FILTER (WHERE p = 1) FROM t",
            "postgres",
            "snowflake",
            "function_unsupported",
        ),
        (
            "SELECT SUM(v) FILTER (WHERE p = 1) FROM t",
            "clickhouse",
            "duckdb",
            "unsupported_construct",
        ),
        ("SELECT SUM(v) OVER w FROM t", "duckdb", "duckdb", "name_unresolved"),
    ],
)
def test_unproven_windows_fail_closed(
    evaluator: BatchEvaluatorClient,
    sql: str,
    source: str,
    target: str,
    reason_code: str,
) -> None:
    """Verifies that windows without an exact lowering return a reason code.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: Source SQL text.
        source: Source dialect.
        target: Target dialect.
        reason_code: Expected failure reason.
    """
    response = compile_sql(evaluator, source, target, sql)

    assert response["status"] == "failed_closed"
    assert response["reason_code"] == reason_code


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT SUM(v) OVER (w) FROM t WINDOW w AS (ORDER BY id ROWS 1 PRECEDING)",
        "SELECT SUM(v) OVER (w ORDER BY v) FROM t WINDOW w AS (ORDER BY id)",
        "SELECT SUM(v) OVER (w PARTITION BY p) FROM t WINDOW w AS (PARTITION BY k)",
        "SELECT SUM(v) OVER y FROM t WINDOW y AS (x), x AS (PARTITION BY k)",
        "SELECT v FROM t WINDOW w AS (PARTITION BY k), W AS (PARTITION BY p)",
        "SELECT (SELECT SUM(v) OVER w FROM t LIMIT 1) FROM t WINDOW w AS (PARTITION BY k)",
    ],
)
def test_named_window_rules_match_duckdb(
    evaluator: BatchEvaluatorClient, warehouse: duckdb.DuckDBPyConnection, sql: str
) -> None:
    """Verifies that bloodglot rejects the named window reuse that DuckDB rejects.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB connection that holds the sample table.
        sql: Invalid DuckDB query.
    """
    with pytest.raises(duckdb.Error):
        warehouse.execute(sql)

    assert compile_sql(evaluator, "duckdb", "duckdb", sql)["status"] == "failed_closed"


@pytest.mark.parametrize("sql", [*QUERIES, *RANGE_QUERIES, *GROUP_QUERIES])
def test_window_and_filter_columns_are_reported(
    evaluator: BatchEvaluatorClient, sql: str
) -> None:
    """Compares the used columns with every base column that sqlglot reads.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: DuckDB source query.
    """
    response = compile_sql(evaluator, "duckdb", "duckdb", sql)
    tree = sqlglot.parse_one(sql, read="duckdb")
    read_columns = {
        column.name.lower()
        for select in tree.find_all(exp.Select)
        for column in find_all_in_scope(select, exp.Column)
        if column.name.lower() in COLUMNS
    }

    assert read_columns <= {
        name.rsplit(".", 1)[-1] for name in response["used_columns"]
    }
