"""Judges for lambda arguments, NULL treatment, star edits, and LATERAL subqueries."""

from __future__ import annotations

from collections.abc import Iterator
from typing import TypedDict, cast

import duckdb
import pytest
import sqlglot
from conftest import compile_sql
from sqlglot import exp
from test_external_judges import (
    BatchEvaluatorClient,
    _assert_same_meaning,
)

ROUND_TRIPS = (
    ("duckdb", "SELECT LIST_TRANSFORM(a, LAMBDA x : x + k) AS y FROM t"),
    ("duckdb", "SELECT LIST_TRANSFORM(a, LAMBDA x, i : x * i) AS y FROM t"),
    ("duckdb", "SELECT LIST_REDUCE(a, (x, y) -> x + y) AS y FROM t"),
    ("databricks", "SELECT TRANSFORM(a, x -> x.v + k) AS y FROM t"),
    ("databricks", "SELECT AGGREGATE(a, 0, (s, x) -> s + x, s -> s * k) AS y FROM t"),
    ("spark", "SELECT FILTER(a, (x, i) -> i > k) AS y FROM t"),
    ("trino", "SELECT REDUCE(a, 0, (s, x) -> s + x, s -> s) AS y FROM t"),
    ("snowflake", "SELECT FILTER(a, x -> x > k) AS y FROM t"),
    ("clickhouse", "SELECT arrayMap((x, y) -> x + y, a, b) AS y FROM t"),
    ("duckdb", "SELECT LAST_VALUE(x IGNORE NULLS) OVER (ORDER BY d) AS y FROM t"),
    ("duckdb", "SELECT LAST_VALUE(x) IGNORE NULLS OVER (ORDER BY d) AS y FROM t"),
    ("snowflake", "SELECT FIRST_VALUE(x) IGNORE NULLS OVER (ORDER BY d) AS y FROM t"),
    ("databricks", "SELECT LAG(x) RESPECT NULLS OVER (ORDER BY d) AS y FROM t"),
    ("bigquery", "SELECT FIRST_VALUE(x IGNORE NULLS) OVER (ORDER BY d) AS y FROM t"),
    ("tsql", "SELECT LAST_VALUE(x) IGNORE NULLS OVER (ORDER BY d) AS y FROM t"),
    ("duckdb", "SELECT * EXCLUDE (a, b) REPLACE (c + 1 AS c) FROM t"),
    ("snowflake", "SELECT t.* EXCLUDE (a), u.b FROM t CROSS JOIN u"),
    ("bigquery", "SELECT * EXCEPT (a) REPLACE (c + 1 AS c) FROM t"),
    ("databricks", "SELECT * EXCEPT (a) FROM t"),
    ("clickhouse", "SELECT * EXCEPT (a) FROM t"),
    ("duckdb", "SELECT q.m FROM t CROSS JOIN LATERAL (SELECT t.a AS m) AS q"),
    ("postgres", "SELECT q.m FROM t, LATERAL (SELECT t.a AS m) AS q"),
    (
        "databricks",
        "SELECT q.m FROM t LEFT JOIN LATERAL (SELECT t.a AS m) AS q ON TRUE",
    ),
    ("trino", "SELECT q.m FROM t CROSS JOIN LATERAL (SELECT t.a AS m) AS q"),
)
SCHEMAS = {
    "t": ["k", "a", "b", "c", "items"],
    "u": ["k", "v", "w"],
}
ROWS = {
    "t": [
        (1, 3, 40, None, [1, 2, 30]),
        (2, 7, None, 600, []),
        (3, 9, 10, None, None),
        (4, 4, 25, 800, [None, 50]),
    ],
    "u": [(1, 11, 101), (1, 12, 102), (2, 13, 103), (5, 17, 107)],
}
KEY_COLUMNS = frozenset({"t.k", "u.k"})
EXECUTED_QUERIES = (
    "SELECT k, list_transform(items, LAMBDA x : x + b) AS y FROM t",
    "SELECT k, list_transform(items, lambda x, i:x * i) AS y, b FROM t",
    "SELECT k, list_transform(items, LAMBDA b : b + a) AS y FROM t",
    "SELECT k, list_filter(items, LAMBDA x : x > coalesce(b, 0) - 39) AS y FROM t",
    "SELECT k, list_transform(items, LAMBDA x : list_filter(t.items, LAMBDA y : y >= x)) AS y FROM t",
    "SELECT k, list_transform(t.items, LAMBDA t : t + 1) AS y FROM t",
    "SELECT k, list_transform([{'v': a}, {'v': b}], LAMBDA t : t.v + 1) AS y FROM t",
    "SELECT k, list_transform([1, 2], LAMBDA x, i : items[i] + x) AS y FROM t",
    "SELECT k, last_value(c IGNORE NULLS) OVER (ORDER BY k) AS y FROM t",
    "SELECT k, last_value(c RESPECT NULLS) OVER (ORDER BY k) AS y FROM t",
    "SELECT k, abs(last_value(coalesce(c, CASE WHEN a > 3 THEN b END) IGNORE NULLS) OVER (ORDER BY k)) AS y FROM t",
    "SELECT * EXCLUDE (items) FROM t NATURAL JOIN u",
    "SELECT k, a, w FROM t NATURAL LEFT JOIN u",
    "SELECT k, b, v FROM t NATURAL RIGHT JOIN u",
    "SELECT * EXCLUDE (items) FROM t NATURAL FULL OUTER JOIN u",
    "SELECT a, b FROM t NATURAL ANTI JOIN u",
    "SELECT z.n, k, v FROM (SELECT 7 AS n, 5 AS k) AS z, t NATURAL JOIN u",
    "SELECT * FROM (SELECT k, a FROM t) AS x NATURAL FULL JOIN (SELECT k, v AS a FROM u) AS y",
    "SELECT k, lag(b, 1 IGNORE NULLS) OVER (ORDER BY k) AS y FROM t",
    "SELECT k, first_value(c IGNORE NULLS) OVER w AS y FROM t WINDOW w AS (ORDER BY k ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)",
    "SELECT * EXCLUDE (items, c) FROM t",
    "SELECT * EXCEPT (items) FROM t",
    "SELECT * EXCLUDE items REPLACE (a + coalesce(b, 0) AS b, 1 AS c) FROM t",
    "SELECT * REPLACE (v + 1 AS w) FROM u",
    "SELECT u.* EXCLUDE (k), t.k FROM t JOIN u ON t.k = u.k",
    "SELECT b, w FROM (SELECT * EXCLUDE (items) REPLACE (a * 2 AS b) FROM t) AS s JOIN u ON s.k = u.k",
    "SELECT * EXCLUDE (items) FROM t JOIN u USING (k)",
    "SELECT t.k, q.m FROM t CROSS JOIN LATERAL (SELECT max(u.v) AS m FROM u WHERE u.k <= t.k) AS q",
    "SELECT t.k, m, n FROM t, LATERAL (SELECT a + w AS m, c AS n FROM u WHERE u.k = t.k) AS q",
    "SELECT t.k, q.v FROM t LEFT JOIN LATERAL (SELECT v FROM u WHERE u.k = t.k) AS q ON TRUE",
    "SELECT t.k, r.p FROM t, LATERAL (SELECT t.a AS m) AS q, LATERAL (SELECT q.m + t.b AS p) AS r",
    "SELECT t.k, m, n FROM t, LATERAL (SELECT t.a, u.v FROM u WHERE u.k = t.k) AS q(m, n)",
    "SELECT t.k, q.m FROM t, LATERAL (VALUES (t.a), (t.b)) AS q(m)",
    "SELECT t.k, q.* FROM t, LATERAL (SELECT * EXCLUDE (k) REPLACE (v + t.a AS v) FROM u WHERE u.k = t.k) AS q",
)
PORTED_QUERIES = (
    ("bigquery", "duckdb", "SELECT * EXCEPT (items, a) FROM t WHERE a > 3"),
    ("bigquery", "duckdb", "SELECT * EXCEPT (items) REPLACE (a + 1 AS a) FROM t"),
    ("databricks", "duckdb", "SELECT t.* EXCEPT (items) FROM t"),
    ("snowflake", "duckdb", "SELECT * EXCLUDE (items) REPLACE (a + 1 AS b) FROM t"),
    (
        "postgres",
        "duckdb",
        "SELECT t.k, q.m FROM t, LATERAL (SELECT MAX(u.v) AS m FROM u WHERE u.k <= t.k) AS q",
    ),
    (
        "databricks",
        "duckdb",
        "SELECT t.k, q.v FROM t LEFT JOIN LATERAL (SELECT v FROM u WHERE u.k = t.k) AS q ON TRUE",
    ),
    (
        "duckdb",
        "postgres",
        "SELECT t.k, q.n FROM t, LATERAL (SELECT COUNT(*) AS n FROM u WHERE u.k = t.k) AS q",
    ),
)
CLOSED_QUERIES = (
    ("duckdb", "spark", "SELECT list_transform(items, LAMBDA x : x) AS y FROM t"),
    ("databricks", "spark", "SELECT TRANSFORM(items, x -> x) AS y FROM t"),
    ("duckdb", "duckdb", "SELECT list_transform(items, LAMBDA x : (SELECT 1)) FROM t"),
    ("duckdb", "duckdb", "SELECT first(c IGNORE NULLS) AS y FROM t"),
    ("postgres", "postgres", "SELECT LAG(c) IGNORE NULLS OVER (ORDER BY k) FROM t"),
    ("snowflake", "duckdb", "SELECT LAG(c) IGNORE NULLS OVER (ORDER BY k) FROM t"),
    ("duckdb", "postgres", "SELECT * EXCLUDE (a) FROM t"),
    ("duckdb", "databricks", "SELECT * REPLACE (a + 1 AS a) FROM t"),
    ("bigquery", "duckdb", "SELECT * EXCEPT (k) FROM t JOIN u ON t.k = u.k"),
    ("duckdb", "tsql", "SELECT q.m FROM t, LATERAL (SELECT t.a AS m) AS q"),
    ("bigquery", "bigquery", "SELECT q.m FROM t, LATERAL (SELECT t.a AS m) AS q"),
)

type Row = tuple[object, ...]


class OutputEntry(TypedDict):
    """Lineage entry of one output column."""

    name: str
    kind: str
    inputs: list[str]
    unresolved: list[str]


class FormResponse(TypedDict):
    """Response fields that these judges read."""

    outputs: list[OutputEntry]
    used_columns: list[str]


@pytest.fixture
def warehouse() -> Iterator[duckdb.DuckDBPyConnection]:
    """Provides a DuckDB database with NULL values, empty lists, and unmatched keys."""
    connection = duckdb.connect()
    connection.execute("CREATE TABLE t (k INT, a INT, b INT, c INT, items INT[])")
    connection.execute("CREATE TABLE u (k INT, v INT, w INT)")
    for table in ROWS:
        _fill_table(connection, table)
    yield connection
    connection.close()


def _fill_table(connection: duckdb.DuckDBPyConnection, table: str) -> None:
    """Replaces the rows of one sample table.

    Args:
        connection: DuckDB connection that holds the sample tables.
        table: Table name.
    """
    markers = ", ".join("?" for _ in SCHEMAS[table])
    connection.execute(f"DELETE FROM {table}")
    connection.executemany(
        f"INSERT INTO {table} VALUES ({markers})", [list(row) for row in ROWS[table]]
    )


def _rows(connection: duckdb.DuckDBPyConnection, sql: str) -> list[Row]:
    """Runs a query and returns its rows in a stable order.

    Args:
        connection: DuckDB connection that holds the sample tables.
        sql: DuckDB query.
    """
    return sorted(connection.execute(sql).fetchall(), key=repr)


@pytest.mark.parametrize(("dialect", "sql"), ROUND_TRIPS)
def test_query_forms_round_trip(
    evaluator: BatchEvaluatorClient, dialect: str, sql: str
) -> None:
    """Verifies that sqlglot reads the same tree and the same columns.

    sqlglot stores a lambda parameter as an identifier and not as a column.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        dialect: Source and target dialect.
        sql: Source query.
    """
    response = compile_sql(evaluator, dialect, dialect, sql)
    assert response["status"] == "compiled", response["diagnostics"]
    _assert_same_meaning(sql, response["sql"], dialect, sql)

    columns = {
        column.name.lower()
        for column in sqlglot.parse_one(sql, read=dialect).find_all(exp.Column)
        if not isinstance(column.this, exp.Star)
    }
    if "EXCLUDE" not in sql and "EXCEPT" not in sql:
        used = cast("FormResponse", response)["used_columns"]
        assert {name.split(".")[-1].lower() for name in used} == columns


@pytest.mark.parametrize("sql", EXECUTED_QUERIES)
def test_emitted_forms_keep_rows_and_inputs(
    evaluator: BatchEvaluatorClient,
    warehouse: duckdb.DuckDBPyConnection,
    sql: str,
) -> None:
    """Verifies rows in DuckDB and inputs by changing one column at a time.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB database with the sample tables.
        sql: DuckDB query.
    """
    response = compile_sql(evaluator, "duckdb", "duckdb", sql, schemas=SCHEMAS)
    assert response["status"] == "compiled", response["diagnostics"]
    assert _rows(warehouse, response["sql"]) == _rows(warehouse, sql)

    outputs = cast("FormResponse", response)["outputs"]
    names = [column[0].lower() for column in warehouse.execute(sql).description]
    assert [output["name"] for output in outputs] == names
    assert all(not output["unresolved"] for output in outputs)

    baseline = _rows(warehouse, sql)
    observed: list[set[str]] = [set() for _ in outputs]
    for table, columns in SCHEMAS.items():
        for column in columns:
            if f"{table}.{column}" in KEY_COLUMNS:
                continue
            changed_value = (
                "list_transform(items, LAMBDA x : 7 + 3 * x)"
                if column == "items"
                else f"5 + 3 * {column}"
            )
            warehouse.execute(f"UPDATE {table} SET {column} = {changed_value}")
            changed = _rows(warehouse, sql)
            for position in range(len(outputs)):
                before = sorted(repr(row[position]) for row in baseline)
                after = sorted(repr(row[position]) for row in changed)
                if before != after:
                    observed[position].add(f"{table}.{column}")
            _fill_table(warehouse, table)

    for output, changed_columns in zip(outputs, observed, strict=True):
        assert set(output["inputs"]) - KEY_COLUMNS == changed_columns, output


def test_arrow_lambdas_keep_rows(
    evaluator: BatchEvaluatorClient, warehouse: duckdb.DuckDBPyConnection
) -> None:
    """Verifies the arrow form, which DuckDB accepts only behind a setting.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB database with the sample tables.
    """
    warehouse.execute("SET lambda_syntax = 'ENABLE_SINGLE_ARROW'")
    for sql in (
        "SELECT k, list_transform(items, x -> x + b) AS y FROM t",
        "SELECT k, list_transform(items, (x, i) -> x * i + a) AS y FROM t",
        "SELECT k, list_transform(items, x -> 'k') AS y FROM t",
        "SELECT list_transform([d.j -> ('$.' || d.n)], x -> (x ->> '$')) AS y FROM (SELECT CAST('{\"a\": 5}' AS JSON) AS j, 'a' AS n) AS d",
        "SELECT list_transform([d.j -> ('$.' || d.n)], LAMBDA x : x -> ('$')) AS y FROM (SELECT CAST('{\"a\": 5}' AS JSON) AS j, 'a' AS n) AS d",
    ):
        response = compile_sql(evaluator, "duckdb", "duckdb", sql)
        assert response["status"] == "compiled", response["diagnostics"]
        assert _rows(warehouse, response["sql"]) == _rows(warehouse, sql)


@pytest.mark.parametrize(("source", "target", "sql"), PORTED_QUERIES)
def test_ported_forms_return_the_same_rows(
    evaluator: BatchEvaluatorClient,
    warehouse: duckdb.DuckDBPyConnection,
    source: str,
    target: str,
    sql: str,
) -> None:
    """Compares a lowered query with the sqlglot translation of its source in DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB database with the sample tables.
        source: Source dialect.
        target: Target dialect.
        sql: Source query.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "compiled", response["diagnostics"]
    expected = sqlglot.transpile(sql, read=source, write="duckdb")[0]
    runnable = sqlglot.transpile(response["sql"], read=target, write="duckdb")[0]
    if target == "duckdb":
        runnable = response["sql"]
    assert _rows(warehouse, runnable) == _rows(warehouse, expected)


@pytest.mark.parametrize(("source", "target", "sql"), CLOSED_QUERIES)
def test_unproven_forms_fail_closed(
    evaluator: BatchEvaluatorClient, source: str, target: str, sql: str
) -> None:
    """Verifies that a form without a proven equivalent returns a reason and no SQL.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        target: Target dialect.
        sql: Source query.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "failed_closed"
    assert response["sql"] == ""
    assert response["reason_code"]
