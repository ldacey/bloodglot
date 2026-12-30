"""Differential and execution judges for expanded analytic SQL syntax."""

from __future__ import annotations

import sqlite3
from typing import cast

import duckdb
import pytest
from conftest import compile_sql
from test_external_judges import (
    BatchEvaluatorClient,
    _assert_native_names,
    _assert_same_meaning,
)

ROUND_TRIP_CASES = (
    ("bigquery", "SELECT DATE_DIFF(DATE '2021-02-01', DATE '2021-01-31', MONTH)"),
    ("bigquery", "SELECT DATE_DIFF(dt.end_d, dt.start_d, DAY) FROM dt"),
    ("bigquery", "SELECT DATE_ADD(DATE '2020-05-06', INTERVAL 5 DAY)"),
    ("mysql", "SELECT DATE_ADD(d, INTERVAL 2 HOUR) FROM t"),
    ("bigquery", "SELECT DATETIME '2024-01-15 12:00:00'"),
    ("bigquery", "SELECT DATETIME_DIFF(DATETIME '2021-02-01 00:00:00', DATETIME '2021-01-31 00:00:00', MONTH)"),
    ("bigquery", "SELECT DATETIME('2020-01-01', TIME '23:59:59')"),
    ("duckdb", "SELECT EXTRACT('hour' FROM TIMESTAMPTZ '1992-09-20 20:38:48')"),
    ("duckdb", "SELECT EXTRACT('hour' FROM TIME '14:21:13')"),
    ("trino", "SELECT TIME '01:02:03.1234'"),
    ("trino", "SELECT TIME '01:02:03'"),
    ("snowflake", "SELECT LIKE(col, 'p%'), ILIKE(col, 'p%', '!') FROM t"),
    ("spark", "SELECT LIKE('1', '1') = TRUE < TRUE"),
    ("spark", "SELECT TRUE = ILIKE('a', 'A', '!')"),
    ("clickhouse", "SELECT LIKE(a, b), ilike(a, b) FROM t"),
    ("sqlite", "SELECT LIKE(y, x), LIKE('%y%', 'xyz', '') FROM t"),
    ("sqlite", "SELECT a -> '$.k', a ->> '$.v', a || b ->> c, a - b ->> c FROM t"),
    ("duckdb", "SELECT foo: 1, \"bar\": x + 1 FROM t"),
    ("duckdb", "SELECT * FROM r: range(10), v: (VALUES (42)), s: (FROM range(10))"),
    ("duckdb", "FROM t SELECT a, b WHERE a > 1"),
    ("duckdb", "WITH c AS (SELECT 1 AS a) FROM c"),
    ("duckdb", "SELECT * FROM t1 WHERE NOT EXISTS(FROM t2 WHERE t2.id = t1.id)"),
    ("databricks", "SELECT PERCENTILE_APPROX(ALL x, 0.5), SUM(ALL x) FROM t"),
    ("duckdb", "SELECT STRING_AGG(ALL x, ','), ARRAY_AGG(ALL x) FROM t"),
    ("postgres", "SELECT to_timestamp(123)::time without time zone"),
    ("postgres", "TABLE t ORDER BY x OFFSET 1 FETCH FIRST 1 ROW ONLY"),
    ("bigquery", "SELECT RANGE(DATE '2022-12-01', DATE '2022-12-31')"),
    ("duckdb", "SELECT a, b, FROM t"),
    ("bigquery", "SELECT a, b, FROM t"),
    ("snowflake", "SELECT a, b, FROM t"),
    ("oracle", "SELECT COUNT(*) FROM t HAVING COUNT(*) > 0 GROUP BY a"),
    ("duckdb", "SELECT [] AS empty_arr"),
    ("bigquery", "SELECT [] AS empty_arr"),
    ("snowflake", "SELECT [] AS empty_arr"),
    ("clickhouse", "SELECT [] AS empty_arr"),
)

UNSUPPORTED_CONSTRUCT_CASES = (
    ("bigquery", "SELECT CAST(CURRENT_DATE AS STRING FORMAT 'DAY')"),
    ("bigquery", "SELECT SAFE_CAST(x AS DATE FORMAT 'YYYY-MM-DD') FROM t"),
    ("bigquery", "SELECT ARRAY_AGG(x IGNORE NULLS LIMIT 1) FROM t"),
    ("bigquery", "SELECT ARRAY_AGG(DISTINCT x HAVING MAX x) FROM t"),
    ("bigquery", "SELECT STRING_AGG(DISTINCT v, ',' LIMIT 3) FROM t"),
    ("oracle", "SELECT LISTAGG(a, ',' ON OVERFLOW ERROR) WITHIN GROUP (ORDER BY a) FROM t"),
    ("duckdb", "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY b) FROM t"),
    ("tsql", "SELECT x FROM a INNER HASH JOIN b ON a.id = b.id"),
    ("clickhouse", "SELECT * FROM a LEFT ASOF JOIN b ON a.id = b.id"),
    ("tsql", "SELECT * FROM a CROSS APPLY b"),
    ("snowflake", "SELECT a FROM t WHERE b LIKE ALL ('x%', 'y%')"),
    ("snowflake", "SELECT a FROM t WHERE b LIKE ANY ('x%', 'y%')"),
    ("snowflake", "SELECT a FROM t WHERE b ILIKE ANY ('x%', 'y%')"),
    ("spark", "SELECT a FROM t WHERE b LIKE SOME ('x%', 'y%')"),
    ("postgres", "SELECT 'testa 1' NOT LIKE ANY(ARRAY['testa%', 'testb%'])"),
    ("duckdb", "SELECT 1 AS x UNION ALL BY NAME SELECT 2 AS x"),
    ("bigquery", "SELECT 1 AS x UNION ALL CORRESPONDING SELECT 2 AS x"),
    ("snowflake", "SELECT * FROM t AT (TIMESTAMP => '2024-01-01'::TIMESTAMP)"),
    ("snowflake", "SELECT * FROM t SAMPLE (10)"),
    ("trino", "SELECT TIME '01:02:03.456 -08:00'"),
    ("bigquery", "SELECT DATE_DIFF(DATE '2021-02-01', DATE '2021-01-31', WEEK(MONDAY))"),
    ("bigquery", "SELECT DATE_DIFF(DATE '2021-02-01', DATE '2021-01-31', MINUTE)"),
    ("duckdb", "FROM t1 JOIN t2 ON t1.id = t2.id"),
)


@pytest.mark.parametrize(("dialect", "sql"), ROUND_TRIP_CASES)
def test_expanded_syntax_round_trips_with_same_meaning(
    evaluator: BatchEvaluatorClient, dialect: str, sql: str
) -> None:
    """Verifies expanded syntax compiles, keeps native names, and preserves sqlglot AST meaning.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        dialect: Source and target dialect.
        sql: Source SQL query.
    """
    response = compile_sql(evaluator, dialect, dialect, sql)
    assert response["status"] == "compiled", (dialect, sql, response["diagnostics"])
    _assert_native_names(sql, response["sql"], dialect, sql)
    _assert_same_meaning(sql, response["sql"], dialect, sql)


def test_bigquery_temporal_lowering_executes_identically_in_duckdb(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies BigQuery DATE_DIFF, DATE_ADD INTERVAL, and DATETIME literals in live DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    cases = [
        (
            "SELECT DATE_DIFF(DATE '2021-02-01', DATE '2021-01-31', MONTH)",
            [(1,)],
        ),
        (
            "SELECT DATE_DIFF(DATE '2024-01-01', DATE '2024-01-15', DAY)",
            [(-14,)],
        ),
        (
            "SELECT DATE_DIFF(DATE '2025-01-01', DATE '2024-12-31', YEAR)",
            [(1,)],
        ),
        (
            "SELECT CAST(DATE_ADD(DATE '2020-05-06', INTERVAL 5 DAY) AS DATE)",
            "SELECT CAST('2020-05-11' AS DATE)",
        ),
        (
            "SELECT CAST(DATETIME '2024-01-15 12:30:45' AS VARCHAR)",
            [("2024-01-15 12:30:45",)],
        ),
    ]
    connection = duckdb.connect()
    for sql, expected in cases:
        response = compile_sql(evaluator, "bigquery", "duckdb", sql)
        assert response["status"] == "compiled", (sql, response["diagnostics"])
        actual = connection.execute(response["sql"]).fetchall()
        expected_rows = (
            connection.execute(expected).fetchall()
            if isinstance(expected, str)
            else expected
        )
        assert actual == expected_rows, (sql, response["sql"], actual, expected_rows)
    connection.close()


def test_bigquery_week_date_diff_fails_closed_cross_dialect(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies BigQuery Sunday-based WEEK DATE_DIFF fails closed when targeting ISO Monday DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sql = "SELECT DATE_DIFF(DATE '2024-01-07', DATE '2024-01-06', WEEK)"
    self_resp = compile_sql(evaluator, "bigquery", "bigquery", sql)
    assert self_resp["status"] == "compiled", self_resp["diagnostics"]

    cross_resp = compile_sql(evaluator, "bigquery", "duckdb", sql)
    assert cross_resp["status"] == "failed_closed"
    assert cross_resp["reason_code"] == "unsupported_construct"


def test_functional_like_and_sqlite_json_arrows_execute_in_sqlite_and_duckdb(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies SQLite reversed LIKE(pattern, str) and JSON arrow precedence in live SQLite and DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sqlite_conn = sqlite3.connect(":memory:")
    for sql in (
        "SELECT LIKE('a%', 'abc'), LIKE('a%', 'xyz'), LIKE('100!%', '100%', '!')",
        """SELECT '{"a": 10}' ->> '$.a' + 5, 20 - '{"a": 10}' ->> '$.a'""",
    ):
        response = compile_sql(evaluator, "sqlite", "sqlite", sql)
        assert response["status"] == "compiled", (sql, response["diagnostics"])
        assert sqlite_conn.execute(response["sql"]).fetchall() == sqlite_conn.execute(sql).fetchall()
    sqlite_conn.close()

    duck_conn = duckdb.connect()
    sf_resp = compile_sql(
        evaluator,
        "snowflake",
        "duckdb",
        "SELECT LIKE('hello', 'he%'), ILIKE('Hello', 'he%'), LIKE('100%', '100!%', '!')",
    )
    assert sf_resp["status"] == "compiled", sf_resp["diagnostics"]
    assert duck_conn.execute(sf_resp["sql"]).fetchall() == [(True, True, True)]
    duck_conn.close()


def test_duckdb_colon_aliases_from_first_and_trailing_comma_match_live_duckdb(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies DuckDB colon aliases, FROM-first queries, and trailing commas keep rows and lineage.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute("CREATE TABLE sales (k INT, amount INT)")
    connection.executemany("INSERT INTO sales VALUES (?, ?)", [(1, 10), (2, 25), (3, 5)])

    queries = (
        "SELECT total: SUM(amount), rows_n: COUNT(*) FROM s: sales",
        "FROM sales SELECT k, doubled: amount * 2 WHERE amount >= 10 ORDER BY k",
        "WITH big AS (FROM sales WHERE amount > 8) FROM big ORDER BY k",
        "SELECT k, amount, FROM sales ORDER BY k",
        "SELECT SUM(ALL amount) AS total FROM sales",
    )
    for sql in queries:
        response = compile_sql(evaluator, "duckdb", "duckdb", sql, schemas={"sales": ["k", "amount"]})
        assert response["status"] == "compiled", (sql, response["diagnostics"])
        assert connection.execute(response["sql"]).fetchall() == connection.execute(sql).fetchall()

    traced = compile_sql(
        evaluator,
        "duckdb",
        "duckdb",
        "SELECT total: s.amount FROM s: sales",
        schemas={"sales": ["k", "amount"]},
    )
    assert traced["status"] == "compiled"
    (output,) = cast("dict[str, list[dict[str, object]]]", traced)["outputs"]
    assert (output["name"], output["inputs"]) == ("total", ["sales.amount"])
    connection.close()


@pytest.mark.parametrize(("dialect", "sql"), UNSUPPORTED_CONSTRUCT_CASES)
def test_unmodeled_clauses_fail_closed_with_unsupported_construct(
    evaluator: BatchEvaluatorClient, dialect: str, sql: str
) -> None:
    """Verifies recognized unmodeled SQL constructs report unsupported_construct cleanly.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        dialect: Source and target dialect.
        sql: Source SQL containing an unmodeled construct.
    """
    response = compile_sql(evaluator, dialect, dialect, sql)
    assert response["status"] == "failed_closed"
    assert response["sql"] == ""
    assert response["reason_code"] == "unsupported_construct", (dialect, sql, response)


def test_scalar_all_quantifier_and_mysql_string_date_add_fail_closed(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies scalar calls reject leading ALL and MySQL string DATE_ADD fails closed cross-dialect.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    for dialect, sql in (
        ("duckdb", "SELECT COALESCE(ALL +1, 0)"),
        ("databricks", "SELECT ABS(ALL x) FROM t"),
        ("postgres", "TABLE t foo"),
        ("duckdb", "TABLE t AS foo"),
        ("mysql", "TABLE t foo"),
    ):
        resp = compile_sql(evaluator, dialect, dialect, sql)
        assert resp["status"] == "failed_closed", (dialect, sql, resp)
        assert resp["reason_code"] == "parse_unexpected_token", (dialect, sql, resp)

    mysql_sql = "SELECT DATE_ADD('2020-05-06', INTERVAL 5 DAY)"
    mysql_self = compile_sql(evaluator, "mysql", "mysql", mysql_sql)
    assert mysql_self["status"] == "compiled", mysql_self["diagnostics"]
    mysql_cross = compile_sql(evaluator, "mysql", "duckdb", mysql_sql)
    assert mysql_cross["status"] == "failed_closed", mysql_cross
    assert mysql_cross["reason_code"] == "function_unsupported", mysql_cross
