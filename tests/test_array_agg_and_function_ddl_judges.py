"""Judges for strict integer-string TRY_CAST, ordered ARRAY_AGG, dollar quoting, and SQL CREATE FUNCTION."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import sqlglot
from conftest import compile_request, compile_sql
from sqlglot import exp
from test_external_judges import BatchEvaluatorClient, _evaluate_batch

CORPUS_SQLFLUFF_DATABRICKS = (
    Path(__file__).resolve().parents[1]
    / "corpus"
    / "sql"
    / "sqlfluff"
    / "databricks"
)


@pytest.mark.parametrize(
    ("source_lang", "expr_sql", "expected_value", "expected_type"),
    [
        ("databricks", "TRY_CAST('2.7' AS INT)", None, "INTEGER"),
        ("databricks", "TRY_CAST('2.0' AS INT)", None, "INTEGER"),
        ("databricks", "TRY_CAST(' 42 ' AS INT)", 42, "INTEGER"),
        ("databricks", "TRY_CAST('+17' AS BIGINT)", 17, "BIGINT"),
        ("databricks", "TRY_CAST('-9' AS SMALLINT)", -9, "SMALLINT"),
        ("databricks", "TRY_CAST('1e2' AS INT)", None, "INTEGER"),
        ("databricks", "TRY_CAST('0x10' AS INT)", None, "INTEGER"),
        ("databricks", "TRY_CAST('' AS INT)", None, "INTEGER"),
        ("databricks", "TRY_CAST('   ' AS INT)", None, "INTEGER"),
        ("databricks", "TRY_CAST('99999999999999999999' AS INT)", None, "INTEGER"),
        ("spark", "TRY_CAST('3.14' AS INT)", None, "INTEGER"),
        ("tsql", "TRY_CAST('2.7' AS INT)", None, "INTEGER"),
        ("bigquery", "SAFE_CAST('2.7' AS INT64)", None, "BIGINT"),
        ("snowflake", "TRY_CAST('2.7' AS INT)", 3, "INTEGER"),
        ("clickhouse", "toInt32OrNull('2.7')", None, "INTEGER"),
    ],
)
def test_strict_integer_string_try_cast_matches_live_duckdb(
    evaluator: BatchEvaluatorClient,
    source_lang: str,
    expr_sql: str,
    expected_value: int | None,
    expected_type: str,
) -> None:
    """Verifies strict integer-string TRY_CAST lowering on live DuckDB values and types.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source_lang: Strict integer-string source dialect.
        expr_sql: Source TRY_CAST / SAFE_CAST expression.
        expected_value: Expected scalar integer or None result.
        expected_type: Expected DuckDB column type name.
    """
    response = compile_request(evaluator, source_lang, "duckdb", expr_sql, mode="expr")
    assert response["status"] == "compiled", response

    parsed = sqlglot.parse_one(f"SELECT {response['sql']}", read="duckdb")
    assert not isinstance(parsed, exp.Command)

    with duckdb.connect() as connection:
        value = connection.execute(f"SELECT {response['sql']}").fetchone()[0]
        dtype = connection.execute(f"SELECT typeof({response['sql']})").fetchone()[0]

    assert value == expected_value
    assert dtype == expected_type


def test_strict_integer_string_try_cast_on_typed_column(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies guarded TRY_CAST on a typed VARCHAR column evaluates every row cleanly in DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    response = compile_sql(
        evaluator,
        "databricks",
        "duckdb",
        "SELECT id, TRY_CAST(raw_text AS INT) AS parsed FROM inputs ORDER BY id",
        column_types={"raw_text": "STRING"},
    )
    assert response["status"] == "compiled", response

    with duckdb.connect() as connection:
        connection.execute("CREATE TABLE inputs (id INT, raw_text VARCHAR)")
        connection.execute(
            "INSERT INTO inputs VALUES "
            "(1, '2.7'), (2, ' 42 '), (3, '\t-15\n'), (4, '1e3'), (5, '9999999999999'), (6, NULL)"
        )
        rows = connection.execute(response["sql"]).fetchall()

    assert rows == [(1, None), (2, 42), (3, -15), (4, None), (5, None), (6, None)]


@pytest.mark.parametrize(
    ("source_lang", "sql", "expected_rows"),
    [
        (
            "postgres",
            "SELECT ARRAY_AGG(x ORDER BY y DESC) FROM (VALUES (1, 2), (NULL, 1), (3, NULL)) AS t(x, y)",
            [([3, 1, None],)],
        ),
        (
            "bigquery",
            "SELECT ARRAY_AGG(x IGNORE NULLS ORDER BY y) FROM (SELECT 1 AS x, 2 AS y UNION ALL SELECT NULL, 1 UNION ALL SELECT 3, NULL) AS t",
            [([3, 1],)],
        ),
        (
            "bigquery",
            "SELECT ARRAY_AGG(x IGNORE NULLS) FROM (SELECT CAST(NULL AS INT64) AS x) AS t",
            [(None,)],
        ),
        (
            "snowflake",
            "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY y DESC) FROM (VALUES (1, 2), (NULL, 1), (3, NULL)) AS t(x, y)",
            [([3, 1],)],
        ),
        (
            "snowflake",
            "SELECT ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY x DESC) FROM (VALUES (1), (NULL), (2), (1)) AS t(x)",
            [([2, 1],)],
        ),
        (
            "snowflake",
            "SELECT ARRAY_AGG(x) FROM (VALUES (CAST(NULL AS INT))) AS t(x)",
            [([],)],
        ),
        (
            "databricks",
            "SELECT ARRAY_AGG(x) FROM (VALUES (1), (NULL), (2)) AS t(x)",
            [([1, 2],)],
        ),
        (
            "databricks",
            "SELECT COLLECT_LIST(x) FROM (VALUES (CAST(NULL AS INT))) AS t(x)",
            [([],)],
        ),
        (
            "databricks",
            "SELECT ARRAY_AGG(x) FILTER (WHERE x > 10) FROM (VALUES (1), (NULL), (2)) AS t(x)",
            [([],)],
        ),
    ],
)
def test_array_agg_lowers_and_executes_live_on_duckdb(
    evaluator: BatchEvaluatorClient,
    source_lang: str,
    sql: str,
    expected_rows: list[tuple[object, ...]],
) -> None:
    """Verifies ordered ARRAY_AGG, WITHIN GROUP, IGNORE NULLS, and COLLECT_LIST on DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source_lang: Source SQL dialect.
        sql: Input query containing ARRAY_AGG or COLLECT_LIST.
        expected_rows: Exact expected DuckDB rows.
    """
    response = compile_sql(evaluator, source_lang, "duckdb", sql)
    assert response["status"] == "compiled", response

    parsed = sqlglot.parse_one(response["sql"], read="duckdb")
    assert not isinstance(parsed, exp.Command)

    with duckdb.connect() as connection:
        rows = connection.execute(response["sql"]).fetchall()

    assert rows == expected_rows


@pytest.mark.parametrize(
    ("source_lang", "target_dialect", "sql", "reason_code"),
    [
        (
            "bigquery",
            "duckdb",
            "SELECT ARRAY_AGG(x ORDER BY y) FROM t",
            "unsupported_construct",
        ),
        (
            "duckdb",
            "snowflake",
            "SELECT ARRAY_AGG(x ORDER BY y) FROM t",
            "unsupported_construct",
        ),
        (
            "duckdb",
            "databricks",
            "SELECT ARRAY_AGG(x) FROM t",
            "unsupported_construct",
        ),
        (
            "snowflake",
            "databricks",
            "SELECT ARRAY_AGG(x) WITHIN GROUP (ORDER BY y) FROM t",
            "unsupported_construct",
        ),
        (
            "snowflake",
            "duckdb",
            "SELECT ARRAY_AGG(DISTINCT x) WITHIN GROUP (ORDER BY y) FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "databricks",
            "SELECT ARRAY_AGG(x ORDER BY y) FROM t",
            "unsupported_construct",
        ),
    ],
)
def test_array_agg_fails_closed_when_semantics_cannot_match(
    evaluator: BatchEvaluatorClient,
    source_lang: str,
    target_dialect: str,
    sql: str,
    reason_code: str,
) -> None:
    """Verifies ARRAY_AGG fails closed whenever NULL preservation or ordering differs.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source_lang: Source SQL dialect.
        target_dialect: Target SQL dialect.
        sql: Input SQL query.
        reason_code: Expected fail-closed reason code.
    """
    response = compile_sql(evaluator, source_lang, target_dialect, sql)
    assert response["status"] == "failed_closed"
    assert response["reason_code"] == reason_code


def test_dollar_quoted_strings_and_yaml_python_fail_closed_cleanly(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies $$...$$ and $tag$...$tag$ lex raw strings and never fail with LexInvalidChar.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    pg_resp = compile_sql(
        evaluator,
        "postgres",
        "duckdb",
        r"SELECT $$line1\n'quoted'$$ AS a, $body$nested $$dollar$$ text$body$ AS b",
    )
    assert pg_resp["status"] == "compiled", pg_resp

    with duckdb.connect() as connection:
        row = connection.execute(pg_resp["sql"]).fetchone()

    assert row == (r"line1\n'quoted'", "nested $$dollar$$ text")

    unterminated = compile_sql(
        evaluator, "databricks", "databricks", "SELECT $$unterminated text"
    )
    assert unterminated["status"] == "failed_closed"
    assert unterminated["reason_code"] == "lex_unterminated"

    yaml_view = (
        "CREATE VIEW yaml_metric_view\n"
        "LANGUAGE YAML\n"
        "AS $$\n"
        "metrics:\n"
        "  - name: daily_sales\n"
        "$$;"
    )
    yaml_resp = compile_sql(evaluator, "databricks", "databricks", yaml_view)
    assert yaml_resp["status"] == "failed_closed"
    assert yaml_resp["reason_code"] == "unsupported_construct"

    py_udf = (
        "CREATE FUNCTION main.default.greet(s STRING)\n"
        "RETURNS STRING\n"
        "LANGUAGE PYTHON\n"
        "AS $$\n"
        "  return s\n"
        "$$;"
    )
    py_resp = compile_sql(evaluator, "databricks", "databricks", py_udf)
    assert py_resp["status"] == "failed_closed"
    assert py_resp["reason_code"] == "unsupported_statement"


def test_create_function_lowers_to_duckdb_macro_and_executes_live(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Compiles Databricks and BigQuery SQL functions to DuckDB macros and runs them live.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    area_resp = compile_sql(
        evaluator,
        "databricks",
        "duckdb",
        "CREATE OR REPLACE TEMPORARY FUNCTION area(x DOUBLE, y DOUBLE) RETURNS DOUBLE RETURN x * y",
    )
    assert area_resp["status"] == "compiled", area_resp
    assert [
        {"kind": stmt["kind"], "target": stmt["target"]}
        for stmt in area_resp["statements"]
    ] == [{"kind": "create_function", "target": "area"}]
    assert area_resp["physical_tables"] == []
    assert area_resp["used_columns"] == []

    shift_resp = compile_sql(
        evaluator,
        "databricks",
        "duckdb",
        "CREATE TEMP FUNCTION add_days(d DATE, n INT) RETURNS DATE RETURN DATE_ADD(d, n)",
    )
    assert shift_resp["status"] == "compiled", shift_resp

    qual_resp = compile_sql(
        evaluator,
        "databricks",
        "duckdb",
        "CREATE TEMP FUNCTION triple(val INT) RETURNS INT RETURN triple.val * 3",
    )
    assert qual_resp["status"] == "compiled", qual_resp
    assert qual_resp["used_columns"] == []

    bq_resp = compile_sql(
        evaluator,
        "bigquery",
        "duckdb",
        "CREATE TEMP FUNCTION add_four(x INT64, y INT64) RETURNS INT64 AS (x + y + 4)",
    )
    assert bq_resp["status"] == "compiled", bq_resp

    tvf_resp = compile_sql(
        evaluator,
        "databricks",
        "duckdb",
        "CREATE TEMP FUNCTION high_orders(min_amt INT) RETURNS TABLE "
        "RETURN SELECT id, amount + min_amt AS adjusted FROM orders WHERE amount > min_amt",
        schemas={"orders": ["id", "amount"]},
    )
    assert tvf_resp["status"] == "compiled", tvf_resp
    assert [
        {"kind": stmt["kind"], "target": stmt["target"]}
        for stmt in tvf_resp["statements"]
    ] == [{"kind": "create_function", "target": "high_orders"}]
    assert tvf_resp["physical_tables"] == ["orders"]
    assert tvf_resp["used_columns"] == ["amount", "id"]
    assert tvf_resp["row_columns"] == ["amount"]
    assert tvf_resp["outputs"] == [
        {
            "name": "id",
            "kind": "exact",
            "inputs": ["orders.id"],
            "unresolved": [],
        },
        {
            "name": "adjusted",
            "kind": "derived",
            "inputs": ["orders.amount"],
            "unresolved": [],
        },
    ]

    with duckdb.connect() as connection:
        connection.execute("CREATE TABLE orders (id INT, amount INT)")
        connection.execute("INSERT INTO orders VALUES (1, 50), (2, 150), (3, 250)")
        for resp in (area_resp, shift_resp, qual_resp, bq_resp, tvf_resp):
            parsed = sqlglot.parse_one(resp["sql"], read="duckdb")
            assert not isinstance(parsed, exp.Command), resp["sql"]
            connection.execute(resp["sql"])

        assert connection.execute("SELECT area(3.0, 4.0)").fetchone() == (12.0,)
        assert (
            str(
                connection.execute("SELECT add_days(DATE '2024-01-30', 5)").fetchone()[
                    0
                ]
            )
            == "2024-02-04"
        )
        assert connection.execute("SELECT triple(14)").fetchone() == (42,)
        assert connection.execute("SELECT add_four(10, 20)").fetchone() == (34,)
        assert connection.execute(
            "SELECT id, adjusted FROM high_orders(100) ORDER BY id"
        ).fetchall() == [(2, 250), (3, 350)]


def test_databricks_corpus_create_function_statements_classify_accurately() -> None:
    """Checks every statement in corpus/sql/sqlfluff/databricks/create_function.sql."""
    raw_text = (CORPUS_SQLFLUFF_DATABRICKS / "create_function.sql").read_text(
        encoding="utf-8"
    )
    chunks = [chunk.strip() for chunk in raw_text.split(";") if chunk.strip()]
    responses = _evaluate_batch(
        [
            {
                "mode": "stmt",
                "source_lang": "databricks",
                "target_dialect": "databricks",
                "text": f"{chunk};",
            }
            for chunk in chunks
        ]
    )

    compiled = [resp for resp in responses if resp["status"] == "compiled"]
    failed = [resp for resp in responses if resp["status"] == "failed_closed"]

    assert len(compiled) == 11
    assert len(failed) == 7
    assert all(
        resp["reason_code"] in {"unsupported_statement", "unsupported_construct"}
        for resp in failed
    )
    assert all(
        resp["statements"][0]["kind"] == "create_function" for resp in compiled
    )
