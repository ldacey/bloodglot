"""External judges for E4-proven scalar functions and ordered string aggregation."""

from __future__ import annotations

import datetime as dt

import duckdb
import pytest
import sqlglot
from test_corpus_truth_vectors import _evaluate_batch as _evaluate_vectors


def _compile_one(
    source_lang: str,
    target_dialect: str,
    text: str,
    mode: str = "expr",
    column_types: dict[str, str] | None = None,
) -> dict[str, object]:
    """Compiles a single expression or statement via batch-eval.

    Args:
        source_lang: Source SQL dialect name.
        target_dialect: Target SQL dialect name.
        text: SQL source text.
        mode: Compilation mode ('expr' or 'stmt').
        column_types: Optional physical column type map.
    """
    payload: dict[str, object] = {
        "id": "case",
        "mode": mode,
        "source_lang": source_lang,
        "target_dialect": target_dialect,
        "text": text,
    }
    if target_dialect not in {"databricks", "duckdb", "spark", "snowflake"}:
        payload["allow_unverified_target"] = True
    if column_types:
        payload["column_types"] = column_types
    return dict(_evaluate_vectors([payload])["case"])


def _run_duckdb_query(sql: str) -> list[tuple[object, ...]]:
    """Executes one query in live DuckDB under UTC.

    Args:
        sql: DuckDB SQL query text.
    """
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        return connection.execute(sql).fetchall()


@pytest.mark.parametrize(
    ("source_lang", "sql", "expected_rows"),
    [
        (
            "databricks",
            "WITH t AS (SELECT 1 AS k, 'b' AS v UNION ALL SELECT 2, CAST(NULL AS STRING) UNION ALL SELECT 3, 'a' UNION ALL SELECT 4, 'b') SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY k) AS s FROM t",
            [("b,a,b",)],
        ),
        (
            "databricks",
            "WITH t AS (SELECT 1 AS k, 'b' AS v UNION ALL SELECT 2, CAST(NULL AS STRING) UNION ALL SELECT 3, 'a' UNION ALL SELECT 4, 'b') SELECT LISTAGG(DISTINCT v, ',') WITHIN GROUP (ORDER BY v) AS s FROM t",
            [("a,b",)],
        ),
        (
            "databricks",
            "WITH t AS (SELECT CAST(NULL AS STRING) AS v) SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY v) AS s FROM t",
            [(None,)],
        ),
        (
            "databricks",
            "WITH t AS (SELECT 1 AS k, 'b' AS v UNION ALL SELECT 2, 'a' UNION ALL SELECT 3, 'c') SELECT LISTAGG(v) WITHIN GROUP (ORDER BY k DESC) AS s FROM t",
            [("cab",)],
        ),
        (
            "databricks",
            "WITH t AS (SELECT CAST(NULL AS INT) AS k, 'z' AS v UNION ALL SELECT 1, 'a') SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY k) AS s FROM t",
            [("z,a",)],
        ),
        (
            "snowflake",
            "WITH t AS (SELECT CAST(NULL AS INT) AS k, 'z' AS v UNION ALL SELECT 1, 'a') SELECT LISTAGG(v, '|') WITHIN GROUP (ORDER BY k DESC) AS s FROM t",
            [("z|a",)],
        ),
        (
            "tsql",
            "WITH t AS (SELECT 1 AS k, 'x' AS v UNION ALL SELECT 2, 'y') SELECT STRING_AGG(v, '-') WITHIN GROUP (ORDER BY k) AS s FROM t",
            [("x-y",)],
        ),
        (
            "postgres",
            "WITH t AS (SELECT 1 AS k, 'p' AS v UNION ALL SELECT 2, 'q') SELECT STRING_AGG(v, ':' ORDER BY k DESC) AS s FROM t",
            [("q:p",)],
        ),
    ],
)
def test_ordered_string_agg_executes_identically_in_duckdb(
    source_lang: str, sql: str, expected_rows: list[tuple[object, ...]]
) -> None:
    """Compiles ordered string aggregation to DuckDB and checks live rows and sqlglot parse.

    Args:
        source_lang: Source SQL dialect.
        sql: Source query with LISTAGG or STRING_AGG.
        expected_rows: Expected rows returned by DuckDB.
    """
    response = _compile_one(source_lang, "duckdb", sql, mode="stmt")
    assert response["status"] == "compiled", response
    emitted = str(response["sql"])
    sqlglot.parse_one(emitted, read="duckdb")
    assert _run_duckdb_query(emitted) == expected_rows


@pytest.mark.parametrize(
    ("source_lang", "expr", "expected_value"),
    [
        ("databricks", "STARTSWITH('abcdef', 'abc')", True),
        ("databricks", "STARTSWITH('abcdef', 'ABC')", False),
        ("databricks", "STARTSWITH('abcdef', NULL)", None),
        ("databricks", "ENDSWITH('abcdef', 'def')", True),
        ("databricks", "ENDSWITH('abcdef', NULL)", None),
        ("databricks", "CONTAINS('abcdef', 'bcd')", True),
        ("databricks", "CONTAINS('abcdef', '')", True),
        ("databricks", "CONTAINS('abcdef', NULL)", None),
        ("databricks", "NVL2('x', 'yes', 'no')", "yes"),
        ("databricks", "NVL2(NULL, 'yes', 'no')", "no"),
        ("databricks", "ADD_MONTHS(DATE'2024-01-31', 1)", dt.date(2024, 2, 29)),
        ("databricks", "ADD_MONTHS(DATE'2023-02-28', 1)", dt.date(2023, 3, 28)),
        ("databricks", "ADD_MONTHS(TIMESTAMP'2024-01-31 12:30:00', 1)", dt.date(2024, 2, 29)),
        ("databricks", "DAYOFWEEK(DATE'2024-01-07')", 1),
        ("databricks", "DAYOFWEEK(DATE'2024-01-06')", 7),
        ("databricks", "WEEKOFYEAR(DATE'2024-01-01')", 1),
        ("mysql", "DAYOFWEEK(DATE'2024-01-07')", 1),
        ("mysql", "WEEKOFYEAR(DATE'2024-01-01')", 1),
        ("databricks", "SUBSTRING_INDEX('a.b.c.d', '.', 2)", "a.b"),
        ("databricks", "SUBSTRING_INDEX('a.b.c.d', '.', -2)", "c.d"),
        ("databricks", "SUBSTRING_INDEX('abcd', '.', 2)", "abcd"),
        ("databricks", "SUBSTRING_INDEX('a.b', '.', 0)", ""),
        ("databricks", "SUBSTRING_INDEX('a.b', '', 2)", ""),
        ("databricks", "SUBSTRING_INDEX('a..b', '.', 2)", "a."),
        ("databricks", "SUBSTRING_INDEX('a..b', '.', -2)", ".b"),
        ("databricks", """GET_JSON_OBJECT('{"a":{"b":42},"c":null}', '$.a.b')""", "42"),
        ("databricks", """GET_JSON_OBJECT('{"a":{"b":42},"c":null}', '$.c')""", None),
        ("databricks", """GET_JSON_OBJECT('{"a":1}', '$.missing')""", None),
        ("databricks", "REGEXP_EXTRACT('a1_b2', '([a-z])([0-9])')", "a"),
        ("databricks", "REGEXP_EXTRACT('a1_b2', '([a-z])([0-9])', 0)", "a1"),
        ("databricks", "REGEXP_EXTRACT('a1_b2', '([a-z])([0-9])', 2)", "1"),
        ("databricks", "REGEXP_EXTRACT('abc', '([0-9]+)', 1)", ""),
        ("databricks", "REGEXP_EXTRACT(NULL, '([0-9]+)', 1)", None),
        ("databricks", "REGEXP_EXTRACT_ALL('a1_b2', '([a-z][0-9])', 1)", ["a1", "b2"]),
        ("databricks", "REGEXP_EXTRACT_ALL('abc', '([0-9])', 1)", []),
        ("databricks", "TO_DATE('2024-05-15')", dt.date(2024, 5, 15)),
        ("databricks", "TO_DATE('2024-05-15', 'yyyy-MM-dd')", dt.date(2024, 5, 15)),
        ("databricks", "TO_DATE('20240515', 'yyyyMMdd')", dt.date(2024, 5, 15)),
        ("databricks", "TO_DATE(NULL)", None),
        ("databricks", "TO_TIMESTAMP('2024-05-15 13:45:00')", dt.datetime.fromisoformat("2024-05-15T13:45:00")),
        ("databricks", "TO_TIMESTAMP('2024-05-15 13:45:00', 'yyyy-MM-dd HH:mm:ss')", dt.datetime.fromisoformat("2024-05-15T13:45:00")),
        ("databricks", "DATE_FORMAT(TIMESTAMP'2024-05-15 13:45:09', 'yyyy-MM-dd HH:mm:ss')", "2024-05-15 13:45:09"),
        ("databricks", "DATE_FORMAT(DATE'2024-05-15', 'yyyy/MM/dd')", "2024/05/15"),
        ("databricks", "ARRAY_COMPACT(ARRAY(1, NULL, 2, NULL, 3))", [1, 2, 3]),
    ],
)
def test_e4_scalar_functions_match_live_duckdb(
    source_lang: str, expr: str, expected_value: object
) -> None:
    """Compiles E4 scalar functions to DuckDB and verifies sqlglot parse and live value.

    Args:
        source_lang: Source SQL dialect.
        expr: Scalar SQL expression.
        expected_value: Expected scalar value in DuckDB.
    """
    response = _compile_one(source_lang, "duckdb", expr, mode="expr")
    assert response["status"] == "compiled", response
    emitted = str(response["sql"])
    sqlglot.parse_one(f"SELECT {emitted}", read="duckdb")
    rows = _run_duckdb_query(f"SELECT {emitted}")
    assert rows == [(expected_value,)]


@pytest.mark.parametrize(
    ("source_lang", "target_dialect", "sql", "read_dialect"),
    [
        (
            "duckdb",
            "databricks",
            "SELECT STRING_AGG(v, ',' ORDER BY k) FROM t",
            "databricks",
        ),
        (
            "duckdb",
            "snowflake",
            "SELECT STRING_AGG(DISTINCT v, ',' ORDER BY v) FROM t",
            "snowflake",
        ),
        (
            "databricks",
            "snowflake",
            "SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY k), STARTSWITH(a, 'x'), ENDSWITH(a, 'y'), CONTAINS(a, 'z'), ARRAY_COMPACT(arr), DATE_FORMAT(TIMESTAMP'2024-05-15 13:45:09', 'yyyy-MM-dd HH:mm:ss') FROM t",
            "snowflake",
        ),
        (
            "databricks",
            "tsql",
            "SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY k) FROM t",
            "tsql",
        ),
        (
            "duckdb",
            "databricks",
            "SELECT REGEXP_EXTRACT(s, '([a-z]+)'), DAYOFWEEK(d), WEEKOFYEAR(d) FROM t",
            "databricks",
        ),
    ],
)
def test_cross_dialect_sqlglot_parse_across_targets(
    source_lang: str, target_dialect: str, sql: str, read_dialect: str
) -> None:
    """Verifies cross-dialect emitted SQL parses cleanly in sqlglot for each target.

    Args:
        source_lang: Source SQL dialect.
        target_dialect: Target SQL dialect.
        sql: Input SQL query.
        read_dialect: sqlglot dialect name for target verification.
    """
    response = _compile_one(source_lang, target_dialect, sql, mode="stmt")
    assert response["status"] == "compiled", response
    sqlglot.parse_one(str(response["sql"]), read=read_dialect)


@pytest.mark.parametrize(
    ("source_lang", "target_dialect", "sql", "expected_reason"),
    [
        (
            "duckdb",
            "databricks",
            "SELECT STRING_AGG(DISTINCT v, ',' ORDER BY k) FROM t",
            "unsupported_construct",
        ),
        (
            "duckdb",
            "snowflake",
            "SELECT STRING_AGG(DISTINCT v, ',' ORDER BY k) FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "tsql",
            "SELECT LISTAGG(DISTINCT v, ',') WITHIN GROUP (ORDER BY v) FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "tsql",
            "SELECT CONTAINS(a, 'b') FROM t",
            "function_unsupported",
        ),
        (
            "tsql",
            "duckdb",
            "SELECT CONTAINS(a, 'b') FROM t",
            "function_unsupported",
        ),
        (
            "oracle",
            "duckdb",
            "SELECT ADD_MONTHS(DATE'2023-02-28', 1) FROM dual",
            "function_unsupported",
        ),
        (
            "snowflake",
            "duckdb",
            "SELECT ADD_MONTHS(DATE'2023-02-28', 1) FROM t",
            "function_unsupported",
        ),
        (
            "snowflake",
            "duckdb",
            "SELECT DAYOFWEEK(d) FROM t",
            "unsupported_construct",
        ),
        (
            "snowflake",
            "duckdb",
            "SELECT WEEKOFYEAR(d) FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "SELECT SUBSTRING_INDEX(s, delim_col, 2) FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "SELECT SUBSTRING_INDEX(s, '.', n_col) FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "SELECT GET_JSON_OBJECT(j, '$.a[*]') FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "SELECT GET_JSON_OBJECT(j, path_col) FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "SELECT REGEXP_EXTRACT(s, '([a-z]+)', 2) FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "SELECT REGEXP_EXTRACT(s, '(?=a)', 0) FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "SELECT TO_DATE(s, 'yyyy-MMM-dd') FROM t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "SELECT TO_TIMESTAMP(untyped_col) FROM t",
            "operator_ambiguous",
        ),
        (
            "databricks",
            "duckdb",
            "SELECT DATE_FORMAT(untyped_col, 'yyyy-MM-dd') FROM t",
            "operator_ambiguous",
        ),
    ],
)
def test_unproven_or_dynamic_forms_fail_closed(
    source_lang: str, target_dialect: str, sql: str, expected_reason: str
) -> None:
    """Verifies dynamic, ambiguous, or semantically divergent calls fail closed.

    Args:
        source_lang: Source SQL dialect.
        target_dialect: Target SQL dialect.
        sql: Input SQL query.
        expected_reason: Expected closed ReasonCode string.
    """
    response = _compile_one(source_lang, target_dialect, sql, mode="stmt")
    assert response["status"] == "failed_closed", response
    assert response["reason_code"] == expected_reason, response


def test_listagg_lineage_traces_value_separator_and_order_keys() -> None:
    """Verifies column lineage traces value, separator, and ORDER BY keys in LISTAGG."""
    query = (
        "SELECT o.dept, LISTAGG(o.item, o.sep) WITHIN GROUP (ORDER BY o.seq DESC) AS items "
        "FROM orders AS o GROUP BY o.dept"
    )
    payload = _compile_one("databricks", "duckdb", query, mode="stmt")
    assert payload["status"] == "compiled", payload
    raw_outputs = payload["outputs"]
    assert isinstance(raw_outputs, list)
    outputs = {str(item["name"]): item for item in raw_outputs}
    assert sorted(outputs["items"]["inputs"]) == [
        "orders.item",
        "orders.sep",
        "orders.seq",
    ]
