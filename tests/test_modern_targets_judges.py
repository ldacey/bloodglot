"""External differential judge suite for promoted Tier 1 targets: postgres, trino, and bigquery."""

from __future__ import annotations

import json
import subprocess
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from test_abap_judges import strip_abap_result_clauses
from test_external_judges import (
    CORPUS_DIR,
    EXTRACTED_LANGUAGE_FILES,
    OPENSQL_KINDS,
    TPC_QUERY_COUNTS,
    _read_tpc_queries,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
PROMOTED_TARGETS = ("postgres", "trino", "bigquery")
TPC_DATE_COLUMN_TYPES: dict[str, str] = {
    "d_date": "DATE",
    "l_commitdate": "DATE",
    "l_receiptdate": "DATE",
    "l_shipdate": "DATE",
    "o_orderdate": "DATE",
}


def _run_batch(requests: list[dict[str, object]]) -> list[dict[str, object]]:
    """Evaluates a batch of JSONL compilation requests through the bloodglot CLI.

    Args:
        requests: Structured batch-eval request payloads.
    """
    stdin_text = "\n".join(json.dumps(req) for req in requests) + "\n"
    completed = subprocess.run(
        [str(BINARY_PATH), "batch-eval", "--jsonl"],
        input=stdin_text,
        capture_output=True,
        text=True,
        check=True,
        timeout=60,
    )
    return [json.loads(line) for line in completed.stdout.splitlines() if line]


def _compile_one(
    source_lang: str,
    target_dialect: str,
    text: str,
    mode: str = "expr",
    column_types: dict[str, str] | None = None,
) -> dict[str, object]:
    """Compiles one expression or statement against a Tier 1 target without unverified opt-in.

    Args:
        source_lang: Source SQL dialect or legacy expression frontend name.
        target_dialect: Promoted Tier 1 target dialect name.
        text: Source SQL or expression text.
        mode: Compilation mode ('expr' or 'stmt').
        column_types: Optional map of column name to SQL type.
    """
    payload: dict[str, object] = {
        "id": "case",
        "mode": mode,
        "source_lang": source_lang,
        "target_dialect": target_dialect,
        "text": text,
    }
    if column_types:
        payload["column_types"] = column_types
    return _run_batch([payload])[0]


def _assert_sqlglot_parses(sql: str, dialect: str, mode: str = "stmt") -> None:
    """Asserts emitted SQL parses cleanly in sqlglot without exp.Command fallback.

    Args:
        sql: Emitted SQL string.
        dialect: Target dialect name passed to sqlglot.
        mode: Fragment mode ('stmt' or 'expr').
    """
    text = sql if mode == "stmt" else f"SELECT {sql}"
    parsed = sqlglot.parse_one(text, read=dialect)
    assert not isinstance(parsed, exp.Command), f"{dialect} fell back to Command: {sql}"


@pytest.mark.parametrize("benchmark", ["tpc-h", "tpc-ds"])
@pytest.mark.parametrize("target", PROMOTED_TARGETS)
def test_tpc_benchmarks_compile_100_percent_and_parse_in_sqlglot(
    benchmark: str, target: str
) -> None:
    """Verifies 22/22 TPC-H and 99/99 TPC-DS compile to postgres, trino, and bigquery with typed date columns.

    Args:
        benchmark: TPC suite name ('tpc-h' or 'tpc-ds').
        target: Promoted target SQL dialect.
    """
    queries = _read_tpc_queries(benchmark)
    requests: list[dict[str, object]] = [
        {
            "id": f"{benchmark}_{index}",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": target,
            "text": query,
            "column_types": TPC_DATE_COLUMN_TYPES,
        }
        for index, query in enumerate(queries, start=1)
    ]
    responses = _run_batch(requests)
    assert len(responses) == TPC_QUERY_COUNTS[benchmark]
    for response in responses:
        assert response["status"] == "compiled", (
            f"{response['id']} -> {target} failed: {response['reason_code']} {response['diagnostics']}"
        )
        _assert_sqlglot_parses(str(response["sql"]), target, mode="stmt")


def _load_extracted_requests(
    language: str, target: str
) -> list[dict[str, object]]:
    """Loads extracted ETL/BI corpus rows as batch-eval requests for one language and target.

    Args:
        language: Extracted frontend or SQL dialect name.
        target: Target SQL dialect name.
    """
    path = CORPUS_DIR / "extracted" / EXTRACTED_LANGUAGE_FILES[language]
    rows = [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line
    ]
    if language == "sapopensql":
        rows = [row for row in rows if row.get("kind") in OPENSQL_KINDS]
        mode = "stmt"
    elif language == "abap":
        rows = [row for row in rows if row.get("kind") not in OPENSQL_KINDS]
        mode = "expr"
    else:
        mode = "expr"

    requests: list[dict[str, object]] = []
    for index, row in enumerate(rows):
        raw_text = str(row.get("expression") or row.get("sql") or row.get("text") or "")
        text = strip_abap_result_clauses(raw_text) if language == "sapopensql" else raw_text
        payload: dict[str, object] = {
            "id": f"{language}_{index}",
            "mode": mode,
            "source_lang": language,
            "target_dialect": target,
            "text": text,
        }
        if row.get("column_types"):
            payload["column_types"] = row["column_types"]
        requests.append(payload)
    return requests


@pytest.mark.parametrize(
    "language",
    ["informatica", "datastage", "atl", "ssis", "dax", "abap", "sapopensql"],
)
def test_extracted_etl_frontends_match_or_exceed_duckdb_rates(language: str) -> None:
    """Verifies all 7 extracted ETL/BI frontends compile to new targets at >= DuckDB rates.

    Args:
        language: Extracted source language name.
    """
    duckdb_responses = _run_batch(_load_extracted_requests(language, "duckdb"))
    duckdb_compiled = sum(1 for row in duckdb_responses if row["status"] == "compiled")
    duckdb_non_failed = sum(
        1 for row in duckdb_responses if row["status"] in {"compiled", "needs_stage"}
    )

    for target in PROMOTED_TARGETS:
        responses = _run_batch(_load_extracted_requests(language, target))
        compiled = sum(1 for row in responses if row["status"] == "compiled")
        non_failed = sum(
            1 for row in responses if row["status"] in {"compiled", "needs_stage"}
        )
        if language == "datastage" and target == "bigquery":
            guarded_failures = [
                row
                for duckdb_row, row in zip(duckdb_responses, responses, strict=True)
                if duckdb_row["status"] == "compiled"
                and row["status"] == "failed_closed"
            ]
            assert all(
                row["reason_code"] == "function_unsupported"
                and row["diagnostics"]
                and "BigQuery TRANSLATE" in str(row["diagnostics"][0]["message"])
                for row in guarded_failures
            ), guarded_failures
            assert compiled + len(guarded_failures) >= duckdb_compiled
            assert non_failed + len(guarded_failures) >= duckdb_non_failed
            continue
        assert compiled >= duckdb_compiled, (
            f"{language} -> {target}: compiled {compiled} < duckdb {duckdb_compiled}"
        )
        assert non_failed >= duckdb_non_failed, (
            f"{language} -> {target}: non_failed {non_failed} < duckdb {duckdb_non_failed}"
        )
        if language == "atl":
            assert compiled >= 22
            assert non_failed == 24


@pytest.mark.parametrize(
    ("source", "target", "expr", "expected_tokens"),
    [
        ("duckdb", "bigquery", "CAST(x AS VARCHAR)", ["STRING"]),
        ("duckdb", "bigquery", "CAST(x AS BIGINT)", ["INT64"]),
        ("duckdb", "bigquery", "CAST(x AS SMALLINT)", ["INT64"]),
        ("duckdb", "bigquery", "CAST(x AS DOUBLE)", ["FLOAT64"]),
        ("duckdb", "bigquery", "CAST(x AS BOOLEAN)", ["BOOL"]),
        ("duckdb", "bigquery", "CAST(x AS VARBINARY)", ["BYTES"]),
        ("duckdb", "bigquery", "CAST(x AS TIMESTAMP)", ["DATETIME"]),
        ("duckdb", "bigquery", "CAST(x AS TIMESTAMPTZ)", ["TIMESTAMP"]),
        ("duckdb", "trino", "CAST(x AS VARCHAR)", ["VARCHAR"]),
        ("duckdb", "trino", "CAST(x AS DOUBLE)", ["DOUBLE"]),
        ("duckdb", "trino", "CAST(x AS FLOAT)", ["REAL"]),
        ("duckdb", "trino", "CAST(x AS TINYINT)", ["TINYINT"]),
        ("duckdb", "trino", "CAST(x AS VARBINARY)", ["VARBINARY"]),
        ("duckdb", "trino", "CAST(x AS TIMESTAMPTZ)", ["TIMESTAMP WITH TIME ZONE"]),
        ("duckdb", "postgres", "CAST(x AS VARCHAR)", ["VARCHAR"]),
        ("duckdb", "postgres", "CAST(x AS DOUBLE)", ["DOUBLE PRECISION"]),
        ("duckdb", "postgres", "CAST(x AS FLOAT)", ["REAL"]),
        ("duckdb", "postgres", "CAST(x AS TINYINT)", ["SMALLINT"]),
        ("duckdb", "postgres", "CAST(x AS VARBINARY)", ["BYTEA"]),
        ("duckdb", "postgres", "CAST(x AS TIMESTAMPTZ)", ["TIMESTAMPTZ"]),
    ],
)
def test_type_mappings_emit_valid_target_types(
    source: str, target: str, expr: str, expected_tokens: list[str]
) -> None:
    """Checks scalar CAST type names across postgres, trino, and bigquery.

    Args:
        source: Source SQL dialect.
        target: Promoted target SQL dialect.
        expr: Source CAST expression.
        expected_tokens: Substrings required in emitted SQL.
    """
    response = _compile_one(source, target, expr, mode="expr")
    assert response["status"] == "compiled", response
    sql = str(response["sql"])
    for token in expected_tokens:
        assert token in sql, f"expected {token!r} in {sql!r}"
    _assert_sqlglot_parses(sql, target, mode="expr")


@pytest.mark.parametrize(
    ("source", "target", "expr", "column_types", "expected_sql"),
    [
        (
            "duckdb",
            "bigquery",
            "a // b",
            {"a": "BIGINT", "b": "BIGINT"},
            "DIV(a, b)",
        ),
        (
            "duckdb",
            "postgres",
            "a // b",
            {"a": "BIGINT", "b": "BIGINT"},
            "CAST(DIV(CAST(a AS NUMERIC), CAST(b AS NUMERIC)) AS BIGINT)",
        ),
        (
            "duckdb",
            "trino",
            "a // b",
            {"a": "BIGINT", "b": "BIGINT"},
            "CAST(a AS BIGINT) / CAST(b AS BIGINT)",
        ),
        (
            "databricks",
            "bigquery",
            "TRY_DIVIDE(a, b)",
            {"a": "INT", "b": "INT"},
            "SAFE_DIVIDE(a, b)",
        ),
        (
            "databricks",
            "postgres",
            "TRY_DIVIDE(a, b)",
            {"a": "INT", "b": "INT"},
            "CAST(a AS DOUBLE PRECISION) / NULLIF(b, 0)",
        ),
        (
            "databricks",
            "trino",
            "TRY_DIVIDE(a, b)",
            {"a": "INT", "b": "INT"},
            "CAST(a AS DOUBLE) / NULLIF(b, 0)",
        ),
        (
            "duckdb",
            "postgres",
            "5 / 2",
            None,
            "CAST(5 AS DOUBLE PRECISION) / 2",
        ),
        (
            "duckdb",
            "trino",
            "5 / 2",
            None,
            "CAST(5 AS DOUBLE) / 2",
        ),
        (
            "databricks",
            "bigquery",
            "BROUND(2.5, 0)",
            None,
            "ROUND(2.5, 0, 'ROUND_HALF_EVEN')",
        ),
        (
            "m_query",
            "bigquery",
            "Number.Round([Price], 2)",
            None,
            "ROUND(Price, 2, 'ROUND_HALF_EVEN')",
        ),
    ],
)
def test_division_and_rounding_lowerings(
    source: str,
    target: str,
    expr: str,
    column_types: dict[str, str] | None,
    expected_sql: str,
) -> None:
    """Checks integer division, safe division, fractional division, and ties-to-even rounding.

    Args:
        source: Source dialect or expression frontend.
        target: Promoted target SQL dialect.
        expr: Source expression.
        column_types: Optional column type schema.
        expected_sql: Exact expected emitted SQL.
    """
    response = _compile_one(source, target, expr, mode="expr", column_types=column_types)
    assert response["status"] == "compiled", response
    assert response["sql"] == expected_sql
    _assert_sqlglot_parses(str(response["sql"]), target, mode="expr")


@pytest.mark.parametrize(
    ("expr", "expected_value"),
    [
        ("7.5 DIV 2", 3),
        ("1 DIV 0.4", 2),
        ("29.9 DIV 10", 2),
        ("-5.9 DIV 1", -5),
    ],
)
def test_fractional_div_on_trino_truncates_the_exact_quotient(
    expr: str, expected_value: int
) -> None:
    """Runs the Trino form of DIV on DuckDB, which also rounds integer casts, against values from Spark 4.3.

    Args:
        expr: Databricks DIV expression.
        expected_value: Value that Spark returns.
    """
    response = _compile_one("databricks", "trino", expr)
    assert response["status"] == "compiled", response

    connection = duckdb.connect()
    try:
        row = connection.execute(f"SELECT {response['sql']}").fetchone()
    finally:
        connection.close()
    assert row == (expected_value,), response["sql"]


@pytest.mark.parametrize(
    ("source", "target", "expr", "expected_reason"),
    [
        ("mysql", "trino", "CAST(s AS DOUBLE) DIV 2", "operator_ambiguous"),
        ("databricks", "postgres", "BROUND(2.5, 0)", "function_unsupported"),
        ("databricks", "trino", "BROUND(2.5, 0)", "function_unsupported"),
        ("duckdb", "bigquery", "SPLIT_PART(s, '', 1)", "unsupported_construct"),
        ("duckdb", "bigquery", "SPLIT_PART(s, ',', idx)", "function_unsupported"),
        ("duckdb", "bigquery", "SPLIT_PART(s, delim, 1)", "function_unsupported"),
        ("duckdb", "bigquery", "SPLIT_PART(s, ',', 0)", "unsupported_construct"),
        ("duckdb", "trino", "d + INTERVAL '5' MICROSECOND", "unsupported_construct"),
        ("duckdb", "postgres", "TRY_CAST(s AS INT)", "function_unsupported"),
    ],
)
def test_unsupported_modern_target_forms_fail_closed(
    source: str, target: str, expr: str, expected_reason: str
) -> None:
    """Checks that unproven forms on postgres, trino, and bigquery fail closed cleanly.

    Args:
        source: Source SQL dialect.
        target: Promoted target SQL dialect.
        expr: Source expression that has no exact lowering.
        expected_reason: Expected closed reason code.
    """
    response = _compile_one(
        source, target, expr, mode="expr", column_types={"d": "DATE", "s": "VARCHAR"}
    )
    assert response["status"] == "failed_closed", response
    assert response["reason_code"] == expected_reason, response


@pytest.mark.parametrize(
    ("source", "target", "expr", "expected_sql"),
    [
        (
            "duckdb",
            "bigquery",
            "SPLIT_PART(s, '-', 2)",
            "CASE WHEN s IS NULL THEN NULL ELSE COALESCE(SPLIT(s, '-')[SAFE_OFFSET(1)], '') END",
        ),
        (
            "duckdb",
            "bigquery",
            "SPLIT_PART('a-b', '-', 2)",
            "COALESCE(SPLIT('a-b', '-')[SAFE_OFFSET(1)], '')",
        ),
        (
            "trino",
            "bigquery",
            "SPLIT_PART(s, '-', 2)",
            "SPLIT(s, '-')[SAFE_OFFSET(1)]",
        ),
        (
            "duckdb",
            "trino",
            "SPLIT_PART('a-b', '-', 5)",
            "COALESCE(SPLIT_PART('a-b', '-', 5), '')",
        ),
        (
            "databricks",
            "postgres",
            "ENDSWITH(s, '.csv')",
            "RIGHT(CAST(s AS VARCHAR), LENGTH('.csv')) = '.csv'",
        ),
        (
            "databricks",
            "postgres",
            "CONTAINS(s, 'abc')",
            "STRPOS(CAST(s AS VARCHAR), 'abc') > 0",
        ),
        (
            "databricks",
            "trino",
            "CONTAINS(s, 'abc')",
            "STRPOS(s, 'abc') > 0",
        ),
        (
            "databricks",
            "bigquery",
            "CONTAINS(s, 'abc')",
            "STRPOS(s, 'abc') > 0",
        ),
        (
            "databricks",
            "trino",
            "ENDSWITH(s, '.csv')",
            "ENDS_WITH(s, '.csv')",
        ),
        (
            "databricks",
            "bigquery",
            "ENDSWITH(s, '.csv')",
            "ENDS_WITH(s, '.csv')",
        ),
        (
            "databricks",
            "postgres",
            "REGEXP_REPLACE(s, '[0-9]+', 'X')",
            "REGEXP_REPLACE(s, '[0-9]+', 'X', 'g')",
        ),
        (
            "duckdb",
            "bigquery",
            "CONCAT_WS(',', a, b)",
            "ARRAY_TO_STRING([CAST(a AS STRING), CAST(b AS STRING)], ',')",
        ),
        (
            "duckdb",
            "trino",
            "REPEAT('ab', 3)",
            "ARRAY_JOIN(REPEAT('ab', 3), '')",
        ),
        (
            "duckdb",
            "bigquery",
            "MD5(s)",
            "TO_HEX(MD5(s))",
        ),
        (
            "duckdb",
            "trino",
            "MD5(s)",
            "LOWER(TO_HEX(MD5(TO_UTF8(s))))",
        ),
        (
            "duckdb",
            "postgres",
            "MD5(s)",
            "MD5(s)",
        ),
        (
            "duckdb",
            "bigquery",
            "SHA256(s)",
            "TO_HEX(SHA256(s))",
        ),
        (
            "duckdb",
            "trino",
            "SHA256(s)",
            "LOWER(TO_HEX(SHA256(TO_UTF8(s))))",
        ),
        (
            "duckdb",
            "postgres",
            "SHA256(s)",
            "ENCODE(SHA256(CONVERT_TO(s, 'UTF8')), 'hex')",
        ),
        (
            "duckdb",
            "bigquery",
            "REVERSE(s)",
            "REVERSE(s)",
        ),
        (
            "duckdb",
            "trino",
            "ANY_VALUE(x)",
            "ARBITRARY(x)",
        ),
        (
            "trino",
            "duckdb",
            "TRY_CAST('2.7' AS BIGINT)",
            "CASE WHEN REGEXP_MATCHES(CAST('2.7' AS VARCHAR), '^[ \\t\\r\\n]*[+-]?[0-9]+[ \\t\\r\\n]*$') THEN TRY_CAST('2.7' AS BIGINT) ELSE NULL END",
        ),
    ],
)
def test_string_predicates_split_part_and_portable_builtins(
    source: str, target: str, expr: str, expected_sql: str
) -> None:
    """Checks SPLIT_PART, ENDS_WITH/CONTAINS, REPEAT, CONCAT_WS, REGEXP_REPLACE, and portable calls.

    Args:
        source: Source SQL dialect.
        target: Target SQL dialect.
        expr: Source expression.
        expected_sql: Exact expected emitted SQL.
    """
    response = _compile_one(source, target, expr, mode="expr")
    assert response["status"] == "compiled", response
    assert response["sql"] == expected_sql
    _assert_sqlglot_parses(str(response["sql"]), target, mode="expr")


@pytest.mark.parametrize(
    ("source", "target", "expr", "column_types", "expected_sql"),
    [
        (
            "duckdb",
            "postgres",
            "DATE '1998-12-01' - INTERVAL '90' DAY",
            None,
            "CAST('1998-12-01' AS DATE) - INTERVAL '90 DAY'",
        ),
        (
            "databricks",
            "postgres",
            "d + INTERVAL '90' DAY",
            {"d": "DATE"},
            "CAST(d + INTERVAL '90 DAY' AS DATE)",
        ),
        (
            "duckdb",
            "postgres",
            "d + INTERVAL '2' QUARTER",
            {"d": "DATE"},
            "d + INTERVAL '6 MONTH'",
        ),
        (
            "duckdb",
            "postgres",
            "z + INTERVAL '1' DAY",
            {"z": "TIMESTAMPTZ"},
            "z + INTERVAL '1 DAY'",
        ),
        (
            "duckdb",
            "trino",
            "DATE '1998-12-01' - INTERVAL '90' DAY",
            None,
            "CAST(CAST('1998-12-01' AS DATE) AS TIMESTAMP) - INTERVAL '90' DAY",
        ),
        (
            "databricks",
            "trino",
            "d + INTERVAL '2' WEEK",
            {"d": "DATE"},
            "d + INTERVAL '14' DAY",
        ),
        (
            "snowflake",
            "trino",
            "d + INTERVAL '1 quarter'",
            {"d": "DATE"},
            "d + INTERVAL '3' MONTH",
        ),
        (
            "duckdb",
            "trino",
            "ts + INTERVAL '250' MILLISECOND",
            {"ts": "TIMESTAMP"},
            "DATE_ADD('millisecond', 250, ts)",
        ),
        (
            "duckdb",
            "bigquery",
            "DATE '1998-12-01' - INTERVAL '90' DAY",
            None,
            "CAST('1998-12-01' AS DATE) - INTERVAL 90 DAY",
        ),
        (
            "databricks",
            "bigquery",
            "d - INTERVAL '90' DAY",
            {"d": "DATE"},
            "DATE_SUB(d, INTERVAL 90 DAY)",
        ),
        (
            "trino",
            "bigquery",
            "d + INTERVAL '3' MONTH",
            {"d": "DATE"},
            "DATE_ADD(d, INTERVAL 3 MONTH)",
        ),
        (
            "duckdb",
            "bigquery",
            "ts + INTERVAL '1' HOUR",
            {"ts": "TIMESTAMP"},
            "ts + INTERVAL 1 HOUR",
        ),
    ],
)
def test_interval_arithmetic_preserves_types_and_syntax(
    source: str,
    target: str,
    expr: str,
    column_types: dict[str, str] | None,
    expected_sql: str,
) -> None:
    """Checks cross-dialect interval arithmetic syntax and DATE/TIMESTAMP preservation.

    Args:
        source: Source SQL dialect.
        target: Promoted target SQL dialect.
        expr: Source interval arithmetic expression.
        column_types: Optional column type schema.
        expected_sql: Exact expected emitted SQL.
    """
    response = _compile_one(source, target, expr, mode="expr", column_types=column_types)
    assert response["status"] == "compiled", response
    assert response["sql"] == expected_sql
    _assert_sqlglot_parses(str(response["sql"]), target, mode="expr")


def test_bigquery_derived_and_cte_column_alias_rewriting_and_guards() -> None:
    """Checks derived-table and CTE column-list rewriting on BigQuery and fail-closed guards."""
    derived = _compile_one(
        "duckdb",
        "bigquery",
        "SELECT nation, o_year FROM (SELECT n_name, EXTRACT(YEAR FROM o_orderdate) FROM orders) AS profit(nation, o_year)",
        mode="stmt",
    )
    assert derived["status"] == "compiled", derived
    assert "AS profit(" not in str(derived["sql"])
    assert "n_name AS nation" in str(derived["sql"])
    assert "AS o_year" in str(derived["sql"])
    _assert_sqlglot_parses(str(derived["sql"]), "bigquery", mode="stmt")

    setop = _compile_one(
        "duckdb",
        "bigquery",
        "SELECT k, v FROM (SELECT a, b FROM t1 UNION ALL SELECT c, d FROM t2) AS u(k, v)",
        mode="stmt",
    )
    assert setop["status"] == "compiled", setop
    assert "AS u(" not in str(setop["sql"])
    assert "a AS k, b AS v" in str(setop["sql"])
    _assert_sqlglot_parses(str(setop["sql"]), "bigquery", mode="stmt")

    cte = _compile_one(
        "duckdb",
        "bigquery",
        "WITH rev(s_id, total) AS (SELECT l_suppkey, SUM(l_price) FROM lineitem GROUP BY l_suppkey) SELECT s_id, total FROM rev",
        mode="stmt",
    )
    assert cte["status"] == "compiled", cte
    assert "rev(" not in str(cte["sql"])
    assert "l_suppkey AS s_id" in str(cte["sql"])
    _assert_sqlglot_parses(str(cte["sql"]), "bigquery", mode="stmt")

    star_fail = _compile_one(
        "duckdb",
        "bigquery",
        "SELECT a, b FROM (SELECT * FROM t) AS sub(a, b)",
        mode="stmt",
    )
    assert star_fail["status"] == "failed_closed"
    assert star_fail["reason_code"] == "unsupported_construct"

    arity_fail = _compile_one(
        "duckdb",
        "bigquery",
        "SELECT a FROM (SELECT x, y FROM t) AS sub(a)",
        mode="stmt",
    )
    assert arity_fail["status"] == "failed_closed"
    assert arity_fail["reason_code"] == "unsupported_construct"

    base_table_fail = _compile_one(
        "duckdb",
        "bigquery",
        "SELECT c1, c2 FROM tbl AS t(c1, c2)",
        mode="stmt",
    )
    assert base_table_fail["status"] == "failed_closed"
    assert base_table_fail["reason_code"] == "unsupported_construct"


@pytest.mark.parametrize(
    ("source", "target", "sql", "expected_sql"),
    [
        (
            "duckdb",
            "postgres",
            "SELECT a FROM t ORDER BY a DESC",
            "SELECT a FROM t ORDER BY a DESC NULLS LAST",
        ),
        (
            "duckdb",
            "trino",
            "SELECT a FROM t ORDER BY a DESC",
            "SELECT a FROM t ORDER BY a DESC",
        ),
        (
            "duckdb",
            "bigquery",
            "SELECT a FROM t ORDER BY a",
            "SELECT a FROM t ORDER BY a NULLS LAST",
        ),
        (
            "postgres",
            "bigquery",
            "SELECT a FROM t ORDER BY a DESC",
            "SELECT a FROM t ORDER BY a DESC NULLS FIRST",
        ),
        (
            "duckdb",
            "trino",
            "SELECT STRING_AGG(v, ',' ORDER BY k) FROM t",
            "SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY k) FROM t",
        ),
    ],
)
def test_null_ordering_and_trino_listagg(
    source: str, target: str, sql: str, expected_sql: str
) -> None:
    """Checks cross-dialect NULLS FIRST/LAST preservation and Trino LISTAGG lowering.

    Args:
        source: Source SQL dialect.
        target: Promoted target SQL dialect.
        sql: Source query.
        expected_sql: Exact expected emitted SQL.
    """
    response = _compile_one(source, target, sql, mode="stmt")
    assert response["status"] == "compiled", response
    assert response["sql"] == expected_sql
    _assert_sqlglot_parses(str(response["sql"]), target, mode="stmt")


@pytest.mark.parametrize(
    ("source", "target", "mode", "text", "column_types", "expected_sql"),
    [
        (
            "informatica",
            "postgres",
            "expr",
            "TO_INTEGER(x)",
            None,
            "CAST(CAST(ROUND(CAST(CAST(x AS DOUBLE PRECISION) AS DECIMAL), 0) AS DOUBLE PRECISION) AS BIGINT)",
        ),
        (
            "mysql",
            "postgres",
            "expr",
            "1 / 0",
            None,
            "CAST(ROUND(CAST(CAST(1 AS DECIMAL) / NULLIF(0, 0) AS DECIMAL), 4) AS DECIMAL(38, 4))",
        ),
        (
            "mysql",
            "postgres",
            "expr",
            "1 / 3",
            None,
            "CAST(ROUND(CAST(CAST(1 AS DECIMAL) / 3 AS DECIMAL), 4) AS DECIMAL(38, 4))",
        ),
        (
            "snowflake",
            "postgres",
            "expr",
            "1 / 3",
            None,
            "CAST(ROUND(CAST(CAST(1 AS DECIMAL) / 3 AS DECIMAL), 6) AS DECIMAL(38, 6))",
        ),
        (
            "mysql",
            "postgres",
            "expr",
            "CASE WHEN q || r THEN 'p' ELSE 'n' END",
            None,
            "CASE WHEN CAST(q AS BOOLEAN) OR CAST(r AS BOOLEAN) THEN 'p' ELSE 'n' END",
        ),
        (
            "tsql",
            "postgres",
            "expr",
            "CAST(s AS CHAR(3)) + '!'",
            None,
            "RPAD(LEFT(CAST(s AS VARCHAR), 3), 3, ' ') || '!'",
        ),
        (
            "mysql",
            "trino",
            "expr",
            "CASE WHEN q || r THEN 'p' ELSE 'n' END",
            None,
            "CASE WHEN CAST(q AS BOOLEAN) OR CAST(r AS BOOLEAN) THEN 'p' ELSE 'n' END",
        ),
        (
            "tsql",
            "trino",
            "expr",
            "CAST(s AS CHAR(3)) + '!'",
            None,
            "RPAD(SUBSTR(CAST(s AS VARCHAR), 1, 3), 3, ' ') || '!'",
        ),
        (
            "tsql",
            "trino",
            "stmt",
            "WITH c AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM c WHERE n < 4) SELECT n FROM c",
            None,
            "WITH RECURSIVE c(n) AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM c WHERE n < 4) SELECT n FROM c",
        ),
        (
            "informatica",
            "trino",
            "expr",
            "LTRIM(a)",
            None,
            "TRIM(LEADING ' ' FROM a)",
        ),
        (
            "ssis",
            "trino",
            "expr",
            "TRIM(a)",
            None,
            "TRIM(a, ' ')",
        ),
        (
            "databricks",
            "trino",
            "expr",
            "CONCAT('a', NULL, 'b')",
            None,
            "CONCAT('a', CAST(NULL AS VARCHAR), 'b')",
        ),
        (
            "duckdb",
            "trino",
            "stmt",
            "WITH o AS (SELECT CAST('1995-03-14' AS DATE) AS o_orderdate) SELECT o_orderdate FROM o WHERE o_orderdate < '1995-03-15'",
            None,
            "WITH o AS (SELECT CAST('1995-03-14' AS DATE) AS o_orderdate) SELECT o_orderdate FROM o WHERE o_orderdate < CAST('1995-03-15' AS DATE)",
        ),
        (
            "mysql",
            "bigquery",
            "expr",
            "1 / 3",
            None,
            "CAST(ROUND(1 / 3, 4) AS BIGNUMERIC(38, 4))",
        ),
        (
            "snowflake",
            "bigquery",
            "stmt",
            "SELECT AVG(q) FROM t",
            {"q": "INT"},
            "SELECT CAST(ROUND(AVG(q), 6) AS BIGNUMERIC(38, 6)) FROM t",
        ),
        (
            "mysql",
            "bigquery",
            "expr",
            "CASE WHEN q || r THEN 'p' ELSE 'n' END",
            None,
            "CASE WHEN CAST(q AS BOOL) OR CAST(r AS BOOL) THEN 'p' ELSE 'n' END",
        ),
        (
            "informatica",
            "bigquery",
            "expr",
            "LTRIM(a)",
            None,
            "LTRIM(a, ' ')",
        ),
        (
            "ssis",
            "bigquery",
            "expr",
            "TRIM(a)",
            None,
            "TRIM(a, ' ')",
        ),
        (
            "informatica",
            "bigquery",
            "expr",
            "ADD_TO_DATE(d1, 'MM', 1)",
            None,
            "DATETIME_ADD(CAST(d1 AS DATETIME), INTERVAL 1 MONTH)",
        ),
        (
            "ssis",
            "bigquery",
            "expr",
            'DATEDIFF("MM", d1, d2)',
            None,
            "DATETIME_DIFF(DATETIME_TRUNC(CAST(d2 AS DATETIME), MONTH), DATETIME_TRUNC(CAST(d1 AS DATETIME), MONTH), MONTH)",
        ),
        (
            "ssis",
            "bigquery",
            "expr",
            'DATEDIFF("YYYY", d1, d2)',
            None,
            "DATETIME_DIFF(DATETIME_TRUNC(CAST(d2 AS DATETIME), YEAR), DATETIME_TRUNC(CAST(d1 AS DATETIME), YEAR), YEAR)",
        ),
        (
            "clickhouse",
            "bigquery",
            "stmt",
            "SELECT 2 AS x UNION ALL SELECT 1 AS x ORDER BY x LIMIT 1",
            None,
            "SELECT 2 AS x UNION ALL SELECT * FROM (SELECT * FROM (SELECT 1 AS x) AS _bg_s ORDER BY x NULLS LAST LIMIT 1) AS _u",
        ),
        (
            "bigquery",
            "postgres",
            "expr",
            "DATEADD(day, 10, DATE '2020-05-01')",
            None,
            "CAST((CAST('2020-05-01' AS DATE) + 10 * INTERVAL '1 DAY') AS DATE)",
        ),
        (
            "dax",
            "postgres",
            "expr",
            "DATEDIFF([Birthday], TODAY(), YEAR)",
            None,
            "(CAST(EXTRACT(YEAR FROM CURRENT_DATE) AS BIGINT) - CAST(EXTRACT(YEAR FROM Birthday) AS BIGINT))",
        ),
        (
            "dax",
            "postgres",
            "expr",
            "DATEDIFF(BLANK(), TODAY(), YEAR)",
            None,
            "(CAST(EXTRACT(YEAR FROM CURRENT_DATE) AS BIGINT) - CAST(EXTRACT(YEAR FROM CAST(NULL AS TIMESTAMP)) AS BIGINT))",
        ),
        (
            "tsql",
            "postgres",
            "expr",
            "DATEDIFF(YEAR, NULL, '2021-01-01')",
            None,
            "(CAST(EXTRACT(YEAR FROM CAST('2021-01-01' AS TIMESTAMP)) AS BIGINT) - CAST(EXTRACT(YEAR FROM CAST(NULL AS TIMESTAMP)) AS BIGINT))",
        ),
        (
            "mysql",
            "postgres",
            "expr",
            "DATEADD(day, 10, DATE '2020-05-01')",
            None,
            "CAST((CAST('2020-05-01' AS DATE) + 10 * INTERVAL '1 DAY') AS DATE)",
        ),
        (
            "dax",
            "postgres",
            "expr",
            "[a] / [b]",
            None,
            "CAST(a AS DOUBLE PRECISION) / b",
        ),
        (
            "dax",
            "trino",
            "expr",
            "[a] / [b]",
            None,
            "CAST(a AS DOUBLE) / b",
        ),
        (
            "duckdb",
            "postgres",
            "expr",
            "a / b",
            None,
            "CAST(a AS DOUBLE PRECISION) / b",
        ),
        (
            "duckdb",
            "trino",
            "expr",
            "a / b",
            None,
            "CAST(a AS DOUBLE) / b",
        ),
        (
            "duckdb",
            "trino",
            "expr",
            "REPEAT('ab', -2)",
            None,
            "ARRAY_JOIN(REPEAT('ab', GREATEST(-2, 0)), '')",
        ),
        (
            "duckdb",
            "trino",
            "expr",
            "REPEAT(s, n)",
            None,
            "CASE WHEN s IS NULL OR n IS NULL THEN NULL ELSE ARRAY_JOIN(REPEAT(CAST(s AS VARCHAR), GREATEST(n, 0)), '') END",
        ),
        (
            "postgres",
            "bigquery",
            "expr",
            "CAST('ab' AS CHAR(4)) = 'ab'",
            None,
            "RTRIM(RPAD(LEFT(CAST('ab' AS STRING), 4), 4, ' '), ' ') = 'ab'",
        ),
        (
            "postgres",
            "trino",
            "expr",
            "CAST('ab' AS CHAR(4)) = 'ab'",
            None,
            "TRIM(TRAILING ' ' FROM RPAD(SUBSTR(CAST('ab' AS VARCHAR), 1, 4), 4, ' ')) = 'ab'",
        ),
        (
            "duckdb",
            "bigquery",
            "stmt",
            "WITH c(x, y) AS (SELECT x, y FROM t ORDER BY x) SELECT x, y FROM c",
            None,
            "WITH c AS (SELECT x AS x, y AS y FROM t ORDER BY x NULLS LAST) SELECT x, y FROM c",
        ),
        (
            "bigquery",
            "bigquery",
            "stmt",
            "SELECT 1 AS hash, 2 AS at",
            None,
            "SELECT 1 AS `hash`, 2 AS `at`",
        ),
    ],
)
def test_round2_real_engine_target_fixes(
    source: str,
    target: str,
    mode: str,
    text: str,
    column_types: dict[str, str] | None,
    expected_sql: str,
) -> None:
    """Checks real-engine PostgreSQL 17, Trino 484, and BigQuery ZetaSQL lowering fixes.

    Args:
        source: Source SQL dialect or ETL frontend.
        target: Promoted target SQL dialect.
        mode: Fragment mode ('expr' or 'stmt').
        text: Source query or expression.
        column_types: Optional column type schema.
        expected_sql: Exact expected emitted SQL.
    """
    response = _compile_one(source, target, text, mode=mode, column_types=column_types)
    assert response["status"] == "compiled", response
    assert response["sql"] == expected_sql
    _assert_sqlglot_parses(str(response["sql"]), target, mode=mode)


@pytest.mark.parametrize(
    ("source", "target", "mode", "text", "expected_reason"),
    [
        ("postgres", "trino", "expr", "SPLIT_PART(a, '-', -1)", "function_unsupported"),
        ("snowflake", "trino", "expr", "SPLIT_PART(a, '-', -1)", "function_unsupported"),
        ("postgres", "trino", "expr", "SPLIT_PART(a, '-', idx)", "function_unsupported"),
        ("trino", "duckdb", "expr", "REPEAT(' ', 2)", "function_unsupported"),
        ("trino", "postgres", "expr", "SPLIT_PART(a, '-', 2)", "function_unsupported"),
        ("trino", "snowflake", "expr", "SPLIT_PART(a, '-', 2)", "function_unsupported"),
        ("trino", "databricks", "expr", "SPLIT_PART(a, '-', 2)", "function_unsupported"),
        ("trino", "spark", "expr", "SPLIT_PART(a, '-', 2)", "function_unsupported"),
        ("databricks", "postgres", "expr", "a / b", "operator_ambiguous"),
        ("databricks", "trino", "expr", "a / b", "operator_ambiguous"),
        ("bigquery", "postgres", "expr", "a / b", "operator_ambiguous"),
        (
            "duckdb",
            "bigquery",
            "stmt",
            "WITH c(y, x) AS (SELECT x, y FROM t ORDER BY x) SELECT y, x FROM c",
            "unsupported_construct",
        ),
        (
            "tsql",
            "trino",
            "stmt",
            "WITH c AS (SELECT * FROM t UNION ALL SELECT * FROM c) SELECT * FROM c",
            "unsupported_construct",
        ),
    ],
)
def test_round2_real_engine_fail_closed_guards(
    source: str, target: str, mode: str, text: str, expected_reason: str
) -> None:
    """Checks fail-closed guards for Trino negative SPLIT_PART, array REPEAT, and unnamed recursive CTEs.

    Args:
        source: Source SQL dialect.
        target: Target SQL dialect.
        mode: Fragment mode ('expr' or 'stmt').
        text: Source query or expression.
        expected_reason: Expected closed reason code.
    """
    response = _compile_one(source, target, text, mode=mode)
    assert response["status"] == "failed_closed", response
    assert response["reason_code"] == expected_reason, response


@pytest.mark.parametrize(
    ("source", "mode", "text", "expected_value"),
    [
        ("postgres", "expr", "CAST('ab' AS CHAR(4))", "ab  "),
        ("postgres", "expr", "CAST('ab' AS CHAR(4)) || '!'", "ab!"),
        ("postgres", "expr", "CAST('ab' AS CHAR(4)) = 'ab'", True),
        ("postgres", "expr", "'ab' = CAST('ab' AS CHAR(4))", True),
        ("postgres", "expr", "CAST('ab' AS CHAR(4)) = CAST('ab' AS CHAR(2))", True),
        ("postgres", "expr", "LENGTH(CAST('ab' AS CHAR(4)))", 2),
        (
            "postgres",
            "stmt",
            "SELECT SUBSTRING(2022::CHAR(4) || LPAD(3::CHAR(2), 2, '0') FROM 3 FOR 4)",
            "2203",
        ),
        ("trino", "expr", "CAST('ab' AS CHAR(4))", "ab  "),
        ("trino", "expr", "LENGTH(CAST('ab' AS CHAR(4)))", 4),
        ("trino", "expr", "CAST('ab' AS CHAR(4)) || '!'", "ab!"),
        ("trino", "expr", "CAST('ab' AS CHAR(4)) = CAST('ab' AS CHAR(2))", True),
        ("trino", "expr", "SPLIT_PART('a-b-c', '-', 5)", None),
        ("trino", "expr", "SPLIT_PART('a-b-c', '-', 2)", "b"),
        ("trino", "expr", "SPLIT_PART('a-b-c', CAST(NULL AS VARCHAR), 1)", None),
        ("bigquery", "expr", "DATEADD(day, 10, DATE '2020-05-01')", date(2020, 5, 11)),
        ("mysql", "expr", "DATEADD(day, 10, DATE '2020-05-01')", date(2020, 5, 11)),
        ("bigquery", "expr", "CAST(1 AS NUMERIC) / CAST(3 AS NUMERIC)", Decimal("0.333333333")),
        (
            "bigquery",
            "stmt",
            "WITH t AS (SELECT CAST(1 AS NUMERIC) AS v UNION ALL SELECT CAST(1 AS NUMERIC) UNION ALL SELECT CAST(2 AS NUMERIC)) SELECT AVG(v) AS m FROM t",
            Decimal("1.333333333"),
        ),
    ],
)
def test_round2_source_to_duckdb_value_parity(
    source: str, mode: str, text: str, expected_value: object
) -> None:
    """Checks live DuckDB value parity for PostgreSQL, Trino, and BigQuery source fixes.

    Args:
        source: Source SQL dialect.
        mode: Fragment mode ('expr' or 'stmt').
        text: Source query or expression.
        expected_value: Expected scalar value returned by live DuckDB.
    """
    response = _compile_one(source, "duckdb", text, mode=mode)
    assert response["status"] == "compiled", response
    sql = str(response["sql"])
    query = sql if mode == "stmt" else f"SELECT {sql}"
    with duckdb.connect() as connection:
        row = connection.execute(query).fetchone()
    assert row is not None
    assert type(row[0]) is type(expected_value) and row[0] == expected_value, (
        f"{source} -> duckdb ({sql}): got {row[0]!r} ({type(row[0]).__name__}), "
        f"expected {expected_value!r} ({type(expected_value).__name__})"
    )
