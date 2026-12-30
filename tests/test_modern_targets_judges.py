"""External differential judge suite for promoted Tier 1 targets: postgres, trino, and bigquery."""

from __future__ import annotations

import json
import subprocess
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
import sqlglot
from record_bigquery import _normalize_timestamp_for_classify
from record_databricks_e4 import _classify_rows
from recorded_evidence import RECORDED_ENGINES
from sqlglot import exp
from target_forms import FORMS_SECTION, TARGET_FORMS, target_vectors
from test_corpus_truth_vectors import JsonValue, TruthVector, _request_payload
from test_external_judges import (
    CORPUS_DIR,
    EXTRACTED_LANGUAGE_FILES,
    OPENSQL_KINDS,
    TPC_DATE_COLUMN_TYPES,
    TPC_QUERY_COUNTS,
    _read_tpc_queries,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
PROMOTED_TARGETS = ("postgres", "trino", "bigquery")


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
        text = str(row.get("expression") or row.get("sql") or row.get("text") or "")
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


BIGQUERY_SQL_TEXT = {
    "duckdb_integer_division": "DIV(a, b)",
    "databricks_try_divide": "SAFE_DIVIDE(a, b)",
    "databricks_bround": "ROUND(CAST(2.5 AS BIGNUMERIC), 0, 'ROUND_HALF_EVEN')",
    "m_query_round": "ROUND(CAST(Price AS BIGNUMERIC), 2, 'ROUND_HALF_EVEN')",
    "duckdb_split_part": (
        "CASE WHEN s IS NULL THEN NULL ELSE COALESCE(SPLIT(s, '-')[SAFE_OFFSET(1)],"
        " '') END"
    ),
    "duckdb_split_part_literal": "COALESCE(SPLIT('a-b', '-')[SAFE_OFFSET(1)], '')",
    "trino_split_part": "SPLIT(s, '-')[SAFE_OFFSET(1)]",
    "databricks_contains_column": "STRPOS(s, 'abc') > 0",
    "databricks_endswith_column": "ENDS_WITH(s, '.csv')",
    "duckdb_concat_ws": "ARRAY_TO_STRING([CAST(a AS STRING), CAST(b AS STRING)], ',')",
    "duckdb_md5": "TO_HEX(MD5(s))",
    "duckdb_sha256": "TO_HEX(SHA256(s))",
    "duckdb_reverse": "REVERSE(s)",
    "duckdb_date_literal_minus_days": "CAST('1998-12-01' AS DATE) - INTERVAL 90 DAY",
    "databricks_date_minus_days": "DATE_SUB(d, INTERVAL 90 DAY)",
    "trino_date_plus_months": "DATE_ADD(d, INTERVAL 3 MONTH)",
    "duckdb_timestamp_plus_hour": "ts + INTERVAL 1 HOUR",
    "duckdb_order_by_ascending": "SELECT a FROM t ORDER BY a NULLS LAST",
    "postgres_order_by_descending": "SELECT a FROM t ORDER BY a DESC NULLS FIRST",
    "mysql_literal_division": "ROUND(CAST(1 / 3 AS BIGNUMERIC), 4)",
    "snowflake_average_of_integers": "SELECT ROUND(CAST(AVG(q) AS BIGNUMERIC), 6) FROM t",
    "mysql_pipes_condition": (
        "CASE WHEN CAST(q AS BOOL) OR CAST(r AS BOOL) THEN 'p' ELSE 'n' END"
    ),
    "informatica_ltrim": "LTRIM(a, ' ')",
    "ssis_trim": "TRIM(a, ' ')",
    "informatica_add_to_date": "DATETIME_ADD(CAST(d1 AS DATETIME), INTERVAL 1 MONTH)",
    "ssis_datediff_month": (
        "DATETIME_DIFF(DATETIME_TRUNC(CAST(d2 AS DATETIME), MONTH),"
        " DATETIME_TRUNC(CAST(d1 AS DATETIME), MONTH), MONTH)"
    ),
    "ssis_datediff_year": (
        "DATETIME_DIFF(DATETIME_TRUNC(CAST(d2 AS DATETIME), YEAR),"
        " DATETIME_TRUNC(CAST(d1 AS DATETIME), YEAR), YEAR)"
    ),
    "clickhouse_union_limit": (
        "SELECT 2 AS x UNION ALL SELECT * FROM (SELECT * FROM (SELECT 1 AS x) AS"
        " _bg_s ORDER BY x NULLS LAST LIMIT 1) AS _u"
    ),
    "postgres_char_equality": (
        "RTRIM(RPAD(LEFT(CAST('ab' AS STRING), 4), 4, ' '), ' ') = 'ab'"
    ),
    "duckdb_column_list": (
        "WITH c AS (SELECT x AS x, y AS y FROM t ORDER BY x NULLS LAST) SELECT x, y"
        " FROM c"
    ),
    "bigquery_reserved_aliases": "SELECT 1 AS `hash`, 2 AS `at`",
}
RECORDED_FORMS: dict[str, dict[str, dict[str, JsonValue]]] = {
    target: json.loads(
        RECORDED_ENGINES[target].snapshot_path.read_text(encoding="utf-8")
    )
    .get(FORMS_SECTION, {})
    .get("results", {})
    for target in PROMOTED_TARGETS
}
FORM_VECTORS: dict[tuple[str, str], TruthVector] = {
    (target, vector["id"]): vector
    for target in PROMOTED_TARGETS
    for vector in target_vectors(target)
}


@pytest.fixture(scope="module")
def compiled_forms() -> dict[tuple[str, str], dict[str, object]]:
    """Compiles every target form to its real engine dialect."""
    responses = _run_batch(
        [
            {**_request_payload(vector), "target_dialect": target}
            for (target, _), vector in FORM_VECTORS.items()
        ]
    )
    return dict(zip(FORM_VECTORS, responses, strict=True))


@pytest.mark.parametrize(
    ("target", "key"),
    [(target, key) for target, key in FORM_VECTORS if key in RECORDED_FORMS[target]],
)
def test_target_form_returns_the_source_rows(target: str, key: str) -> None:
    """Compares the rows of the real target engine with the rows of the source engine.

    Args:
        target: Target engine name.
        key: Form name.
    """
    record = RECORDED_FORMS[target][key]
    assert record["outcome"] != "error", record["error"]

    rows = [
        [_normalize_timestamp_for_classify(value) for value in row]
        for row in record["rows"]
    ]
    outcome = _classify_rows(rows, FORM_VECTORS[target, key]["expected_rows"])
    assert outcome == record["outcome"]
    assert outcome in {"equal", "equal_values"}, (rows, record["sql"])


@pytest.mark.parametrize("key", TARGET_FORMS)
def test_target_form_parses_in_sqlglot(
    key: str, compiled_forms: dict[tuple[str, str], dict[str, object]]
) -> None:
    """Checks that each target form compiles and that sqlglot parses the SQL.

    Args:
        key: Form name.
        compiled_forms: Batch responses by target and form name.
    """
    for target in TARGET_FORMS[key].targets:
        response = compiled_forms[target, key]
        assert response["status"] == "compiled", response
        _assert_sqlglot_parses(str(response["sql"]), target, TARGET_FORMS[key].mode)


@pytest.mark.parametrize("key", sorted(BIGQUERY_SQL_TEXT))
def test_bigquery_sql_text_is_unchanged(
    key: str, compiled_forms: dict[tuple[str, str], dict[str, object]]
) -> None:
    """Detects a changed BigQuery text and does not prove its value.

    Args:
        key: Form name.
        compiled_forms: Batch responses by target and form name.
    """
    assert compiled_forms["bigquery", key]["sql"] == BIGQUERY_SQL_TEXT[key]


def test_dax_blank_datediff_sql_text_is_unchanged() -> None:
    """Detects a changed text for a DAX BLANK date, whose result Microsoft does not document."""
    response = _compile_one("dax", "postgres", "DATEDIFF(BLANK(), TODAY(), YEAR)")
    assert response["status"] == "compiled", response
    assert response["sql"] == (
        "(CAST(EXTRACT(YEAR FROM CURRENT_DATE) AS BIGINT)"
        " - CAST(EXTRACT(YEAR FROM CAST(NULL AS TIMESTAMP)) AS BIGINT))"
    )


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
    ("source", "target", "mode", "text", "expected_reason"),
    [
        ("postgres", "trino", "expr", "SPLIT_PART(a, '-', -1)", "function_unsupported"),
        ("snowflake", "trino", "expr", "SPLIT_PART(a, '-', -1)", "function_unsupported"),
        ("postgres", "trino", "expr", "SPLIT_PART(a, '-', idx)", "function_unsupported"),
        ("trino", "duckdb", "expr", "REPEAT(' ', 2)", "function_unsupported"),
        ("trino", "duckdb", "expr", "MONTH('2021-03-01')", "function_unsupported"),
        ("presto", "duckdb", "expr", "YEAR('2021-03-01')", "function_unsupported"),
        ("trino", "snowflake", "expr", "DAY('2021-03-01')", "function_unsupported"),
        (
            "trino",
            "databricks",
            "expr",
            "EXTRACT(MONTH FROM '2021-03-01')",
            "function_unsupported",
        ),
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
    """Checks fail-closed guards for Trino negative SPLIT_PART, array REPEAT, date parts over text, and unnamed recursive CTEs.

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
        ("trino", "expr", "TRY_CAST('2.7' AS BIGINT)", None),
        ("trino", "expr", "CAST('ab' AS CHAR(4))", "ab  "),
        ("trino", "expr", "LENGTH(CAST('ab' AS CHAR(4)))", 4),
        ("trino", "expr", "CAST('ab' AS CHAR(4)) || '!'", "ab!"),
        ("trino", "expr", "CAST('ab' AS CHAR(4)) = CAST('ab' AS CHAR(2))", True),
        ("trino", "expr", "SPLIT_PART('a-b-c', '-', 5)", None),
        ("trino", "expr", "SPLIT_PART('a-b-c', '-', 2)", "b"),
        ("trino", "expr", "SPLIT_PART('a-b-c', CAST(NULL AS VARCHAR), 1)", None),
        ("trino", "expr", "MONTH(DATE '2021-03-01')", 3),
        (
            "trino",
            "expr",
            "CAST(1 AS DECIMAL(10, 2)) / CAST(3 AS DECIMAL(10, 2))",
            Decimal("0.3333333333333"),
        ),
        (
            "trino",
            "expr",
            "CAST(-2 AS DECIMAL(10, 2)) / CAST(3 AS DECIMAL(10, 2))",
            Decimal("-0.6666666666667"),
        ),
        (
            "trino",
            "expr",
            "CAST(1 AS DECIMAL(20, 4)) / CAST(3 AS DECIMAL(10, 2))",
            Decimal("0.333333333333333"),
        ),
        (
            "trino",
            "stmt",
            "SELECT TIMESTAMP '2012-10-31 01:00 -2'",
            datetime(2012, 10, 31, 3, 0, tzinfo=UTC),
        ),
        (
            "trino",
            "stmt",
            "SELECT TIMESTAMP '2012-10-31 01:00+2'",
            datetime(2012, 10, 30, 23, 0, tzinfo=UTC),
        ),
        (
            "trino",
            "stmt",
            "SELECT CAST('2012-10-31 01:00:00.123 -9' AS TIMESTAMP(3) WITH TIME ZONE)",
            datetime(2012, 10, 31, 10, 0, 0, 123000, tzinfo=UTC),
        ),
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
