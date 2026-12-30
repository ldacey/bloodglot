"""External differential judge suite verifying bloodglot against sqlglot and DuckDB."""

import datetime as dt
import functools
import importlib.util
import json
import random
import re
import subprocess
import time
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import NamedTuple, TypedDict

import duckdb
import pytest
import sqlglot
from reference_evaluators import (
    eval_datastage_character_trim,
    eval_datastage_edge_trim,
    eval_datastage_field,
    eval_datastage_substring,
    eval_datastage_trim,
    eval_datastage_truthy,
    eval_m_equals,
    eval_m_round,
    eval_m_text_trim,
)
from sqlglot import exp
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.scope import build_scope

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
CORPUS_DIR = REPO_ROOT / "corpus"
FETCH_CORPUS_PATH = REPO_ROOT / "corpus" / "fetch_corpus.py"

VALID_STATUSES = frozenset({"compiled", "needs_stage", "failed_closed"})
VALID_REASON_CODES = frozenset(
    {
        "lex_invalid_character",
        "lex_unterminated",
        "parse_unexpected_token",
        "parse_incomplete",
        "limit_input",
        "limit_depth",
        "limit_steps",
        "limit_output_nodes",
        "unsupported_statement",
        "function_unsupported",
        "name_ambiguous",
        "name_unresolved",
        "dependency_cycle",
        "needs_lookup",
        "needs_row_order",
        "conversion_exit_unsupported",
        "internal_invariant",
        "invalid_request",
        "unsupported_dialect",
        "unsupported_construct",
        "type_unsupported",
        "operator_ambiguous",
        "arity_invalid",
    }
)
SQLFLUFF_TO_BLOODGLOT_DIALECT = {
    "ansi": "duckdb",
    "bigquery": "bigquery",
    "clickhouse": "clickhouse",
    "databricks": "databricks",
    "db2": "db2",
    "duckdb": "duckdb",
    "hive": "hive",
    "mysql": "mysql",
    "oracle": "oracle",
    "postgres": "postgres",
    "redshift": "redshift",
    "snowflake": "snowflake",
    "sparksql": "spark",
    "sqlite": "sqlite",
    "teradata": "teradata",
    "trino": "trino",
    "tsql": "tsql",
}
SQLGLOT_TO_BLOODGLOT_DIALECT = {
    "athena": "trino",
    "bigquery": "bigquery",
    "clickhouse": "clickhouse",
    "databricks": "databricks",
    "db2": "db2",
    "duckdb": "duckdb",
    "hive": "hive",
    "mariadb": "mysql",
    "mysql": "mysql",
    "oracle": "oracle",
    "postgres": "postgres",
    "presto": "trino",
    "redshift": "redshift",
    "snowflake": "snowflake",
    "spark": "spark",
    "spark2": "spark",
    "sqlite": "sqlite",
    "teradata": "teradata",
    "trino": "trino",
    "tsql": "tsql",
}
SQLGLOT_TARGET_DIALECTS = (
    "databricks",
    "spark",
    "duckdb",
    "snowflake",
    "postgres",
    "trino",
    "oracle",
    "tsql",
    "teradata",
)
SQLGLOT_FRONTEND_DIALECTS = frozenset({"dax"})
UNPORTED_PREVIEW_FILES = {
    "bex": "sap_bex_formulas.jsonl",
    "sas": "sas_expressions.jsonl",
    "tableau": "tableau_calculations.jsonl",
}
UNPORTED_SQLGLOT_DIALECTS = frozenset(
    {
        "doris",
        "dremio",
        "drill",
        "exasol",
        "fabric",
        "generic",
        "materialize",
        "singlestore",
        "starrocks",
        "tableau",
    }
)
SQL_FILE_PREFIX_DIALECTS = {
    "bigquery": "bigquery",
    "clickhouse": "clickhouse",
    "databricks": "databricks",
    "hive": "hive",
    "mssql": "tsql",
    "mysql": "mysql",
    "oracle": "oracle",
    "postgres": "postgres",
    "postgresql": "postgres",
    "redshift": "redshift",
    "snowflake": "snowflake",
    "spark": "spark",
    "sqlite": "sqlite",
    "trino": "trino",
    "tsql": "tsql",
}
SQLGLOT_REJECTED_FILES = frozenset(
    {
        "datafusion_sqlparser/generic_2633_quoted_keyword_table_names.sql",
        "datafusion_sqlparser/generic_2770_only_table_name.sql",
        "datafusion_sqlparser/sqlite_2470_is_json_function.sql",
        "sqlfluff/clickhouse/select_set_operators.sql",
        "sqlfluff/tsql/comment_blocks.sql",
        "sqlfluff/tsql/multi_statement_without_semicolon.sql",
    }
)
SQLGLOT_MISREAD_FILES = frozenset(
    {
        "datafusion_sqlparser/oracle_sample_table_alias.sql",
        "sqlfluff/tsql/create_view_with_cte.sql",
    }
)
SQLGLOT_MISREAD_PAIRS = frozenset(
    {
        ("clickhouse", "current_timestamp"),
        ("databricks", "SELECT TIMESTAMP '2025-04-29 18.47.18'::DATE"),
        ("mysql", "CAST(x AS TIMESTAMP)"),
        ("mysql", "SELECT TIMESTAMP '2024-01-15 23:30:00' + INTERVAL 1 DAY"),
        ("tsql", "CAST(x as FLOAT(32))"),
        ("tsql", "CAST(x as FLOAT(36))"),
    }
)
SQLGLOT_EXPRESSION_ROOTS = (
    exp.Alias,
    exp.AtTimeZone,
    exp.Condition,
    exp.IgnoreNulls,
    exp.Interval,
    exp.Introducer,
    exp.JSONValue,
    exp.ModelAttribute,
    exp.National,
    exp.RespectNulls,
    exp.TranslateCharacters,
)
KNOWN_ROUND_TRIP_DEFECTS: dict[tuple[str, str], str] = {}
KNOWN_VALUE_MISMATCHES: dict[tuple[str, str], str] = {
    (
        "spark",
        "SELECT ARRAY_AGG(x) FILTER (WHERE x = 5) FROM (SELECT 1 UNION ALL SELECT NULL) AS t(x)",
    ): (
        "Spark 4.3.0 returns [] on an empty ARRAY_AGG FILTER while sqlglot emits DuckDB ARRAY_AGG(...) returning NULL."
    ),
}
TPC_QUERY_COUNTS = {"tpc-ds": 99, "tpc-h": 22}
TPC_DATE_COLUMN_TYPES: dict[str, str] = {
    "d_date": "DATE",
    "l_commitdate": "DATE",
    "l_receiptdate": "DATE",
    "l_shipdate": "DATE",
    "o_orderdate": "DATE",
}
EXTRACTED_LANGUAGE_FILES = {
    "abap": "abap_opensql.jsonl",
    "atl": "atl_expressions.jsonl",
    "datastage": "datastage_expressions.jsonl",
    "dax": "powerbi_expressions.jsonl",
    "informatica": "informatica_expressions.jsonl",
    "sapopensql": "abap_opensql.jsonl",
    "ssis": "ssis_expressions.jsonl",
}
OPENSQL_KINDS = frozenset({"opensql_select", "opensql_with"})
EXTRACTED_ETL_TARGETS = (
    "bigquery",
    "databricks",
    "duckdb",
    "postgres",
    "snowflake",
    "spark",
    "trino",
)
CORPUS_SWEEP_SECONDS = 25.0

SHARED_SELF_NAMES = frozenset({"CAST", "COALESCE", "LOWER", "SUBSTRING", "UPPER"})
SELF_NAMES_BY_DIALECT = {
    "bigquery": frozenset({"DECIMAL", "STRING", "STRPOS"}),
    "clickhouse": frozenset({"CURRENT_TIMESTAMP", "DATEADD", "DATEDIFF", "NULLABLE"}),
    "databricks": frozenset({"DATEADD", "DATE_ADD", "DATEDIFF", "LENGTH"}),
    "duckdb": frozenset(
        {
            "DATE_DIFF",
            "DECIMAL",
            "JOIN",
            "LENGTH",
            "LTRIM",
            "RTRIM",
            "STRUCT",
            "VARCHAR",
        }
    ),
    "hive": frozenset({"INSTR"}),
    "mysql": frozenset({"TRUNCATE"}),
    "oracle": frozenset({"DECIMAL"}),
    "postgres": frozenset({"DECIMAL", "LENGTH", "LTRIM", "RTRIM"}),
    "redshift": frozenset({"CHAR", "DATEADD", "DATEDIFF", "LENGTH"}),
    "snowflake": frozenset({"DECIMAL", "TIMESTAMP", "TIMESTAMP_TZ"}),
    "spark": frozenset({"DATEADD", "INSTR", "LENGTH"}),
    "sqlite": frozenset({"FROM", "VARCHAR"}),
    "trino": frozenset({"CHR", "LTRIM"}),
    "tsql": frozenset({"CHAR", "DECIMAL", "TRY_CAST"}),
}
MIN_SQL_FILES_COMPILED_BY_SOURCE = {
    "analysis_services_tsql": 2,
    "bigquery_utils": 19,
    "clickhouse_examples/clickhouse": 26,
    "clickhouse_examples/postgres": 4,
    "datafusion_sqlparser": 145,
    "duckdb_benchmarks": 164,
    "hive_metastore/oracle": 1,
    "hive_metastore/postgres": 1,
    "hive_metastore/tsql": 1,
    "ibis_schemas/duckdb": 1,
    "ibis_schemas/snowflake": 1,
    "redshift_utils": 37,
    "snowflake_quickstarts": 2,
    "spark_sql_tests": 2,
    "sqlc/mysql": 6,
    "sqlc/postgres": 2,
    "sqlc/sqlite": 6,
    "sqlc/tsql": 1,
    "sqlfluff/ansi": 117,
    "sqlfluff/bigquery": 34,
    "sqlfluff/clickhouse": 9,
    "sqlfluff/databricks": 8,
    "sqlfluff/db2": 6,
    "sqlfluff/duckdb": 14,
    "sqlfluff/hive": 7,
    "sqlfluff/mysql": 10,
    "sqlfluff/oracle": 9,
    "sqlfluff/postgres": 18,
    "sqlfluff/redshift": 9,
    "sqlfluff/snowflake": 27,
    "sqlfluff/sparksql": 33,
    "sqlfluff/sqlite": 8,
    "sqlfluff/teradata": 2,
    "sqlfluff/trino": 13,
    "sqlfluff/tsql": 16,
    "sqlglot": 1,
    "trino_sql_tests": 23,
}
MIN_SQLGLOT_SELF_COMPILED_BY_DIALECT = {
    "athena": 28,
    "bigquery": 483,
    "clickhouse": 206,
    "databricks": 129,
    "duckdb": 566,
    "hive": 90,
    "mysql": 212,
    "oracle": 94,
    "postgres": 335,
    "presto": 190,
    "redshift": 99,
    "snowflake": 1054,
    "spark": 274,
    "spark2": 12,
    "sqlite": 132,
    "teradata": 86,
    "trino": 135,
    "tsql": 254,
}
MIN_SQLGLOT_TARGET_COMPILED_BY_DIALECT = {
    "bigquery": 71,
    "clickhouse": 29,
    "databricks": 44,
    "duckdb": 193,
    "hive": 65,
    "mysql": 40,
    "oracle": 13,
    "postgres": 71,
    "presto": 86,
    "redshift": 8,
    "snowflake": 63,
    "spark": 153,
    "spark2": 15,
    "sqlite": 29,
    "teradata": 12,
    "trino": 13,
    "tsql": 38,
}
MIN_EXTRACTED_COMPILED_BY_LANGUAGE = {
    "abap": 11,
    "atl": 22,
    "datastage": 152,
    "dax": 2440,
    "informatica": 742,
    "sapopensql": 175,
    "ssis": 596,
}
MIN_EXTRACTED_STAGED_BY_LANGUAGE = {"abap": 1, "atl": 2, "dax": 2336}
MIN_POWERQUERY_COMPILED = 139
MIN_POWERQUERY_STAGED = 277
MIN_POWERQUERY_COMPILED_BY_KIND = {
    "extracted partition (stmt)": 5,
    "file (expr)": 1,
    "row expression": 133,
}
MIN_POWERQUERY_STAGED_BY_KIND = {
    "extracted partition (stmt)": 255,
    "file (expr)": 9,
    "file (stmt)": 13,
}
MIN_TPC_COMPILED_BY_TARGET = {
    "tpc-ds/bigquery": 99,
    "tpc-ds/databricks": 99,
    "tpc-ds/duckdb": 99,
    "tpc-ds/postgres": 99,
    "tpc-ds/snowflake": 98,
    "tpc-ds/spark": 99,
    "tpc-ds/trino": 99,
    "tpc-h/bigquery": 22,
    "tpc-h/databricks": 22,
    "tpc-h/duckdb": 22,
    "tpc-h/postgres": 22,
    "tpc-h/snowflake": 22,
    "tpc-h/spark": 22,
    "tpc-h/trino": 22,
}
MIN_DUCKDB_VALUE_COMPARISONS = 72
SQLGLOT_EQUAL_COMMA_PRECEDENCE = frozenset(
    {"bigquery", "databricks", "hive", "spark", "spark2", "sqlite"}
)
SQLGLOT_NAIVE_TIMESTAMP_TYPES = frozenset(
    {exp.DType.TIMESTAMP, exp.DType.TIMESTAMPNTZ, exp.DType.TIMESTAMP_NS}
)
TSQL_DEFAULT_CAST_WIDTH_TYPES = frozenset(
    {
        exp.DType.CHAR,
        exp.DType.NCHAR,
        exp.DType.NVARCHAR,
        exp.DType.VARBINARY,
        exp.DType.VARCHAR,
    }
)
SNOWFLAKE_INTEGER_TYPES = frozenset(
    {exp.DType.BIGINT, exp.DType.INT, exp.DType.SMALLINT, exp.DType.TINYINT}
)
INTERVAL_UNIT_SPELLINGS = {
    "HR": "HOUR",
    "HRS": "HOUR",
    "MIN": "MINUTE",
    "MINS": "MINUTE",
    "MON": "MONTH",
    "MONS": "MONTH",
    "SEC": "SECOND",
    "SECS": "SECOND",
    "YR": "YEAR",
    "YRS": "YEAR",
}
CLICKHOUSE_CONVERSIONS = {
    "toDate": exp.DType.DATE,
    "toFloat32": exp.DType.FLOAT,
    "toFloat64": exp.DType.DOUBLE,
    "toInt8": exp.DType.TINYINT,
    "toInt16": exp.DType.SMALLINT,
    "toInt32": exp.DType.INT,
    "toInt64": exp.DType.BIGINT,
    "toString": exp.DType.VARCHAR,
}
EXTRACT_UNIT_SYNONYMS = {
    "YEAR": "Y YR YRS YEARS YY YYY YYYY",
    "QUARTER": "Q QQ QTR QTRS QUARTERS",
    "MONTH": "MM MON MONS MONTHS",
    "WEEK": "W WK WW WEEKS WEEKOFYEAR WOY WY",
    "DAY": "D DD DAYS DAYOFMONTH",
    "HOUR": "H HH HR HRS HOURS",
    "MINUTE": "M MI MIN MINS MINUTES",
    "SECOND": "S SS SEC SECS SECONDS",
    "MILLISECOND": "MS MSEC MSECS MILLISECONDS",
    "MICROSECOND": "US MCS USEC USECS MICROSECONDS",
    "NANOSECOND": "NS NSEC NANOSEC NSECOND NANOSECONDS NANOSECS NSECONDS",
    "DAYOFYEAR": "DOY DY YEARDAY DAY_OF_YEAR",
    "DAYOFWEEK": "DOW DW WEEKDAY",
    "DAYOFWEEKISO": "DAYOFWEEK_ISO DOW_ISO DW_ISO WEEKDAY_ISO ISODOW DAY_OF_WEEK",
    "WEEKISO": "WEEK_ISO WEEKOFYEARISO WEEKOFYEAR_ISO ISO_WEEK ISOWEEK ISOWK ISOWW",
    "YEAR_OF_WEEK": "YOW",
    "EPOCH_SECOND": "EPOCH_SECONDS",
    "EPOCH_MILLISECOND": "EPOCH_MILLISECONDS",
    "EPOCH_MICROSECOND": "EPOCH_MICROSECONDS",
    "EPOCH_NANOSECOND": "EPOCH_NANOSECONDS",
    "TIMEZONE_HOUR": "TZH",
    "TIMEZONE_MINUTE": "TZM",
}
EXTRACT_UNITS = {
    synonym: unit
    for unit, synonyms in EXTRACT_UNIT_SYNONYMS.items()
    for synonym in synonyms.split()
}
GENERATED_SUBQUERY_ALIASES = frozenset({"_sub", "_u", "_q", "_bg_s"})


class SweepCounts(NamedTuple):
    """Compiled inputs and all inputs of one corpus sweep, both counted by source."""

    compiled: Counter[str]
    total: Counter[str]


class StageSummary(TypedDict):
    """Structured stage requirement entry emitted by bloodglot."""

    stage_id: int
    kind: str
    relation: str
    key_sql: str
    default_sql: str


class DiagnosticEntry(TypedDict):
    """Structured diagnostic entry emitted by bloodglot."""

    code: str
    span_start: int
    span_end: int
    message: str


class BatchResponse(TypedDict):
    """Structured JSONL response emitted by bloodglot batch-eval."""

    id: str
    status: str
    sql: str
    fingerprint_sha256: str
    physical_tables: list[str]
    used_columns: list[str]
    row_columns: list[str]
    reason_code: str
    stages: list[StageSummary]
    diagnostics: list[DiagnosticEntry]


class BatchEvaluatorClient:
    """Persistent JSONL subprocess client for bloodglot batch-eval."""

    def __init__(self, binary_path: Path) -> None:
        """Starts one persistent bloodglot batch-eval subprocess.

        Args:
            binary_path: Path to the compiled bloodglot CLI binary.
        """
        self._process = subprocess.Popen(
            [str(binary_path), "batch-eval", "--jsonl"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def evaluate(self, payload: dict[str, object]) -> BatchResponse:
        """Sends one JSON request line and reads one JSON response line.

        Args:
            payload: Request fields serialized as a single JSON line.
        """
        assert self._process.stdin is not None
        assert self._process.stdout is not None

        self._process.stdin.write(json.dumps(payload) + "\n")
        self._process.stdin.flush()
        response_line = self._process.stdout.readline()
        assert response_line, "bloodglot batch-eval terminated unexpectedly"
        return json.loads(response_line)

    def close(self) -> None:
        """Closes stdin and waits for the subprocess to exit cleanly."""
        if self._process.stdin is not None:
            self._process.stdin.close()
        self._process.wait(timeout=5)


def _sqlglot_physical_tables(sql: str, read_dialect: str) -> list[str]:
    """Extracts sorted physical tables via sqlglot.optimizer.scope without CTEs.

    Args:
        sql: Source SQL query text.
        read_dialect: Dialect name recognized by sqlglot.
    """
    parsed = normalize_identifiers(
        sqlglot.parse_one(sql, read=read_dialect),
        dialect=read_dialect,
    )
    root_scope = build_scope(parsed)
    if root_scope is None:
        return []

    tables: set[str] = set()
    for scope in root_scope.traverse():
        for source in scope.sources.values():
            if isinstance(source, exp.Table):
                parts = [
                    part for part in (source.catalog, source.db, source.name) if part
                ]
                if parts:
                    tables.add(".".join(parts))

    return sorted(tables)


def _assert_valid_structured_response(
    response: BatchResponse, expected_id: str
) -> None:
    """Validates the closed three-state contract on a batch-eval response.

    Args:
        response: Decoded batch-eval JSON response.
        expected_id: Request identifier echoed by the evaluator.
    """
    assert response["id"] == expected_id
    assert response["status"] in VALID_STATUSES
    assert isinstance(response["physical_tables"], list)
    assert isinstance(response["used_columns"], list)
    assert isinstance(response["row_columns"], list)
    assert isinstance(response["stages"], list)
    assert isinstance(response["diagnostics"], list)

    if response["status"] == "compiled":
        assert response["sql"] != ""
        assert len(response["fingerprint_sha256"]) == 64
        assert response["reason_code"] == ""
    elif response["status"] == "failed_closed":
        assert response["sql"] == ""
        assert response["reason_code"] in VALID_REASON_CODES
        assert len(response["diagnostics"]) > 0


def test_sqlglot_multi_dialect_transpilation_and_scope_parity(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies multi-dialect SQL parsing, target sqlglot acceptance, and CTE scope separation.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    cases = [
        (
            "tsql_top_isnull_iif_money",
            "tsql",
            "duckdb",
            "SELECT TOP (5) ISNULL([a], 0) AS a_val, IIF(b > 0, CAST(c AS MONEY), 0) AS amt FROM sales.orders WHERE status = 'open'",
        ),
        (
            "tsql_try_cast_to_databricks",
            "tsql",
            "databricks",
            "SELECT TRY_CAST([raw_val] AS DECIMAL(18, 4)) AS val FROM finance.ledger WHERE acct_id > 10",
        ),
        (
            "snowflake_cte_qualify_to_duckdb",
            "snowflake",
            "duckdb",
            "WITH ranked AS (SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY amt DESC) AS rn FROM sales.orders WHERE amt > 0) SELECT id FROM ranked QUALIFY rn = 1",
        ),
        (
            "snowflake_qualify_to_spark",
            "snowflake",
            "spark",
            "WITH base AS (SELECT id, amt FROM core.events) SELECT id, amt FROM base QUALIFY amt > 100",
        ),
        (
            "databricks_nested_ctes",
            "databricks",
            "snowflake",
            "WITH step_one AS (SELECT id, cust_id FROM raw.orders), step_two AS (SELECT o.id, c.region FROM step_one AS o INNER JOIN raw.customers AS c ON o.cust_id = c.id) SELECT id, region FROM step_two",
        ),
    ]

    for case_id, source_lang, target_dialect, query in cases:
        response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": source_lang,
                "target_dialect": target_dialect,
                "text": query,
            }
        )
        assert response["status"] == "compiled", f"{case_id} failed: {response}"
        emitted_sql = response["sql"]
        reparsed = sqlglot.parse_one(emitted_sql, read=target_dialect)
        assert not isinstance(reparsed, exp.Command)

        expected_tables = _sqlglot_physical_tables(query, source_lang)
        assert response["physical_tables"] == expected_tables


def test_formatting_only_edits_keep_identical_sha256_fingerprint(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies comments, whitespace, casing, and parens preserve fingerprint_sha256.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    base_sql = "SELECT a + b AS total FROM sales.orders WHERE status = 'open'"
    formatted_sql = "select  (A + B) as TOTAL -- formatting comment\n/* block */\nfrom SALES.ORDERS\nwhere STATUS = 'open'"
    semantic_sql = "SELECT a - b AS total FROM sales.orders WHERE status = 'open'"

    base_response = evaluator.evaluate(
        {
            "id": "fp1",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": base_sql,
        }
    )
    formatted_response = evaluator.evaluate(
        {
            "id": "fp2",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": formatted_sql,
        }
    )
    semantic_response = evaluator.evaluate(
        {
            "id": "fp3",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": semantic_sql,
        }
    )

    assert base_response["status"] == "compiled"
    assert formatted_response["status"] == "compiled"
    assert semantic_response["status"] == "compiled"
    assert len(base_response["fingerprint_sha256"]) == 64
    assert (
        base_response["fingerprint_sha256"] == formatted_response["fingerprint_sha256"]
    )
    assert (
        base_response["fingerprint_sha256"] != semantic_response["fingerprint_sha256"]
    )


def test_duckdb_datastage_trim_matches_reference_and_rejects_naive_mutation(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies DataStage Trim space and tab collapsing in live DuckDB and mutation rejection.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    response = evaluator.evaluate(
        {
            "id": "ds_trim",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "duckdb",
            "text": "Trim(raw_text)",
        }
    )
    assert response["status"] == "compiled"
    lowered_expression = response["sql"]

    samples = [
        None,
        "",
        "   ",
        "  a   b  ",
        " \ta\t\tb\t ",
        "\t  foo\t   bar   baz\t",
        "test",
    ]
    connection = duckdb.connect()
    connection.execute("CREATE TABLE trim_samples (row_id INT, raw_text VARCHAR)")
    connection.executemany(
        "INSERT INTO trim_samples VALUES (?, ?)",
        [(row_index, value) for row_index, value in enumerate(samples)],
    )

    actual_rows = [
        row[0]
        for row in connection.execute(
            f"SELECT {lowered_expression} FROM trim_samples ORDER BY row_id"
        ).fetchall()
    ]
    expected_rows = [
        eval_datastage_trim(value, collapse_tabs=True) for value in samples
    ]
    assert actual_rows == expected_rows

    naive_rows = [
        row[0]
        for row in connection.execute(
            "SELECT TRIM(raw_text) FROM trim_samples ORDER BY row_id"
        ).fetchall()
    ]
    assert naive_rows != expected_rows


def test_duckdb_m_equality_and_round_even_match_reference_and_reject_naive_mutations(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies Power Query M null-safe equality and ties-to-even rounding in live DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    equality_response = evaluator.evaluate(
        {
            "id": "m_eq",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "row[lhs] = row[rhs]",
        }
    )
    assert equality_response["status"] == "compiled"
    equality_sql = equality_response["sql"]

    round_response = evaluator.evaluate(
        {
            "id": "m_round",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "Number.Round([num_val], 0)",
        }
    )
    assert round_response["status"] == "compiled"
    round_sql = round_response["sql"]

    connection = duckdb.connect()
    pairs = [
        (None, None),
        (None, True),
        (True, None),
        (True, True),
        (True, False),
        (False, False),
    ]
    connection.execute("CREATE TABLE m_eq_tbl (row_id INT, lhs BOOLEAN, rhs BOOLEAN)")
    connection.executemany(
        "INSERT INTO m_eq_tbl VALUES (?, ?, ?)",
        [(row_index, left, right) for row_index, (left, right) in enumerate(pairs)],
    )

    actual_equality = [
        row[0]
        for row in connection.execute(
            f"SELECT {equality_sql} FROM m_eq_tbl AS row ORDER BY row_id"
        ).fetchall()
    ]
    expected_equality = [eval_m_equals(left, right) for left, right in pairs]
    assert actual_equality == expected_equality

    naive_equality = [
        row[0]
        for row in connection.execute(
            "SELECT row.lhs = row.rhs FROM m_eq_tbl AS row ORDER BY row_id"
        ).fetchall()
    ]
    assert naive_equality != expected_equality

    numbers = [
        Decimal("0.5"),
        Decimal("1.5"),
        Decimal("2.5"),
        Decimal("-0.5"),
        Decimal("-1.5"),
        Decimal("-2.5"),
        None,
    ]
    connection.execute("CREATE TABLE m_round_tbl (row_id INT, num_val DECIMAL(10, 2))")
    connection.executemany(
        "INSERT INTO m_round_tbl VALUES (?, ?)",
        [(row_index, value) for row_index, value in enumerate(numbers)],
    )

    actual_round = [
        row[0]
        for row in connection.execute(
            f"SELECT {round_sql} FROM m_round_tbl ORDER BY row_id"
        ).fetchall()
    ]
    expected_round = [
        eval_m_round(value, digits=0, mode="to_even") for value in numbers
    ]
    assert actual_round == expected_round

    naive_round = [
        row[0]
        for row in connection.execute(
            "SELECT ROUND(num_val, 0) FROM m_round_tbl ORDER BY row_id"
        ).fetchall()
    ]
    assert naive_round != expected_round


def test_duckdb_money_rtrim_lpad_int32_and_leap_dates(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies MONEY scaling, RTRIM PAD SPACE equality, 32-bit LPAD width cast, and leap dates.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    money_response = evaluator.evaluate(
        {
            "id": "tsql_money",
            "mode": "expr",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "CAST(amt AS MONEY)",
        }
    )
    assert money_response["status"] == "compiled"

    rtrim_response = evaluator.evaluate(
        {
            "id": "tsql_rtrim",
            "mode": "expr",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "left_code = right_code",
            "rtrim_comparisons": True,
        }
    )
    assert rtrim_response["status"] == "compiled"

    lpad_response = evaluator.evaluate(
        {
            "id": "duckdb_lpad",
            "mode": "expr",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": "LPAD(code, width_big, '0')",
        }
    )
    assert lpad_response["status"] == "compiled"

    date_response = evaluator.evaluate(
        {
            "id": "leap_date",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT id, YEAR(dt) AS yr, MONTH(dt) AS mo, DAY(dt) AS dy FROM dates WHERE dt >= CAST('2000-02-29' AS DATE) ORDER BY id",
        }
    )
    assert date_response["status"] == "compiled"

    connection = duckdb.connect()
    connection.execute(
        "CREATE TABLE mixed_cases (row_id INT, amt DOUBLE, left_code VARCHAR, right_code VARCHAR, code VARCHAR, width_big BIGINT)"
    )
    connection.execute(
        "INSERT INTO mixed_cases VALUES (0, 12.3456, 'abc   ', 'abc', '42', 5), (1, NULL, 'x ', 'y', NULL, 4)"
    )

    money_values = connection.execute(
        f"SELECT {money_response['sql']} FROM mixed_cases ORDER BY row_id"
    ).fetchall()
    assert money_values == [(Decimal("12.3456"),), (None,)]

    rtrim_values = connection.execute(
        f"SELECT {rtrim_response['sql']} FROM mixed_cases ORDER BY row_id"
    ).fetchall()
    assert rtrim_values == [(True,), (False,)]

    lpad_values = connection.execute(
        f"SELECT {lpad_response['sql']} FROM mixed_cases ORDER BY row_id"
    ).fetchall()
    assert lpad_values == [("00042",), (None,)]

    connection.execute("CREATE TABLE dates (id INT, dt DATE)")
    connection.execute(
        "INSERT INTO dates VALUES (0, DATE '1999-01-01'), (1, DATE '2000-02-29'), (2, DATE '2023-02-28'), (3, DATE '2024-02-29')"
    )
    bloodglot_dates = connection.execute(date_response["sql"]).fetchall()
    sqlglot_sql = sqlglot.transpile(
        "SELECT id, YEAR(dt) AS yr, MONTH(dt) AS mo, DAY(dt) AS dy FROM dates WHERE dt >= CAST('2000-02-29' AS DATE) ORDER BY id",
        read="tsql",
        write="duckdb",
    )[0]
    sqlglot_dates = connection.execute(sqlglot_sql).fetchall()
    assert (
        bloodglot_dates
        == sqlglot_dates
        == [(1, 2000, 2, 29), (2, 2023, 2, 28), (3, 2024, 2, 29)]
    )


def test_duckdb_lineage_perturbation(evaluator: BatchEvaluatorClient) -> None:
    """Verifies observed input perturbation dependencies are covered by extracted lineage.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    query = "SELECT a + b AS total FROM metrics WHERE c > 0"
    response = evaluator.evaluate(
        {
            "id": "lin_perturb",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": query,
        }
    )
    assert response["status"] == "compiled"
    used_columns = set(response["used_columns"])
    row_columns = set(response["row_columns"])
    assert {"a", "b", "c"}.issubset(used_columns)
    assert "c" in row_columns

    connection = duckdb.connect()
    connection.execute("CREATE TABLE metrics (a INT, b INT, c INT, unused INT)")
    connection.execute("INSERT INTO metrics VALUES (10, 5, 1, 99)")
    baseline = connection.execute(response["sql"]).fetchall()

    for column_name in ("a", "b", "c", "unused"):
        connection.execute("DELETE FROM metrics")
        row = {"a": 10, "b": 5, "c": 1, "unused": 99}
        row[column_name] = -100 if column_name == "c" else row[column_name] + 7
        connection.execute(
            "INSERT INTO metrics VALUES (?, ?, ?, ?)",
            [row["a"], row["b"], row["c"], row["unused"]],
        )
        perturbed = connection.execute(response["sql"]).fetchall()
        if perturbed != baseline:
            assert column_name in used_columns


def test_blocker_emitter_budget_escaping_and_identifier_quoting(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies emitter step budgets, string escaping, identifier quoting, and double negation.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    huge_and_query = "SELECT 1 FROM t WHERE " + " AND ".join(["a = 1"] * 90000)
    budget_response = evaluator.evaluate(
        {
            "id": "blocker_b1",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": huge_and_query,
        }
    )
    assert budget_response["status"] == "failed_closed"
    assert budget_response["reason_code"] in {"limit_steps", "limit_input"}
    assert budget_response["sql"] == ""

    backslash_response = evaluator.evaluate(
        {
            "id": "blocker_b2_tsql_to_dbx",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "databricks",
            "text": r"SELECT 'x\' AS val, 'y' AS other",
        }
    )
    assert backslash_response["status"] == "compiled"
    parsed_databricks = sqlglot.parse_one(backslash_response["sql"], read="databricks")
    string_literals = [
        literal.this
        for literal in parsed_databricks.find_all(exp.Literal)
        if literal.is_string
    ]
    assert string_literals == ["x\\", "y"]

    newline_response = evaluator.evaluate(
        {
            "id": "blocker_b2_dbx_to_duck",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": r"SELECT 'a\nb' AS txt",
        }
    )
    assert newline_response["status"] == "compiled"
    connection = duckdb.connect()
    assert connection.execute(newline_response["sql"]).fetchall() == [("a\nb",)]

    m_space_response = evaluator.evaluate(
        {
            "id": "blocker_b3_space",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "[Order Date] = null",
        }
    )
    assert m_space_response["status"] == "compiled"
    assert '"Order Date"' in m_space_response["sql"]

    m_injection_response = evaluator.evaluate(
        {
            "id": "blocker_b3_inject",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": '[#"a) OR (1=1"] = 1',
        }
    )
    assert m_injection_response["status"] == "compiled"
    parsed_injection = sqlglot.parse_one(m_injection_response["sql"], read="duckdb")
    assert len(list(parsed_injection.find_all(exp.Or))) == 0

    tsql_quoted_response = evaluator.evaluate(
        {
            "id": "blocker_b4",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "databricks",
            "text": "SELECT [Order Details].[Unit Price] FROM [Order Details]",
        }
    )
    assert tsql_quoted_response["status"] == "compiled"
    assert "`Order Details`.`Unit Price`" in tsql_quoted_response["sql"]
    parsed_tsql_quoted = sqlglot.parse_one(
        tsql_quoted_response["sql"], read="databricks"
    )
    assert not isinstance(parsed_tsql_quoted, exp.Command)

    for case_id, mode, source_lang, expression_text in (
        ("blocker_b16_sql", "stmt", "duckdb", "SELECT - -1 AS val"),
        ("blocker_b16_m", "expr", "m_query", "- -1"),
        ("blocker_b16_ds", "expr", "datastage", "- - L.A"),
    ):
        neg_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": mode,
                "source_lang": source_lang,
                "target_dialect": "duckdb",
                "text": expression_text,
            }
        )
        assert neg_response["status"] == "compiled"
        assert "--" not in neg_response["sql"]
        if mode == "stmt":
            assert connection.execute(neg_response["sql"]).fetchall() == [(1,)]


def test_blocker_subqueries_distinct_empty_from_multi_stmt_top_and_set_ops(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies derived table joins, DISTINCT calls, WHERE without FROM, multi-stmt, TOP, and UNION arms.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute("CREATE TABLE left_items (a INT)")
    connection.execute("INSERT INTO left_items VALUES (1), (1), (2), (3)")
    connection.execute("CREATE TABLE right_items (a INT, b VARCHAR)")
    connection.execute(
        "INSERT INTO right_items VALUES (1, 'one'), (2, 'two'), (4, 'four')"
    )

    derived_join_response = evaluator.evaluate(
        {
            "id": "blocker_b5",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT x.a, y.b FROM (SELECT a FROM left_items) AS x INNER JOIN right_items AS y ON x.a = y.a ORDER BY x.a",
        }
    )
    assert derived_join_response["status"] == "compiled"
    assert connection.execute(derived_join_response["sql"]).fetchall() == [
        (1, "one"),
        (1, "one"),
        (2, "two"),
    ]

    distinct_response = evaluator.evaluate(
        {
            "id": "blocker_b6_distinct",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT COUNT(DISTINCT a) FROM left_items",
        }
    )
    plain_count_response = evaluator.evaluate(
        {
            "id": "blocker_b6_plain",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT COUNT(a) FROM left_items",
        }
    )
    assert distinct_response["status"] == "compiled"
    assert plain_count_response["status"] == "compiled"
    assert connection.execute(distinct_response["sql"]).fetchall() == [(3,)]
    assert (
        distinct_response["fingerprint_sha256"]
        != plain_count_response["fingerprint_sha256"]
    )

    empty_from_response = evaluator.evaluate(
        {
            "id": "blocker_b7",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT 1 AS a WHERE 1 = 0",
        }
    )
    assert empty_from_response["status"] == "compiled"
    assert connection.execute(empty_from_response["sql"]).fetchall() == []

    multi_stmt_response = evaluator.evaluate(
        {
            "id": "blocker_b8",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT 1 AS a; SELECT 2 AS b",
        }
    )
    assert multi_stmt_response["status"] == "compiled"
    parsed_multi = sqlglot.parse(multi_stmt_response["sql"], read="duckdb")
    assert len(parsed_multi) == 2

    top_valid_response = evaluator.evaluate(
        {
            "id": "blocker_b9_valid",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT TOP 2 a FROM left_items ORDER BY a",
        }
    )
    assert top_valid_response["status"] == "compiled"
    assert connection.execute(top_valid_response["sql"]).fetchall() == [(1,), (1,)]

    top_percent_response = evaluator.evaluate(
        {
            "id": "blocker_b9_percent",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT TOP 10 PERCENT a FROM left_items",
        }
    )
    assert top_percent_response["status"] == "failed_closed"

    snowflake_top_col_response = evaluator.evaluate(
        {
            "id": "blocker_b9_sf_col",
            "mode": "stmt",
            "source_lang": "snowflake",
            "target_dialect": "snowflake",
            "text": "SELECT top FROM t",
        }
    )
    assert snowflake_top_col_response["status"] == "compiled"
    assert snowflake_top_col_response["sql"] == "SELECT top FROM t"

    union_top_response = evaluator.evaluate(
        {
            "id": "blocker_b10",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT a FROM left_items UNION ALL SELECT TOP 1 a FROM right_items ORDER BY a",
        }
    )
    assert union_top_response["status"] == "compiled"
    union_rows = connection.execute(union_top_response["sql"]).fetchall()
    assert len(union_rows) == 5


def test_blocker_keywords_literals_types_and_tsql_lowering(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies join/select keywords, literals, strict types, T-SQL lowering, subqueries, and CTE scope.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    for case_id, query in (
        ("blocker_b11_anti", "SELECT a.id FROM a LEFT ANTI JOIN b ON a.id = b.id"),
        ("blocker_b11_semi", "SELECT a.id FROM a LEFT SEMI JOIN b ON a.id = b.id"),
        ("blocker_b11_all", "SELECT ALL a FROM t"),
    ):
        valid_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "duckdb",
                "target_dialect": "duckdb",
                "text": query,
            }
        )
        assert valid_response["status"] == "compiled", f"{case_id}: {valid_response}"

    for case_id, query in (
        ("blocker_b11_distinct_on", "SELECT DISTINCT ON (a) b FROM t"),
        ("blocker_b11_empty_select", "SELECT FROM t"),
    ):
        rejected_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "duckdb",
                "target_dialect": "duckdb",
                "text": query,
            }
        )
        assert rejected_response["status"] == "failed_closed"

    sci_response = evaluator.evaluate(
        {
            "id": "blocker_b12_sci",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT 1e5 AS sci, 0xFF AS hex_val",
        }
    )
    assert sci_response["status"] == "compiled"
    assert "1e5" in sci_response["sql"]
    assert "0xFF" in sci_response["sql"]

    for case_id, query in (
        ("blocker_b12_subscript", "SELECT arr[1] FROM t"),
        ("blocker_b12_array_lit", "SELECT [1, 2, 3]"),
    ):
        bracket_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "duckdb",
                "target_dialect": "duckdb",
                "text": query,
            }
        )
        assert bracket_response["sql"] == query

    dbx_dq_response = evaluator.evaluate(
        {
            "id": "blocker_b12_dbx_dq",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": 'SELECT "abc" AS lit',
        }
    )
    assert dbx_dq_response["status"] == "compiled"
    connection = duckdb.connect()
    assert connection.execute(dbx_dq_response["sql"]).fetchall() == [("abc",)]

    type_fingerprints: set[str] = set()
    for type_name in ("UUID", "TIME", "VARBINARY", "TIMESTAMP_NS"):
        type_response = evaluator.evaluate(
            {
                "id": f"blocker_b13_{type_name}",
                "mode": "expr",
                "source_lang": "duckdb",
                "target_dialect": "duckdb",
                "text": f"CAST(x AS {type_name})",
            }
        )
        assert type_response["status"] == "compiled"
        type_fingerprints.add(type_response["fingerprint_sha256"])
    assert len(type_fingerprints) == 4

    tsql_tinyint_response = evaluator.evaluate(
        {
            "id": "blocker_b13_tinyint",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT CAST(200 AS TINYINT) AS val",
        }
    )
    assert tsql_tinyint_response["status"] == "compiled"
    assert connection.execute(tsql_tinyint_response["sql"]).fetchall() == [(200,)]

    for case_id, expr_text in (
        ("blocker_b13_dec_overflow", "CAST(a AS DECIMAL(300, 2))"),
        ("blocker_b13_varchar_overflow", "CAST(a AS VARCHAR(5000000000))"),
        ("blocker_b13_unknown_type", "CAST(a AS FOOBARTYPE)"),
    ):
        bad_type_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "expr",
                "source_lang": "duckdb",
                "target_dialect": "duckdb",
                "text": expr_text,
            }
        )
        assert bad_type_response["status"] == "failed_closed"
        assert bad_type_response["reason_code"] == "type_unsupported"

    tsql_lowering_cases = [
        ("blocker_b14_intdiv", "SELECT 1 / 2 AS val", [(0,)]),
        ("blocker_b14_concat", "SELECT 'a' + 'b' AS val", [("ab",)]),
        ("blocker_b14_charindex", "SELECT CHARINDEX('b', 'abc') AS val", [(2,)]),
        ("blocker_b14_alias_eq", "SELECT total = 1 + 2", [(3,)]),
        (
            "blocker_b14_dateadd",
            "SELECT DATEADD(day, 1, DATE '2024-02-28') AS val",
            [(dt.datetime.fromisoformat("2024-02-29T00:00:00"),)],
        ),
        ("blocker_b14_len", "SELECT LEN('a  ') AS val", [(1,)]),
    ]
    for case_id, query, expected_rows in tsql_lowering_cases:
        tsql_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "tsql",
                "target_dialect": "duckdb",
                "text": query,
            }
        )
        assert tsql_response["status"] == "compiled", f"{case_id}: {tsql_response}"
        actual_rows = connection.execute(tsql_response["sql"]).fetchall()
        assert actual_rows == expected_rows, f"{case_id}: {tsql_response['sql']}"

    connection.execute("CREATE TABLE div_rows (a DOUBLE, b DOUBLE, code VARCHAR)")
    connection.execute("INSERT INTO div_rows VALUES (10.0, 0.0, 'abc   ')")

    subquery_lower_response = evaluator.evaluate(
        {
            "id": "blocker_b15_try_div",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": "SELECT (SELECT TRY_DIVIDE(a, b) FROM div_rows) AS safe_val",
        }
    )
    assert subquery_lower_response["status"] == "compiled"
    assert connection.execute(subquery_lower_response["sql"]).fetchall() == [(None,)]

    exists_rtrim_response = evaluator.evaluate(
        {
            "id": "blocker_b15_exists_rtrim",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT 1 WHERE EXISTS (SELECT 1 FROM div_rows WHERE code = 'abc')",
            "rtrim_comparisons": True,
        }
    )
    assert exists_rtrim_response["status"] == "compiled"
    assert connection.execute(exists_rtrim_response["sql"]).fetchall() == [(1,)]

    self_cte_response = evaluator.evaluate(
        {
            "id": "blocker_b17_self",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "WITH orders AS (SELECT id FROM orders) SELECT id FROM orders",
        }
    )
    assert self_cte_response["status"] == "compiled"
    assert self_cte_response["physical_tables"] == ["orders"]

    forward_cte_response = evaluator.evaluate(
        {
            "id": "blocker_b17_forward",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "WITH a AS (SELECT id FROM b), b AS (SELECT id FROM c) SELECT id FROM a",
        }
    )
    assert forward_cte_response["status"] == "compiled"
    assert forward_cte_response["physical_tables"] == ["b", "c"]


def test_major_and_minor_semantics_and_contracts(
    evaluator: BatchEvaluatorClient,
    tmp_path: Path,
) -> None:
    """Verifies major and minor fixes across fingerprints, QUALIFY, CLI framing, M, DataStage, and manifest checks.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        tmp_path: Temporary pytest directory for extra-file manifest checks.
    """
    exists_fp_response = evaluator.evaluate(
        {
            "id": "major_m1_exists",
            "mode": "expr",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "EXISTS (SELECT 1)",
        }
    )
    scalar_fp_response = evaluator.evaluate(
        {
            "id": "major_m1_scalar",
            "mode": "expr",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "(SELECT 1)",
        }
    )
    assert (
        exists_fp_response["fingerprint_sha256"]
        != scalar_fp_response["fingerprint_sha256"]
    )

    nulls_first_response = evaluator.evaluate(
        {
            "id": "major_m2_first",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "databricks",
            "text": "SELECT a FROM t ORDER BY a NULLS FIRST",
        }
    )
    nulls_last_response = evaluator.evaluate(
        {
            "id": "major_m2_last",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "databricks",
            "text": "SELECT a FROM t ORDER BY a NULLS LAST",
        }
    )
    assert "NULLS FIRST" in nulls_first_response["sql"]
    assert "NULLS LAST" in nulls_last_response["sql"]
    assert (
        nulls_first_response["fingerprint_sha256"]
        != nulls_last_response["fingerprint_sha256"]
    )

    qualify_spark_response = evaluator.evaluate(
        {
            "id": "major_m3_qualify",
            "mode": "stmt",
            "source_lang": "snowflake",
            "target_dialect": "spark",
            "text": "WITH base AS (SELECT id, grp, amt FROM ranked_src) SELECT id, amt FROM base QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY amt DESC) = 1",
        }
    )
    assert qualify_spark_response["status"] == "compiled"
    parsed_qualify = sqlglot.parse_one(qualify_spark_response["sql"], read="spark")
    for where_clause in parsed_qualify.find_all(exp.Where):
        assert len(list(where_clause.find_all(exp.Window))) == 0

    connection = duckdb.connect()
    connection.execute("CREATE TABLE ranked_src (id INT, grp VARCHAR, amt INT)")
    connection.execute(
        "INSERT INTO ranked_src VALUES (1, 'a', 10), (2, 'a', 50), (3, 'b', 20), (4, 'b', 5)"
    )
    qualify_rows = sorted(connection.execute(qualify_spark_response["sql"]).fetchall())
    assert qualify_rows == [(2, 50), (3, 20)]

    unknown_dialect_response = evaluator.evaluate(
        {
            "id": "major_m4_dialect",
            "mode": "stmt",
            "source_lang": "unknown_dialect",
            "target_dialect": "duckdb",
            "text": "SELECT 1",
        }
    )
    assert unknown_dialect_response["status"] == "failed_closed"
    assert unknown_dialect_response["reason_code"] == "unsupported_dialect"

    unknown_flag_completed = subprocess.run(
        [str(BINARY_PATH), "transpile", "--bogus-flag", "SELECT 1"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert unknown_flag_completed.returncode != 0

    raw_batch_input = (
        b"\xff\xfeinvalid-utf8\n"
        b"{not valid json\n"
        b'{"id": 42, "mode": "stmt", "source_lang": "duckdb", "target_dialect": "duckdb", "text": "SELECT 1"}\n'
    )
    raw_batch_completed = subprocess.run(
        [str(BINARY_PATH), "batch-eval", "--jsonl"],
        input=raw_batch_input,
        capture_output=True,
        check=True,
    )
    raw_output_lines = [
        line for line in raw_batch_completed.stdout.decode("utf-8").splitlines() if line
    ]
    assert len(raw_output_lines) == 3
    first_raw = json.loads(raw_output_lines[0])
    second_raw = json.loads(raw_output_lines[1])
    third_raw = json.loads(raw_output_lines[2])
    assert first_raw["status"] == "failed_closed"
    assert first_raw["reason_code"] == "invalid_request"
    assert second_raw["status"] == "failed_closed"
    assert second_raw["reason_code"] == "invalid_request"
    assert third_raw["status"] == "compiled"
    assert third_raw["id"] == "42"

    m_each_response = evaluator.evaluate(
        {
            "id": "major_m7_each",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "each [Amount] > 5",
        }
    )
    assert m_each_response["status"] == "compiled"
    assert m_each_response["sql"] == "Amount > 5"

    m_not_response = evaluator.evaluate(
        {
            "id": "minor_m2_not",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "not [flag_a] = [flag_b]",
        }
    )
    assert m_not_response["status"] == "compiled"
    connection.execute("CREATE TABLE m_flags (flag_a BOOLEAN, flag_b BOOLEAN)")
    connection.execute("INSERT INTO m_flags VALUES (NULL, FALSE)")
    assert connection.execute(
        f"SELECT {m_not_response['sql']} FROM m_flags"
    ).fetchall() == [(False,)]

    secret_response = evaluator.evaluate(
        {
            "id": "major_m8_secret",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "duckdb",
            "text": "#DB_PASSWORD#",
            "secret_params": ["DB_PASSWORD"],
        }
    )
    assert secret_response["status"] == "compiled"
    assert secret_response["sql"] == "SECRET('DB_PASSWORD')"

    lookup_response = evaluator.evaluate(
        {
            "id": "major_m9_lookup",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "duckdb",
            "text": "Lookup(dim_customer, L.CUST_ID, 'N/A')",
        }
    )
    assert lookup_response["status"] == "needs_stage"
    assert len(lookup_response["stages"]) == 1
    assert lookup_response["stages"][0]["relation"] == "dim_customer"
    assert "l.cust_id" in lookup_response["used_columns"]

    for case_id, query in (
        ("major_m11_in_subq", "SELECT id FROM a WHERE id IN (SELECT id FROM b)"),
        ("major_m11_is_true", "SELECT a FROM t WHERE flag IS TRUE"),
        ("major_m11_using", "SELECT a.id FROM a INNER JOIN b USING (id)"),
        ("major_m11_three_part", "SELECT sch.tbl.col FROM sch.tbl"),
        ("major_m11_paren_set", "(SELECT 1 AS a) UNION (SELECT 2 AS a)"),
    ):
        syntax_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "duckdb",
                "target_dialect": "duckdb",
                "text": query,
            }
        )
        assert syntax_response["status"] == "compiled", f"{case_id}: {syntax_response}"
        parsed_syntax = sqlglot.parse_one(syntax_response["sql"], read="duckdb")
        assert not isinstance(parsed_syntax, exp.Command)

    snowflake_round_response = evaluator.evaluate(
        {
            "id": "major_m12_sf_round",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "snowflake",
            "text": "Number.Round([amount], 0)",
        }
    )
    assert snowflake_round_response["status"] == "failed_closed"
    assert snowflake_round_response["reason_code"] == "function_unsupported"

    snowflake_trim_response = evaluator.evaluate(
        {
            "id": "major_m12_sf_trim",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "snowflake",
            "text": "Trim(raw_text)",
        }
    )
    assert snowflake_trim_response["status"] == "compiled"
    assert "TRIM(BOTH" not in snowflake_trim_response["sql"]

    dbx_isnull_response = evaluator.evaluate(
        {
            "id": "major_m13_isnull",
            "mode": "expr",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": "ISNULL(a)",
        }
    )
    assert dbx_isnull_response["status"] == "compiled"
    assert dbx_isnull_response["sql"] == "a IS NULL"

    tsql_offset_response = evaluator.evaluate(
        {
            "id": "major_m13_tsql_offset",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "tsql",
            "text": "SELECT a FROM t LIMIT 5 OFFSET 10",
        }
    )
    assert tsql_offset_response["status"] == "failed_closed"

    for case_id, expression_text in (
        ("major_m13_upcase_arity", "UPCASE()"),
        ("major_m13_len_arity", "Len(a, b)"),
    ):
        arity_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "expr",
                "source_lang": "datastage",
                "target_dialect": "duckdb",
                "text": expression_text,
            }
        )
        assert arity_response["status"] == "failed_closed"
        assert arity_response["reason_code"] == "arity_invalid"

    rtrim_in_response = evaluator.evaluate(
        {
            "id": "minor_m3_in",
            "mode": "expr",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "code IN ('abc')",
            "rtrim_comparisons": True,
        }
    )
    assert rtrim_in_response["status"] == "compiled"
    assert "RTRIM" in rtrim_in_response["sql"]

    lineage_datepart_response = evaluator.evaluate(
        {
            "id": "minor_m4_datepart_alias",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT DATEDIFF(day, start_dt, end_dt) AS diff_days FROM events ORDER BY diff_days",
        }
    )
    assert lineage_datepart_response["status"] == "compiled"
    assert "day" not in lineage_datepart_response["used_columns"]
    assert "diff_days" not in lineage_datepart_response["used_columns"]
    assert {"start_dt", "end_dt"}.issubset(
        set(lineage_datepart_response["used_columns"])
    )

    spec = importlib.util.spec_from_file_location("fetch_corpus", FETCH_CORPUS_PATH)
    assert spec is not None
    assert spec.loader is not None
    fetch_corpus_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fetch_corpus_module)

    sample_corpus = tmp_path / "sample_corpus"
    tracked_file = sample_corpus / "sql" / "tracked.sql"
    tracked_file.parent.mkdir(parents=True)
    tracked_file.write_text("SELECT 1\n", encoding="utf-8")
    tracked_bytes = tracked_file.stat().st_size
    tracked_manifest = {
        "schema_version": 1,
        "file_count": 1,
        "total_bytes": tracked_bytes,
        "domains": {},
        "sources": [],
        "files": [
            {
                "path": "sql/tracked.sql",
                "bytes": tracked_bytes,
                "sha256": fetch_corpus_module.compute_sha256(tracked_file),
            }
        ],
    }
    manifest_file = sample_corpus / "corpus_manifest.json"
    manifest_file.write_text(json.dumps(tracked_manifest), encoding="utf-8")
    assert fetch_corpus_module.verify_corpus_manifest(sample_corpus, manifest_file) == (
        1,
        tracked_bytes,
    )

    extra_file = sample_corpus / "sql" / "rogue_untracked.sql"
    extra_file.write_text("SELECT 2\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Unexpected files"):
        fetch_corpus_module.verify_corpus_manifest(sample_corpus, manifest_file)

    external_output = tmp_path / "external_cache"
    external_file = external_output / "sql" / "tracked.sql"
    external_file.parent.mkdir(parents=True)
    external_file.write_text("SELECT 1\n", encoding="utf-8")
    reference_root = tmp_path / "reference_corpus"
    reference_root.mkdir()
    (reference_root / "corpus_manifest.json").write_text(
        json.dumps(tracked_manifest), encoding="utf-8"
    )
    assert (
        fetch_corpus_module.resolve_sources_path(external_output)
        == FETCH_CORPUS_PATH.parent / "corpus_sources.json"
    )
    explicit_sources = tmp_path / "custom_sources.json"
    assert (
        fetch_corpus_module.resolve_sources_path(external_output, explicit_sources)
        == explicit_sources
    )
    assert (
        fetch_corpus_module.main(
            [
                "--verify",
                "--output-dir",
                str(external_output),
                "--manifest-dir",
                str(reference_root),
            ]
        )
        == 0
    )


def _row_sort_key(row: tuple[object, ...]) -> tuple[tuple[bool, str], ...]:
    """Produces a total ordering key for DuckDB result rows containing None values.

    Args:
        row: Single result tuple returned by DuckDB.
    """
    return tuple((value is None, str(value)) for value in row)


def test_round2_regressions_r1_through_r18(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies every Round 2 blocker, major, and minor regression probe against live DuckDB and sqlglot.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute("CREATE TABLE set_x (a INT)")
    connection.execute("INSERT INTO set_x VALUES (1), (2), (3)")
    connection.execute("CREATE TABLE set_y (a INT)")
    connection.execute("INSERT INTO set_y VALUES (2), (4), (5)")

    trailing_limit_response = evaluator.evaluate(
        {
            "id": "r1_trailing_limit",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT a FROM set_x UNION ALL SELECT a FROM set_y ORDER BY a DESC LIMIT 2",
        }
    )
    assert trailing_limit_response["status"] == "compiled"
    assert connection.execute(trailing_limit_response["sql"]).fetchall() == [(5,), (4,)]

    paren_arms_response = evaluator.evaluate(
        {
            "id": "r1_paren_arms",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "(SELECT a FROM set_x ORDER BY a ASC LIMIT 1) UNION ALL (SELECT a FROM set_y ORDER BY a DESC LIMIT 2) ORDER BY a DESC LIMIT 2",
        }
    )
    assert paren_arms_response["status"] == "compiled"
    assert connection.execute(paren_arms_response["sql"]).fetchall() == [(5,), (4,)]

    intersect_prec_response = evaluator.evaluate(
        {
            "id": "r2_intersect_prec",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT 1 AS a UNION SELECT 2 INTERSECT SELECT 2",
        }
    )
    grouped_union_response = evaluator.evaluate(
        {
            "id": "r2_grouped_union",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "(SELECT 1 AS a UNION SELECT 2) INTERSECT SELECT 2",
        }
    )
    assert intersect_prec_response["status"] == "compiled"
    assert grouped_union_response["status"] == "compiled"
    assert sorted(connection.execute(intersect_prec_response["sql"]).fetchall()) == [
        (1,),
        (2,),
    ]
    assert sorted(connection.execute(grouped_union_response["sql"]).fetchall()) == [
        (2,)
    ]
    assert (
        intersect_prec_response["fingerprint_sha256"]
        != grouped_union_response["fingerprint_sha256"]
    )

    connection.execute(
        "CREATE TABLE people (first_name VARCHAR, last_name VARCHAR, opt_name VARCHAR)"
    )
    connection.execute("INSERT INTO people VALUES ('Ada', 'Lovelace', NULL)")
    for case_id, query, expected_value in (
        (
            "r3_chain_two",
            "SELECT first_name + ' ' + last_name FROM people",
            "Ada Lovelace",
        ),
        (
            "r3_chain_five",
            "SELECT 'a' + first_name + 'b' + last_name + 'c' FROM people",
            "aAdabLovelacec",
        ),
        (
            "r3_isnull_plus",
            "SELECT ISNULL(opt_name, '') + last_name FROM people",
            "Lovelace",
        ),
        (
            "r3_upper_plus",
            "SELECT UPPER(first_name) + last_name FROM people",
            "ADALovelace",
        ),
    ):
        concat_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "tsql",
                "target_dialect": "duckdb",
                "text": query,
            }
        )
        assert concat_response["status"] == "compiled", f"{case_id}: {concat_response}"
        assert connection.execute(concat_response["sql"]).fetchall() == [
            (expected_value,)
        ]

    for case_id, expression_text in (
        ("r3_mixed_num_str", "1 + '1'"),
        ("r3_untyped_plus", "first_name + last_name"),
    ):
        ambiguous_plus_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "expr",
                "source_lang": "tsql",
                "target_dialect": "duckdb",
                "text": expression_text,
            }
        )
        assert ambiguous_plus_response["status"] == "failed_closed"
        assert ambiguous_plus_response["reason_code"] == "operator_ambiguous"

    connection.execute("CREATE TABLE int_rows (a INT)")
    connection.execute("INSERT INTO int_rows VALUES (1), (2), (3), (4)")
    for case_id, query, expected_int in (
        ("r4_count_div", "SELECT COUNT(*) / 3 FROM int_rows", 1),
        ("r4_add_div", "SELECT (1 + 2) / 2", 1),
        ("r4_abs_div", "SELECT ABS(-5) / 2", 2),
        ("r4_neg_div", "SELECT -5 / 2", -2),
        ("r4_len_div", "SELECT LEN('abc  ') / 2", 1),
        ("r4_year_div", "SELECT YEAR(DATE '2024-01-01') / 10", 202),
        (
            "r4_datediff_div",
            "SELECT DATEDIFF(day, DATE '2024-01-01', DATE '2024-01-15') / 7",
            2,
        ),
        ("r4_sum_cast_div", "SELECT SUM(CAST(a AS INT)) / 2 FROM int_rows", 5),
        (
            "r4_big_int64",
            "SELECT 9007199254740993 / 1",
            9007199254740993,
        ),
    ):
        division_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "tsql",
                "target_dialect": "duckdb",
                "text": query,
                "column_types": {"a": "INT"},
            }
        )
        assert division_response["status"] == "compiled", (
            f"{case_id}: {division_response}"
        )
        assert connection.execute(division_response["sql"]).fetchall() == [
            (expected_int,)
        ]

    databricks_division_response = evaluator.evaluate(
        {
            "id": "r4_dbx_div",
            "mode": "expr",
            "source_lang": "tsql",
            "target_dialect": "databricks",
            "text": "1 / 2",
        }
    )
    assert databricks_division_response["status"] == "compiled"
    assert "DIV" in databricks_division_response["sql"]
    assert "TRUNC" not in databricks_division_response["sql"]

    untyped_division_response = evaluator.evaluate(
        {
            "id": "r4_untyped_div",
            "mode": "expr",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "a / 2",
        }
    )
    assert untyped_division_response["status"] == "failed_closed"
    assert untyped_division_response["reason_code"] == "operator_ambiguous"

    duckdb_bare_decimal = evaluator.evaluate(
        {
            "id": "r5_bare_dec",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT CAST(1.2345 AS DECIMAL)",
        }
    )
    assert duckdb_bare_decimal["status"] == "compiled"
    assert connection.execute(duckdb_bare_decimal["sql"]).fetchall() == [
        (Decimal("1.235"),)
    ]

    duckdb_to_snowflake_decimal = evaluator.evaluate(
        {
            "id": "r5_cross_dec",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "snowflake",
            "text": "SELECT CAST(1.2345 AS DECIMAL)",
        }
    )
    assert duckdb_to_snowflake_decimal["status"] == "compiled"
    assert "DECIMAL(18, 3)" in duckdb_to_snowflake_decimal["sql"]

    duckdb_float32_response = evaluator.evaluate(
        {
            "id": "r5_float32",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT CAST(0.1 AS FLOAT) = 0.1::DOUBLE",
        }
    )
    assert duckdb_float32_response["status"] == "compiled"
    assert connection.execute(duckdb_float32_response["sql"]).fetchall() == [(False,)]

    connection.execute("CREATE TABLE null_sort (a INT)")
    connection.execute("INSERT INTO null_sort VALUES (-7), (NULL), (5)")
    nulls_first_response = evaluator.evaluate(
        {
            "id": "r6_tsql_nulls_first",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT TOP 1 a FROM null_sort ORDER BY a",
        }
    )
    assert nulls_first_response["status"] == "compiled"
    assert "NULLS FIRST" in nulls_first_response["sql"]
    assert connection.execute(nulls_first_response["sql"]).fetchall() == [(None,)]

    quoted_cte_response = evaluator.evaluate(
        {
            "id": "r7_quoted_cte",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "WITH [Orders] AS (SELECT 1 AS a) SELECT a FROM orders",
        }
    )
    assert quoted_cte_response["status"] == "compiled"
    assert quoted_cte_response["physical_tables"] == []

    quoted_fingerprint_response = evaluator.evaluate(
        {
            "id": "r7_fp_quoted",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT [a] FROM [t]",
        }
    )
    unquoted_fingerprint_response = evaluator.evaluate(
        {
            "id": "r7_fp_unquoted",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT a FROM t",
        }
    )
    assert (
        quoted_fingerprint_response["fingerprint_sha256"]
        == unquoted_fingerprint_response["fingerprint_sha256"]
    )

    recursive_cte_response = evaluator.evaluate(
        {
            "id": "r8_tsql_recursive",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "WITH r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 4) SELECT n FROM r ORDER BY n",
        }
    )
    assert recursive_cte_response["status"] == "compiled"
    assert recursive_cte_response["physical_tables"] == []
    assert "WITH RECURSIVE" in recursive_cte_response["sql"]
    assert connection.execute(recursive_cte_response["sql"]).fetchall() == [
        (1,),
        (2,),
        (3,),
        (4,),
    ]

    for case_id, query in (
        ("r9_asof", "SELECT * FROM t1 ASOF JOIN u1 ON t1.a = u1.a"),
        ("r9_positional", "SELECT * FROM t1 POSITIONAL JOIN u1"),
    ):
        join_reject_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "duckdb",
                "target_dialect": "duckdb",
                "text": query,
            }
        )
        assert join_reject_response["status"] == "failed_closed"
        assert join_reject_response["reason_code"] == "unsupported_construct"

    connection.execute("CREATE TABLE qual_tbl (id INT, amt INT, z INT)")
    connection.execute("INSERT INTO qual_tbl VALUES (1, 50, 10), (2, 150, 20)")
    qualify_unprojected_response = evaluator.evaluate(
        {
            "id": "r10_qualify_unprojected",
            "mode": "stmt",
            "source_lang": "snowflake",
            "target_dialect": "spark",
            "text": "SELECT id FROM qual_tbl QUALIFY amt > 100",
        }
    )
    assert qualify_unprojected_response["status"] == "compiled"
    assert connection.execute(qualify_unprojected_response["sql"]).fetchall() == [(2,)]

    qualify_order_unprojected = evaluator.evaluate(
        {
            "id": "r10_qualify_order_z",
            "mode": "stmt",
            "source_lang": "snowflake",
            "target_dialect": "spark",
            "text": "SELECT id FROM qual_tbl QUALIFY ROW_NUMBER() OVER (ORDER BY amt) = 1 ORDER BY z",
        }
    )
    assert qualify_order_unprojected["status"] == "failed_closed"

    convert_response = evaluator.evaluate(
        {
            "id": "r11_convert",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT CONVERT(INT, a) FROM int_rows",
            "column_types": {"a": "INT"},
        }
    )
    assert convert_response["status"] == "compiled"
    assert "int" not in convert_response["used_columns"]
    assert "CAST" in convert_response["sql"]

    convert_style_response = evaluator.evaluate(
        {
            "id": "r11_convert_style",
            "mode": "expr",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "CONVERT(VARCHAR, d, 112)",
        }
    )
    assert convert_style_response["status"] == "failed_closed"

    var_assign_response = evaluator.evaluate(
        {
            "id": "r11_var_assign",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT @v = a FROM int_rows",
        }
    )
    assert var_assign_response["status"] == "failed_closed"

    locate_response = evaluator.evaluate(
        {
            "id": "r11_locate",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": "SELECT LOCATE('b', 'abc')",
        }
    )
    assert locate_response["status"] == "compiled"
    assert connection.execute(locate_response["sql"]).fetchall() == [(2,)]

    databricks_datediff_response = evaluator.evaluate(
        {
            "id": "r11_dbx_datediff",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": "SELECT DATEDIFF(DATE '2024-01-10', DATE '2024-01-03')",
        }
    )
    assert databricks_datediff_response["status"] == "compiled"
    assert connection.execute(databricks_datediff_response["sql"]).fetchall() == [(7,)]

    lowered_stage_response = evaluator.evaluate(
        {
            "id": "r12_stage_lower",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "duckdb",
            "text": "Lookup(rel, Trim(L.K), 'x')",
        }
    )
    assert lowered_stage_response["status"] == "needs_stage"
    assert len(lowered_stage_response["stages"]) == 1
    assert "DS_TRIM" not in lowered_stage_response["stages"][0]["key_sql"]
    assert "REGEXP_REPLACE" in lowered_stage_response["stages"][0]["key_sql"]

    lookup_first_response = evaluator.evaluate(
        {
            "id": "r13_lookup_a",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "duckdb",
            "text": "Lookup(a, L.X, '1')",
        }
    )
    lookup_second_response = evaluator.evaluate(
        {
            "id": "r13_lookup_b",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "duckdb",
            "text": "Lookup(b, L.Y, '2')",
        }
    )
    assert (
        lookup_first_response["fingerprint_sha256"]
        != lookup_second_response["fingerprint_sha256"]
    )

    expr_subquery_lineage = evaluator.evaluate(
        {
            "id": "r14_expr_lineage",
            "mode": "expr",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "a IN (SELECT b FROM u)",
        }
    )
    assert expr_subquery_lineage["status"] == "compiled"
    assert expr_subquery_lineage["physical_tables"] == ["u"]
    assert {"a", "b"}.issubset(set(expr_subquery_lineage["used_columns"]))

    secret_precedence_response = evaluator.evaluate(
        {
            "id": "r15_secret_wins",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "duckdb",
            "text": "#pwd#",
            "params": ["pwd"],
            "secret_params": ["pwd"],
        }
    )
    assert secret_precedence_response["status"] == "compiled"
    assert secret_precedence_response["sql"] == "SECRET('pwd')"

    unordered_let_response = evaluator.evaluate(
        {
            "id": "r16_unordered_let",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "let a = b, b = 1 in a",
        }
    )
    assert unordered_let_response["status"] == "compiled"
    assert unordered_let_response["sql"] == "1"

    cyclic_let_response = evaluator.evaluate(
        {
            "id": "r16_cycle",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "let x = x + 1 in x",
        }
    )
    assert cyclic_let_response["status"] == "failed_closed"
    assert cyclic_let_response["reason_code"] == "dependency_cycle"

    scalar_index_response = evaluator.evaluate(
        {
            "id": "r16_scalar_idx",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "let x = 1 in x[y]",
        }
    )
    assert scalar_index_response["status"] == "failed_closed"

    each_underscore_response = evaluator.evaluate(
        {
            "id": "r16_each_under",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "each _[Amount] > 5",
        }
    )
    assert each_underscore_response["status"] == "compiled"
    assert each_underscore_response["sql"] == "Amount > 5"

    for case_id, target_name, type_name in (
        ("r17_dbx_uuid", "databricks", "UUID"),
        ("r17_spark_time", "spark", "TIME"),
    ):
        unsupported_target_type = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "expr",
                "source_lang": "duckdb",
                "target_dialect": target_name,
                "text": f"CAST(x AS {type_name})",
            }
        )
        assert unsupported_target_type["status"] == "failed_closed"
        assert unsupported_target_type["reason_code"] == "type_unsupported"

    like_escape_response = evaluator.evaluate(
        {
            "id": "r17_like_esc",
            "mode": "expr",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": r"a LIKE 'x\_y'",
        }
    )
    assert like_escape_response["status"] == "compiled"
    assert r"'x\_y'" in like_escape_response["sql"]

    snowflake_reserved_response = evaluator.evaluate(
        {
            "id": "r17_sf_order",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "snowflake",
            "text": "L.Order",
        }
    )
    assert snowflake_reserved_response["status"] == "compiled"
    assert '"ORDER"' in snowflake_reserved_response["sql"]

    nested_comment_response = evaluator.evaluate(
        {
            "id": "r18_nested_comment",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT /* /* nested */ */ 1",
        }
    )
    assert nested_comment_response["status"] == "compiled"
    assert connection.execute(nested_comment_response["sql"]).fetchall() == [(1,)]


def test_round3_regressions_s1_through_s14(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies all Round 3 blocker, major, and minor fixes with live DuckDB execution.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute("CREATE TABLE ft1 (a INT, b INT)")
    connection.execute("INSERT INTO ft1 VALUES (1, 10), (2, 20), (3, 30), (NULL, 5)")
    connection.execute("CREATE TABLE ft2 (a INT, b INT)")
    connection.execute("INSERT INTO ft2 VALUES (1, 100), (3, 300), (4, 400)")
    connection.execute("CREATE TABLE avg_pos (a INT)")
    connection.execute("INSERT INTO avg_pos VALUES (1), (2)")
    connection.execute("CREATE TABLE avg_neg (a INT)")
    connection.execute("INSERT INTO avg_neg VALUES (-1), (-2)")
    connection.execute("CREATE TABLE nums (a INT, b INT, c INT)")
    connection.execute("INSERT INTO nums VALUES (5, 2, 3)")
    connection.execute("CREATE TABLE prices (price DECIMAL(10, 2), tax DECIMAL(10, 2))")
    connection.execute("INSERT INTO prices VALUES (10.50, 1.25)")
    connection.execute("CREATE TABLE pos_t (start_pos INT)")
    connection.execute("INSERT INTO pos_t VALUES (0), (2)")

    for case_id, query in (
        ("s1_bare_join", "SELECT f.a, d.b FROM ft1 f JOIN ft2 d ON f.a = d.a"),
        (
            "s1_derived_join",
            "SELECT f.a, d.b FROM (SELECT a FROM ft1) f JOIN ft2 d ON f.a = d.a",
        ),
        ("m3_semi_join", "SELECT a FROM ft1 SEMI JOIN ft2 ON ft1.a = ft2.a"),
        ("m3_anti_join", "SELECT a FROM ft1 ANTI JOIN ft2 ON ft1.a = ft2.a"),
    ):
        response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "duckdb",
                "target_dialect": "duckdb",
                "text": query,
            }
        )
        assert response["status"] == "compiled", f"{case_id} failed: {response}"
        assert sorted(
            connection.execute(response["sql"]).fetchall(), key=_row_sort_key
        ) == sorted(connection.execute(query).fetchall(), key=_row_sort_key)

    asof_response = evaluator.evaluate(
        {
            "id": "s1_asof_reject",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": "SELECT f.a FROM ft1 ASOF JOIN ft2 ON ft1.a = ft2.a",
        }
    )
    assert asof_response["status"] == "failed_closed"

    for case_id, source_dialect in (
        ("s2_dbx_rr", "databricks"),
        ("s2_sf_rr", "snowflake"),
    ):
        regexp_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": source_dialect,
                "target_dialect": "duckdb",
                "text": "SELECT REGEXP_REPLACE('axbxc', 'x', '-')",
            }
        )
        assert regexp_response["status"] == "compiled"
        assert connection.execute(regexp_response["sql"]).fetchall() == [("a-b-c",)]

    regexp_four_arg_response = evaluator.evaluate(
        {
            "id": "s2_rr_4arg",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": "SELECT REGEXP_REPLACE('axbxc', 'x', '-', 2)",
        }
    )
    assert regexp_four_arg_response["status"] == "failed_closed"
    assert regexp_four_arg_response["reason_code"] == "function_unsupported"

    databricks_like_response = evaluator.evaluate(
        {
            "id": "s3_dbx_like",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": r"SELECT 'x_y' LIKE 'x\_y', 'xay' LIKE 'x\_y'",
        }
    )
    assert databricks_like_response["status"] == "compiled"
    assert "ESCAPE" in databricks_like_response["sql"]
    assert connection.execute(databricks_like_response["sql"]).fetchall() == [
        (True, False)
    ]

    reverse_like_response = evaluator.evaluate(
        {
            "id": "s3_tsql_to_dbx_like",
            "mode": "expr",
            "source_lang": "tsql",
            "target_dialect": "databricks",
            "text": r"a LIKE '10\%'",
        }
    )
    assert reverse_like_response["status"] == "compiled"
    assert r"10\\\\%" in reverse_like_response["sql"]

    databricks_escape_response = evaluator.evaluate(
        {
            "id": "s11_dbx_d",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": r"SELECT 'a\db'",
        }
    )
    assert databricks_escape_response["status"] == "compiled"
    assert connection.execute(databricks_escape_response["sql"]).fetchall() == [
        ("adb",)
    ]

    snowflake_underscore_response = evaluator.evaluate(
        {
            "id": "s11_sf_under",
            "mode": "stmt",
            "source_lang": "snowflake",
            "target_dialect": "duckdb",
            "text": r"SELECT 'a\_b'",
        }
    )
    assert snowflake_underscore_response["status"] == "compiled"
    assert connection.execute(snowflake_underscore_response["sql"]).fetchall() == [
        ("a_b",)
    ]

    octal_escape_response = evaluator.evaluate(
        {
            "id": "s11_dbx_octal",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": r"SELECT '\101'",
        }
    )
    assert octal_escape_response["status"] == "failed_closed"
    assert octal_escape_response["reason_code"] == "lex_invalid_character"

    snowflake_decimal_response = evaluator.evaluate(
        {
            "id": "s4_sf_decimal",
            "mode": "stmt",
            "source_lang": "snowflake",
            "target_dialect": "duckdb",
            "text": "SELECT CAST(12345678901234567890 AS DECIMAL)",
        }
    )
    assert snowflake_decimal_response["status"] == "compiled"
    assert "DECIMAL(38, 0)" in snowflake_decimal_response["sql"]
    assert connection.execute(snowflake_decimal_response["sql"]).fetchall() == [
        (Decimal(12345678901234567890),)
    ]

    for case_id, source_dialect in (
        ("s4_pg_numeric", "postgres"),
        ("s4_ora_numeric", "oracle"),
    ):
        arbitrary_decimal_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": source_dialect,
                "target_dialect": "duckdb",
                "text": "SELECT CAST(1.5 AS NUMERIC)",
            }
        )
        assert arbitrary_decimal_response["status"] == "failed_closed"
        assert arbitrary_decimal_response["reason_code"] == "type_unsupported"

    average_positive_response = evaluator.evaluate(
        {
            "id": "s5_tsql_avg_pos",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT AVG(CAST(a AS INT)) FROM avg_pos",
            "column_types": {"a": "INT"},
        }
    )
    assert average_positive_response["status"] == "compiled"
    assert connection.execute(average_positive_response["sql"]).fetchall() == [(1,)]

    average_negative_response = evaluator.evaluate(
        {
            "id": "s5_tsql_avg_neg",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT AVG(CAST(a AS INT)) FROM avg_neg",
            "column_types": {"a": "INT"},
        }
    )
    assert average_negative_response["status"] == "compiled"
    assert connection.execute(average_negative_response["sql"]).fetchall() == [(-1,)]

    average_untyped_response = evaluator.evaluate(
        {
            "id": "s5_tsql_avg_untyped",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT AVG(a) FROM avg_pos",
        }
    )
    assert average_untyped_response["status"] == "failed_closed"
    assert average_untyped_response["reason_code"] == "operator_ambiguous"

    average_typed_integer_response = evaluator.evaluate(
        {
            "id": "s5_tsql_avg_typed_int",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT AVG(a) FROM avg_pos",
            "column_types": {"a": "INT"},
        }
    )
    assert average_typed_integer_response["status"] == "compiled"
    assert connection.execute(average_typed_integer_response["sql"]).fetchall() == [
        (1,)
    ]

    average_typed_float_response = evaluator.evaluate(
        {
            "id": "s5_tsql_avg_typed_float",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT AVG(a) FROM avg_pos",
            "column_types": {"a": "FLOAT"},
        }
    )
    assert average_typed_float_response["status"] == "compiled"
    assert connection.execute(average_typed_float_response["sql"]).fetchall() == [
        (1.5,)
    ]

    for case_id, join_sql, expected_sql in (
        (
            "s6_left_semi_to_duck",
            "SELECT a FROM ft1 LEFT SEMI JOIN ft2 ON ft1.a = ft2.a",
            "SELECT a FROM ft1 SEMI JOIN ft2 ON ft1.a = ft2.a",
        ),
        (
            "s6_left_anti_to_duck",
            "SELECT a FROM ft1 LEFT ANTI JOIN ft2 ON ft1.a = ft2.a",
            "SELECT a FROM ft1 ANTI JOIN ft2 ON ft1.a = ft2.a",
        ),
    ):
        semi_join_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "databricks",
                "target_dialect": "duckdb",
                "text": join_sql,
            }
        )
        assert semi_join_response["status"] == "compiled"
        assert "LEFT SEMI" not in semi_join_response["sql"]
        assert "LEFT ANTI" not in semi_join_response["sql"]
        assert sorted(
            connection.execute(semi_join_response["sql"]).fetchall(), key=_row_sort_key
        ) == sorted(connection.execute(expected_sql).fetchall(), key=_row_sort_key)

    for case_id, target_dialect in (
        ("s6_semi_tsql", "tsql"),
        ("s6_semi_sf", "snowflake"),
    ):
        semi_rejected_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "databricks",
                "target_dialect": target_dialect,
                "allow_unverified_target": True,
                "text": "SELECT a FROM ft1 LEFT SEMI JOIN ft2 ON ft1.a = ft2.a",
            }
        )
        assert semi_rejected_response["status"] == "failed_closed"
        assert semi_rejected_response["reason_code"] == "unsupported_construct"

    nested_sort_sql = (
        "(SELECT a FROM ft1 WHERE a IS NOT NULL ORDER BY a ASC LIMIT 3) "
        "ORDER BY a DESC LIMIT 1"
    )
    nested_sort_response = evaluator.evaluate(
        {
            "id": "s7_nested_sort",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": nested_sort_sql,
        }
    )
    assert nested_sort_response["status"] == "compiled"
    assert connection.execute(nested_sort_response["sql"]).fetchall() == [(3,)]

    cte_set_sql = "SELECT 1 AS a UNION (WITH c AS (SELECT 2 AS a) SELECT a FROM c)"
    cte_set_response = evaluator.evaluate(
        {
            "id": "s8_cte_set_arm",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "duckdb",
            "text": cte_set_sql,
        }
    )
    assert cte_set_response["status"] == "compiled"
    assert sorted(connection.execute(cte_set_response["sql"]).fetchall()) == [
        (1,),
        (2,),
    ]

    for case_id, tsql_query in (
        ("s9_datename", "SELECT DATENAME(year, d) FROM t"),
        ("s9_format", "SELECT FORMAT(a, 'N') FROM t"),
        ("s9_stuff", "SELECT STUFF('abcd', 2, 2, 'xy')"),
    ):
        unmapped_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "tsql",
                "target_dialect": "duckdb",
                "text": tsql_query,
            }
        )
        assert unmapped_response["status"] == "failed_closed"
        assert unmapped_response["reason_code"] == "function_unsupported"

    try_convert_response = evaluator.evaluate(
        {
            "id": "s9_try_convert",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT TRY_CONVERT(INT, '42')",
        }
    )
    assert try_convert_response["status"] == "compiled"
    assert try_convert_response["used_columns"] == []
    assert connection.execute(try_convert_response["sql"]).fetchall() == [(42,)]

    datepart_response = evaluator.evaluate(
        {
            "id": "s9_datepart",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT DATEPART(year, DATE '2024-05-01')",
        }
    )
    assert datepart_response["status"] == "compiled"
    assert datepart_response["used_columns"] == []
    assert connection.execute(datepart_response["sql"]).fetchall() == [(2024,)]

    eomonth_response = evaluator.evaluate(
        {
            "id": "s9_eomonth",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT EOMONTH(DATE '2024-02-10')",
        }
    )
    assert eomonth_response["status"] == "compiled"
    assert connection.execute(eomonth_response["sql"]).fetchall() == [
        (dt.date(2024, 2, 29),)
    ]

    replicate_response = evaluator.evaluate(
        {
            "id": "s9_replicate",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT REPLICATE('ab', 3)",
        }
    )
    assert replicate_response["status"] == "compiled"
    assert connection.execute(replicate_response["sql"]).fetchall() == [("ababab",)]

    for case_id, tsql_numeric_query, expected_rows in (
        ("s10_mul_add", "SELECT a * b + c FROM nums", [(13,)]),
        ("s10_sum_add", "SELECT SUM(a + b) FROM nums", [(7,)]),
        (
            "s10_float_div",
            "SELECT a / 2.0, 2.0 * a / b, CAST(a AS FLOAT) / b FROM nums",
            [(Decimal("2.5"), Decimal("5.0"), 2.5)],
        ),
    ):
        numeric_response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": "stmt",
                "source_lang": "tsql",
                "target_dialect": "duckdb",
                "text": tsql_numeric_query,
            }
        )
        assert numeric_response["status"] == "compiled", (
            f"{case_id} failed: {numeric_response}"
        )
        actual_rows = connection.execute(numeric_response["sql"]).fetchall()
        assert len(actual_rows) == 1
        assert [float(value) for value in actual_rows[0]] == [
            float(value) for value in expected_rows[0]
        ]

    price_untyped_response = evaluator.evaluate(
        {
            "id": "s10_price_untyped",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT price + tax FROM prices",
        }
    )
    assert price_untyped_response["status"] == "failed_closed"
    assert price_untyped_response["reason_code"] == "operator_ambiguous"

    price_typed_response = evaluator.evaluate(
        {
            "id": "s10_price_typed",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT price + tax FROM prices",
            "column_types": {"price": "DECIMAL(10, 2)", "tax": "DECIMAL(10, 2)"},
        }
    )
    assert price_typed_response["status"] == "compiled"
    assert connection.execute(price_typed_response["sql"]).fetchall() == [
        (Decimal("11.75"),)
    ]

    substring_zero_literal_response = evaluator.evaluate(
        {
            "id": "s12_sub_zero_lit",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": "SELECT SUBSTRING('abcd', 0, 3)",
        }
    )
    assert substring_zero_literal_response["status"] == "compiled"
    assert connection.execute(substring_zero_literal_response["sql"]).fetchall() == [
        ("abc",)
    ]

    substring_zero_dynamic_response = evaluator.evaluate(
        {
            "id": "s12_sub_zero_dyn",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": "SELECT SUBSTRING('abcd', start_pos, 3) FROM pos_t ORDER BY start_pos",
        }
    )
    assert substring_zero_dynamic_response["status"] == "compiled"
    assert connection.execute(substring_zero_dynamic_response["sql"]).fetchall() == [
        ("abc",),
        ("bcd",),
    ]

    dateadd_text_response = evaluator.evaluate(
        {
            "id": "s13_dateadd_text",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT DATEADD(day, 1, '2024-02-28')",
        }
    )
    assert dateadd_text_response["status"] == "compiled"
    assert connection.execute(dateadd_text_response["sql"]).fetchall() == [
        (dt.datetime.fromisoformat("2024-02-29T00:00:00"),)
    ]

    oracle_precedence_response = evaluator.evaluate(
        {
            "id": "s14_oracle_setop",
            "mode": "stmt",
            "source_lang": "oracle",
            "target_dialect": "duckdb",
            "text": "SELECT 1 AS a UNION SELECT 2 INTERSECT SELECT 2",
        }
    )
    assert oracle_precedence_response["status"] == "compiled"
    assert connection.execute(oracle_precedence_response["sql"]).fetchall() == [(2,)]

    tsql_divide_zero_response = evaluator.evaluate(
        {
            "id": "m1_tsql_div_zero",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "SELECT 1 / 0",
        }
    )
    assert tsql_divide_zero_response["status"] == "compiled"
    assert "NULLIF" not in tsql_divide_zero_response["sql"]
    assert "//" in tsql_divide_zero_response["sql"]

    try_divide_zero_response = evaluator.evaluate(
        {
            "id": "m1_try_divide_zero",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "duckdb",
            "text": "SELECT TRY_DIVIDE(1, 0)",
        }
    )
    assert try_divide_zero_response["status"] == "compiled"
    assert "NULLIF" in try_divide_zero_response["sql"]
    assert connection.execute(try_divide_zero_response["sql"]).fetchall() == [(None,)]

    duckdb_order_to_tsql_response = evaluator.evaluate(
        {
            "id": "m2_duck_order_tsql",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "tsql",
            "allow_unverified_target": True,
            "text": "SELECT a FROM ft1 ORDER BY a ASC",
        }
    )
    assert duckdb_order_to_tsql_response["status"] == "failed_closed"
    assert duckdb_order_to_tsql_response["reason_code"] == "unsupported_construct"

    tsql_order_self_response = evaluator.evaluate(
        {
            "id": "m2_tsql_order_self",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "tsql",
            "allow_unverified_target": True,
            "text": "SELECT a FROM ft1 ORDER BY a ASC",
        }
    )
    assert tsql_order_self_response["status"] == "compiled"
    assert "NULLS" not in tsql_order_self_response["sql"]


def test_cross_dialect_conformance_matrix_v1_through_v10(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Executes an explicit cross-dialect conformance matrix covering V1 through V10 and m-1.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute("CREATE TABLE ft1 (a INT, b INT)")
    connection.execute("INSERT INTO ft1 VALUES (1, 10), (2, 20), (3, 30)")
    connection.execute("CREATE TABLE ft2 (a INT, b INT)")
    connection.execute("INSERT INTO ft2 VALUES (1, 100), (3, 300)")
    connection.execute("CREATE TABLE nums (a INT, b INT, c INT)")
    connection.execute("INSERT INTO nums VALUES (5, 2, 3)")
    connection.execute("CREATE TABLE float_rows (val DOUBLE)")
    connection.execute("INSERT INTO float_rows VALUES (2.7), (-2.7)")
    connection.execute("CREATE TABLE text_rows (raw_text VARCHAR)")
    connection.execute("INSERT INTO text_rows VALUES ('42')")
    connection.execute("CREATE TABLE avg_pos (a INT)")
    connection.execute("INSERT INTO avg_pos VALUES (1), (2)")
    connection.execute("CREATE TABLE avg_neg (a INT)")
    connection.execute("INSERT INTO avg_neg VALUES (-1), (-2)")
    connection.execute("CREATE TABLE part_rows (part_index INT)")
    connection.execute("INSERT INTO part_rows VALUES (0), (2)")
    connection.execute("CREATE TABLE pattern_rows (pattern_text VARCHAR)")
    connection.execute("INSERT INTO pattern_rows VALUES ('x[_]y')")

    duckdb_execution_cases: list[
        tuple[str, str, str, dict[str, str], list[tuple[object, ...]]]
    ] = [
        ("v1_tsql_cast_pos", "tsql", "SELECT CAST(2.7 AS INT)", {}, [(2,)]),
        (
            "m1_tsql_money_cast_rounds",
            "tsql",
            "SELECT CAST(CAST(2.7 AS MONEY) AS INT)",
            {},
            [(3,)],
        ),
        ("v1_tsql_convert_pos", "tsql", "SELECT CONVERT(INT, 2.7)", {}, [(2,)]),
        ("v1_dbx_cast_neg", "databricks", "SELECT CAST(-2.7 AS INT)", {}, [(-2,)]),
        ("w1_sf_cast_round_pos", "snowflake", "SELECT CAST(2.7 AS INT)", {}, [(3,)]),
        ("w1_sf_cast_round_neg", "snowflake", "SELECT CAST(-2.7 AS INT)", {}, [(-3,)]),
        ("w1_ora_cast_round_pos", "oracle", "SELECT CAST(2.7 AS INT)", {}, [(3,)]),
        ("w1_trino_cast_round_pos", "trino", "SELECT CAST(2.7 AS INT)", {}, [(3,)]),
        ("w1_pg_cast_round_pos", "postgres", "SELECT CAST(2.7 AS INT)", {}, [(3,)]),
        (
            "w1_sf_untyped_cast_int",
            "snowflake",
            "SELECT CAST(val AS INT) FROM float_rows ORDER BY val",
            {},
            [(-3,), (3,)],
        ),
        (
            "v1_tsql_mul_cast",
            "tsql",
            "SELECT CAST(a * 1.5 AS INT) FROM nums",
            {},
            [(7,)],
        ),
        (
            "v1_tsql_typed_double",
            "tsql",
            "SELECT CAST(val AS INT) FROM float_rows ORDER BY val",
            {"val": "DOUBLE"},
            [(-2,), (2,)],
        ),
        (
            "v1_tsql_typed_text",
            "tsql",
            "SELECT CAST(raw_text AS INT) FROM text_rows",
            {"raw_text": "VARCHAR"},
            [(42,)],
        ),
        (
            "v2_tsql_varchar3",
            "tsql",
            "SELECT CAST('abcdef' AS VARCHAR(3))",
            {},
            [("abc",)],
        ),
        (
            "w6_tsql_bare_char30",
            "tsql",
            "SELECT CAST('abcdef' AS CHAR)",
            {},
            [("abcdef" + " " * 24,)],
        ),
        (
            "w6_tsql_bare_varchar30",
            "tsql",
            "SELECT CAST('012345678901234567890123456789EXTRA' AS VARCHAR)",
            {},
            [("012345678901234567890123456789",)],
        ),
        (
            "w6_tsql_varchar_max",
            "tsql",
            "SELECT CAST('012345678901234567890123456789EXTRA' AS VARCHAR(MAX))",
            {},
            [("012345678901234567890123456789EXTRA",)],
        ),
        (
            "v2_tsql_char3_trunc",
            "tsql",
            "SELECT CAST('abcdef' AS CHAR(3))",
            {},
            [("abc",)],
        ),
        (
            "v2_tsql_char3_pad",
            "tsql",
            "SELECT CAST('a' AS CHAR(3))",
            {},
            [("a  ",)],
        ),
        (
            "v2_tsql_char3_null",
            "tsql",
            "SELECT CAST(NULL AS CHAR(3))",
            {},
            [(None,)],
        ),
        (
            "v2_sf_varchar3_fit",
            "snowflake",
            "SELECT CAST('abc' AS VARCHAR(3))",
            {},
            [("abc",)],
        ),
        (
            "v2_sf_char3_nopad",
            "snowflake",
            "SELECT CAST('a' AS CHAR(3))",
            {},
            [("a",)],
        ),
        ("v3_dbx_concat_null", "databricks", "SELECT CONCAT('a', NULL)", {}, [(None,)]),
        ("v3_sf_concat_null", "snowflake", "SELECT CONCAT('a', NULL)", {}, [(None,)]),
        ("m2_trino_concat_null", "trino", "SELECT CONCAT('a', NULL)", {}, [(None,)]),
        ("v3_dbx_concat_int", "databricks", "SELECT CONCAT('a', 123)", {}, [("a123",)]),
        ("v3_tsql_concat_null", "tsql", "SELECT CONCAT('a', NULL)", {}, [("a",)]),
        (
            "w4_sf_concat_ws_null",
            "snowflake",
            "SELECT CONCAT_WS('-', 'a', NULL)",
            {},
            [(None,)],
        ),
        (
            "w4_sf_concat_ws_ok",
            "snowflake",
            "SELECT CONCAT_WS('-', 'a', 'b')",
            {},
            [("a-b",)],
        ),
        (
            "w4_dbx_concat_ws_skip_null",
            "databricks",
            "SELECT CONCAT_WS('-', 'a', NULL, 'b')",
            {},
            [("a-b",)],
        ),
        (
            "v4_dbx_backref",
            "databricks",
            "SELECT REGEXP_REPLACE('axbxc', '(x)', '[$1]')",
            {},
            [("a[x]b[x]c",)],
        ),
        (
            "x1_trino_backref",
            "trino",
            "SELECT REGEXP_REPLACE('axb', '(x)', '[$1]')",
            {},
            [("a[x]b",)],
        ),
        (
            "w5_sf_backref_escaped",
            "snowflake",
            r"SELECT REGEXP_REPLACE('axb', '(x)', '[\\1]')",
            {},
            [("a[x]b",)],
        ),
        (
            "v4_sf_two_arg_rr",
            "snowflake",
            "SELECT REGEXP_REPLACE('axbxc', 'x')",
            {},
            [("abc",)],
        ),
        (
            "v5_tsql_avg_window_pos",
            "tsql",
            "SELECT AVG(a) OVER () FROM avg_pos",
            {"a": "INT"},
            [(1,), (1,)],
        ),
        (
            "v5_tsql_avg_window_neg",
            "tsql",
            "SELECT AVG(a) OVER () FROM avg_neg",
            {"a": "INT"},
            [(-1,), (-1,)],
        ),
        ("v6_sf_greatest_null", "snowflake", "SELECT GREATEST(1, NULL)", {}, [(None,)]),
        ("v6_sf_least_null", "snowflake", "SELECT LEAST(1, NULL)", {}, [(None,)]),
        ("v6_sf_greatest_ok", "snowflake", "SELECT GREATEST(1, 5)", {}, [(5,)]),
        (
            "w2_dbx_greatest_skip_null",
            "databricks",
            "SELECT GREATEST(1, NULL)",
            {},
            [(1,)],
        ),
        (
            "w2_spark_least_skip_null",
            "spark",
            "SELECT LEAST(1, NULL)",
            {},
            [(1,)],
        ),
        (
            "w2_pg_greatest_skip_null",
            "postgres",
            "SELECT GREATEST(1, NULL)",
            {},
            [(1,)],
        ),
        (
            "w2_ora_greatest_null",
            "oracle",
            "SELECT GREATEST(1, NULL)",
            {},
            [(None,)],
        ),
        (
            "m1_duckdb_date_diff_str",
            "duckdb",
            "SELECT DATE_DIFF('day', DATE '2024-01-01', DATE '2024-01-10')",
            {},
            [(9,)],
        ),
        (
            "v6_sf_substr_zero",
            "snowflake",
            "SELECT SUBSTR('abcd', 0, 2)",
            {},
            [("ab",)],
        ),
        (
            "v6_sf_split_part_zero",
            "snowflake",
            "SELECT SPLIT_PART('a,b', ',', 0)",
            {},
            [("a",)],
        ),
        (
            "v6_sf_split_part_dynamic",
            "snowflake",
            "SELECT SPLIT_PART('a,b', ',', part_index) FROM part_rows ORDER BY part_index",
            {},
            [("a",), ("b",)],
        ),
        (
            "v7_tsql_like_escaped_ok",
            "tsql",
            "SELECT 'x_y' LIKE 'x!_y' ESCAPE '!'",
            {},
            [(True,)],
        ),
        (
            "v8_dbx_date_trunc_mm",
            "databricks",
            "SELECT DATE_TRUNC('MM', TIMESTAMP '2024-05-19 10:20:30')",
            {},
            [(dt.datetime.fromisoformat("2024-05-01T00:00:00"),)],
        ),
        (
            "v8_tsql_dateadd_week",
            "tsql",
            "SELECT DATEADD(week, 1, '2024-01-01')",
            {},
            [(dt.datetime.fromisoformat("2024-01-08T00:00:00"),)],
        ),
        ("v9_dbx_lpad_two_arg", "databricks", "SELECT LPAD('a', 3)", {}, [("  a",)]),
        ("v9_dbx_rpad_two_arg", "databricks", "SELECT RPAD('a', 3)", {}, [("a  ",)]),
        (
            "v10_core_builtins_string",
            "tsql",
            "SELECT UPPER('ab'), LOWER('AB'), LEFT('abcd', 2), RIGHT('abcd', 2), REPLACE('aba', 'a', 'z')",
            {},
            [("AB", "ab", "ab", "cd", "zbz")],
        ),
        (
            "v10_core_builtins_math",
            "tsql",
            "SELECT ABS(-3), CEILING(1.2), FLOOR(1.8), ROUND(1.56, 1)",
            {},
            [(3, Decimal(2), Decimal(1), Decimal("1.6"))],
        ),
        (
            "v10_core_builtins_agg",
            "tsql",
            "SELECT COUNT(a), SUM(a), MIN(a), MAX(a) FROM ft1",
            {},
            [(3, 6, 1, 3)],
        ),
        (
            "m1_base_table_typed_div",
            "tsql",
            "SELECT a / 2 FROM nums",
            {"a": "INT"},
            [(2,)],
        ),
        (
            "m1_derived_qualified_decimal_div",
            "tsql",
            "SELECT q.a / 2 FROM (SELECT a * 1.0 AS a FROM nums) q",
            {"a": "INT"},
            [(Decimal("2.5"),)],
        ),
        (
            "m1_derived_unqualified_decimal_div",
            "tsql",
            "SELECT a / 2 FROM (SELECT a * 1.0 AS a FROM nums) q",
            {"a": "INT"},
            [(Decimal("2.5"),)],
        ),
    ]

    for (
        case_id,
        source_dialect,
        source_sql,
        column_types,
        expected_rows,
    ) in duckdb_execution_cases:
        request_payload: dict[str, object] = {
            "id": case_id,
            "mode": "stmt",
            "source_lang": source_dialect,
            "target_dialect": "duckdb",
            "text": source_sql,
        }
        if column_types:
            request_payload["column_types"] = column_types
        response = evaluator.evaluate(request_payload)
        assert response["status"] == "compiled", f"{case_id} failed: {response}"
        actual_rows = connection.execute(response["sql"]).fetchall()
        assert actual_rows == expected_rows, (
            f"{case_id} mismatch: sql={response['sql']!r} actual={actual_rows!r} expected={expected_rows!r}"
        )

    fail_closed_cases: list[tuple[str, str, str, str, dict[str, str], str]] = [
        (
            "v2_sf_varchar3_overflow",
            "snowflake",
            "duckdb",
            "SELECT CAST('abcdef' AS VARCHAR(3))",
            {},
            "unsupported_construct",
        ),
        (
            "v1_untyped_cast_int",
            "tsql",
            "duckdb",
            "SELECT CAST(val AS INT) FROM float_rows",
            {},
            "operator_ambiguous",
        ),
        (
            "v4_dbx_dynamic_replacement",
            "databricks",
            "duckdb",
            "SELECT REGEXP_REPLACE('axbxc', '(x)', pattern_text) FROM pattern_rows",
            {},
            "unsupported_construct",
        ),
        (
            "v4_duck_to_dbx_first_only",
            "duckdb",
            "databricks",
            "SELECT REGEXP_REPLACE('axbxc', 'x', '-')",
            {},
            "function_unsupported",
        ),
        (
            "v5_tsql_avg_window_untyped",
            "tsql",
            "duckdb",
            "SELECT AVG(a) OVER () FROM avg_pos",
            {},
            "operator_ambiguous",
        ),
        (
            "v6_duck_to_sf_greatest",
            "duckdb",
            "snowflake",
            "SELECT GREATEST(1, NULL)",
            {},
            "function_unsupported",
        ),
        (
            "w2_dbx_to_sf_greatest",
            "databricks",
            "snowflake",
            "SELECT GREATEST(1, NULL)",
            {},
            "function_unsupported",
        ),
        (
            "w4_dbx_to_sf_concat_ws",
            "databricks",
            "snowflake",
            "SELECT CONCAT_WS('-', 'a', NULL)",
            {},
            "function_unsupported",
        ),
        (
            "m2_duck_to_tsql_like_brackets",
            "duckdb",
            "tsql",
            "SELECT 'a' LIKE '[a]'",
            {},
            "unsupported_construct",
        ),
        (
            "v7_tsql_like_brackets",
            "tsql",
            "duckdb",
            "SELECT 'x_y' LIKE 'x[_]y'",
            {},
            "unsupported_construct",
        ),
        (
            "v7_tsql_like_dynamic",
            "tsql",
            "duckdb",
            "SELECT 'x_y' LIKE pattern_text FROM pattern_rows",
            {},
            "unsupported_construct",
        ),
        (
            "v8_tsql_datediff_week",
            "tsql",
            "duckdb",
            "SELECT DATEDIFF(week, '2024-01-06', '2024-01-07')",
            {},
            "unsupported_construct",
        ),
        (
            "v8_tsql_datepart_week",
            "tsql",
            "duckdb",
            "SELECT DATEPART(week, DATE '2024-01-07')",
            {},
            "unsupported_construct",
        ),
        (
            "v8_dbx_date_trunc_invalid",
            "databricks",
            "duckdb",
            "SELECT DATE_TRUNC('bogus', TIMESTAMP '2024-05-19 10:20:30')",
            {},
            "unsupported_construct",
        ),
        (
            "v9_count_distinct_multi",
            "databricks",
            "duckdb",
            "SELECT COUNT(DISTINCT a, b) FROM ft1",
            {},
            "arity_invalid",
        ),
        (
            "v9_tsql_round_three_arg",
            "tsql",
            "duckdb",
            "SELECT ROUND(1.56, 1, 1)",
            {},
            "arity_invalid",
        ),
        (
            "v9_tsql_getdate_plus_int",
            "tsql",
            "duckdb",
            "SELECT GETDATE() + 1",
            {},
            "operator_ambiguous",
        ),
        (
            "v9_duck_asof_left_join_unaliased",
            "duckdb",
            "duckdb",
            "SELECT ft1.a FROM ft1 ASOF LEFT JOIN ft2 ON ft1.a = ft2.a",
            {},
            "unsupported_construct",
        ),
        (
            "v9_duck_asof_left_join",
            "duckdb",
            "duckdb",
            "SELECT x.a FROM ft1 x ASOF LEFT JOIN ft2 y ON x.a = y.a",
            {},
            "unsupported_construct",
        ),
        (
            "v10_upper_two_args",
            "tsql",
            "duckdb",
            "SELECT UPPER('a', 'b')",
            {},
            "arity_invalid",
        ),
        (
            "m1_derived_qualified_column_types",
            "tsql",
            "duckdb",
            "SELECT q.a / 2 FROM (SELECT b AS a FROM nums) q",
            {"a": "INT"},
            "operator_ambiguous",
        ),
        (
            "m1_derived_unqualified_column_types",
            "tsql",
            "duckdb",
            "SELECT a / 2 FROM (SELECT b AS a FROM nums) q",
            {"a": "INT"},
            "operator_ambiguous",
        ),
    ]

    for (
        case_id,
        source_dialect,
        target_dialect,
        source_sql,
        column_types,
        expected_reason,
    ) in fail_closed_cases:
        request_payload = {
            "id": case_id,
            "mode": "stmt",
            "source_lang": source_dialect,
            "target_dialect": target_dialect,
            "text": source_sql,
        }
        if target_dialect not in EXTRACTED_ETL_TARGETS:
            request_payload["allow_unverified_target"] = True
        if column_types:
            request_payload["column_types"] = column_types
        response = evaluator.evaluate(request_payload)
        assert response["status"] == "failed_closed", (
            f"{case_id} did not fail closed: {response}"
        )
        assert response["reason_code"] == expected_reason, (
            f"{case_id} wrong reason: {response}"
        )

    duckdb_to_databricks_cast = evaluator.evaluate(
        {
            "id": "v1_duck_to_dbx_round",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "databricks",
            "text": "SELECT CAST(2.7 AS INT)",
        }
    )
    assert duckdb_to_databricks_cast["status"] == "compiled"
    assert "ROUND(2.7, 0)" in duckdb_to_databricks_cast["sql"]

    snowflake_to_databricks_cast = evaluator.evaluate(
        {
            "id": "w1_sf_to_dbx_round",
            "mode": "stmt",
            "source_lang": "snowflake",
            "target_dialect": "databricks",
            "text": "SELECT CAST(2.7 AS INT)",
        }
    )
    assert snowflake_to_databricks_cast["status"] == "compiled"
    assert "ROUND(2.7, 0)" in snowflake_to_databricks_cast["sql"]

    tsql_to_snowflake_cast = evaluator.evaluate(
        {
            "id": "w1_tsql_to_sf_trunc",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "snowflake",
            "text": "SELECT CAST(2.7 AS INT)",
        }
    )
    assert tsql_to_snowflake_cast["status"] == "compiled"
    assert "TRUNC(2.7)" in tsql_to_snowflake_cast["sql"]

    databricks_to_snowflake_backref = evaluator.evaluate(
        {
            "id": "w5_dbx_to_sf_backref",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "snowflake",
            "text": "SELECT REGEXP_REPLACE('axb', '(x)', '[$1]')",
        }
    )
    assert databricks_to_snowflake_backref["status"] == "compiled"
    assert r"'[\\1]'" in databricks_to_snowflake_backref["sql"]

    cli_column_types_run = subprocess.run(
        [
            str(BINARY_PATH),
            "transpile",
            "--from",
            "tsql",
            "--to",
            "duckdb",
            "--column-types",
            '{"val": "DOUBLE"}',
            "SELECT CAST(val AS INT) FROM float_rows",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_column_types_run.returncode == 0, cli_column_types_run.stdout
    assert "TRUNC(val)" in cli_column_types_run.stdout

    cli_missing_column_types_run = subprocess.run(
        [
            str(BINARY_PATH),
            "transpile",
            "--from",
            "tsql",
            "--to",
            "duckdb",
            "--column-types",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_missing_column_types_run.returncode == 1
    assert (
        "missing JSON argument for --column-types"
        in cli_missing_column_types_run.stdout
    )

    tsql_to_databricks_concat = evaluator.evaluate(
        {
            "id": "v3_tsql_to_dbx_concat",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "databricks",
            "text": "SELECT CONCAT('a', NULL), CONCAT(a, b) FROM ft1",
        }
    )
    assert tsql_to_databricks_concat["status"] == "compiled"
    assert "CONCAT('a', '')" in tsql_to_databricks_concat["sql"]
    assert "COALESCE(" in tsql_to_databricks_concat["sql"]

    databricks_to_tsql_concat = evaluator.evaluate(
        {
            "id": "v3_dbx_to_tsql_concat",
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": "tsql",
            "allow_unverified_target": True,
            "text": "SELECT CONCAT(a, b) FROM ft1",
        }
    )
    assert databricks_to_tsql_concat["status"] == "compiled"
    assert "CASE WHEN" in databricks_to_tsql_concat["sql"]
    assert "IS NULL" in databricks_to_tsql_concat["sql"]


def _generate_random_duckdb_query(
    random_generator: random.Random,
) -> tuple[str, bool]:
    """Generates a deterministic random valid DuckDB query covering expressions, joins, CTEs, and set ops.

    Args:
        random_generator: Seeded random generator.
    """
    tables = ("ft1", "ft2")
    int_columns = ("a", "b")

    def random_int_expression(depth: int) -> str:
        """Builds a bounded random integer expression tree.

        Args:
            depth: Maximum remaining expression nesting depth.
        """
        if depth <= 0 or random_generator.random() < 0.45:
            choice = random_generator.randrange(4)
            if choice == 0:
                return random_generator.choice(int_columns)
            if choice == 1:
                return str(random_generator.randint(-3, 5))
            if choice == 2:
                return f"COALESCE({random_generator.choice(int_columns)}, {random_generator.randint(0, 3)})"
            return (
                f"CASE WHEN {random_generator.choice(int_columns)} > {random_generator.randint(-1, 2)} "
                f"THEN {random_generator.randint(1, 4)} ELSE {random_generator.randint(-2, 1)} END"
            )

        operator = random_generator.choice(["+", "-", "*"])
        left_part = random_int_expression(depth - 1)
        right_part = random_int_expression(depth - 1)
        if random_generator.random() < 0.35:
            return f"({left_part} {operator} {right_part})"
        return f"{left_part} {operator} {right_part}"

    def random_select_arm(allow_order_limit: bool) -> str:
        """Builds one SELECT arm for set operations or nested sorting.

        Args:
            allow_order_limit: Whether to optionally wrap the arm with ORDER BY and LIMIT.
        """
        table_name = random_generator.choice(tables)
        distinct_keyword = "DISTINCT " if random_generator.random() < 0.25 else ""
        expression_sql = random_int_expression(1)
        where_clause = ""
        if random_generator.random() < 0.5:
            where_clause = f" WHERE {random_generator.choice(int_columns)} >= {random_generator.randint(-2, 2)}"
        base_query = f"SELECT {distinct_keyword}{expression_sql} AS k FROM {table_name}{where_clause}"
        if allow_order_limit and random_generator.random() < 0.15:
            cte_name = random_generator.choice(["c1", "c2"])
            return f"(WITH {cte_name} AS ({base_query}) SELECT k FROM {cte_name})"
        if allow_order_limit and random_generator.random() < 0.45:
            direction = random_generator.choice(["ASC", "DESC"])
            limit_count = random_generator.randint(1, 3)
            return f"({base_query} ORDER BY k {direction} LIMIT {limit_count})"
        return base_query

    family = random_generator.randrange(8)
    if family == 0:
        arm_count = random_generator.choice([2, 3])
        arms = [random_select_arm(allow_order_limit=True) for _ in range(arm_count)]
        set_operators = ["UNION", "UNION ALL", "INTERSECT", "EXCEPT"]
        if arm_count == 2:
            query = f"{arms[0]} {random_generator.choice(set_operators)} {arms[1]}"
        else:
            first_operator = random_generator.choice(set_operators)
            second_operator = random_generator.choice(set_operators)
            grouping = random_generator.randrange(3)
            if grouping == 0:
                query = (
                    f"{arms[0]} {first_operator} {arms[1]} {second_operator} {arms[2]}"
                )
            elif grouping == 1:
                query = f"({arms[0]} {first_operator} {arms[1]}) {second_operator} {arms[2]}"
            else:
                query = f"{arms[0]} {first_operator} ({arms[1]} {second_operator} {arms[2]})"
        if random_generator.random() < 0.65:
            direction = random_generator.choice(["ASC", "DESC"])
            nulls_clause = random_generator.choice(["", " NULLS FIRST", " NULLS LAST"])
            limit_clause = (
                f" LIMIT {random_generator.randint(1, 4)}"
                if random_generator.random() < 0.6
                else ""
            )
            return f"{query} ORDER BY k {direction}{nulls_clause}{limit_clause}", True
        return query, False

    if family == 1:
        join_kind = random_generator.choice(["JOIN", "INNER JOIN", "LEFT JOIN"])
        alias_x = random_generator.choice(["x", "AS x"])
        alias_y = random_generator.choice(["y", "AS y"])
        expression_sql = (
            random_int_expression(1).replace("a", "x.a").replace("b", "y.b")
        )
        return (
            f"SELECT x.a AS ka, {expression_sql} AS kb FROM ft1 {alias_x} {join_kind} ft2 {alias_y} ON x.a = y.a",
            False,
        )

    if family == 2:
        aggregate_sql = random_generator.choice(
            ["COUNT(DISTINCT a)", "COUNT(a)", "SUM(a)", "MIN(b)", "MAX(b)"]
        )
        return (
            f"SELECT {aggregate_sql} AS agg_val FROM {random_generator.choice(tables)} GROUP BY b",
            False,
        )

    if family == 3:
        inner_table = random_generator.choice(tables)
        cte_query = (
            f"WITH base AS (SELECT a, b FROM {inner_table} WHERE a IS NOT NULL) "
            "SELECT a, b + 1 AS b1 FROM base WHERE a IN (SELECT a FROM ft2)"
        )
        return cte_query, False

    if family == 4:
        exists_query = (
            f"SELECT sub.a, sub.b FROM (SELECT a, b FROM {random_generator.choice(tables)} WHERE b > -3) sub "
            "WHERE EXISTS (SELECT 1 FROM ft2 r WHERE r.a = sub.a)"
        )
        return exists_query, False

    if family == 5:
        semi_kind = random_generator.choice(["SEMI JOIN", "ANTI JOIN"])
        return (
            f"SELECT x.a, x.b FROM ft1 x {semi_kind} ft2 y ON x.a = y.a",
            False,
        )

    if family == 6:
        inner_dir = random_generator.choice(["ASC", "DESC"])
        outer_dir = random_generator.choice(["ASC", "DESC"])
        inner_limit = random_generator.randint(2, 5)
        outer_limit = random_generator.randint(1, 3)
        table_name = random_generator.choice(tables)
        nested_query = (
            f"(SELECT a AS k FROM {table_name} WHERE a IS NOT NULL "
            f"ORDER BY k {inner_dir} LIMIT {inner_limit}) "
            f"ORDER BY k {outer_dir} LIMIT {outer_limit}"
        )
        return nested_query, True

    expression_sql = random_int_expression(2)
    return (
        f"SELECT CAST({expression_sql} AS BIGINT) AS v, CAST(a AS DECIMAL) AS d FROM {random_generator.choice(tables)}",
        False,
    )


def test_duckdb_differential_fuzz_2500_queries(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Runs 2,500 seeded random DuckDB queries including set ops and asserts zero result mismatches.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute("CREATE TABLE ft1 (a INT, b INT)")
    connection.execute(
        "INSERT INTO ft1 VALUES (1, 10), (2, 20), (2, NULL), (NULL, 5), (-1, 0), (3, 10)"
    )
    connection.execute("CREATE TABLE ft2 (a INT, b INT)")
    connection.execute(
        "INSERT INTO ft2 VALUES (1, 10), (2, 30), (4, -2), (NULL, NULL), (3, 10)"
    )

    random_generator = random.Random(20261228)
    total_queries = 2500

    for index in range(total_queries):
        source_sql, is_ordered = _generate_random_duckdb_query(random_generator)
        response = evaluator.evaluate(
            {
                "id": f"fuzz_{index}",
                "mode": "stmt",
                "source_lang": "duckdb",
                "target_dialect": "duckdb",
                "text": source_sql,
            }
        )
        assert response["status"] == "compiled", (
            f"fuzz query {index} failed closed: {source_sql!r} -> {response}"
        )

        expected_rows = connection.execute(source_sql).fetchall()
        actual_rows = connection.execute(response["sql"]).fetchall()

        if is_ordered:
            assert actual_rows == expected_rows, (
                f"ordered fuzz mismatch at {index}: src={source_sql!r} emitted={response['sql']!r}"
            )
        else:
            assert sorted(actual_rows, key=_row_sort_key) == sorted(
                expected_rows, key=_row_sort_key
            ), (
                f"unordered fuzz mismatch at {index}: src={source_sql!r} emitted={response['sql']!r}"
            )


def _case_expression(
    branches: list[tuple[exp.Expr, exp.Expr]], default: exp.Expr | None
) -> exp.Case:
    """Builds a searched CASE expression from condition and result pairs.

    Args:
        branches: Condition and result expressions in evaluation order.
        default: Optional ELSE expression.
    """
    return exp.Case(
        ifs=[exp.If(this=condition, true=result) for condition, result in branches],
        default=default,
    )


def _canonical_data_type(data_type: exp.DataType, dialect: str) -> exp.DataType:
    """Folds type synonyms and temporal precision into one spelling.

    Args:
        data_type: Parsed sqlglot data type.
        dialect: Dialect name recognized by sqlglot.
    """
    type_name = data_type.this
    parameters = data_type.expressions

    if type_name in SQLGLOT_NAIVE_TIMESTAMP_TYPES:
        type_name = exp.DType.TIMESTAMP
    if type_name == exp.DType.DATETIME and dialect in {"mysql", "snowflake"}:
        return exp.DataType(
            this=exp.DType.TIMESTAMP if dialect == "snowflake" else type_name
        )
    if (
        dialect == "bigquery"
        and isinstance(data_type.parent, (exp.Cast, exp.TryCast))
        and parameters
    ):
        if type_name == exp.DType.DECIMAL and len(parameters) in {1, 2}:
            precision = int(parameters[0].name)
            scale = int(parameters[1].name) if len(parameters) == 2 else 0
            if scale > 9 or precision > 29 + scale:
                type_name = exp.DType.BIGDECIMAL
            parameters = []
        elif type_name in {
            exp.DType.BIGDECIMAL,
            exp.DType.BINARY,
            exp.DType.CHAR,
            exp.DType.TEXT,
            exp.DType.VARBINARY,
            exp.DType.VARCHAR,
        }:
            parameters = []
    if type_name == exp.DType.TEXT or (
        type_name == exp.DType.NVARCHAR and dialect != "tsql"
    ):
        type_name = exp.DType.VARCHAR
    if type_name == exp.DType.BINARY and dialect == "redshift":
        type_name = exp.DType.VARBINARY
    if type_name in SNOWFLAKE_INTEGER_TYPES and dialect == "snowflake":
        type_name = exp.DType.INT
    if type_name == exp.DType.DECIMAL and len(parameters) == 1:
        parameters = [*parameters, exp.DataTypeParam(this=exp.Literal.number(0))]
    if type_name in {exp.DType.FLOAT, exp.DType.DOUBLE} and parameters:
        is_single = int(parameters[0].name) <= 24
        return exp.DataType(this=exp.DType.FLOAT if is_single else exp.DType.DOUBLE)
    if type_name == exp.DType.CHAR and not parameters and dialect in {
        "redshift",
        "postgres",
    }:
        parameters = [exp.DataTypeParam(this=exp.Literal.number(1))]
    if type_name == exp.DType.VARCHAR and dialect == "duckdb":
        parameters = []

    is_unbounded = len(parameters) == 1 and parameters[0].name.upper() == "MAX"
    if is_unbounded and dialect == "redshift":
        parameters = []
    if (
        dialect == "tsql"
        and not parameters
        and type_name in TSQL_DEFAULT_CAST_WIDTH_TYPES
    ):
        parameters = [exp.DataTypeParam(this=exp.Literal.number(30))]
    return exp.DataType(
        this=type_name, expressions=[parameter.copy() for parameter in parameters]
    )


def _nest_outer_comma_groups(select: exp.Select, dialect: str) -> None:
    """Nests comma groups that hold RIGHT, FULL, or NATURAL joins, as the SQL standard binds them.

    Args:
        select: Parsed SELECT that is changed in place.
        dialect: Dialect name recognized by sqlglot.
    """
    joins = select.args.get("joins") or []
    if dialect in SQLGLOT_EQUAL_COMMA_PRECEDENCE:
        return

    grouped: list[exp.Join] = []
    for join in joins:
        opens_group = not any(
            join.args.get(key) for key in ("kind", "side", "method", "on", "using")
        )
        if opens_group or not grouped:
            grouped.append(join)
            continue

        members = grouped[-1].args.setdefault("group_members", [])
        members.append(join)

    flattened: list[exp.Join] = []
    for join in grouped:
        members = join.args.pop("group_members", [])
        keeps_group_rows = any(
            member.args.get("side") in {"RIGHT", "FULL"}
            or member.args.get("method") == "NATURAL"
            for member in members
        )
        if not (keeps_group_rows and not join.args.get("kind") and not join.side):
            flattened.extend([join, *members])
            continue

        head = join.this
        head.set("joins", [member.copy() for member in members])
        join.set("this", exp.Subquery(this=head.copy()))
        flattened.append(join)
    select.set("joins", flattened)


def _literal_text(node: exp.Expr) -> str | None:
    """Reads the constant text of a string literal or a CHR call.

    Args:
        node: Parsed sqlglot node.
    """
    if isinstance(node, exp.Literal) and node.is_string:
        return node.this
    if isinstance(node, exp.Chr) and len(node.expressions) == 1:
        code = node.expressions[0]
        if isinstance(code, exp.Literal) and not code.is_string:
            return chr(int(code.this))
    return None


def _fold_control_characters(node: exp.Expr) -> exp.Expr:
    """Folds a concatenation of literals and CHR calls into one literal.

    Args:
        node: Parsed sqlglot node.
    """
    if not isinstance(node, (exp.Add, exp.DPipe)):
        return node
    left, right = _literal_text(node.this), _literal_text(node.expression)
    has_chr = any(
        isinstance(operand, exp.Chr) or operand.meta.get("folds_chr")
        for operand in (node.this, node.expression)
    )
    if left is None or right is None or not has_chr:
        return node
    folded = exp.Literal.string(left + right)
    folded.meta["folds_chr"] = True
    return folded


def _canonical_interval_sum(node: exp.Expr) -> exp.Expr:
    """Reads the DuckDB interval product as the DATEADD call it implements.

    Args:
        node: Parsed sqlglot node.
    """
    product = node.expression
    if not isinstance(node, exp.Add) or not isinstance(product, exp.Mul):
        return node
    amount, interval = product.this, product.expression
    if not isinstance(amount, exp.Cast) or not isinstance(interval, exp.Interval):
        return node

    base = node.this
    if isinstance(base, exp.Cast) and isinstance(base.this, exp.Literal):
        base = base.this
    return exp.DateAdd(
        this=base, expression=amount.this, unit=exp.Var(this=interval.unit.name.upper())
    )


def _canonical_interval(interval: exp.Interval) -> exp.Interval:
    """Folds plural, abbreviated and omitted interval units into one unit name.

    PostgreSQL, Redshift, Snowflake and DuckDB read text without a unit as seconds.

    Args:
        interval: Parsed interval whose children are already canonical.
    """
    unit = interval.args.get("unit")
    unit_name = unit.name.upper() if unit else "SECOND"
    singular = INTERVAL_UNIT_SPELLINGS.get(unit_name, unit_name.removesuffix("S"))
    canonical = interval.copy()
    canonical.set("unit", exp.Var(this=singular))
    return canonical


def _lower_tsql_qualify(select: exp.Select) -> exp.Select:
    """Moves a QUALIFY predicate into the outer filter that T-SQL needs.

    Args:
        select: Parsed SELECT with a QUALIFY clause.
    """
    condition = select.args["qualify"].this
    order = select.args.get("order")
    inner = select.copy()
    inner.set("qualify", None)
    inner.set("order", None)

    outer = exp.select("*").from_(exp.Subquery(this=inner)).where(condition.copy())
    outer.set("order", order.copy() if order else None)
    return outer


def _canonical_node(node: exp.Expr, dialect: str) -> exp.Expr:
    """Rewrites one sqlglot node into the spelling shared by both compilers.

    Args:
        node: Parsed sqlglot node whose children are already canonical.
        dialect: Dialect name recognized by sqlglot.
    """
    if isinstance(node, exp.Paren):
        return node.this
    if isinstance(node, exp.Identifier):
        return exp.Identifier(this=node.this, quoted=False)
    if isinstance(node, exp.DataType):
        return _canonical_data_type(node, dialect)
    if isinstance(node, exp.National):
        return exp.Literal.string(node.name)
    if isinstance(node, exp.RawString):
        return exp.Literal.string(node.this)
    if isinstance(node, exp.Extract):
        unit = node.this.name.upper()
        if dialect in {"trino", "presto", "athena"} and unit == "DOW":
            unit = "DAY_OF_WEEK"
        if dialect == "snowflake" and unit == "EPOCH":
            unit = "EPOCH_SECOND"
        return exp.Extract(
            this=exp.Var(this=EXTRACT_UNITS.get(unit, unit)), expression=node.expression
        )
    if isinstance(node, exp.Literal) and not node.is_string and node.this.isdigit():
        return exp.Literal.number(int(node.this))
    if isinstance(node, exp.Convert) and not node.args.get("style"):
        cast_type = exp.TryCast if node.args.get("safe") else exp.Cast
        return cast_type(this=node.expression, to=node.this)
    if isinstance(node, exp.DateStrToDate) and isinstance(node.this, exp.Literal):
        return exp.Cast(this=node.this, to=exp.DataType(this=exp.DType.DATE))
    if isinstance(node, exp.Cast):
        return type(node)(this=node.this, to=node.args["to"])
    if isinstance(node, exp.Interval):
        return _canonical_interval(node)
    if isinstance(node, exp.Coalesce):
        return exp.Coalesce(this=node.this, expressions=node.expressions)
    if isinstance(node, exp.Nvl2):
        condition = exp.Not(this=exp.Is(this=node.this, expression=exp.Null()))
        return _case_expression(
            [(condition, node.args["true"])], node.args.get("false")
        )
    if isinstance(node, exp.If) and not isinstance(node.parent, exp.Case):
        return _case_expression(
            [(node.this, node.args["true"])], node.args.get("false")
        )
    if isinstance(node, exp.Trim) and node.args.get("position") == "BOTH":
        node.set("position", None)
    if isinstance(node, exp.Pad) and node.args.get("fill_pattern") is None:
        node.set("fill_pattern", exp.Literal.string(" "))
    if isinstance(node, exp.Ordered):
        node.set("desc", bool(node.args.get("desc")))
    if isinstance(node, exp.Anonymous) and node.name.upper() in {
        "GETDATE",
        "NOW",
    }:
        return exp.CurrentTimestamp()
    if (
        dialect == "clickhouse"
        and isinstance(node, exp.Anonymous)
        and node.name in CLICKHOUSE_CONVERSIONS
        and len(node.expressions) == 1
    ):
        return exp.Cast(
            this=node.expressions[0],
            to=exp.DataType(this=CLICKHOUSE_CONVERSIONS[node.name]),
        )
    if (
        dialect == "clickhouse"
        and isinstance(node, exp.Anonymous)
        and node.name.upper() == "MULTIIF"
        and len(node.expressions) >= 3
        and len(node.expressions) % 2 == 1
    ):
        branches = [
            (node.expressions[index], node.expressions[index + 1])
            for index in range(0, len(node.expressions) - 1, 2)
        ]
        return _case_expression(branches, node.expressions[-1])
    if isinstance(node, exp.Anonymous) and node.name.upper() == "DATEADD":
        unit, amount, base = node.expressions
        return exp.DateAdd(
            this=base, expression=amount, unit=exp.Var(this=unit.name.upper())
        )
    if isinstance(node, exp.Fetch):
        options = node.args.get("limit_options")
        changes_count = options is not None and any(
            options.args.get(key) for key in ("percent", "with_ties")
        )
        if not changes_count:
            count = node.args.get("count") or exp.Literal.number(1)
            return exp.Limit(expression=count)
    if isinstance(node, (exp.Add, exp.DPipe)):
        return _fold_control_characters(_canonical_interval_sum(node))
    if isinstance(node, exp.Join):
        if node.kind in {"INNER", "OUTER"}:
            node.set("kind", None)
        if node.kind in {"SEMI", "ANTI"}:
            node.set("side", None)
        if not any(
            node.args.get(key) for key in ("kind", "side", "method", "on", "using")
        ):
            node.set("kind", "CROSS")
    if isinstance(node, exp.ColumnDef) and node.args.get("constraints"):
        node.set(
            "constraints",
            sorted(
                node.args["constraints"],
                key=lambda constraint: (
                    type(constraint.kind).__name__,
                    constraint.sql(),
                ),
            ),
        )
    if (
        isinstance(node, exp.Properties)
        and isinstance(node.parent, exp.Create)
        and node.parent.args.get("kind") == "FUNCTION"
    ):
        node.set(
            "expressions",
            sorted(node.expressions, key=lambda prop: (type(prop).__name__, prop.sql())),
        )
    return node


def _unwrap_subquery(node: exp.Expr) -> exp.Expr:
    """Drops generated aliases and the wrappers around set operands.

    Args:
        node: Parsed sqlglot node whose children are already canonical.
    """
    if isinstance(node, (exp.Subquery, exp.Values)) and (
        node.alias.lower() in GENERATED_SUBQUERY_ALIASES
    ):
        node.set("alias", None)
    if not isinstance(node, exp.Subquery):
        return node

    is_bare = not any(value for key, value in node.args.items() if key != "this")
    if is_bare and isinstance(node.this, exp.Values):
        return node.this
    if is_bare and isinstance(
        node.parent,
        (exp.SetOperation, exp.Create, exp.Insert, exp.Subquery, type(None)),
    ):
        return node.this
    return node


def _unwrap_set_operand(node: exp.Expr) -> exp.Expr:
    """Replaces a generated SELECT * wrapper with the query it wraps.

    Args:
        node: Parsed sqlglot node whose children are already canonical.
    """
    if not isinstance(node, exp.Select) or not isinstance(
        node.parent, exp.SetOperation
    ):
        return node
    clauses = {key for key, value in node.args.items() if value}
    source = node.args.get("from_")
    if clauses != {"expressions", "from_"} or not node.is_star:
        return node
    if isinstance(source.this, exp.Subquery) and source.this.alias == "_u":
        return source.this.this
    return node


def _canonical_ast(statement: exp.Expr, dialect: str) -> exp.Expr:
    """Reduces a statement to a form in which only semantic differences remain.

    Args:
        statement: Parsed sqlglot statement.
        dialect: Dialect name recognized by sqlglot.
    """
    canonical = normalize_identifiers(statement.copy(), dialect=dialect)
    for select in list(canonical.find_all(exp.Select)):
        _nest_outer_comma_groups(select, dialect)
        if dialect != "tsql" or not select.args.get("qualify"):
            continue
        lowered = _lower_tsql_qualify(select)
        if select is canonical:
            canonical = lowered
        else:
            select.replace(lowered)

    canonical = canonical.transform(_unwrap_set_operand, copy=False)
    nodes = list(canonical.walk(bfs=True))
    for node in reversed(nodes):
        node.pop_comments()
        node.type = None
        replacement = _unwrap_subquery(_canonical_node(node, dialect))
        if replacement is node:
            continue
        if node is canonical:
            canonical = replacement
        else:
            node.replace(replacement)
    return canonical


def _evaluate_batch(payloads: list[dict[str, object]]) -> list[BatchResponse]:
    """Sends all requests to one batch-eval process and checks every response.

    Args:
        payloads: Request fields without identifiers.
    """
    request_lines = [
        json.dumps({"id": str(index), **payload})
        for index, payload in enumerate(payloads)
    ]
    completed = subprocess.run(
        [str(BINARY_PATH), "batch-eval", "--jsonl"],
        input="\n".join(request_lines) + "\n",
        capture_output=True,
        check=True,
        text=True,
    )
    responses: list[BatchResponse] = [
        json.loads(line) for line in completed.stdout.split("\n") if line
    ]
    assert len(responses) == len(payloads)
    for index, response in enumerate(responses):
        _assert_valid_structured_response(response, str(index))
    return responses


def _statement_payload(
    text: str, source_dialect: str, target_dialect: str
) -> dict[str, object]:
    """Builds the request fields for one SQL compilation.

    Args:
        text: Source SQL.
        source_dialect: Source dialect name.
        target_dialect: Target dialect name.
    """
    payload: dict[str, object] = {
        "mode": "stmt",
        "source_lang": source_dialect,
        "target_dialect": target_dialect,
        "text": text,
    }
    if target_dialect not in EXTRACTED_ETL_TARGETS:
        payload["allow_unverified_target"] = True
    return payload


def _parse_statements(sql: str, dialect: str) -> list[exp.Expr]:
    """Parses SQL and drops empty and comment-only statements.

    DuckDB text is read with `:name` placeholders spelled as `$name`.

    Args:
        sql: One or more SQL statements.
        dialect: Dialect name recognized by sqlglot, or db2.
    """
    read_dialect = "" if dialect == "db2" else dialect
    if dialect == "duckdb":
        sql = re.sub(r"(?<![:\w\[\])]):([A-Za-z_]\w*)", r"$\1", sql)
    return [
        statement
        for statement in sqlglot.parse(sql, read=read_dialect)
        if statement is not None and not isinstance(statement, exp.Semicolon)
    ]


def _assert_same_meaning(
    source_sql: str, emitted_sql: str, dialect: str, label: str
) -> None:
    """Compares source and emitted SQL after spelling differences are removed.

    Args:
        source_sql: SQL given to bloodglot.
        emitted_sql: SQL returned by bloodglot for the same dialect.
        dialect: Dialect name recognized by sqlglot, or db2.
        label: Corpus location shown on failure.
    """
    read_dialect = "" if dialect == "db2" else dialect
    source_statements = _parse_statements(source_sql, dialect)
    emitted_statements = _parse_statements(emitted_sql, dialect)
    assert len(emitted_statements) == len(source_statements), label

    for source, emitted in zip(source_statements, emitted_statements, strict=True):
        assert not isinstance(emitted, exp.Command), f"{label}: {emitted_sql}"
        if emitted.sql(dialect=read_dialect) == source.sql(dialect=read_dialect):
            continue
        source_ast = _canonical_ast(source, read_dialect)
        assert _canonical_ast(emitted, read_dialect) == source_ast, (
            f"{label} ({dialect}) changed meaning: "
            f"source={source_sql!r} emitted={emitted_sql!r}"
        )


def _called_names(sql: str) -> set[str]:
    """Collects the uppercase names that SQL text calls like functions or types.

    Args:
        sql: SQL text.
    """
    without_strings = re.sub(r"'(?:[^']|'')*'", "''", sql)
    return {
        name.upper() for name in re.findall(r"\b([A-Za-z_]\w*)\s*\(", without_strings)
    }


def _assert_native_names(
    source_sql: str, emitted_sql: str, dialect: str, label: str
) -> None:
    """Checks that a self round trip only introduces names known to the dialect.

    Args:
        source_sql: SQL given to bloodglot.
        emitted_sql: SQL returned by bloodglot for the same dialect.
        dialect: Bloodglot dialect name.
        label: Corpus location shown on failure.
    """
    source_words = set(re.findall(r"\w+", source_sql.upper()))
    allowed = SHARED_SELF_NAMES | SELF_NAMES_BY_DIALECT.get(dialect, frozenset())
    introduced = _called_names(emitted_sql) - source_words - allowed
    assert not introduced, f"{label} ({dialect}) introduced {introduced}: {emitted_sql}"


def _sql_file_dialect(sql_path: Path) -> tuple[str, str]:
    """Resolves the corpus source and the dialect of one SQL file.

    Args:
        sql_path: Path to a corpus SQL file.
    """
    parts = sql_path.relative_to(CORPUS_DIR / "sql").parts
    if parts[0] == "sqlfluff":
        return f"sqlfluff/{parts[1]}", SQLFLUFF_TO_BLOODGLOT_DIALECT[parts[1]]
    if parts[0] in {"sqlc", "clickhouse_examples", "hive_metastore", "ibis_schemas"}:
        return f"{parts[0]}/{parts[1]}", parts[1]
    if parts[0] in {"analysis_services_tsql", "fabric_samples"}:
        return parts[0], "tsql"
    if parts[0] == "redshift_utils":
        return parts[0], "redshift"
    if parts[0] == "bigquery_utils":
        return parts[0], "bigquery"
    if parts[0] == "spark_sql_tests":
        return parts[0], "spark"
    if parts[0] == "trino_sql_tests":
        return parts[0], "trino"
    if parts[0] == "duckdb_benchmarks":
        return parts[0], "duckdb"
    if parts[0] == "snowflake_quickstarts":
        return parts[0], "snowflake"
    if parts[0] == "datafusion_sqlparser":
        prefix = sql_path.stem.removeprefix("bench_").split("_")[0]
        return parts[0], SQL_FILE_PREFIX_DIALECTS.get(prefix, "duckdb")
    return parts[0], "duckdb"


def _sweep_sql_files() -> tuple[SweepCounts, SweepCounts]:
    """Compiles every SQL file to its own dialect and to DuckDB and counts successes."""
    cases: list[tuple[str, str, str, str]] = []
    for sql_path in sorted((CORPUS_DIR / "sql").rglob("*.sql")):
        source_name, dialect = _sql_file_dialect(sql_path)
        label = sql_path.relative_to(CORPUS_DIR / "sql").as_posix()
        text = sql_path.read_text(encoding="utf-8", errors="replace")
        cases.append((source_name, dialect, label, text))

    own_responses = _evaluate_batch(
        [_statement_payload(text, dialect, dialect) for _, dialect, _, text in cases]
    )
    duckdb_responses = _evaluate_batch(
        [_statement_payload(text, dialect, "duckdb") for _, dialect, _, text in cases]
    )

    total = Counter(source_name for source_name, _, _, _ in cases)
    compiled: Counter[str] = Counter()
    duckdb_compiled: Counter[str] = Counter()
    for case, own_response, duckdb_response in zip(
        cases, own_responses, duckdb_responses, strict=True
    ):
        source_name, dialect, label, raw_text = case
        text = raw_text.encode("utf-8").decode("utf-8-sig").strip()
        if duckdb_response["status"] == "compiled":
            duckdb_compiled[source_name] += 1
            for statement in _parse_statements(duckdb_response["sql"], "duckdb"):
                assert not isinstance(statement, exp.Command), label
        if own_response["status"] != "compiled":
            continue

        compiled[source_name] += 1
        _assert_native_names(text, own_response["sql"], dialect, label)
        if label not in SQLGLOT_REJECTED_FILES and label not in SQLGLOT_MISREAD_FILES:
            _assert_same_meaning(text, own_response["sql"], dialect, label)
    return SweepCounts(compiled, total), SweepCounts(duckdb_compiled, total)


def _read_sqlglot_pairs() -> list[dict[str, str]]:
    """Reads the harvested sqlglot pairs with version suffixes removed from dialects."""
    pairs_path = CORPUS_DIR / "sql" / "sqlglot" / "sql_pairs.jsonl"
    pairs = [
        json.loads(line)
        for line in pairs_path.read_text(encoding="utf-8").split("\n")
        if line
    ]
    for pair in pairs:
        for key in ("source_dialect", "target_dialect"):
            pair[key] = pair[key].split(",")[0]

    assert len(pairs) == 11_197
    named_dialects = {pair["source_dialect"] for pair in pairs}
    named_dialects.update(pair["target_dialect"] for pair in pairs)
    known_dialects = (
        set(SQLGLOT_TO_BLOODGLOT_DIALECT)
        | SQLGLOT_FRONTEND_DIALECTS
        | UNPORTED_SQLGLOT_DIALECTS
    )
    assert named_dialects <= known_dialects, named_dialects - known_dialects
    return pairs


@functools.cache
def _is_bare_expression(source_sql: str, dialect: str) -> bool:
    """Decides from the sqlglot tree whether SQL text is an expression and no statement.

    Args:
        source_sql: Source text of one sqlglot pair.
        dialect: Dialect name recognized by sqlglot.
    """
    try:
        statements = _parse_statements(source_sql, dialect)
    except sqlglot.errors.SqlglotError:
        return False
    return (
        len(statements) == 1
        and isinstance(statements[0], SQLGLOT_EXPRESSION_ROOTS)
        and not isinstance(statements[0], exp.Query)
    )


def _pair_payload(
    source_sql: str, source_dialect: str, target_dialect: str
) -> dict[str, object]:
    """Builds the request for one pair source in the mode that fits its text.

    Args:
        source_sql: Source text of one sqlglot pair.
        source_dialect: Source dialect name recognized by sqlglot.
        target_dialect: Target dialect name recognized by sqlglot.
    """
    is_expression = _is_bare_expression(source_sql, source_dialect)
    build_payload = _expression_payload if is_expression else _statement_payload
    return build_payload(
        source_sql,
        SQLGLOT_TO_BLOODGLOT_DIALECT[source_dialect],
        SQLGLOT_TO_BLOODGLOT_DIALECT[target_dialect],
    )


def _sweep_sqlglot_self(pairs: list[dict[str, str]]) -> SweepCounts:
    """Compiles every unique pair source to its own dialect and checks its meaning.

    A known defect must keep failing the check, so a fix removes its entry.

    Args:
        pairs: Harvested sqlglot pairs.
    """
    labels: dict[tuple[str, str], str] = {}
    for pair in pairs:
        if pair["source_dialect"] in SQLGLOT_TO_BLOODGLOT_DIALECT:
            key = (pair["source_dialect"], pair["source_sql"])
            labels.setdefault(key, f"{pair['upstream_file']}:{pair['upstream_line']}")

    responses = _evaluate_batch(
        [_pair_payload(source_sql, dialect, dialect) for dialect, source_sql in labels]
    )
    compiled: Counter[str] = Counter()
    seen_defects: set[tuple[str, str]] = set()
    for (key, label), response in zip(labels.items(), responses, strict=True):
        if response["status"] != "compiled":
            continue
        dialect, source_sql = key
        compiled[dialect] += 1
        try:
            _assert_native_names(
                source_sql,
                response["sql"],
                SQLGLOT_TO_BLOODGLOT_DIALECT[dialect],
                label,
            )
            if key not in SQLGLOT_MISREAD_PAIRS:
                _assert_same_meaning(source_sql, response["sql"], dialect, label)
        except (AssertionError, sqlglot.errors.ParseError):
            if key not in KNOWN_ROUND_TRIP_DEFECTS:
                raise
            seen_defects.add(key)

    fixed_defects = set(KNOWN_ROUND_TRIP_DEFECTS) - seen_defects
    assert not fixed_defects, f"remove fixed round trip defects: {fixed_defects}"
    return SweepCounts(compiled, Counter(dialect for dialect, _ in labels))


def _comparable_cell(value: object) -> str:
    """Reduces a DuckDB value to text that ignores numeric and temporal types.

    Args:
        value: Python value returned by DuckDB.
    """
    if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        value = dt.datetime.combine(value, dt.time())
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        number = Decimal(str(value))
        return format(number.normalize() + 0, "f") if number.is_finite() else str(value)
    return repr(value)


def _duckdb_rows(
    connection: duckdb.DuckDBPyConnection, sql: str, is_expression: bool
) -> list[list[str]] | None:
    """Runs table-free SQL on DuckDB and returns comparable rows, or None on an error.

    Args:
        connection: DuckDB connection without external access.
        sql: DuckDB query or expression.
        is_expression: Whether the text is an expression.
    """
    query = f"SELECT {sql}" if is_expression else sql
    try:
        rows = connection.execute(query).fetchall()
    except duckdb.Error:
        return None
    return [[_comparable_cell(value) for value in row] for row in rows]


def _compare_duckdb_values(
    cases: list[tuple[dict[str, str], str]],
) -> tuple[SweepCounts, dict[tuple[str, str], str]]:
    """Compares rows of bloodglot output and sqlglot output on DuckDB.

    Pairs are left out when the sqlglot output reads a table, fails, or returns other
    rows on a second run.

    Args:
        cases: Pairs that target DuckDB with the SQL that bloodglot emitted.
    """
    connection = duckdb.connect(config={"enable_external_access": "false"})
    connection.execute("SET python_enable_replacements = false")
    connection.execute("SET TimeZone = 'UTC'")

    equal: Counter[str] = Counter()
    compared: Counter[str] = Counter()
    mismatches: dict[tuple[str, str], str] = {}
    for pair, emitted_sql in cases:
        dialect, source_sql = pair["source_dialect"], pair["source_sql"]
        statements = _parse_statements(pair["target_sql"], "duckdb")
        if len(statements) != 1 or statements[0].find(exp.Table):
            continue
        is_expression = _is_bare_expression(source_sql, dialect)
        if not is_expression and not isinstance(statements[0], exp.Query):
            continue

        expected = _duckdb_rows(connection, pair["target_sql"], is_expression)
        actual = _duckdb_rows(connection, emitted_sql, is_expression)
        repeated = _duckdb_rows(connection, pair["target_sql"], is_expression)
        if expected is None or expected != repeated:
            continue

        if not statements[0].args.get("order"):
            expected = sorted(expected)
            actual = None if actual is None else sorted(actual)
        compared[dialect] += 1
        if actual == expected:
            equal[dialect] += 1
        else:
            mismatches[dialect, source_sql] = (
                f"{emitted_sql} returned {actual}, "
                f"{pair['target_sql']} returned {expected}"
            )
    connection.close()
    return SweepCounts(equal, compared), mismatches


def _sweep_sqlglot_cross(
    pairs: list[dict[str, str]],
) -> tuple[SweepCounts, SweepCounts]:
    """Compiles every unique pair to its target and compares table-free DuckDB rows.

    The mismatches must equal the known ones, so a fix removes its entry.

    Args:
        pairs: Harvested sqlglot pairs.
    """
    unique_pairs: dict[tuple[str, str, str], dict[str, str]] = {}
    for pair in pairs:
        key = (pair["source_dialect"], pair["target_dialect"], pair["source_sql"])
        source, target = map(SQLGLOT_TO_BLOODGLOT_DIALECT.get, key[:2])
        if source and target and source != target:
            unique_pairs.setdefault(key, pair)

    responses = _evaluate_batch(
        [
            _pair_payload(source_sql, source_dialect, target_dialect)
            for source_dialect, target_dialect, source_sql in unique_pairs
        ]
    )
    compiled: Counter[str] = Counter()
    duckdb_cases: list[tuple[dict[str, str], str]] = []
    for pair, response in zip(unique_pairs.values(), responses, strict=True):
        if response["status"] != "compiled":
            continue
        target_dialect = pair["target_dialect"]
        compiled[target_dialect] += 1
        for statement in _parse_statements(response["sql"], target_dialect):
            assert not isinstance(statement, exp.Command), response["sql"]
        if target_dialect == "duckdb":
            duckdb_cases.append((pair, response["sql"]))

    values, mismatches = _compare_duckdb_values(duckdb_cases)
    unknown = {
        key: detail
        for key, detail in mismatches.items()
        if key not in KNOWN_VALUE_MISMATCHES
    }
    assert not unknown, f"DuckDB rows differ from sqlglot: {unknown}"
    fixed = set(KNOWN_VALUE_MISMATCHES) - set(mismatches)
    assert not fixed, f"remove fixed value mismatches: {fixed}"
    total = Counter(target_dialect for _, target_dialect, _ in unique_pairs)
    return SweepCounts(compiled, total), values


def _read_tpc_queries(benchmark: str) -> list[str]:
    """Reads the source queries of one TPC fixture without the optimized outputs.

    Args:
        benchmark: Key of TPC_QUERY_COUNTS.
    """
    fixtures = CORPUS_DIR / "sql" / "sqlglot" / "fixtures" / "optimizer"
    text = (fixtures / benchmark / f"{benchmark}.sql").read_text(encoding="utf-8")
    lines = [line for line in text.split("\n") if not line.startswith(("#", "--"))]
    statements = [part.strip() for part in "\n".join(lines).split(";")]
    queries = [statement for statement in statements if statement][::2]
    assert len(queries) == TPC_QUERY_COUNTS[benchmark]
    return queries


def _sweep_tpc_queries() -> SweepCounts:
    """Compiles the TPC queries from DuckDB to seven targets and checks round trips."""
    compiled: Counter[str] = Counter()
    total: Counter[str] = Counter()
    for benchmark in TPC_QUERY_COUNTS:
        queries = _read_tpc_queries(benchmark)
        for target_dialect in EXTRACTED_ETL_TARGETS:
            name = f"{benchmark}/{target_dialect}"
            total[name] = len(queries)
            responses = _evaluate_batch(
                [
                    _statement_payload(query, "duckdb", target_dialect)
                    | {"column_types": TPC_DATE_COLUMN_TYPES}
                    for query in queries
                ]
            )
            for number, (query, response) in enumerate(
                zip(queries, responses, strict=True), start=1
            ):
                if response["status"] != "compiled":
                    continue
                compiled[name] += 1
                label = f"{benchmark} query {number}"
                for statement in _parse_statements(response["sql"], target_dialect):
                    assert not isinstance(statement, exp.Command), label
                if target_dialect == "duckdb":
                    _assert_native_names(query, response["sql"], "duckdb", label)
                    _assert_same_meaning(query, response["sql"], "duckdb", label)
    return SweepCounts(compiled, total)


def _expression_payload(
    text: str, source_language: str, target_dialect: str
) -> dict[str, object]:
    """Builds the request fields for one expression compilation.

    Args:
        text: Source expression.
        source_language: Expression frontend name.
        target_dialect: Target dialect name.
    """
    payload: dict[str, object] = {
        "mode": "expr",
        "source_lang": source_language,
        "target_dialect": target_dialect,
        "text": text,
    }
    if target_dialect not in EXTRACTED_ETL_TARGETS:
        payload["allow_unverified_target"] = True
    return payload


def _read_extracted_m_partitions() -> list[str]:
    """Reads all extracted Power Query M partition expressions from the Power BI corpus."""
    path = CORPUS_DIR / "extracted" / "powerbi_expressions.jsonl"
    return [
        record["expression"]
        for line in path.read_text(encoding="utf-8").split("\n")
        if line
        for record in (json.loads(line),)
        if record["language"] == "m"
    ]


def _sweep_powerquery() -> tuple[SweepCounts, Counter[str]]:
    """Compiles Power Query files, row expressions, and extracted M partitions in expr and stmt modes."""
    powerquery_paths = sorted((CORPUS_DIR / "powerbi" / "powerquery_m").rglob("*.pq"))
    assert len(powerquery_paths) == 459
    texts = [
        path.read_text(encoding="utf-8", errors="replace") for path in powerquery_paths
    ]
    row_expressions = [
        match.group(1).strip().rstrip(",").strip()
        for text in texts
        for match in re.finditer(
            r"Table\.(?:AddColumn|SelectRows)\([^,\n]+,\s*(?:\"[^\"]+\",\s*)?(each\s+[^\n]+)\)",
            text,
        )
    ]
    m_partitions = _read_extracted_m_partitions()
    assert len(m_partitions) == 441

    payloads = [
        *(_expression_payload(text, "m_query", "duckdb") for text in texts),
        *(_statement_payload(text, "m_query", "duckdb") for text in texts),
        *(_expression_payload(text, "m_query", "duckdb") for text in row_expressions),
        *(_statement_payload(text, "m_query", "duckdb") for text in m_partitions),
    ]
    kinds = (
        ["file (expr)"] * len(texts)
        + ["file (stmt)"] * len(texts)
        + ["row expression"] * len(row_expressions)
        + ["extracted partition (stmt)"] * len(m_partitions)
    )
    stmt_flags = (
        [False] * len(texts)
        + [True] * len(texts)
        + [False] * len(row_expressions)
        + [True] * len(m_partitions)
    )
    responses = _evaluate_batch(payloads)

    compiled: Counter[str] = Counter()
    staged: Counter[str] = Counter()
    for kind, is_stmt, response in zip(kinds, stmt_flags, responses, strict=True):
        if response["status"] == "needs_stage":
            assert response["stages"], response
            assert response["reason_code"] == "needs_lookup", response
            staged[kind] += 1
            continue
        if response["status"] != "compiled":
            continue
        compiled[kind] += 1
        if is_stmt:
            for parsed in _parse_statements(response["sql"], "duckdb"):
                assert not isinstance(parsed, exp.Command), response["sql"]
        else:
            parsed = sqlglot.parse_one(f"SELECT {response['sql']}", read="duckdb")
            assert not isinstance(parsed, exp.Command), response["sql"]
    return SweepCounts(compiled, Counter(kinds)), staged


def _read_extracted_records(language: str) -> list[dict[str, str]]:
    """Reads the extracted records that one frontend or dialect compiles.

    Args:
        language: Key of EXTRACTED_LANGUAGE_FILES.
    """
    path = CORPUS_DIR / "extracted" / EXTRACTED_LANGUAGE_FILES[language]
    records = [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").split("\n")
        if line
    ]
    if language == "dax":
        return [record for record in records if record["language"] == "dax"]
    if language == "sapopensql":
        return [record for record in records if record["kind"] in OPENSQL_KINDS]
    if language == "abap":
        return [record for record in records if record["kind"] not in OPENSQL_KINDS]
    return records


def _extracted_payload(
    record: dict[str, str], language: str, target_dialect: str
) -> dict[str, object]:
    """Builds the request fields for one extracted record.

    A conversion exit record names only the function, so it is compiled as a call.

    Args:
        record: Extracted corpus record.
        language: Key of EXTRACTED_LANGUAGE_FILES.
        target_dialect: Target dialect name.
    """
    if language == "sapopensql":
        return _statement_payload(record["expression"], language, target_dialect)
    if language != "abap":
        return _expression_payload(record["expression"], language, target_dialect)

    text = record.get("expression") or (
        f"CALL FUNCTION '{record['function_name']}' "
        "EXPORTING input = SOURCE_FIELDS-value IMPORTING output = RESULT"
    )
    if text.startswith("CALL FUNCTION") and not text.endswith("."):
        text = f"{text}."
    payload = _expression_payload(text, language, target_dialect)
    return {**payload, "column_types": {"RESULT": "CHAR(18)"}}


def _sweep_extracted_expressions() -> tuple[SweepCounts, Counter[str]]:
    """Compiles every extracted record to seven targets and counts compiled and staged SQL."""
    compiled: Counter[str] = Counter()
    staged: Counter[str] = Counter()
    total: Counter[str] = Counter()
    for language in EXTRACTED_LANGUAGE_FILES:
        records = _read_extracted_records(language)
        for target_dialect in EXTRACTED_ETL_TARGETS:
            total[f"{language}/{target_dialect}"] = len(records)
            responses = _evaluate_batch(
                [
                    _extracted_payload(record, language, target_dialect)
                    for record in records
                ]
            )
            for response in responses:
                if response["status"] == "failed_closed":
                    continue
                is_staged = response["status"] == "needs_stage"
                counts = staged if is_staged else compiled
                counts[f"{language}/{target_dialect}"] += 1
                assert bool(response["stages"]) is is_staged, response
                for parsed in _parse_statements(response["sql"], target_dialect):
                    assert not isinstance(parsed, exp.Command), response["sql"]
    return SweepCounts(compiled, total), staged


def _minimums_by_target(minimums: dict[str, int]) -> dict[str, int]:
    """Repeats each language minimum for every extraction target.

    Args:
        minimums: Lowest accepted count by language.
    """
    return {
        f"{language}/{target_dialect}": minimum
        for language, minimum in minimums.items()
        for target_dialect in EXTRACTED_ETL_TARGETS
    }


def _assert_ratchet(compiled: Counter[str], minimums: dict[str, int]) -> None:
    """Checks that every counted source still reaches its compiled minimum.

    Args:
        compiled: Observed compiled counts by source.
        minimums: Lowest accepted compiled count by source.
    """
    shortfalls = {
        name: (compiled[name], minimum)
        for name, minimum in minimums.items()
        if compiled[name] < minimum
    }
    assert not shortfalls, f"compiled counts fell below minimums: {shortfalls}"
    unlisted = {name for name, count in compiled.items() if count} - set(minimums)
    assert not unlisted, f"sources without a compiled minimum: {unlisted}"


def test_real_open_source_corpus_sweep_keeps_compiled_counts_and_meaning() -> None:
    """Sweeps the whole corpus with sqlglot parity checks and per-source minimums."""
    licenses = list((CORPUS_DIR / "licenses").glob("*.LICENSE"))
    assert len(licenses) == 49
    started = time.perf_counter()

    own_files, _ = _sweep_sql_files()
    _assert_ratchet(own_files.compiled, MIN_SQL_FILES_COMPILED_BY_SOURCE)

    pairs = _read_sqlglot_pairs()
    self_counts = _sweep_sqlglot_self(pairs)
    _assert_ratchet(self_counts.compiled, MIN_SQLGLOT_SELF_COMPILED_BY_DIALECT)
    target_counts, value_counts = _sweep_sqlglot_cross(pairs)
    _assert_ratchet(target_counts.compiled, MIN_SQLGLOT_TARGET_COMPILED_BY_DIALECT)
    assert value_counts.total.total() >= MIN_DUCKDB_VALUE_COMPARISONS
    _assert_ratchet(_sweep_tpc_queries().compiled, MIN_TPC_COMPILED_BY_TARGET)

    extracted, staged = _sweep_extracted_expressions()
    _assert_ratchet(
        extracted.compiled, _minimums_by_target(MIN_EXTRACTED_COMPILED_BY_LANGUAGE)
    )
    _assert_ratchet(staged, _minimums_by_target(MIN_EXTRACTED_STAGED_BY_LANGUAGE))
    powerquery, powerquery_staged = _sweep_powerquery()
    _assert_ratchet(powerquery.compiled, MIN_POWERQUERY_COMPILED_BY_KIND)
    _assert_ratchet(powerquery_staged, MIN_POWERQUERY_STAGED_BY_KIND)
    assert powerquery.compiled.total() >= MIN_POWERQUERY_COMPILED
    assert powerquery_staged.total() >= MIN_POWERQUERY_STAGED

    elapsed_seconds = time.perf_counter() - started
    assert elapsed_seconds < CORPUS_SWEEP_SECONDS, (
        f"corpus sweep took {elapsed_seconds:.2f}s"
    )


@pytest.mark.parametrize(
    ("dialect", "left", "right", "same_meaning"),
    [
        ("mysql", "SELECT IF(a, 1, 2)", "SELECT CASE WHEN a THEN 1 ELSE 2 END", True),
        ("tsql", "SELECT CONVERT(DATE, a)", "SELECT CAST(a AS DATE)", True),
        ("postgres", "SELECT 1 FETCH FIRST ROW ONLY", "SELECT 1 LIMIT 1", True),
        ("trino", "SELECT * FROM a, b", "SELECT * FROM a CROSS JOIN b", True),
        ("postgres", "SELECT 1 LIMIT 1", "SELECT 1 LIMIT 2", False),
        (
            "mysql",
            "SELECT * FROM a JOIN b ON x",
            "SELECT * FROM a LEFT JOIN b ON x",
            False,
        ),
        ("postgres", "SELECT a = (b IS NULL)", "SELECT (a = b) IS NULL", False),
        (
            "bigquery",
            "SELECT CAST(a AS DATETIME)",
            "SELECT CAST(a AS TIMESTAMP)",
            False,
        ),
        ("tsql", "TRY_CONVERT(INT, a)", "TRY_CAST(a AS INT)", True),
        ("tsql", "TRY_CONVERT(INT, a)", "CAST(a AS INT)", False),
        ("trino", "CAST(a AS DECIMAL(38))", "CAST(a AS DECIMAL(38, 0))", True),
        ("trino", "CAST(a AS DECIMAL(38))", "CAST(a AS DECIMAL(38, 2))", False),
        ("snowflake", "CAST(a AS BYTEINT)", "CAST(a AS TINYINT)", True),
        ("oracle", "CAST('2024-05-15' AS DATE)", "DATE '2024-05-15'", True),
        ("spark", "TRIM('x', a)", "TRIM(BOTH a FROM 'x')", False),
        ("tsql", "SELECT CAST(a AS VARCHAR(MAX))", "SELECT CAST(a AS VARCHAR)", False),
        (
            "tsql",
            "SELECT CAST(a AS NVARCHAR(9))",
            "SELECT CAST(a AS VARCHAR(9))",
            False,
        ),
        (
            "mysql",
            "SELECT * FROM a, b RIGHT JOIN c ON b.y = c.z",
            "SELECT * FROM a CROSS JOIN b RIGHT JOIN c ON b.y = c.z",
            False,
        ),
        (
            "mysql",
            "SELECT * FROM a, b RIGHT JOIN c ON b.y = c.z",
            "SELECT * FROM a CROSS JOIN (b RIGHT JOIN c ON b.y = c.z)",
            True,
        ),
        (
            "clickhouse",
            "SELECT toInt64(a), toDate(b)",
            "SELECT CAST(a AS Nullable(Int64)), CAST(b AS Nullable(DATE))",
            True,
        ),
        (
            "postgres",
            "SELECT toDate(a)",
            "SELECT CAST(a AS DATE)",
            False,
        ),
        (
            "clickhouse",
            "SELECT multiIf(a = 1, 10, a = 2, 20, 30)",
            "SELECT CASE WHEN a = 1 THEN 10 WHEN a = 2 THEN 20 ELSE 30 END",
            True,
        ),
        (
            "clickhouse",
            "SELECT multiIf(a = 1, 10, a = 2, 20, 30)",
            "SELECT CASE WHEN a = 1 THEN 10 WHEN a = 2 THEN 20 ELSE 40 END",
            False,
        ),
    ],
)
def test_canonical_ast_drops_spelling_and_keeps_meaning(
    dialect: str, left: str, right: str, same_meaning: bool
) -> None:
    """Checks that normalization hides spelling differences and nothing else.

    Args:
        dialect: Dialect name recognized by sqlglot.
        left: First statement.
        right: Second statement.
        same_meaning: Whether both statements mean the same.
    """
    left_ast, right_ast = (
        _canonical_ast(sqlglot.parse_one(sql, read=dialect), dialect)
        for sql in (left, right)
    )
    assert (left_ast == right_ast) is same_meaning


@pytest.mark.parametrize(
    ("dialect", "source_sql", "is_expression"),
    [
        ("tsql", "CAST(x AS INT)", True),
        ("bigquery", "ARRAY_AGG(x IGNORE NULLS)", True),
        ("duckdb", "x AS y", True),
        ("duckdb", "SELECT 1", False),
        ("hive", "(SELECT 1 UNION SELECT 2)", False),
        ("tsql", "COMMIT", False),
        ("postgres", "BEGIN", False),
        ("duckdb", "SHOW TABLES", False),
        ("snowflake", "OBJECT_CONSTRUCT_KEEP_NULL('a', x = 1, 'b', y)", False),
        ("tsql", "SELECT 1; SELECT 2", False),
    ],
)
def test_bare_expressions_are_told_apart_from_statements(
    dialect: str, source_sql: str, is_expression: bool
) -> None:
    """Checks that only expressions are compiled in expression mode.

    Args:
        dialect: Dialect name recognized by sqlglot.
        source_sql: Pair source text.
        is_expression: Whether the text is an expression.
    """
    assert _is_bare_expression(source_sql, dialect) is is_expression


def test_duckdb_value_comparison_reports_wrong_rows_and_skips_unusable_pairs() -> None:
    """Checks that wrong rows and failing SQL are reported and other pairs are skipped."""
    cases = [
        ("SELECT 1.0 AS a", "SELECT 1 AS a", "SELECT 1 AS a"),
        ("SELECT 2 AS a UNION ALL SELECT 1", "SELECT 1 AS a UNION ALL SELECT 2", ""),
        ("SELECT 10", "SELECT 10", "SELECT 0 AS xA"),
        ("SELECT YEAR('2021-03-01')", "SELECT 2021", "SELECT YEAR('2021-03-01')"),
        ("SELECT a FROM t", "SELECT a FROM t", "SELECT 1"),
        ("SELECT RANDOM()", "SELECT RANDOM()", "SELECT 1"),
        ("SELECT MISSING(1)", "SELECT MISSING(1)", "SELECT 1"),
    ]
    values, mismatches = _compare_duckdb_values(
        [
            (
                {
                    "source_dialect": "tsql",
                    "source_sql": source_sql,
                    "target_sql": target_sql,
                },
                emitted_sql or source_sql,
            )
            for source_sql, target_sql, emitted_sql in cases
        ]
    )
    assert values == SweepCounts(Counter(tsql=2), Counter(tsql=4))
    assert set(mismatches) == {
        ("tsql", "SELECT 10"),
        ("tsql", "SELECT YEAR('2021-03-01')"),
    }


def test_unported_corpus_dialects_fail_closed() -> None:
    """Checks that unported preview languages are present and are rejected."""
    payloads: list[dict[str, object]] = []
    for language, file_name in UNPORTED_PREVIEW_FILES.items():
        path = CORPUS_DIR / "cleanroom" / "unported_previews" / file_name
        lines = path.read_text(encoding="utf-8").splitlines()
        assert len(lines) >= 10, language
        payloads.extend(
            _expression_payload(json.loads(line)["expression"], language, "duckdb")
            for line in lines
        )

    tableau_sources = [
        pair["source_sql"]
        for pair in _read_sqlglot_pairs()
        if pair["source_dialect"] == "tableau"
    ]
    assert len(tableau_sources) >= 10
    payloads.extend(
        _statement_payload(source, "tableau", "duckdb") for source in tableau_sources
    )

    for payload, response in zip(payloads, _evaluate_batch(payloads), strict=True):
        assert response["status"] == "failed_closed", payload
        assert response["reason_code"] == "unsupported_dialect", payload


def test_dax_table_queries_fail_closed() -> None:
    """Checks that DAX table queries are rejected by the scalar expression frontend."""
    queries = [
        pair["source_sql"]
        for pair in _read_sqlglot_pairs()
        if pair["source_dialect"] == "dax"
    ]
    assert len(queries) == 12
    assert all(query.startswith("EVALUATE ") for query in queries)

    responses = _evaluate_batch(
        [_expression_payload(query, "dax", "duckdb") for query in queries]
    )
    assert {response["reason_code"] for response in responses} == {"name_unresolved"}


def test_adversarial_depth_unterminated_and_output_budget_fail_closed_fast(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies adversarial inputs fail closed in under 50 ms with structured reason codes.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    deep_parens = "(" * 400 + "1" + ")" * 400
    unterminated_string = "'" + ("a" * 65536)
    unterminated_comment = "/*" + ("x" * 65536)
    nested_left = "x"
    for _ in range(20):
        nested_left = f"Left({nested_left}, n)"

    cases = [
        ("adv_depth", "expr", "duckdb", deep_parens, "limit_depth"),
        ("adv_string", "expr", "duckdb", unterminated_string, "lex_unterminated"),
        ("adv_comment", "expr", "duckdb", unterminated_comment, "lex_unterminated"),
        ("adv_left", "expr", "datastage", nested_left, "limit_output_nodes"),
    ]

    for case_id, mode, source_lang, text, expected_code in cases:
        started = time.perf_counter()
        response = evaluator.evaluate(
            {
                "id": case_id,
                "mode": mode,
                "source_lang": source_lang,
                "target_dialect": "duckdb",
                "text": text,
            }
        )
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        assert response["status"] == "failed_closed", (
            f"{case_id} did not fail closed: {response}"
        )
        assert response["reason_code"] == expected_code
        assert response["sql"] == ""
        assert elapsed_ms < 50.0, f"{case_id} took {elapsed_ms:.2f} ms"


def _compile_text(
    evaluator: BatchEvaluatorClient,
    source_lang: str,
    target_dialect: str,
    text: str,
    mode: str = "expr",
) -> BatchResponse:
    """Compiles one source text and validates the structured response contract.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source_lang: Source dialect or frontend name.
        target_dialect: Target dialect name.
        text: Source text to compile.
        mode: Parse mode, either 'expr' or 'stmt'.
    """
    request_id = f"{source_lang}:{target_dialect}:{text}"
    payload: dict[str, object] = {
        "id": request_id,
        "mode": mode,
        "source_lang": source_lang,
        "target_dialect": target_dialect,
        "text": text,
    }
    if target_dialect not in EXTRACTED_ETL_TARGETS:
        payload["allow_unverified_target"] = True
    response = evaluator.evaluate(payload)
    _assert_valid_structured_response(response, request_id)
    return response


def _duckdb_forms(
    evaluator: BatchEvaluatorClient, source_lang: str, text: str
) -> list[str]:
    """Returns the native DuckDB lowering plus other lowerings translated by sqlglot.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source_lang: Expression frontend name.
        text: Expression text to compile.
    """
    forms: list[str] = []
    for target_dialect in ("duckdb", "databricks", "spark", "postgres", "snowflake"):
        response = _compile_text(evaluator, source_lang, target_dialect, text)
        assert response["status"] == "compiled", f"{text}: {response}"
        parsed = sqlglot.parse_one(response["sql"], read=target_dialect)
        forms.append(
            response["sql"]
            if target_dialect == "duckdb"
            else parsed.sql(dialect="duckdb")
        )

    return forms


def _select_column(
    connection: duckdb.DuckDBPyConnection, expression: str, table: str
) -> list[object]:
    """Evaluates one expression over every row of a table in row order.

    Args:
        connection: Open DuckDB connection.
        expression: DuckDB scalar expression.
        table: Table holding a row_id ordering column.
    """
    rows = connection.execute(
        f"SELECT {expression} FROM {table} ORDER BY row_id"
    ).fetchall()
    return [row[0] for row in rows]


TRIM_SAMPLES = (
    None,
    "",
    "   ",
    " \ta\t\tb\t ",
    "\t  foo\t   bar \t",
    "\r\n x \n y \t\r\n",
    "00120030",
    "0000",
    "..a..b.",
    "$$a$$b$",
    "\\\\a\\\\b\\",
    "||a||b|",
    "tt\\t",
    "ééaéébé",
)


def _create_trim_samples(connection: duckdb.DuckDBPyConnection) -> None:
    """Creates the shared text sample table.

    Args:
        connection: Open DuckDB connection.
    """
    connection.execute("CREATE TABLE text_samples (row_id INT, raw_text VARCHAR)")
    connection.executemany(
        "INSERT INTO text_samples VALUES (?, ?)", list(enumerate(TRIM_SAMPLES))
    )


def test_whitespace_trims_parse_on_every_target_and_match_references(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies whitespace trims avoid concatenated trim sets and match vendor semantics.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    cases = (
        ("datastage", "Trim(raw_text)", eval_datastage_trim),
        (
            "datastage",
            "TrimF(raw_text)",
            lambda value: eval_datastage_edge_trim(value, "leading"),
        ),
        (
            "datastage",
            "TrimB(raw_text)",
            lambda value: eval_datastage_edge_trim(value, "trailing"),
        ),
        ("m_query", "Text.Trim([raw_text])", eval_m_text_trim),
        (
            "m_query",
            "Text.TrimStart([raw_text])",
            lambda value: eval_m_text_trim(value, "leading"),
        ),
        (
            "m_query",
            "Text.TrimEnd([raw_text])",
            lambda value: eval_m_text_trim(value, "trailing"),
        ),
    )
    connection = duckdb.connect()
    _create_trim_samples(connection)

    for source_lang, text, reference in cases:
        for target_dialect in SQLGLOT_TARGET_DIALECTS:
            response = _compile_text(evaluator, source_lang, target_dialect, text)
            assert response["status"] == "compiled"
            parsed = sqlglot.parse_one(response["sql"], read=target_dialect)
            trims = list(parsed.find_all(exp.Trim))
            assert trims, f"{target_dialect} lost the trim: {response['sql']}"

            if target_dialect in {"databricks", "spark"}:
                assert "||" not in response["sql"]
                assert "CHR(" not in response["sql"]
                assert isinstance(trims[0].expression, exp.Literal)
                assert set(trims[0].expression.this) <= set(" \t\r\n")
                assert "\t" in trims[0].expression.this

        expected = [reference(value) for value in TRIM_SAMPLES]
        for duckdb_sql in _duckdb_forms(evaluator, source_lang, text):
            actual = _select_column(connection, duckdb_sql, "text_samples")
            assert actual == expected, duckdb_sql

    naive = _select_column(connection, "LTRIM(raw_text)", "text_samples")
    assert naive != [eval_m_text_trim(value, "leading") for value in TRIM_SAMPLES]


def test_datastage_character_trim_options_match_reference(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies every supported Trim option, including regex metacharacter trim characters.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    _create_trim_samples(connection)

    for trim_character in ("0", " ", ".", "$", "\\", "|", "é"):
        for option in (None, "A", "B", "D", "E", "F", "L", "R", "T"):
            option_text = "" if option is None else f", '{option}'"
            text = f"Trim(raw_text, '{trim_character}'{option_text})"
            expected = [
                eval_datastage_character_trim(value, trim_character, option or "R")
                for value in TRIM_SAMPLES
            ]
            for duckdb_sql in _duckdb_forms(evaluator, "datastage", text):
                without_java_escape = duckdb_sql.replace(r"'\$', 'g'", "'$', 'g'")
                actual = _select_column(connection, without_java_escape, "text_samples")
                assert actual == expected, f"{text}: {duckdb_sql}"

            for target_dialect in SQLGLOT_TARGET_DIALECTS:
                response = _compile_text(evaluator, "datastage", target_dialect, text)
                sqlglot.parse_one(response["sql"], read=target_dialect)

    dollar_sql = _compile_text(
        evaluator, "datastage", "databricks", "Trim(raw_text, '$')"
    )["sql"]
    assert dollar_sql.endswith(r"'\\$+', '\\$')")

    for text in (
        "Trim(raw_text, other)",
        "Trim(raw_text, 'ab')",
        "Trim(raw_text, '')",
        "Trim(raw_text, '0', other)",
        "Trim(raw_text, '0', 'Z')",
    ):
        response = _compile_text(evaluator, "datastage", "duckdb", text)
        assert response["reason_code"] == "function_unsupported", text


def test_datastage_numeric_conditions_become_predicates(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies numeric If, And, Or, and Not operands compare against zero.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    rows = [(0, 0, " \t "), (1, 5, "abc"), (2, None, None), (3, -1, "")]
    connection = duckdb.connect()
    connection.execute(
        "CREATE TABLE flag_rows (row_id INT, flag_col INT, raw_text VARCHAR)"
    )
    connection.executemany("INSERT INTO flag_rows VALUES (?, ?, ?)", rows)

    def text_length(value: str | None) -> int | None:
        """Returns the trimmed text length or None.

        Args:
            value: Input string or None.
        """
        trimmed = eval_datastage_trim(value)
        return None if trimmed is None else len(trimmed)

    cases = {
        "If flag_col Then 'y' Else 'n'": [
            eval_datastage_truthy(flag) for _, flag, _ in rows
        ],
        "If Len(Trim(raw_text)) Then 'y' Else 'n'": [
            eval_datastage_truthy(text_length(text)) for _, _, text in rows
        ],
        "If flag_col Or Len(raw_text) Then 'y' Else 'n'": [
            eval_datastage_truthy(flag) or bool(text) for _, flag, text in rows
        ],
        "If flag_col And raw_text = 'abc' Then 'y' Else 'n'": [
            eval_datastage_truthy(flag) and text == "abc" for _, flag, text in rows
        ],
        "If Not(flag_col) Then 'y' Else 'n'": [flag == 0 for _, flag, _ in rows],
    }
    for text, expected in cases.items():
        for duckdb_sql in _duckdb_forms(evaluator, "datastage", text):
            actual = _select_column(connection, duckdb_sql, "flag_rows")
            assert actual == ["y" if flag else "n" for flag in expected], duckdb_sql

        databricks_sql = _compile_text(evaluator, "datastage", "databricks", text)[
            "sql"
        ]
        condition = sqlglot.parse_one(databricks_sql, read="databricks").args["ifs"][0]
        assert isinstance(condition.this, (exp.Predicate, exp.Connector, exp.Not))

    boolean = _compile_text(
        evaluator, "datastage", "databricks", "If IsNull(a) Or b > 1 Then 1 Else 0"
    )
    assert boolean["sql"] == "CASE WHEN a IS NULL OR b > 1 THEN 1 ELSE 0 END"


def test_datastage_slices_and_scalar_builtins_match_reference(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies substring slices, Field, and scalar builtins against reference semantics.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    rows = [
        (row_id, text, start, length)
        for row_id, (text, start, length) in enumerate(
            (text, start, length)
            for text in (None, "", "ab-cd-ef", "x")
            for start in (None, -2, 0, 1, 3, 20)
            for length in (None, -1, 0, 2, 50)
        )
    ]
    connection = duckdb.connect()
    connection.execute(
        "CREATE TABLE slice_rows (row_id INT, raw_text VARCHAR, start_pos INT, span_len INT)"
    )
    connection.executemany("INSERT INTO slice_rows VALUES (?, ?, ?, ?)", rows)

    cases = {
        "raw_text[start_pos, span_len]": [
            eval_datastage_substring(text, start, length)
            for _, text, start, length in rows
        ],
        "Substrings(raw_text, start_pos, 2)": [
            eval_datastage_substring(text, start, 2) for _, text, start, _ in rows
        ],
        "raw_text[0, 3]": [
            eval_datastage_substring(text, 0, 3) for _, text, _, _ in rows
        ],
        "raw_text[-5, 3]": [
            eval_datastage_substring(text, -5, 3) for _, text, _, _ in rows
        ],
        "raw_text[2, -1]": [
            eval_datastage_substring(text, 2, -1) for _, text, _, _ in rows
        ],
        "(raw_text : 'zz')[2, 3]": [
            None if text is None else eval_datastage_substring(f"{text}zz", 2, 3)
            for _, text, _, _ in rows
        ],
        "Field(raw_text, '-', start_pos)": [
            eval_datastage_field(text, "-", start) for _, text, start, _ in rows
        ],
        "Field(raw_text, '-', 2, 1)": [
            eval_datastage_field(text, "-", 2) for _, text, _, _ in rows
        ],
        "NullToEmpty(raw_text)": [text or "" for _, text, _, _ in rows],
        "EmptyToNull(raw_text)": [text or None for _, text, _, _ in rows],
        "Ereplace(raw_text, '-', '+')": [
            None if text is None else text.replace("-", "+") for _, text, _, _ in rows
        ],
        "Cats(raw_text, start_pos)": [
            f"{text or ''}{'' if start is None else start}"
            for _, text, start, _ in rows
        ],
        "Char(65) : Str('ab', 3)": ["Aababab" for _ in rows],
    }
    for text, expected in cases.items():
        for duckdb_sql in _duckdb_forms(evaluator, "datastage", text):
            actual = _select_column(connection, duckdb_sql, "slice_rows")
            assert actual == expected, f"{text}: {duckdb_sql}"

    naive = _select_column(
        connection, "SUBSTRING(raw_text, start_pos, span_len)", "slice_rows"
    )
    assert naive != cases["raw_text[start_pos, span_len]"]

    for text, reason_code in (
        ("Ereplace(a, 'x', 'y', 1)", "function_unsupported"),
        ("Field(a, '-', 1, 2)", "function_unsupported"),
        ("Field(a, '--', 1)", "function_unsupported"),
        ("Cats(a)", "arity_invalid"),
        ("a[3]", "unsupported_construct"),
    ):
        response = _compile_text(evaluator, "datastage", "duckdb", text)
        assert response["reason_code"] == reason_code, text


def test_tsql_create_view_round_trips_and_executes(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies CREATE VIEW keywords, column lists, table extraction, and DuckDB execution.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    body = (
        "WITH ranked AS (SELECT TOP (2) ISNULL([amt], 0) AS amt, id "
        "FROM src.orders ORDER BY id) SELECT id, amt FROM ranked"
    )
    replace_sql = (
        f"CREATE OR ALTER VIEW [src].[order_view] ([order_id], amount) AS {body}"
    )
    plain_sql = f"CREATE VIEW src.order_view AS {body}"

    for target_dialect in SQLGLOT_TARGET_DIALECTS:
        for sql, is_replace in ((replace_sql, True), (plain_sql, False)):
            response = _compile_text(evaluator, "tsql", target_dialect, sql, "stmt")
            assert response["status"] == "compiled", response
            assert response["physical_tables"] == ["src.orders"]
            assert "order_id" not in response["used_columns"]

            replace_header = {
                "teradata": "REPLACE VIEW ",
                "tsql": "CREATE OR ALTER VIEW ",
            }.get(target_dialect, "CREATE OR REPLACE VIEW ")
            header = replace_header if is_replace else "CREATE VIEW "
            assert response["sql"].startswith(header)

            parsed = sqlglot.parse_one(response["sql"], read=target_dialect)
            assert isinstance(parsed, exp.Create)
            assert parsed.kind == "VIEW"
            assert parsed.find(exp.Select) is not None

    connection = duckdb.connect()
    connection.execute("CREATE SCHEMA src")
    connection.execute("CREATE TABLE src.orders (id INT, amt INT)")
    connection.execute("INSERT INTO src.orders VALUES (1, NULL), (2, 20), (3, 30)")
    for _ in range(2):
        duckdb_response = _compile_text(
            evaluator, "tsql", "duckdb", replace_sql, "stmt"
        )
        connection.execute(duckdb_response["sql"])
    assert connection.execute(
        "SELECT order_id, amount FROM src.order_view ORDER BY order_id"
    ).fetchall() == [(1, 0), (2, 20)]

    batch = _compile_text(
        evaluator,
        "tsql",
        "duckdb",
        "CREATE VIEW a AS SELECT x FROM t\r\nGO\r\nCREATE VIEW b AS SELECT x FROM u\r\nGO\r\n",
        "stmt",
    )
    assert batch["status"] == "compiled"
    assert batch["physical_tables"] == ["t", "u"]
    assert len(sqlglot.parse(batch["sql"], read="duckdb")) == 2

    corpus_view = (
        CORPUS_DIR
        / "sql"
        / "analysis_services_tsql"
        / "dbo"
        / "Views"
        / "vPartitioningConfiguration.sql"
    ).read_text(encoding="utf-8")
    corpus_response = _compile_text(
        evaluator, "tsql", "databricks", corpus_view, "stmt"
    )
    assert corpus_response["status"] == "compiled"
    assert corpus_response["physical_tables"] == [
        "dbo.modelconfiguration",
        "dbo.partitioningconfiguration",
        "dbo.tableconfiguration",
    ]

    ddl_response = _compile_text(
        evaluator, "tsql", "duckdb", "CREATE TABLE t (a INT)", "stmt"
    )
    assert ddl_response["status"] == "compiled", ddl_response

    for sql in (
        "CREATE VIEW v WITH SCHEMABINDING AS SELECT 1 AS a",
        "CREATE VIEW v (a INT) AS SELECT 1 AS a",
        "CREATE VIEW v AS SELECT a FROM t WITH CHECK OPTION",
        "ALTER TABLE t ADD COLUMN b INT",
    ):
        rejected = _compile_text(evaluator, "tsql", "duckdb", sql, "stmt")
        assert rejected["status"] == "failed_closed", sql
        if sql.startswith("ALTER TABLE"):
            assert rejected["reason_code"] == "unsupported_statement", rejected


def test_m_quoted_identifiers_and_scalar_let_bindings(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies M quoted identifiers, let scoping, and bounded let expansion.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute(
        'CREATE TABLE m_rows (row_id INT, "Order Date" VARCHAR, amount INT)'
    )
    connection.execute("INSERT INTO m_rows VALUES (0, ' a ', 2), (1, NULL, 3)")

    cases = {
        '#"Order Date"': [" a ", None],
        '[#"Order Date"]': [" a ", None],
        'let #"Net Amount" = [amount] * 2, total = #"Net Amount" + 1 in total * 10': [
            50,
            70,
        ],
        "let x = [amount], y = x in let x = 100 in x + y": [102, 103],
        'let #"say ""hi""" = 7 in #"say ""hi"""': [7, 7],
    }
    for text, expected in cases.items():
        for duckdb_sql in _duckdb_forms(evaluator, "m_query", text):
            assert _select_column(connection, duckdb_sql, "m_rows") == expected, text

    doubling = "let a0 = [x]"
    for index in range(1, 40):
        doubling += f", a{index} = a{index - 1} & a{index - 1}"

    for text, reason_code in (
        (f"{doubling} in a39", "limit_output_nodes"),
        ("let s = Table.SelectRows([x], each [a]) in s", "function_unsupported"),
        ("let s = Table.SelectRows([x], each [a]) in 1", "function_unsupported"),
        ('#"open', "lex_unterminated"),
    ):
        started = time.perf_counter()
        response = _compile_text(evaluator, "m_query", "duckdb", text)
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        assert response["reason_code"] == reason_code, text
        assert elapsed_ms < 50.0, f"{text[:40]} took {elapsed_ms:.2f} ms"


def test_datastage_trim_over_predicates_parses_and_executes(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies trims over predicate operands parse on every target and execute in DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute("CREATE TABLE trim_rows (row_id INT, a INT, b INT, c INT)")
    connection.execute("INSERT INTO trim_rows VALUES (0, 0, 1, 2), (1, 7, 1, 2)")
    connection.execute("INSERT INTO trim_rows VALUES (2, NULL, 1, 2)")

    text = "If Len(Trim(a = 0)) Then b Else c"
    databricks_sql = _compile_text(evaluator, "datastage", "databricks", text)["sql"]
    assert "FROM (a = 0))" in databricks_sql
    duckdb_sql = _compile_text(evaluator, "datastage", "duckdb", text)["sql"]
    assert _select_column(connection, duckdb_sql, "trim_rows") == [1, 1, 2]

    for source_lang, trim_text in (
        ("datastage", "Trim(a = 0)"),
        ("datastage", "Trim(a = 'X')"),
        ("datastage", "TrimB(a > 1 And b)"),
        ("datastage", "TrimF(IsNull(a))"),
        ("datastage", "Trim(Not a)"),
        ("datastage", "Trim(a : b)"),
        ("datastage", "Trim(a = 0, '0')"),
        ("datastage", "Trim(a = 0, '0', 'L')"),
        ("m_query", "Text.Trim([a] = [b])"),
        ("duckdb", "TRIM(a IN (1, 2), 'x')"),
        ("duckdb", "TRIM(a BETWEEN 1 AND 2, 'x')"),
    ):
        for target_dialect in SQLGLOT_TARGET_DIALECTS:
            response = _compile_text(evaluator, source_lang, target_dialect, trim_text)
            assert response["status"] == "compiled", response
            parsed = sqlglot.parse_one(response["sql"], read=target_dialect)
            assert parsed.find(exp.Trim) is not None
