"""Opt-in recorder that captures live Trino behavior in ephemeral Docker."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from types import TracebackType
from typing import NamedTuple, NotRequired, Self, TypedDict
from zoneinfo import ZoneInfo

import duckdb
import sqlglot
from record_databricks_e4 import _classify_rows, _digest
from record_postgres import EXTRA_NON_DETERMINISTIC_PATTERN, PRIVATE_TEXT_PATTERN
from record_snowflake import (
    NON_DETERMINISTIC_PATTERN,
    NON_SCALAR_STATEMENT_PATTERN,
    TPCH_MICRO_SEED_CTES,
    prepend_seed_ctes,
)
from sqlglot import exp
from target_forms import FORMS_SECTION, target_vectors
from test_corpus_truth_vectors import (
    VECTORS,
    JsonValue,
    TruthVector,
    _request_payload,
)
from test_corpus_truth_vectors import _evaluate_batch as _evaluate_vectors
from test_external_judges import (
    TPC_DATE_COLUMN_TYPES,
    _evaluate_batch,
    _is_bare_expression,
    _parse_statements,
    _read_sqlglot_pairs,
    _read_tpc_queries,
    _statement_payload,
)

SNAPSHOT_PATH = Path(__file__).parent / "trino_live.json"
DEFAULT_IMAGE = "trinodb/trino:484"
TRINO_PAIR_DIALECTS = frozenset({"trino", "presto", "athena"})
TABLE_PATTERN = re.compile(r"CREATE TABLE (\w+)", re.IGNORECASE)
PARAMETER_PATTERN = re.compile(
    r"('(?:[^']|'')*'|\"(?:[^\"]|\"\")*\")|(?<!:):([A-Za-z_]\w*)", re.DOTALL
)
DUCKDB_TO_TRINO_TYPES = {
    "BIGINT": "BIGINT",
    "BOOLEAN": "BOOLEAN",
    "DATE": "DATE",
    "DOUBLE": "DOUBLE",
    "INTEGER": "INTEGER",
    "TIMESTAMP": "TIMESTAMP",
    "VARCHAR": "VARCHAR",
}

SCALAR_PROBES: dict[str, dict[str, str]] = {
    "engine": {
        "varchar_cast_truncates": "CAST('abcdef' AS VARCHAR(3))",
        "char_cast_pads": "CAST('ab' AS CHAR(4))",
        "char_cast_length": "LENGTH(CAST('ab' AS CHAR(4)))",
        "char_cast_concat_keeps_spaces": "CAST('ab' AS CHAR(4)) || '!'",
        "char_cast_equals_trimmed": "CAST('ab' AS CHAR(4)) = CAST('ab' AS CHAR(2))",
    },
    "numeric": {
        "integer_division_half": "1 / 2",
        "integer_division_seven_two": "7 / 2",
        "integer_division_negative": "-7 / 2",
        "integer_division_third": "1 / 3",
        "decimal_division": "CAST(1 AS DECIMAL(10, 2)) / CAST(3 AS DECIMAL(10, 2))",
        "wide_decimal_division": "CAST(1 AS DECIMAL(20, 4)) / CAST(3 AS DECIMAL(10, 2))",
        "decimal_division_past_double": "CAST(99999999.99 AS DECIMAL(10, 2)) / CAST(0.07 AS DECIMAL(10, 2))",
        "decimal_by_integer_division": "CAST(1 AS DECIMAL(10, 2)) / 3",
        "integer_by_decimal_division": "1 / CAST(3 AS DECIMAL(10, 2))",
        "decimal_to_int_round_up": "CAST(2.7 AS INTEGER)",
        "negative_decimal_to_int": "CAST(-2.7 AS INTEGER)",
        "decimal_tie_even_to_int": "CAST(2.5 AS INTEGER)",
        "decimal_tie_odd_to_int": "CAST(1.5 AS INTEGER)",
        "negative_decimal_tie_to_int": "CAST(-2.5 AS INTEGER)",
        "double_tie_even_to_int": "CAST(2.5E0 AS INTEGER)",
        "double_tie_odd_to_int": "CAST(1.5E0 AS INTEGER)",
        "negative_double_tie_to_int": "CAST(-2.5E0 AS INTEGER)",
        "double_fraction_to_int": "CAST(2.7E0 AS INTEGER)",
        "try_cast_fraction_text": "TRY_CAST('2.7' AS INTEGER)",
        "try_cast_invalid_text": "TRY_CAST('abc' AS INTEGER)",
        "try_divide_zero": "TRY(7 / 0)",
        "round_decimal_tie_even": "ROUND(2.5, 0)",
        "round_decimal_tie_odd": "ROUND(1.5, 0)",
        "round_negative_decimal_tie": "ROUND(-2.5, 0)",
        "truncate_positive_decimal": "TRUNCATE(2.7)",
        "truncate_negative_decimal": "TRUNCATE(-2.7)",
    },
    "text": {
        "concat_null_propagates": "CONCAT('a', CAST(NULL AS VARCHAR))",
        "concat_operator_null": "'a' || CAST(NULL AS VARCHAR)",
        "concat_ws_null": "CONCAT_WS('-', 'a', CAST(NULL AS VARCHAR), 'b')",
        "concat_ws_all_null": "CONCAT_WS('-', CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR))",
        "greatest_null_propagates": "GREATEST(5, CAST(NULL AS INTEGER), 2)",
        "least_null_propagates": "LEAST(5, CAST(NULL AS INTEGER), 2)",
        "split_part_first": "SPLIT_PART('a-b-c', '-', 1)",
        "split_part_middle": "SPLIT_PART('a-b-c', '-', 2)",
        "split_part_out_of_range": "SPLIT_PART('a-b-c', '-', 5)",
        "starts_with_match": "STARTS_WITH('abcdef', 'abc')",
        "starts_with_case": "STARTS_WITH('abcdef', 'ABC')",
        "starts_with_null": "STARTS_WITH('abcdef', CAST(NULL AS VARCHAR))",
        "strpos_match": "STRPOS('abcdef', 'bcd')",
        "strpos_empty": "STRPOS('abcdef', '')",
        "substr_positive": "SUBSTR('abcdef', 2, 3)",
        "substr_negative": "SUBSTR('abcdef', -2, 2)",
        "trim_characters": "TRIM('00120030', '0')",
        "null_safe_both_null": "CAST(NULL AS VARCHAR) IS NOT DISTINCT FROM NULL",
        "null_safe_value_null": "'a' IS NOT DISTINCT FROM NULL",
        "regexp_replace_global": "REGEXP_REPLACE('a1b2', '([0-9])', '<$1>')",
        "regexp_extract_group": "REGEXP_EXTRACT('a1_b2', '([a-z])([0-9])', 1)",
        "regexp_extract_all_group": "REGEXP_EXTRACT_ALL('a1_b2', '([a-z][0-9])', 1)",
        "json_extract_scalar_nested": """JSON_EXTRACT_SCALAR('{"a":{"b":42},"c":null}', '$.a.b')""",
        "json_extract_scalar_null": """JSON_EXTRACT_SCALAR('{"a":{"b":42},"c":null}', '$.c')""",
    },
    "temporal": {
        "date_plus_interval_days": "DATE '2024-01-01' + INTERVAL '3' DAY",
        "date_add_days": "DATE_ADD('day', 5, DATE '2024-01-01')",
        "date_add_month_clamp": "DATE_ADD('month', 1, DATE '2024-01-31')",
        "date_add_leap_month": "DATE_ADD('month', 1, DATE '2024-02-29')",
        "date_diff_days": "DATE_DIFF('day', DATE '2024-01-01', DATE '2024-01-06')",
        "day_of_week_sunday": "DAY_OF_WEEK(DATE '2024-01-07')",
        "week_monday": "WEEK(DATE '2024-01-01')",
        "extract_fractional_second": "EXTRACT(SECOND FROM TIMESTAMP '2024-06-15 09:30:12.345')",
        "date_trunc_month": "DATE_TRUNC('month', TIMESTAMP '2024-05-15 13:45:09')",
        "date_format_pattern": "DATE_FORMAT(TIMESTAMP '2024-05-15 13:45:09', '%Y-%m-%d %H:%i:%s')",
        "date_parse_pattern": "DATE_PARSE('2024-05-15', '%Y-%m-%d')",
    },
}



class DecimalDivision(NamedTuple):
    """Operands of one Trino decimal division with the DECIMAL types that Trino gives them."""

    dividend_sql: str
    dividend_type: tuple[int, int]
    divisor_sql: str
    divisor_type: tuple[int, int]


DECIMAL_DIVISIONS: dict[str, DecimalDivision] = {
    "decimal_by_decimal": DecimalDivision(
        "CAST(2 AS DECIMAL(10, 2))", (10, 2), "CAST(3 AS DECIMAL(10, 2))", (10, 2)
    ),
    "decimal_by_integer": DecimalDivision(
        "CAST(2 AS DECIMAL(10, 2))", (10, 2), "3", (10, 0)
    ),
    "decimal_by_bigint": DecimalDivision(
        "CAST(2 AS DECIMAL(10, 2))", (10, 2), "CAST(3 AS BIGINT)", (19, 0)
    ),
    "integer_by_decimal": DecimalDivision(
        "2", (10, 0), "CAST(3 AS DECIMAL(10, 2))", (10, 2)
    ),
    "narrow_scale_floor": DecimalDivision(
        "CAST(2 AS DECIMAL(3, 0))", (3, 0), "CAST(3 AS DECIMAL(1, 0))", (1, 0)
    ),
    "widened_dividend": DecimalDivision(
        "CAST(2 AS DECIMAL(17, 9))", (17, 9), "CAST(3 AS DECIMAL(10, 2))", (10, 2)
    ),
    "clamped_scale": DecimalDivision(
        "CAST(2 AS DECIMAL(38, 9))", (38, 9), "CAST(3 AS DECIMAL(38, 9))", (38, 9)
    ),
    "partly_clamped_scale": DecimalDivision(
        "CAST(2 AS DECIMAL(20, 2))", (20, 2), "CAST(3 AS DECIMAL(20, 2))", (20, 2)
    ),
    "tie": DecimalDivision(
        "CAST(1 AS DECIMAL(10, 2))", (10, 2), "CAST(16384 AS DECIMAL(10, 2))", (10, 2)
    ),
    "negative_tie": DecimalDivision(
        "CAST(-1 AS DECIMAL(10, 2))", (10, 2), "CAST(16384 AS DECIMAL(10, 2))", (10, 2)
    ),
}

GROUPING_ROWS = (
    "SELECT CAST(NULL AS VARCHAR) AS a, 'x' AS b UNION ALL SELECT 'p', 'x'"
    " UNION ALL SELECT 'p', 'y'"
)
DEVIATION_ROWS = (
    "SELECT 1 AS g, CAST(5 AS DOUBLE) AS v UNION ALL SELECT 2, CAST(2 AS DOUBLE)"
    " UNION ALL SELECT 2, CAST(4 AS DOUBLE) UNION ALL SELECT 2, CAST(4 AS DOUBLE)"
)
COLLECTED_ROWS = (
    "SELECT 1 AS k, 'b' AS v UNION ALL SELECT 2, CAST(NULL AS VARCHAR)"
    " UNION ALL SELECT 3, 'a' UNION ALL SELECT 4, 'b'"
)
ONLY_NULL_ROWS = "SELECT CAST(NULL AS VARCHAR) AS v"
UTC_WINDOW_ROWS = (
    "SELECT TIMESTAMP '1970-01-01 00:00:00'"
    " + (TO_UNIXTIME(CURRENT_TIMESTAMP) - 1) * INTERVAL '1' SECOND AS earliest,"
    " TIMESTAMP '1970-01-01 00:00:00'"
    " + (TO_UNIXTIME(CURRENT_TIMESTAMP) + 1) * INTERVAL '1' SECOND AS latest"
)
DIVIDED_ROWS = (
    "SELECT CAST(2622.83 AS DECIMAL(10, 2)) AS a, CAST(74.79 AS DECIMAL(10, 2)) AS b,"
    " 428084 AS k, CAST(926083 AS BIGINT) AS g"
)
AVERAGED_ROWS = (
    "SELECT 1 AS k, CAST(1.00 AS DECIMAL(10, 2)) AS a, CAST(9007199254740993 AS BIGINT) AS g"
    " UNION ALL SELECT 2, CAST(1.00 AS DECIMAL(10, 2)), CAST(9007199254740993 AS BIGINT)"
    " UNION ALL SELECT 3, CAST(2.00 AS DECIMAL(10, 2)), CAST(9007199254740994 AS BIGINT)"
)
DIVIDED_TYPES = {
    "a": "DECIMAL(10, 2)",
    "b": "DECIMAL(10, 2)",
    "k": "INT",
    "g": "BIGINT",
}

QUERY_PROBES: dict[str, str] = {
    "average_of_integers": (
        "WITH t AS (SELECT 1 AS v UNION ALL SELECT 1 UNION ALL SELECT 2)"
        " SELECT AVG(v) AS m FROM t"
    ),
    "average_of_decimals": (
        "WITH t AS (SELECT CAST(1 AS DECIMAL(10, 2)) AS v"
        " UNION ALL SELECT CAST(1 AS DECIMAL(10, 2))"
        " UNION ALL SELECT CAST(2 AS DECIMAL(10, 2)))"
        " SELECT AVG(v) AS m FROM t"
    ),
    "listagg_ordered": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY k) AS s FROM t"
    ),
    "listagg_only_null": (
        f"WITH t AS ({ONLY_NULL_ROWS})"
        " SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY v) AS s FROM t"
    ),
    "array_agg_ordered_with_nulls": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT ARRAY_AGG(v ORDER BY k) AS xs FROM t"
    ),
    "array_agg_filter_non_null": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT ARRAY_AGG(v ORDER BY k) FILTER (WHERE v IS NOT NULL) AS xs FROM t"
    ),
    "array_agg_empty_filter": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT ARRAY_AGG(v) FILTER (WHERE FALSE) AS xs FROM t"
    ),
    "array_agg_only_null_filtered": (
        f"WITH t AS ({ONLY_NULL_ROWS})"
        " SELECT ARRAY_AGG(v) FILTER (WHERE v IS NOT NULL) AS xs FROM t"
    ),
    "rollup": (
        f"WITH t AS ({GROUPING_ROWS}) SELECT a, b, GROUPING(a) AS ga,"
        " GROUPING(b) AS gb, COUNT(*) AS n FROM t GROUP BY ROLLUP(a, b)"
    ),
    "cube": (
        f"WITH t AS ({GROUPING_ROWS}) SELECT a, b, GROUPING(a) AS ga,"
        " GROUPING(b) AS gb, COUNT(*) AS n FROM t GROUP BY CUBE(a, b)"
    ),
    "grouping_sets": (
        f"WITH t AS ({GROUPING_ROWS}) SELECT a, b, GROUPING(a) AS ga,"
        " GROUPING(b) AS gb, COUNT(*) AS n FROM t"
        " GROUP BY GROUPING SETS ((a), (b), ())"
    ),
    "sample_deviation": (
        f"WITH t AS ({DEVIATION_ROWS})"
        " SELECT g, STDDEV_SAMP(v) AS d FROM t GROUP BY g"
    ),
}


class CompiledForm(NamedTuple):
    """Source expression compiled to Trino and executed live."""

    source_language: str
    text: str
    input_query: str | None = None
    column_types: dict[str, str] | None = None
    time_zone: str = "UTC"


COMPILED_FORMS: dict[str, CompiledForm] = {
    "databricks_try_cast_fraction": CompiledForm(
        "databricks", "TRY_CAST('2.7' AS INT)"
    ),
    "tsql_try_cast_fraction": CompiledForm("tsql", "TRY_CAST('2.7' AS INT)"),
    "bigquery_safe_cast_fraction": CompiledForm(
        "bigquery", "SAFE_CAST('2.7' AS INT64)"
    ),
    "databricks_concat_null": CompiledForm("databricks", "CONCAT('a', NULL)"),
    "databricks_concat_ws_null": CompiledForm(
        "databricks", "CONCAT_WS('-', 'a', NULL, 'b')"
    ),
    "databricks_greatest_null": CompiledForm("databricks", "GREATEST(5, NULL, 2)"),
    "databricks_least_null": CompiledForm("databricks", "LEAST(5, NULL, 2)"),
    "databricks_startswith": CompiledForm("databricks", "STARTSWITH('abcdef', 'abc')"),
    "databricks_endswith": CompiledForm("databricks", "ENDSWITH('abcdef', 'def')"),
    "databricks_contains": CompiledForm("databricks", "CONTAINS('abcdef', 'bcd')"),
    "snowflake_listagg_only_null": CompiledForm(
        "snowflake", "LISTAGG(v, ',')", ONLY_NULL_ROWS
    ),
    "databricks_listagg_only_null": CompiledForm(
        "databricks", "LISTAGG(v, ',')", ONLY_NULL_ROWS
    ),
    "postgres_string_agg_only_null": CompiledForm(
        "postgres", "STRING_AGG(v, ',')", ONLY_NULL_ROWS
    ),
    "snowflake_split_part_first": CompiledForm(
        "snowflake", "SPLIT_PART('a-b-c', '-', 1)"
    ),
    "databricks_date_add_days": CompiledForm(
        "databricks", "DATE_ADD(DATE'2024-01-01', 5)"
    ),
    "tsql_char_cast_pads": CompiledForm(
        "tsql", "CAST(s AS CHAR(3)) + '!'", "SELECT 'a' AS s", {"s": "VARCHAR"}
    ),
    "tsql_varchar_cast_truncates": CompiledForm(
        "tsql", "CAST(s AS VARCHAR(3)) + '!'", "SELECT 'abcdef' AS s", {"s": "VARCHAR"}
    ),
    "databricks_regexp_replace_group": CompiledForm(
        "databricks", "REGEXP_REPLACE('a1b2', '([0-9])', '<$1>')"
    ),
    "sapopensql_utcl_current_outside_utc": CompiledForm(
        "sapopensql",
        "CASE WHEN utcl_current( ) BETWEEN earliest AND latest THEN 1 ELSE 0 END",
        UTC_WINDOW_ROWS,
        time_zone="America/New_York",
    ),
    "duckdb_decimal_by_integer": CompiledForm(
        "duckdb", "a / k", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "spark_decimal_by_integer": CompiledForm(
        "spark", "a / k", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "spark_decimal_by_literal": CompiledForm(
        "spark", "a / 3", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "databricks_decimal_by_bigint": CompiledForm(
        "databricks", "a / g", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "databricks_ratio_of_sums": CompiledForm(
        "databricks", "SUM(a) / SUM(b)", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "snowflake_decimal_by_integer": CompiledForm(
        "snowflake", "a / k", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "snowflake_bigint_by_integer": CompiledForm(
        "snowflake", "9007199254740993 / 3"
    ),
    "snowflake_int_columns_division": CompiledForm(
        "snowflake", "k / g", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "bigquery_decimal_by_integer": CompiledForm(
        "bigquery", "b / g", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "postgres_decimal_by_integer": CompiledForm(
        "postgres", "a / k", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "tsql_decimal_by_integer": CompiledForm(
        "tsql", "a / k", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "mysql_decimal_by_integer": CompiledForm(
        "mysql", "a / k", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "duckdb_avg_decimal": CompiledForm(
        "duckdb", "AVG(a)", AVERAGED_ROWS, DIVIDED_TYPES
    ),
    "databricks_avg_decimal": CompiledForm(
        "databricks", "AVG(a)", AVERAGED_ROWS, DIVIDED_TYPES
    ),
    "databricks_avg_decimal_filter": CompiledForm(
        "databricks", "AVG(a) FILTER (WHERE k > 0)", AVERAGED_ROWS, DIVIDED_TYPES
    ),
    "spark_avg_decimal_window": CompiledForm(
        "spark", "AVG(a) OVER ()", AVERAGED_ROWS, DIVIDED_TYPES
    ),
    "snowflake_avg_decimal": CompiledForm(
        "snowflake", "AVG(a)", AVERAGED_ROWS, DIVIDED_TYPES
    ),
    "snowflake_avg_bigint": CompiledForm(
        "snowflake", "AVG(g)", AVERAGED_ROWS, DIVIDED_TYPES
    ),
    "bigquery_avg_numeric": CompiledForm(
        "bigquery", "AVG(a)", AVERAGED_ROWS, DIVIDED_TYPES
    ),
    "postgres_avg_decimal": CompiledForm(
        "postgres", "AVG(a)", AVERAGED_ROWS, DIVIDED_TYPES
    ),
    "tsql_avg_decimal": CompiledForm(
        "tsql", "AVG(a)", AVERAGED_ROWS, DIVIDED_TYPES
    ),
    "databricks_avg_untyped": CompiledForm(
        "databricks", "AVG(a)", AVERAGED_ROWS
    ),
    "m_query_decimal_division": CompiledForm("m_query", "1.0 / 3.0"),
    "dax_divide_decimal": CompiledForm("dax", "DIVIDE(1.0, 3.0)"),
    "datastage_decimal_division": CompiledForm("datastage", "1.0 / 3.0"),
    "ssis_decimal_division": CompiledForm(
        "ssis", "(DT_NUMERIC, 10, 2)a / 3", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "informatica_decimal_division": CompiledForm(
        "informatica", "TO_DECIMAL(a, 2) / 3", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "atl_decimal_division": CompiledForm(
        "atl", "cast(a, 'decimal(10, 2)') / 3", DIVIDED_ROWS, DIVIDED_TYPES
    ),
    "abap_decimal_division": CompiledForm(
        "abap", "DATA lv_p TYPE p LENGTH 8 DECIMALS 2. lv_p = 10. RESULT = lv_p / 3."
    ),
    "mysql_month_of_text": CompiledForm("mysql", "MONTH('2024-05-15')"),
    "mysql_extract_hour_of_text": CompiledForm(
        "mysql", "EXTRACT(HOUR FROM '2024-05-15 10:11:12')"
    ),
    "spark_year_of_text": CompiledForm("spark", "YEAR('2024-05-15')"),
    "databricks_day_of_text": CompiledForm("databricks", "DAY('2024-05-15 10:11:12.5')"),
    "hive_extract_month_of_text": CompiledForm("hive", "EXTRACT(MONTH FROM '2024-05-15')"),
    "duckdb_month_of_text": CompiledForm("duckdb", "MONTH('2024-05-15')"),
    "postgres_extract_year_of_text": CompiledForm(
        "postgres", "EXTRACT(YEAR FROM '2024-05-15')"
    ),
    "mysql_month_of_impossible_date": CompiledForm("mysql", "MONTH('2024-02-30')"),
}

EXPLAIN_CONTROLS: dict[str, str] = {
    "unknown_column": "SELECT nonexistent_col FROM (SELECT 1 AS a) AS good",
    "wrong_argument_type": "SELECT DATE_TRUNC('month', TRUE)",
    "month_of_text": "SELECT MONTH('2024-05-15')",
    "extract_of_text": "SELECT EXTRACT(YEAR FROM '2024-05-15')",
    "extract_hour_of_date": "SELECT EXTRACT(HOUR FROM DATE '2024-05-15')",
}


class SqlglotPairCase(NamedTuple):
    """Deterministic table-free sqlglot Trino/Presto/Athena pair compiled to both targets."""

    key: str
    source_dialect: str
    source_sql: str
    mode: str
    trino_sql: str
    duckdb_sql: str


class StatementError(TypedDict):
    """Sanitized Trino error name, code, and message."""

    error_name: str
    error_code: int
    message: str


class QueryRecord(TypedDict):
    """Live rows and column types of one Trino query."""

    sql: str
    column_types: list[str]
    rows: list[list[JsonValue]]


class ScalarRecord(TypedDict):
    """Live value, type, status or error of one Trino expression."""

    group: str
    sql: str
    status: NotRequired[str]
    reason_code: NotRequired[str]
    type: NotRequired[str]
    value: NotRequired[JsonValue]
    error: NotRequired[StatementError]


class SqlglotPairRecord(TypedDict):
    """Live value or error of one table-free sqlglot Trino/Presto/Athena pair."""

    source_dialect: str
    source_sql: str
    mode: str
    trino_sql: str
    row_count: NotRequired[int]
    type: NotRequired[str]
    value: NotRequired[JsonValue]
    error: NotRequired[StatementError]


class TpchRowRecord(TypedDict):
    """Live rows and column types of one seeded TPC-H query in Trino."""

    sql: str
    sql_sha256: str
    column_types: list[str]
    rows: list[list[JsonValue]]
    error: NotRequired[StatementError]


class TrinoDockerClient:
    """Manages an ephemeral Trino Docker container and runs HTTP /v1/statement queries."""

    def __init__(self, image: str = DEFAULT_IMAGE) -> None:
        """Initializes container configuration without starting Docker.

        Args:
            image: Docker image tag for Trino.
        """
        self.image = image
        self.container_id: str | None = None
        self.base_url: str = ""
        self.server_version: str = ""

    def __enter__(self) -> Self:
        """Starts the ephemeral Trino container and waits until starting is false."""
        self.container_id = subprocess.check_output(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "-p",
                "127.0.0.1::8080",
                self.image,
            ],
            text=True,
        ).strip()

        try:
            port_output = subprocess.check_output(
                ["docker", "port", self.container_id, "8080/tcp"],
                text=True,
            ).strip()
            host_port = int(port_output.splitlines()[0].rsplit(":", 1)[1])
            self.base_url = f"http://127.0.0.1:{host_port}"

            last_error: Exception | None = None
            for _ in range(180):
                try:
                    with urllib.request.urlopen(
                        f"{self.base_url}/v1/info", timeout=5
                    ) as response:
                        info = json.loads(response.read().decode("utf-8"))
                    if info.get("starting") is False:
                        self.server_version = str(info["nodeVersion"]["version"])
                        break
                except Exception as error:
                    last_error = error
                time.sleep(0.5)

            if not self.server_version:
                raise RuntimeError(f"Trino container failed to start: {last_error}")
        except Exception:
            self.__exit__(None, None, None)
            raise

        return self

    def __exit__(
        self,
        error_type: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Forcibly removes the ephemeral Trino container.

        Args:
            error_type: Type of the raised error.
            error: Raised error.
            traceback: Traceback of the raised error.
        """
        if self.container_id is not None:
            subprocess.run(
                ["docker", "rm", "-f", self.container_id],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
            self.container_id = None

    def query(
        self, sql: str, time_zone: str = "UTC"
    ) -> tuple[list[str], list[list[JsonValue]], StatementError | None]:
        """Submits one SQL statement over Trino HTTP /v1/statement and collects all rows.

        Args:
            sql: Trino SQL statement to execute.
            time_zone: Session time zone name.
        """
        headers = {
            "X-Trino-User": "bloodglot",
            "X-Trino-Time-Zone": time_zone,
            "X-Trino-Client-Capabilities": "PARAMETRIC_DATETIME",
        }
        request = urllib.request.Request(
            f"{self.base_url}/v1/statement",
            data=sql.encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            body = error.read().decode("utf-8", errors="replace")
            return [], [], {
                "error_name": f"HTTP_{error.code}",
                "error_code": int(error.code),
                "message": body.strip().splitlines()[0][:400] if body else str(error),
            }

        column_types: list[str] = []
        raw_rows: list[list[object]] = []
        while True:
            if "error" in payload and payload["error"] is not None:
                return [], [], _describe_error(payload["error"])
            if not column_types and payload.get("columns"):
                column_types = [str(column["type"]) for column in payload["columns"]]
            if payload.get("data"):
                raw_rows.extend(payload["data"])
            next_uri = payload.get("nextUri")
            state = payload.get("stats", {}).get("state", "")
            if not next_uri or state == "FINISHED":
                break
            get_request = urllib.request.Request(next_uri, headers=headers)
            with urllib.request.urlopen(get_request, timeout=30) as response:
                payload = json.loads(response.read().decode("utf-8"))

        encoded_rows = [
            [
                _encode_trino_value(value, type_name)
                for value, type_name in zip(row, column_types, strict=True)
            ]
            for row in raw_rows
        ]
        return column_types, encoded_rows, None


def _describe_error(error: dict[str, object]) -> StatementError:
    """Extracts sanitized Trino error metadata without query ids or locations.

    Args:
        error: Error dictionary from Trino HTTP response.
    """
    message = str(error.get("message", "")).strip()
    first_line = message.splitlines()[0] if message else ""
    first_line = re.sub(r"^line \d+:\d+:\s*", "", first_line)
    return {
        "error_name": str(error.get("errorName", "")),
        "error_code": int(error.get("errorCode", 0)),
        "message": first_line[:400],
    }


def _encode_trino_value(value: object, type_name: str) -> JsonValue:
    """Encodes a JSON cell from Trino HTTP response into canonical snapshot JSON.

    Args:
        value: Parsed JSON value from Trino /v1/statement data array.
        type_name: Trino column type string.
    """
    if value is None:
        return None

    lower_type = type_name.lower()
    if lower_type.startswith("array(") and lower_type.endswith(")"):
        inner_type = type_name[6:-1]
        if isinstance(value, list):
            return [_encode_trino_value(item, inner_type) for item in value]

    if lower_type.startswith("decimal"):
        return {"decimal": format(Decimal(str(value)).normalize() + 0, "f")}

    if lower_type in {"double", "real"}:
        if isinstance(value, str):
            return value
        return float(f"{float(value):.15g}")

    if lower_type == "date":
        return {"date": str(value)}

    if lower_type.startswith("timestamp") and "with time zone" in lower_type:
        text = str(value).strip()
        zone_match = re.fullmatch(
            r"(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2}(?:\.(\d+))?) ([A-Za-z_]+/[A-Za-z0-9_/+\\-]+|UTC)",
            text,
        )
        if zone_match is not None:
            frac = (zone_match.group(3) or "")[:6]
            sec_part = zone_match.group(2).split(".")[0]
            iso_time = f"{sec_part}.{frac}" if frac else sec_part
            naive = dt.datetime.fromisoformat(f"{zone_match.group(1)}T{iso_time}")
            moment = naive.replace(tzinfo=ZoneInfo(zone_match.group(4))).astimezone(
                dt.UTC
            )
            return {"timestamp_tz": moment.isoformat()}
        offset_match = re.fullmatch(
            r"(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\.(\d+))?\s*([+-]\d{2}:\d{2})",
            text,
        )
        if offset_match is not None:
            frac = (offset_match.group(3) or "")[:6]
            iso_time = (
                f"{offset_match.group(2)}.{frac}" if frac else offset_match.group(2)
            )
            moment = dt.datetime.fromisoformat(
                f"{offset_match.group(1)}T{iso_time}{offset_match.group(4)}"
            ).astimezone(dt.UTC)
            return {"timestamp_tz": moment.isoformat()}
        offset_text = re.sub(r" ([+-]\d{2}:\d{2})$", r"\1", text.replace(" ", "T", 1))
        moment = dt.datetime.fromisoformat(offset_text).astimezone(dt.UTC)
        return {"timestamp_tz": moment.isoformat()}

    if lower_type.startswith("timestamp"):
        text = str(value).strip().replace(" ", "T")
        frac_match = re.fullmatch(r"(.+\.\d{6})\d+", text)
        if frac_match is not None:
            text = frac_match.group(1)
        moment = dt.datetime.fromisoformat(text)
        return {"timestamp": moment.isoformat()}

    if lower_type.startswith("time") and "with time zone" not in lower_type:
        text = str(value).strip()
        frac_match = re.fullmatch(r"(.+\.\d{6})\d+", text)
        if frac_match is not None:
            text = frac_match.group(1)
        return dt.time.fromisoformat(text).isoformat()

    return value


def _quote_trino_text(value: str) -> str:
    """Writes a standard SQL string literal for Trino.

    Args:
        value: Text value to quote.
    """
    escaped = value.replace("'", "''")
    return f"'{escaped}'"


def _bind_trino_parameters(sql: str, values: dict[str, str]) -> str:
    """Replaces :name placeholders outside quoted strings and :: tokens.

    Args:
        sql: Compiled Trino SQL.
        values: Parameter values keyed by name.
    """
    return PARAMETER_PATTERN.sub(
        lambda match: (
            match.group(1)
            or _quote_trino_text(values.get(match.group(2), "parameter"))
        ),
        sql,
    )


def _trino_type(duckdb_type: str) -> str:
    """Maps a DuckDB column type name to its Trino equivalent.

    Args:
        duckdb_type: Type name reported by DuckDB.
    """
    upper = duckdb_type.upper()
    return DUCKDB_TO_TRINO_TYPES.get(upper, upper)


def _trino_literal(value: object, trino_type: str) -> str:
    """Renders one typed Trino literal for inline seed CTEs.

    Args:
        value: Python value read from DuckDB.
        trino_type: Target Trino SQL type.
    """
    if value is None:
        return f"CAST(NULL AS {trino_type})"

    if isinstance(value, bool):
        return f"CAST({'TRUE' if value else 'FALSE'} AS BOOLEAN)"

    if isinstance(value, dt.datetime):
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"

    if isinstance(value, dt.date):
        return f"DATE '{value.isoformat()}'"

    if isinstance(value, Decimal):
        return f"CAST('{format(value, 'f')}' AS {trino_type})"

    if isinstance(value, int | float):
        return f"CAST({value} AS {trino_type})"

    return f"CAST({_quote_trino_text(str(value))} AS {trino_type})"


def _seed_trino_ctes(vector: TruthVector) -> str:
    """Turns DuckDB setup tables of a truth vector into typed Trino CTEs.

    Args:
        vector: Truth vector with DuckDB setup SQL.
    """
    expressions: list[str] = []
    with duckdb.connect() as connection:
        for setup_sql in vector["setup_sql"]:
            connection.execute(setup_sql)

        for setup_sql in vector["setup_sql"]:
            table_match = TABLE_PATTERN.match(setup_sql)
            if table_match is None:
                continue
            table_name = table_match.group(1)
            relation = connection.table(table_name)
            types = [_trino_type(str(name)) for name in relation.types]
            selects = [
                "SELECT "
                + ", ".join(
                    f"{_trino_literal(value, type_name)} AS {column}"
                    for value, type_name, column in zip(
                        row, types, relation.columns, strict=True
                    )
                )
                for row in relation.fetchall()
            ]
            expressions.append(f"{table_name} AS ({' UNION ALL '.join(selects)})")

    return ", ".join(expressions)


def _vector_query(vector: TruthVector, compiled_sql: str) -> str:
    """Builds one self-contained Trino query for a truth vector.

    Args:
        vector: Truth vector supplying mode, table, setup SQL and ordering.
        compiled_sql: Trino SQL emitted by bloodglot.
    """
    bound_sql = _bind_trino_parameters(compiled_sql, vector.get("param_values", {}))
    seeds = _seed_trino_ctes(vector)
    if vector["mode"] == "expr":
        query = f"SELECT {bound_sql} AS result_value FROM {vector['eval_table']}"
        if vector["order_by"] is not None:
            query = f"{query} ORDER BY {vector['order_by']}"
        return f"WITH {seeds} {query}" if seeds else query

    if vector["order_by"] is not None:
        query = f"SELECT * FROM ({bound_sql}) AS result_rows ORDER BY {vector['order_by']}"
        return f"WITH {seeds} {query}" if seeds else query

    return prepend_seed_ctes(bound_sql, seeds) if seeds else bound_sql


def _record_engine(client: TrinoDockerClient) -> dict[str, JsonValue]:
    """Records Trino version, UTC timezone, and EXPLAIN control errors.

    Args:
        client: Live Trino container client.
    """
    _, tz_rows, tz_error = client.query("SELECT current_timezone()")
    if tz_error is not None:
        raise RuntimeError(f"Failed to read Trino timezone: {tz_error}")

    controls: dict[str, StatementError] = {}
    for key, sql in EXPLAIN_CONTROLS.items():
        _, _, error = client.query(f"EXPLAIN {sql}")
        if error is None:
            raise RuntimeError(f"EXPLAIN unexpectedly accepted control query {key}")
        controls[key] = error

    return {
        "dialect": "trino",
        "image": client.image,
        "version": client.server_version,
        "session": {"timezone": str(tz_rows[0][0])},
        "explain_control_errors": controls,
    }


def _record_scalar_probes(client: TrinoDockerClient) -> dict[str, ScalarRecord]:
    """Records the live Trino value and type of every scalar probe in parallel.

    Args:
        client: Live Trino container client.
    """
    tasks = [
        (group, key, sql)
        for group, probes in SCALAR_PROBES.items()
        for key, sql in probes.items()
    ]

    def run_one(item: tuple[str, str, str]) -> tuple[str, ScalarRecord]:
        """Executes one scalar probe in Trino.

        Args:
            item: Tuple of group name, probe key, and SQL expression.
        """
        group, key, sql = item
        column_types, rows, error = client.query(f"SELECT {sql} AS value")
        if error is not None:
            return key, {"group": group, "sql": sql, "error": error}
        return key, {
            "group": group,
            "sql": sql,
            "type": column_types[0],
            "value": rows[0][0],
        }

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(run_one, tasks))

    return dict(results)


def _record_decimal_divisions(client: TrinoDockerClient) -> dict[str, ScalarRecord]:
    """Records the live Trino type and value of every decimal division.

    Args:
        client: Live Trino container client.
    """
    records: dict[str, ScalarRecord] = {}
    for key, division in DECIMAL_DIVISIONS.items():
        sql = f"{division.dividend_sql} / {division.divisor_sql}"
        column_types, rows, error = client.query(f"SELECT {sql} AS value")
        if error is not None:
            raise RuntimeError(f"Trino decimal division {key} failed: {error}")
        records[key] = {
            "group": "decimal_division",
            "sql": sql,
            "type": column_types[0],
            "value": rows[0][0],
        }
    return records


def _compile_forms() -> dict[str, dict[str, str]]:
    """Compiles every cross-dialect compiled form probe to Trino."""
    payloads: list[dict[str, object]] = []
    for form in COMPILED_FORMS.values():
        payload: dict[str, object] = {
            "mode": "expr",
            "source_lang": form.source_language,
            "target_dialect": "trino",
            "text": form.text,
        }
        if form.column_types is not None:
            payload["column_types"] = form.column_types
        payloads.append(payload)

    responses = _evaluate_batch(payloads)
    return {
        key: {
            "status": response["status"],
            "sql": response.get("sql", ""),
            "reason_code": response.get("reason_code", ""),
        }
        for key, response in zip(COMPILED_FORMS, responses, strict=True)
    }


def _record_compiled_forms(client: TrinoDockerClient) -> dict[str, ScalarRecord]:
    """Records live execution or fail-closed status of cross-dialect forms in Trino.

    Args:
        client: Live Trino container client.
    """
    compiled = _compile_forms()

    def run_one(key: str) -> tuple[str, ScalarRecord]:
        """Executes one compiled form in Trino.

        Args:
            key: Compiled form name.
        """
        info = compiled[key]
        if info["status"] != "compiled":
            return key, {
                "group": "compiled_form",
                "sql": "",
                "status": info["status"],
                "reason_code": info["reason_code"],
            }
        sql = info["sql"]
        input_query = COMPILED_FORMS[key].input_query
        executable = (
            f"SELECT {sql} AS value FROM ({input_query}) AS inputs"
            if input_query is not None
            else f"SELECT {sql} AS value"
        )
        column_types, rows, error = client.query(
            executable, time_zone=COMPILED_FORMS[key].time_zone
        )
        if error is not None:
            return key, {
                "group": "compiled_form",
                "sql": sql,
                "status": "compiled",
                "error": error,
            }
        return key, {
            "group": "compiled_form",
            "sql": sql,
            "status": "compiled",
            "type": column_types[0],
            "value": rows[0][0],
        }

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(run_one, list(compiled)))

    return dict(results)


def _record_query_probes(client: TrinoDockerClient) -> dict[str, QueryRecord]:
    """Records the live Trino rows and column types of every query probe.

    Args:
        client: Live Trino container client.
    """

    def run_one(item: tuple[str, str]) -> tuple[str, QueryRecord]:
        """Executes one query probe in Trino.

        Args:
            item: Tuple of probe key and SQL query.
        """
        key, sql = item
        column_types, rows, error = client.query(sql)
        if error is not None:
            raise RuntimeError(f"Trino query probe {key} failed: {error}")
        return key, {"sql": sql, "column_types": column_types, "rows": rows}

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(run_one, list(QUERY_PROBES.items())))

    return dict(results)


def _record_vectors(
    client: TrinoDockerClient, vectors: list[TruthVector] = VECTORS
) -> dict[str, JsonValue]:
    """Executes every compiled truth vector in Trino in parallel and classifies rows.

    Args:
        client: Live Trino container client.
        vectors: Truth vectors to run.
    """
    responses = _evaluate_vectors(
        [
            {
                **_request_payload(vector),
                "target_dialect": "trino",
            }
            for vector in vectors
        ]
    )

    runnable: list[tuple[TruthVector, str, str]] = []
    skipped: dict[str, str] = {}
    for vector in vectors:
        key = vector["id"]
        response = responses[key]
        if response["status"] != "compiled":
            skipped[key] = response["reason_code"]
            continue
        if "SECRET(" in response["sql"]:
            skipped[key] = "secret_reference"
            continue
        compiled_sql = response["sql"]
        runnable.append((vector, compiled_sql, _vector_query(vector, compiled_sql)))

    def run_one(item: tuple[TruthVector, str, str]) -> tuple[str, JsonValue]:
        """Executes one vector query in Trino and classifies its output.

        Args:
            item: Tuple of truth vector, compiled SQL, and full Trino query.
        """
        vector, compiled_sql, query_sql = item
        column_types, rows, error = client.query(query_sql)
        if error is not None:
            return vector["id"], {
                "sql": compiled_sql,
                "outcome": "error",
                "error": error,
            }
        return vector["id"], {
            "sql": compiled_sql,
            "outcome": _classify_rows(rows, vector["expected_rows"]),
            "column_types": column_types,
            "rows": rows,
        }

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = dict(executor.map(run_one, runnable))

    return {"results": results, "skipped": skipped}


def collect_table_free_trino_pairs() -> list[SqlglotPairCase]:
    """Collects deterministic table-free sqlglot Trino, Presto, and Athena pairs."""
    candidates: dict[str, str] = {}
    for pair in _read_sqlglot_pairs():
        source_dialect = pair["source_dialect"]
        target_dialect = pair["target_dialect"]
        if source_dialect in TRINO_PAIR_DIALECTS:
            candidates.setdefault(pair["source_sql"], source_dialect)
        if target_dialect in TRINO_PAIR_DIALECTS:
            candidates.setdefault(pair["target_sql"], target_dialect)

    filtered: list[tuple[str, str, str]] = []
    for sql_text in sorted(candidates):
        dialect = candidates[sql_text]
        if (
            NON_DETERMINISTIC_PATTERN.search(sql_text)
            or EXTRA_NON_DETERMINISTIC_PATTERN.search(sql_text)
            or NON_SCALAR_STATEMENT_PATTERN.match(sql_text)
            or PRIVATE_TEXT_PATTERN.search(sql_text)
        ):
            continue
        try:
            statements = _parse_statements(sql_text, dialect)
        except sqlglot.errors.SqlglotError:
            continue
        if len(statements) != 1:
            continue
        tree = statements[0]
        if (
            tree.find(exp.Table)
            or tree.find(exp.Column)
            or tree.find(exp.Parameter)
            or tree.find(exp.Placeholder)
        ):
            continue
        is_expression = _is_bare_expression(sql_text, dialect)
        if not is_expression:
            if not isinstance(tree, exp.Select):
                continue
            if (
                tree.args.get("from_")
                or tree.args.get("joins")
                or tree.args.get("ctes")
            ):
                continue
            if len(tree.expressions) != 1:
                continue
        filtered.append((dialect, sql_text, "expr" if is_expression else "stmt"))

    trino_responses = _evaluate_batch(
        [
            {
                "mode": mode,
                "source_lang": "trino",
                "target_dialect": "trino",
                "text": sql_text,
            }
            for _, sql_text, mode in filtered
        ]
    )
    duckdb_responses = _evaluate_batch(
        [
            {
                "mode": mode,
                "source_lang": "trino",
                "target_dialect": "duckdb",
                "text": sql_text,
            }
            for _, sql_text, mode in filtered
        ]
    )

    cases: list[SqlglotPairCase] = []
    for (dialect, sql_text, mode), trino_resp, duckdb_resp in zip(
        filtered, trino_responses, duckdb_responses, strict=True
    ):
        if trino_resp["status"] == "compiled" and duckdb_resp["status"] == "compiled":
            cases.append(
                SqlglotPairCase(
                    f"pair_{_digest(sql_text)[:12]}",
                    dialect,
                    sql_text,
                    mode,
                    trino_resp["sql"],
                    duckdb_resp["sql"],
                )
            )
    return cases


def _record_sqlglot_pairs(
    client: TrinoDockerClient,
) -> dict[str, SqlglotPairRecord]:
    """Executes table-free Trino, Presto, and Athena sqlglot pairs live in parallel.

    Args:
        client: Live Trino container client.
    """
    cases = collect_table_free_trino_pairs()

    def run_one(case: SqlglotPairCase) -> tuple[str, SqlglotPairRecord]:
        """Executes one sqlglot pair case in Trino.

        Args:
            case: Compiled sqlglot pair case.
        """
        executable = (
            f"SELECT {case.trino_sql} AS value"
            if case.mode == "expr"
            else case.trino_sql
        )
        column_types, rows, error = client.query(executable)
        entry: SqlglotPairRecord = {
            "source_dialect": case.source_dialect,
            "source_sql": case.source_sql,
            "mode": case.mode,
            "trino_sql": case.trino_sql,
        }
        if error is not None:
            entry["error"] = error
        elif rows and rows[0]:
            entry["row_count"] = len(rows)
            entry["type"] = column_types[0]
            entry["value"] = rows[0][0]
        else:
            entry["row_count"] = 0
            entry["type"] = column_types[0] if column_types else "unknown"
            entry["value"] = None
        return case.key, entry

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = dict(executor.map(run_one, cases))

    return results


def _record_tpch_rows(client: TrinoDockerClient) -> dict[str, TpchRowRecord]:
    """Executes every compiled TPC-H query targeting Trino over the micro-seed CTEs.

    Args:
        client: Live Trino container client.
    """
    responses = _evaluate_batch(
        [
            _statement_payload(query, "duckdb", "trino")
            | {"column_types": TPC_DATE_COLUMN_TYPES}
            for query in _read_tpc_queries("tpc-h")
        ]
    )
    compiled = [
        (f"q{number}", response["sql"])
        for number, response in enumerate(responses, start=1)
        if response["status"] == "compiled"
    ]

    def run_one(item: tuple[str, str]) -> tuple[str, TpchRowRecord]:
        """Executes one seeded TPC-H query in Trino.

        Args:
            item: Tuple of query key and compiled Trino SQL.
        """
        key, compiled_sql = item
        sql_sha256 = _digest(compiled_sql)
        seeded_sql = prepend_seed_ctes(compiled_sql, TPCH_MICRO_SEED_CTES)
        column_types, rows, error = client.query(seeded_sql)
        if error is not None:
            return key, {
                "sql": compiled_sql,
                "sql_sha256": sql_sha256,
                "column_types": [],
                "rows": [],
                "error": error,
            }
        return key, {
            "sql": compiled_sql,
            "sql_sha256": sql_sha256,
            "column_types": column_types,
            "rows": rows,
        }

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = dict(executor.map(run_one, compiled))

    return results


def record_snapshot(image: str = DEFAULT_IMAGE) -> dict[str, JsonValue]:
    """Starts Trino in Docker, records all probes, and removes the container.

    Args:
        image: Docker image tag for Trino.
    """
    with TrinoDockerClient(image=image) as client:
        scalar_probes = _record_scalar_probes(client) | _record_compiled_forms(client)
        return {
            "engine": _record_engine(client),
            "scalar_probes": scalar_probes,
            "query_probes": _record_query_probes(client),
            "decimal_divisions": _record_decimal_divisions(client),
            "vectors": _record_vectors(client),
            FORMS_SECTION: _record_vectors(client, target_vectors("trino")),
            "sqlglot_pairs": _record_sqlglot_pairs(client),
            "tpc_h_rows": _record_tpch_rows(client),
        }


def main() -> None:
    """Records a deterministic Trino snapshot from an ephemeral Docker container."""
    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    parser.add_argument("--output", type=Path, default=SNAPSHOT_PATH)
    arguments = parser.parse_args()

    snapshot = record_snapshot(image=arguments.image)
    text = json.dumps(snapshot, indent=1, ensure_ascii=False, sort_keys=True)
    if PRIVATE_TEXT_PATTERN.search(text):
        raise RuntimeError("Private or ephemeral text leaked into snapshot")

    arguments.output.write_text(f"{text}\n", encoding="utf-8")
    vector_count = len(snapshot["vectors"]["results"])
    pair_count = len(snapshot["sqlglot_pairs"])
    tpch_count = len(snapshot["tpc_h_rows"])
    sys.stdout.write(
        f"Recorded Trino {snapshot['engine']['version']}: "
        f"{vector_count} vectors, {pair_count} sqlglot pairs, {tpch_count} TPC-H queries\n"
    )


if __name__ == "__main__":
    main()
