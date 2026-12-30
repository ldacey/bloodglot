"""Opt-in recorder that captures live PostgreSQL 17 behavior in ephemeral Docker."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import subprocess
import sys
import time
from decimal import Decimal
from pathlib import Path
from types import TracebackType
from typing import NamedTuple, NotRequired, Self, TypedDict

import duckdb
import sqlglot
from record_databricks_e4 import _classify_rows, _digest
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
    _evaluate_batch,
    _is_bare_expression,
    _parse_statements,
    _read_sqlglot_pairs,
    _read_tpc_queries,
    _statement_payload,
)

SNAPSHOT_PATH = Path(__file__).parent / "postgres_17.json"
DEFAULT_IMAGE = "postgres:17-alpine"
TABLE_PATTERN = re.compile(r"CREATE TABLE (\w+)", re.IGNORECASE)
PARAMETER_PATTERN = re.compile(
    r"('(?:[^']|'')*'|\"(?:[^\"]|\"\")*\")|(?<!:):([A-Za-z_]\w*)", re.DOTALL
)
PRIVATE_TEXT_PATTERN = re.compile(
    r"snowflake\W?computing|dapi[0-9a-f]|azuredatabricks|cloud\.databricks"
    r"|warehouse_id|statement_id|Bearer|@\w+\.com|incident \d+"
    r"|projects/(?!bloodglot-test)[a-z0-9-]+|127\.0\.0\.1:\d+"
    r"|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-",
    re.IGNORECASE,
)
EXTRA_NON_DETERMINISTIC_PATTERN = re.compile(
    r"\b(?:NOW|CURRENT_DATETIME|CLOCK_TIMESTAMP|STATEMENT_TIMESTAMP"
    r"|TRANSACTION_TIMESTAMP|GENERATE_UUID|UUID|RAND)\b",
    re.IGNORECASE,
)
DUCKDB_TO_POSTGRES_TYPES = {
    "BIGINT": "BIGINT",
    "BOOLEAN": "BOOLEAN",
    "DATE": "DATE",
    "DOUBLE": "DOUBLE PRECISION",
    "INTEGER": "INTEGER",
    "TIMESTAMP": "TIMESTAMP",
    "VARCHAR": "TEXT",
}

SCALAR_PROBES: dict[str, dict[str, str]] = {
    "engine": {
        "varchar_cast_truncates": "CAST('abcdef' AS VARCHAR(3))",
        "char_cast_pads": "CAST('ab' AS CHAR(4))",
        "char_cast_length": "LENGTH(CAST('ab' AS CHAR(4)))",
        "char_cast_octet_length": "OCTET_LENGTH(CAST('ab' AS CHAR(4)))",
        "char_cast_concat_keeps_spaces": "CAST('ab' AS CHAR(4)) || '!'",
        "char_cast_equals_trimmed": "CAST('ab' AS CHAR(4)) = 'ab'",
    },
    "numeric": {
        "integer_division_half": "1 / 2",
        "integer_division_seven_two": "7 / 2",
        "integer_division_negative": "-7 / 2",
        "integer_division_third": "1 / 3",
        "decimal_division": "CAST(1 AS NUMERIC(10, 2)) / CAST(3 AS NUMERIC(10, 2))",
        "wide_decimal_division": "CAST(1 AS NUMERIC(20, 4)) / CAST(3 AS NUMERIC(10, 2))",
        "decimal_division_above_one": "CAST(10 AS NUMERIC(10, 2)) / CAST(3 AS NUMERIC(10, 2))",
        "decimal_division_equal_leading_digits": (
            "CAST(5.5 AS NUMERIC(10, 2)) / CAST(5.3 AS NUMERIC(10, 2))"
        ),
        "decimal_division_large_quotient": (
            "CAST(123456789 AS NUMERIC(12, 2)) / CAST(7 AS NUMERIC(10, 2))"
        ),
        "decimal_division_scale_floor": (
            "CAST(50000000000000000 AS NUMERIC(20, 2)) / CAST(3 AS NUMERIC(10, 2))"
        ),
        "decimal_division_tie": (
            "CAST(393217 AS NUMERIC(10, 2)) / CAST(131072 AS NUMERIC(10, 2))"
        ),
        "decimal_division_negative_tie": (
            "CAST(-393217 AS NUMERIC(10, 2)) / CAST(131072 AS NUMERIC(10, 2))"
        ),
        "decimal_division_zero_numerator": (
            "CAST(0 AS NUMERIC(10, 2)) / CAST(3 AS NUMERIC(10, 2))"
        ),
        "integer_over_decimal_division": "1 / CAST(3 AS NUMERIC(10, 2))",
        "decimal_over_integer_division": "CAST(2 AS NUMERIC(10, 2)) / 3",
        "decimal_literal_division": "1.0 / 3",
        "decimal_division_small_quotient": (
            "CAST(0.01 AS NUMERIC(10, 2)) / CAST(300 AS NUMERIC(10, 2))"
        ),
        "decimal_division_smallest_quotient": (
            "CAST(0.01 AS NUMERIC(10, 2)) / CAST(99999999.99 AS NUMERIC(10, 2))"
        ),
        "decimal_division_small_exact_quotient": (
            "CAST(0.0001 AS NUMERIC(20, 4)) / CAST(100 AS NUMERIC(10, 2))"
        ),
        "decimal_division_of_rounded_quotient": (
            "ROUND(CAST(2 AS NUMERIC(10, 2)) / CAST(3 AS NUMERIC(10, 2)), 4)"
            " / CAST(7 AS NUMERIC(10, 2))"
        ),
        "decimal_division_of_cast_quotient": (
            "CAST(CAST(2 AS NUMERIC(10, 2)) / CAST(3 AS NUMERIC(10, 2)) AS NUMERIC(18, 6))"
            " / CAST(7 AS NUMERIC(10, 2))"
        ),
        "decimal_quotient_times_decimal": (
            "CAST(2 AS NUMERIC(10, 2)) / CAST(3 AS NUMERIC(10, 2)) * CAST(7 AS NUMERIC(10, 2))"
        ),
        "decimal_quotient_plus_integer": (
            "CAST(2 AS NUMERIC(10, 2)) / CAST(3 AS NUMERIC(10, 2)) + 1"
        ),
        "extracted_year_division": "EXTRACT(YEAR FROM DATE '2024-05-15') / 5",
        "decimal_to_int_round_up": "CAST(2.7 AS INT)",
        "negative_decimal_to_int": "CAST(-2.7 AS INT)",
        "decimal_tie_even_to_int": "CAST(2.5 AS INT)",
        "decimal_tie_odd_to_int": "CAST(1.5 AS INT)",
        "negative_decimal_tie_to_int": "CAST(-2.5 AS INT)",
        "double_tie_even_to_int": "CAST(CAST(2.5 AS DOUBLE PRECISION) AS INT)",
        "double_tie_odd_to_int": "CAST(CAST(1.5 AS DOUBLE PRECISION) AS INT)",
        "negative_double_tie_to_int": "CAST(CAST(-2.5 AS DOUBLE PRECISION) AS INT)",
        "double_fraction_to_int": "CAST(CAST(2.7 AS DOUBLE PRECISION) AS INT)",
        "round_decimal_tie_even": "ROUND(2.5, 0)",
        "round_decimal_tie_odd": "ROUND(1.5, 0)",
        "round_negative_decimal_tie": "ROUND(-2.5, 0)",
        "trunc_positive_decimal": "TRUNC(2.7)",
        "trunc_negative_decimal": "TRUNC(-2.7)",
    },
    "text": {
        "concat_null_skips": "CONCAT('a', NULL, 'b')",
        "concat_all_nulls": "CONCAT(NULL, NULL)",
        "concat_operator_null": "'a' || CAST(NULL AS TEXT)",
        "concat_ws_null": "CONCAT_WS('-', 'a', NULL, 'b')",
        "concat_ws_all_null": "CONCAT_WS('-', CAST(NULL AS TEXT), CAST(NULL AS TEXT))",
        "greatest_null_ignores": "GREATEST(5, NULL, 2)",
        "least_null_ignores": "LEAST(5, NULL, 2)",
        "greatest_all_null": "GREATEST(CAST(NULL AS INT), CAST(NULL AS INT))",
        "split_part_first": "SPLIT_PART('a-b-c', '-', 1)",
        "split_part_middle": "SPLIT_PART('a-b-c', '-', 2)",
        "split_part_negative": "SPLIT_PART('a-b-c', '-', -1)",
        "split_part_out_of_range": "SPLIT_PART('a-b-c', '-', 5)",
        "starts_with_match": "STARTS_WITH('abcdef', 'abc')",
        "starts_with_case": "STARTS_WITH('abcdef', 'ABC')",
        "starts_with_null": "STARTS_WITH('abcdef', NULL)",
        "ends_with_right": "RIGHT('abcdef', 3) = 'def'",
        "contains_strpos": "STRPOS('abcdef', 'bcd') > 0",
        "contains_empty": "STRPOS('abcdef', '') > 0",
        "substring_from_for": "SUBSTRING('abcdef' FROM 2 FOR 3)",
        "substring_zero_start": "SUBSTRING('abcdef', 0, 3)",
        "left_prefix": "LEFT('abcdef', 3)",
        "right_suffix": "RIGHT('abcdef', 3)",
        "trim_characters": "TRIM(BOTH '0' FROM '00120030')",
        "null_safe_both_null": "CAST(NULL AS TEXT) IS NOT DISTINCT FROM NULL",
        "null_safe_value_null": "'a' IS NOT DISTINCT FROM NULL",
        "regexp_replace_global": r"REGEXP_REPLACE('a1b2', '([0-9])', '<\1>', 'g')",
    },
    "temporal": {
        "date_plus_integer_days": "DATE '2024-01-01' + 3",
        "date_plus_interval_days": "DATE '2024-01-01' + INTERVAL '3 days'",
        "date_plus_interval_month_clamp": "DATE '2024-01-31' + INTERVAL '1 month'",
        "date_plus_interval_leap_month": "DATE '2024-02-29' + INTERVAL '1 month'",
        "date_subtract_date": "DATE '2024-01-06' - DATE '2024-01-01'",
        "extract_dow_sunday": "EXTRACT(DOW FROM DATE '2024-01-07')",
        "extract_isodow_sunday": "EXTRACT(ISODOW FROM DATE '2024-01-07')",
        "extract_week_monday": "EXTRACT(WEEK FROM DATE '2024-01-01')",
        "extract_fractional_second": "EXTRACT(SECOND FROM TIMESTAMP '2024-06-15 09:30:12.345')",
        "extract_hour_timestamptz": "EXTRACT(HOUR FROM TIMESTAMPTZ '2024-06-15 09:30:00+05:00')",
        "date_trunc_month": "DATE_TRUNC('month', TIMESTAMP '2024-05-15 13:45:09')",
        "to_date_pattern": "TO_DATE('2024-05-15', 'YYYY-MM-DD')",
        "to_char_timestamp": "TO_CHAR(TIMESTAMP '2024-05-15 13:45:09', 'YYYY-MM-DD HH24:MI:SS')",
    },
}

GROUPING_ROWS = (
    "SELECT CAST(NULL AS TEXT) AS a, 'x' AS b UNION ALL SELECT 'p', 'x'"
    " UNION ALL SELECT 'p', 'y'"
)
DEVIATION_ROWS = (
    "SELECT 1 AS g, CAST(5 AS DOUBLE PRECISION) AS v"
    " UNION ALL SELECT 2, CAST(2 AS DOUBLE PRECISION)"
    " UNION ALL SELECT 2, CAST(4 AS DOUBLE PRECISION)"
    " UNION ALL SELECT 2, CAST(4 AS DOUBLE PRECISION)"
)
COLLECTED_ROWS = (
    "SELECT 1 AS k, 'b' AS v UNION ALL SELECT 2, CAST(NULL AS TEXT)"
    " UNION ALL SELECT 3, 'a' UNION ALL SELECT 4, 'b'"
)
ONLY_NULL_ROWS = "SELECT CAST(NULL AS TEXT) AS v"
UTC_WINDOW_ROWS = (
    "SELECT TIMESTAMP '1970-01-01 00:00:00'"
    " + (EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) - 1) * INTERVAL '1 second' AS earliest,"
    " TIMESTAMP '1970-01-01 00:00:00'"
    " + (EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) + 1) * INTERVAL '1 second' AS latest"
)
AVERAGED_DECIMAL_ROWS = (
    "SELECT 1 AS k, CAST(1 AS NUMERIC(10, 2)) AS v"
    " UNION ALL SELECT 2, CAST(1 AS NUMERIC(10, 2))"
    " UNION ALL SELECT 3, CAST(2 AS NUMERIC(10, 2))"
)

SEVEN_ROWS = " UNION ALL ".join(f"SELECT {number} AS n" for number in range(7))

QUERY_PROBES: dict[str, str] = {
    "average_of_integers": (
        "WITH t AS (SELECT 1 AS v UNION ALL SELECT 1 UNION ALL SELECT 2)"
        " SELECT AVG(v) AS m FROM t"
    ),
    "average_of_decimals": (
        "WITH t AS (SELECT CAST(1 AS NUMERIC(10, 2)) AS v"
        " UNION ALL SELECT CAST(1 AS NUMERIC(10, 2))"
        " UNION ALL SELECT CAST(2 AS NUMERIC(10, 2)))"
        " SELECT AVG(v) AS m FROM t"
    ),
    "average_below_one": (
        "WITH t AS (SELECT 0 AS v UNION ALL SELECT 0 UNION ALL SELECT 1)"
        " SELECT AVG(v) AS m FROM t"
    ),
    "average_of_large_integers": (
        "WITH t AS (SELECT 1000000 AS v UNION ALL SELECT 1000000 UNION ALL SELECT 1000001)"
        " SELECT AVG(v) AS m FROM t"
    ),
    "average_of_negative_decimals": (
        f"WITH t AS ({AVERAGED_DECIMAL_ROWS})"
        " SELECT AVG(-v) AS m FROM t"
    ),
    "average_of_distinct_integers": (
        "WITH t AS (SELECT 1 AS v UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 5)"
        " SELECT AVG(DISTINCT v) AS m FROM t"
    ),
    "average_with_filter": (
        "WITH t AS (SELECT 1 AS v UNION ALL SELECT 2 UNION ALL SELECT 2 UNION ALL SELECT 3)"
        " SELECT AVG(v) FILTER (WHERE v > 1) AS m FROM t"
    ),
    "average_with_empty_filter": (
        "WITH t AS (SELECT 1 AS v UNION ALL SELECT 2)"
        " SELECT AVG(v) FILTER (WHERE v > 5) AS m FROM t"
    ),
    "average_with_filter_over_window": (
        f"WITH t AS ({AVERAGED_DECIMAL_ROWS})"
        " SELECT k, AVG(v) FILTER (WHERE k > 1) OVER (ORDER BY k) AS m FROM t"
    ),
    "average_of_small_decimals": (
        f"WITH d AS ({SEVEN_ROWS}), t AS (SELECT CAST(CASE WHEN a.n + b.n + c.n = 0"
        " THEN 0.01 ELSE 0.00 END AS NUMERIC(10, 2)) AS v"
        " FROM d AS a CROSS JOIN d AS b CROSS JOIN d AS c)"
        " SELECT AVG(v) AS m FROM t"
    ),
    "ratio_of_sums": (
        f"WITH t AS ({AVERAGED_DECIMAL_ROWS})"
        " SELECT SUM(CASE WHEN k = 3 THEN v ELSE 0 END) / SUM(v + 1) AS m FROM t"
    ),
    "share_of_rows": (
        f"WITH t AS ({AVERAGED_DECIMAL_ROWS})"
        " SELECT v, COUNT(*) / SUM(COUNT(*)) OVER () AS m FROM t GROUP BY v"
    ),
    "division_of_bigint_sum": (
        "WITH t AS (SELECT CAST(5 AS BIGINT) AS v UNION ALL SELECT CAST(5 AS BIGINT))"
        " SELECT SUM(v) / 4 AS m FROM t"
    ),
    "division_of_integer_sum": (
        "WITH t AS (SELECT 5 AS v UNION ALL SELECT 5) SELECT SUM(v) / 4 AS m FROM t"
    ),
    "quotient_in_group_by": (
        f"WITH t AS ({AVERAGED_DECIMAL_ROWS})"
        " SELECT v / CAST(3 AS NUMERIC(10, 2)) AS m, COUNT(*) AS n FROM t"
        " GROUP BY v / CAST(3 AS NUMERIC(10, 2)) HAVING SUM(v) / COUNT(*) > 0"
    ),
    "average_over_window": (
        f"WITH t AS ({AVERAGED_DECIMAL_ROWS})"
        " SELECT k, AVG(v) OVER (ORDER BY k) AS m FROM t"
    ),
    "string_agg_ordered": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT STRING_AGG(v, ',' ORDER BY k) AS s FROM t"
    ),
    "string_agg_distinct": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT STRING_AGG(DISTINCT v, ',' ORDER BY v) AS s FROM t"
    ),
    "string_agg_only_null": (
        f"WITH t AS ({ONLY_NULL_ROWS})"
        " SELECT STRING_AGG(v, ',') AS s FROM t"
    ),
    "array_agg_ordered_with_nulls": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT ARRAY_AGG(v ORDER BY k) AS xs FROM t"
    ),
    "array_agg_filter_non_null": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT ARRAY_AGG(v ORDER BY k) FILTER (WHERE v IS NOT NULL) AS xs FROM t"
    ),
    "array_agg_distinct": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT ARRAY_AGG(DISTINCT v ORDER BY v) FILTER (WHERE v IS NOT NULL) AS xs FROM t"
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
    """Source expression compiled to PostgreSQL and executed or checked for fail-closed."""

    source_language: str
    text: str
    input_query: str | None = None
    column_types: dict[str, str] | None = None
    time_zone: str = "UTC"


COMPILED_FORMS: dict[str, CompiledForm] = {
    "try_cast_databricks_fail_closed": CompiledForm(
        "databricks", "TRY_CAST('2.7' AS INT)"
    ),
    "try_cast_tsql_fail_closed": CompiledForm("tsql", "TRY_CAST('2.7' AS INT)"),
    "try_cast_duckdb_fail_closed": CompiledForm("duckdb", "TRY_CAST('abc' AS INT)"),
    "safe_cast_bigquery_fail_closed": CompiledForm(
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
    "snowflake_array_agg_ignore_nulls": CompiledForm(
        "snowflake", "ARRAY_AGG(v) WITHIN GROUP (ORDER BY k)", COLLECTED_ROWS
    ),
    "sapopensql_utcl_current_outside_utc": CompiledForm(
        "sapopensql",
        "CASE WHEN utcl_current( ) BETWEEN earliest AND latest THEN 1 ELSE 0 END",
        UTC_WINDOW_ROWS,
        time_zone="America/New_York",
    ),
}

EXPLAIN_CONTROLS: dict[str, str] = {
    "unknown_column": "SELECT nonexistent_col FROM (SELECT 1 AS a) AS good",
    "wrong_argument_type": "SELECT DATE_TRUNC('month', TRUE)",
}


class SqlglotPairCase(NamedTuple):
    """Deterministic table-free sqlglot PostgreSQL pair compiled to both targets."""

    key: str
    source_sql: str
    mode: str
    postgres_sql: str
    duckdb_sql: str


class StatementError(TypedDict):
    """Sanitized SQLSTATE and first-line message for a rejected PostgreSQL statement."""

    sqlstate: str
    message: str


class QueryRecord(TypedDict):
    """Live rows and column types of one PostgreSQL query."""

    sql: str
    column_types: list[str]
    rows: list[list[JsonValue]]


class ScalarRecord(TypedDict):
    """Live value, type, status or error of one PostgreSQL expression."""

    group: str
    sql: str
    status: NotRequired[str]
    reason_code: NotRequired[str]
    type: NotRequired[str]
    value: NotRequired[JsonValue]
    error: NotRequired[StatementError]


class SqlglotPairRecord(TypedDict):
    """Live value or error of one table-free sqlglot PostgreSQL pair."""

    source_sql: str
    mode: str
    postgres_sql: str
    row_count: NotRequired[int]
    type: NotRequired[str]
    value: NotRequired[JsonValue]
    error: NotRequired[StatementError]


class TpchRowRecord(TypedDict):
    """Live rows and column types of one seeded TPC-H query in PostgreSQL."""

    sql: str
    sql_sha256: str
    column_types: list[str]
    rows: list[list[JsonValue]]
    error: NotRequired[StatementError]


class PostgresDockerClient:
    """Manages an ephemeral PostgreSQL 17 Docker container and runs UTC queries."""

    def __init__(self, image: str = DEFAULT_IMAGE) -> None:
        """Initializes container configuration without starting Docker.

        Args:
            image: Docker image tag for PostgreSQL.
        """
        self.image = image
        self.container_id: str | None = None
        self.connection = None
        self.type_names: dict[int, str] = {}

    def __enter__(self) -> Self:
        """Starts the ephemeral container, waits for readiness, and opens a connection."""
        import psycopg

        self.container_id = subprocess.check_output(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "-e",
                "POSTGRES_PASSWORD=postgres",
                "-e",
                "POSTGRES_HOST_AUTH_METHOD=trust",
                "-p",
                "127.0.0.1::5432",
                self.image,
            ],
            text=True,
        ).strip()

        try:
            port_output = subprocess.check_output(
                ["docker", "port", self.container_id, "5432/tcp"],
                text=True,
            ).strip()
            host_port = int(port_output.splitlines()[0].rsplit(":", 1)[1])

            last_error: Exception | None = None
            for _ in range(80):
                try:
                    self.connection = psycopg.connect(
                        host="127.0.0.1",
                        port=host_port,
                        user="postgres",
                        dbname="postgres",
                        autocommit=False,
                    )
                    break
                except Exception as error:
                    last_error = error
                    time.sleep(0.25)

            if self.connection is None:
                raise RuntimeError(f"PostgreSQL container failed to start: {last_error}")

            with self.connection.cursor() as cursor:
                cursor.execute("SET TIME ZONE 'UTC'")
                cursor.execute("SELECT oid, format_type(oid, NULL) FROM pg_type")
                self.type_names = {int(oid): str(name) for oid, name in cursor.fetchall()}
            self.connection.commit()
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
        """Closes the connection and forcibly removes the ephemeral container.

        Args:
            error_type: Type of the raised error.
            error: Raised error.
            traceback: Traceback of the raised error.
        """
        try:
            if self.connection is not None:
                self.connection.close()
        finally:
            self.connection = None
            if self.container_id is not None:
                subprocess.run(
                    ["docker", "rm", "-f", self.container_id],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    check=False,
                )
                self.container_id = None

    def query(
        self,
        sql: str,
        setup_statements: list[tuple[str, list[object] | None]] | None = None,
        time_zone: str = "UTC",
    ) -> tuple[list[str], list[list[JsonValue]], StatementError | None]:
        """Executes one query inside a rolled-back transaction and returns encoded rows.

        Args:
            sql: PostgreSQL statement to execute.
            setup_statements: Optional temporary DDL/DML statements executed before sql.
            time_zone: Session time zone name.
        """
        import psycopg

        assert self.connection is not None
        try:
            with self.connection.cursor() as cursor:
                cursor.execute(f"SET LOCAL TIME ZONE '{time_zone}'")
                for statement, params in setup_statements or []:
                    if params is None:
                        cursor.execute(statement)
                    else:
                        cursor.execute(statement, params)
                cursor.execute(sql)
                if cursor.description is None:
                    column_types: list[str] = []
                    encoded_rows: list[list[JsonValue]] = []
                else:
                    column_types = [
                        self.type_names.get(column.type_code, f"oid:{column.type_code}")
                        for column in cursor.description
                    ]
                    raw_rows = cursor.fetchall()
                    encoded_rows = [
                        [
                            _encode_postgres_value(value, type_name)
                            for value, type_name in zip(row, column_types, strict=True)
                        ]
                        for row in raw_rows
                    ]
            self.connection.rollback()
            return column_types, encoded_rows, None
        except psycopg.Error as error:
            self.connection.rollback()
            return [], [], _describe_error(error)


def _describe_error(error: Exception) -> StatementError:
    """Extracts the SQLSTATE and sanitized first line of a psycopg error.

    Args:
        error: Database error raised by psycopg.
    """
    sqlstate = getattr(error, "sqlstate", None) or ""
    raw_message = str(error).strip()
    first_line = raw_message.splitlines()[0] if raw_message else ""
    return {"sqlstate": str(sqlstate), "message": first_line[:400]}


def _encode_postgres_value(value: object, type_name: str) -> JsonValue:
    """Encodes a typed psycopg Python value as deterministic JSON.

    Args:
        value: Python value returned by psycopg.
        type_name: Formatted PostgreSQL type name from pg_type.
    """
    if value is None:
        return None

    if isinstance(value, bool):
        return value

    if isinstance(value, list):
        element_type = type_name[:-2] if type_name.endswith("[]") else "text"
        return [_encode_postgres_value(item, element_type) for item in value]

    if isinstance(value, Decimal):
        if value.is_nan() or value.is_infinite():
            return str(value)
        return {"decimal": format(value.normalize() + 0, "f")}

    if isinstance(value, float):
        return float(f"{value:.15g}")

    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            return {"timestamp_tz": value.astimezone(dt.UTC).isoformat()}
        return {"timestamp": value.isoformat()}

    if isinstance(value, dt.date):
        return {"date": value.isoformat()}

    if isinstance(value, dt.time):
        return value.isoformat()

    if isinstance(value, dt.timedelta):
        return str(value)

    if isinstance(value, bytes | bytearray | memoryview):
        return bytes(value).hex()

    return value


def _quote_postgres_text(value: str) -> str:
    """Writes a standard-conforming PostgreSQL string literal.

    Args:
        value: String text to quote.
    """
    escaped = value.replace("'", "''")
    return f"'{escaped}'"


def _bind_postgres_parameters(sql: str, values: dict[str, str]) -> str:
    """Replaces :name placeholders outside quoted strings and :: casts.

    Args:
        sql: Compiled PostgreSQL SQL.
        values: Parameter values keyed by name.
    """
    return PARAMETER_PATTERN.sub(
        lambda match: (
            match.group(1)
            or _quote_postgres_text(values.get(match.group(2), "parameter"))
        ),
        sql,
    )


def _postgres_type(duckdb_type: str) -> str:
    """Maps a DuckDB column type name to its PostgreSQL equivalent.

    Args:
        duckdb_type: Type name reported by DuckDB.
    """
    upper = duckdb_type.upper()
    if upper.startswith("DECIMAL"):
        return upper.replace("DECIMAL", "NUMERIC", 1)
    return DUCKDB_TO_POSTGRES_TYPES.get(upper, upper)


def _vector_setup_statements(
    vector: TruthVector,
) -> list[tuple[str, list[object] | None]]:
    """Extracts seeded tables from DuckDB and emits PostgreSQL temp table statements.

    Args:
        vector: Truth vector with DuckDB setup SQL.
    """
    statements: list[tuple[str, list[object] | None]] = []
    with duckdb.connect() as connection:
        for setup_sql in vector["setup_sql"]:
            connection.execute(setup_sql)

        for setup_sql in vector["setup_sql"]:
            table_match = TABLE_PATTERN.match(setup_sql)
            if table_match is None:
                continue
            table_name = table_match.group(1)
            relation = connection.table(table_name)
            column_defs = ", ".join(
                f"{column} {_postgres_type(str(type_name))}"
                for column, type_name in zip(
                    relation.columns, relation.types, strict=True
                )
            )
            statements.append(
                (f"CREATE TEMP TABLE {table_name} ({column_defs})", None)
            )
            placeholders = ", ".join(["%s"] * len(relation.columns))
            insert_sql = f"INSERT INTO {table_name} VALUES ({placeholders})"
            for row in relation.fetchall():
                statements.append((insert_sql, list(row)))

    return statements


def _vector_query(vector: TruthVector, compiled_sql: str) -> str:
    """Builds the executable PostgreSQL query for one truth vector.

    Args:
        vector: Truth vector that supplies the mode, table, and ordering.
        compiled_sql: PostgreSQL SQL emitted by bloodglot.
    """
    bound_sql = _bind_postgres_parameters(compiled_sql, vector.get("param_values", {}))
    if vector["mode"] == "expr":
        query = f"SELECT {bound_sql} AS result_value FROM {vector['eval_table']}"
        if vector["order_by"] is not None:
            query = f"{query} ORDER BY {vector['order_by']}"
        return query

    if vector["order_by"] is not None:
        return (
            f"SELECT * FROM ({bound_sql}) AS result_rows ORDER BY {vector['order_by']}"
        )
    return bound_sql


def _record_engine(client: PostgresDockerClient) -> dict[str, JsonValue]:
    """Records PostgreSQL version, session parameters, and EXPLAIN control errors.

    Args:
        client: Live PostgreSQL container client.
    """
    _, version_rows, version_error = client.query(
        "SELECT current_setting('server_version'),"
        " current_setting('server_encoding'),"
        " current_setting('standard_conforming_strings'),"
        " current_setting('TimeZone')"
    )
    if version_error is not None:
        raise RuntimeError(f"Failed to read PostgreSQL version: {version_error}")

    server_version, encoding, conforming_strings, timezone = version_rows[0]

    controls: dict[str, StatementError] = {}
    for key, sql in EXPLAIN_CONTROLS.items():
        _, _, error = client.query(f"EXPLAIN {sql}")
        if error is None:
            raise RuntimeError(f"EXPLAIN unexpectedly accepted control query {key}")
        controls[key] = error

    return {
        "dialect": "postgres",
        "image": client.image,
        "version": str(server_version),
        "session": {
            "server_encoding": str(encoding),
            "standard_conforming_strings": str(conforming_strings),
            "timezone": str(timezone),
        },
        "explain_control_errors": controls,
    }


def _record_scalar_probes(client: PostgresDockerClient) -> dict[str, ScalarRecord]:
    """Records the live PostgreSQL value and type of every scalar probe.

    Args:
        client: Live PostgreSQL container client.
    """
    records: dict[str, ScalarRecord] = {}
    for group, probes in SCALAR_PROBES.items():
        for key, sql in probes.items():
            column_types, rows, error = client.query(f"SELECT {sql} AS value")
            if error is not None:
                records[key] = {"group": group, "sql": sql, "error": error}
                continue
            records[key] = {
                "group": group,
                "sql": sql,
                "type": column_types[0],
                "value": rows[0][0],
            }

    return records


def _compile_forms() -> dict[str, dict[str, str]]:
    """Compiles every compiled form probe to PostgreSQL through bloodglot."""
    payloads: list[dict[str, object]] = []
    for form in COMPILED_FORMS.values():
        payload: dict[str, object] = {
            "mode": "expr",
            "source_lang": form.source_language,
            "target_dialect": "postgres",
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


def _record_compiled_forms(client: PostgresDockerClient) -> dict[str, ScalarRecord]:
    """Records execution or fail-closed status of cross-dialect forms targeting PostgreSQL.

    Args:
        client: Live PostgreSQL container client.
    """
    compiled = _compile_forms()
    records: dict[str, ScalarRecord] = {}
    for key, info in compiled.items():
        if info["status"] != "compiled":
            records[key] = {
                "group": "compiled_form",
                "sql": "",
                "status": info["status"],
                "reason_code": info["reason_code"],
            }
            continue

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
            records[key] = {
                "group": "compiled_form",
                "sql": sql,
                "status": "compiled",
                "error": error,
            }
            continue

        records[key] = {
            "group": "compiled_form",
            "sql": sql,
            "status": "compiled",
            "type": column_types[0],
            "value": rows[0][0],
        }

    return records


def _record_query_probes(client: PostgresDockerClient) -> dict[str, QueryRecord]:
    """Records the live PostgreSQL rows and types of every query probe.

    Args:
        client: Live PostgreSQL container client.
    """
    records: dict[str, QueryRecord] = {}
    for key, sql in QUERY_PROBES.items():
        column_types, rows, error = client.query(sql)
        if error is not None:
            raise RuntimeError(f"PostgreSQL query probe {key} failed: {error}")
        records[key] = {"sql": sql, "column_types": column_types, "rows": rows}

    return records


def _record_vectors(
    client: PostgresDockerClient, vectors: list[TruthVector] = VECTORS
) -> dict[str, JsonValue]:
    """Executes every compiled truth vector in PostgreSQL 17 and classifies its rows.

    Args:
        client: Live PostgreSQL container client.
        vectors: Truth vectors to run.
    """
    responses = _evaluate_vectors(
        [
            {
                **_request_payload(vector),
                "target_dialect": "postgres",
            }
            for vector in vectors
        ]
    )

    results: dict[str, JsonValue] = {}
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
        setup_statements = _vector_setup_statements(vector)
        query_sql = _vector_query(vector, compiled_sql)
        column_types, rows, error = client.query(query_sql, setup_statements)
        if error is not None:
            results[key] = {
                "sql": compiled_sql,
                "outcome": "error",
                "error": error,
            }
            continue

        results[key] = {
            "sql": compiled_sql,
            "outcome": _classify_rows(rows, vector["expected_rows"]),
            "column_types": column_types,
            "rows": rows,
        }

    return {"results": results, "skipped": skipped}


def collect_table_free_postgres_pairs() -> list[SqlglotPairCase]:
    """Collects deterministic table-free sqlglot PostgreSQL pairs compiled to both targets."""
    candidates: dict[str, bool] = {}
    for pair in _read_sqlglot_pairs():
        source_dialect = pair["source_dialect"]
        target_dialect = pair["target_dialect"]
        if source_dialect == "postgres":
            candidates.setdefault(pair["source_sql"], True)
        if target_dialect == "postgres":
            candidates.setdefault(pair["target_sql"], True)

    filtered: list[tuple[str, str]] = []
    for sql_text in sorted(candidates):
        if (
            NON_DETERMINISTIC_PATTERN.search(sql_text)
            or EXTRA_NON_DETERMINISTIC_PATTERN.search(sql_text)
            or NON_SCALAR_STATEMENT_PATTERN.match(sql_text)
            or PRIVATE_TEXT_PATTERN.search(sql_text)
        ):
            continue
        try:
            statements = _parse_statements(sql_text, "postgres")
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
        is_expression = _is_bare_expression(sql_text, "postgres")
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
        filtered.append((sql_text, "expr" if is_expression else "stmt"))

    postgres_responses = _evaluate_batch(
        [
            {
                "mode": mode,
                "source_lang": "postgres",
                "target_dialect": "postgres",
                "text": sql_text,
            }
            for sql_text, mode in filtered
        ]
    )
    duckdb_responses = _evaluate_batch(
        [
            {
                "mode": mode,
                "source_lang": "postgres",
                "target_dialect": "duckdb",
                "text": sql_text,
            }
            for sql_text, mode in filtered
        ]
    )

    cases: list[SqlglotPairCase] = []
    for (sql_text, mode), postgres_resp, duckdb_resp in zip(
        filtered, postgres_responses, duckdb_responses, strict=True
    ):
        if postgres_resp["status"] == "compiled" and duckdb_resp["status"] == "compiled":
            cases.append(
                SqlglotPairCase(
                    f"pair_{_digest(sql_text)[:12]}",
                    sql_text,
                    mode,
                    postgres_resp["sql"],
                    duckdb_resp["sql"],
                )
            )
    return cases


def _record_sqlglot_pairs(
    client: PostgresDockerClient,
) -> dict[str, SqlglotPairRecord]:
    """Executes every compiled table-free PostgreSQL sqlglot pair live.

    Args:
        client: Live PostgreSQL container client.
    """
    cases = collect_table_free_postgres_pairs()
    records: dict[str, SqlglotPairRecord] = {}
    for case in cases:
        executable = (
            f"SELECT {case.postgres_sql} AS value"
            if case.mode == "expr"
            else case.postgres_sql
        )
        column_types, rows, error = client.query(executable)
        entry: SqlglotPairRecord = {
            "source_sql": case.source_sql,
            "mode": case.mode,
            "postgres_sql": case.postgres_sql,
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
        records[case.key] = entry

    return records


def _record_tpch_rows(client: PostgresDockerClient) -> dict[str, TpchRowRecord]:
    """Executes every compiled TPC-H query targeting PostgreSQL over the micro-seed CTEs.

    Args:
        client: Live PostgreSQL container client.
    """
    responses = _evaluate_batch(
        [
            _statement_payload(query, "duckdb", "postgres")
            for query in _read_tpc_queries("tpc-h")
        ]
    )

    records: dict[str, TpchRowRecord] = {}
    for number, response in enumerate(responses, start=1):
        if response["status"] != "compiled":
            continue
        key = f"q{number}"
        compiled_sql = response["sql"]
        sql_sha256 = _digest(compiled_sql)
        seeded_sql = prepend_seed_ctes(compiled_sql, TPCH_MICRO_SEED_CTES)
        column_types, rows, error = client.query(seeded_sql)
        if error is not None:
            records[key] = {
                "sql": compiled_sql,
                "sql_sha256": sql_sha256,
                "column_types": [],
                "rows": [],
                "error": error,
            }
            continue
        records[key] = {
            "sql": compiled_sql,
            "sql_sha256": sql_sha256,
            "column_types": column_types,
            "rows": rows,
        }

    return records


def record_snapshot(image: str = DEFAULT_IMAGE) -> dict[str, JsonValue]:
    """Starts PostgreSQL 17 in Docker, records all probes, and removes the container.

    Args:
        image: Docker image tag for PostgreSQL.
    """
    with PostgresDockerClient(image=image) as client:
        scalar_probes = _record_scalar_probes(client) | _record_compiled_forms(client)
        return {
            "engine": _record_engine(client),
            "scalar_probes": scalar_probes,
            "query_probes": _record_query_probes(client),
            "vectors": _record_vectors(client),
            FORMS_SECTION: _record_vectors(client, target_vectors("postgres")),
            "sqlglot_pairs": _record_sqlglot_pairs(client),
            "tpc_h_rows": _record_tpch_rows(client),
        }


def main() -> None:
    """Records a deterministic PostgreSQL 17 snapshot from an ephemeral Docker container."""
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
        f"Recorded PostgreSQL {snapshot['engine']['version']}: "
        f"{vector_count} vectors, {pair_count} sqlglot pairs, {tpch_count} TPC-H queries\n"
    )


if __name__ == "__main__":
    main()
