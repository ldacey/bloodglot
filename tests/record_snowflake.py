"""Opt-in recorder that captures live Snowflake behavior for offline judges."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import re
import sys
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, NamedTuple, NotRequired, Self, TypedDict

import sqlglot
from record_databricks_e4 import (
    NamedQuery,
    StubColumns,
    _batched,
    _bind_parameters,
    _classify_rows,
    _collect_stub_columns,
    _digest,
    _find_failed_query,
    _seed_table_expressions,
    _unaggregated_group_columns,
)
from sqlglot import exp
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from test_corpus_truth_vectors import (
    VECTORS,
    JsonValue,
    TruthVector,
    _request_payload,
)
from test_corpus_truth_vectors import _evaluate_batch as _evaluate_vectors
from test_external_judges import (
    EXTRACTED_LANGUAGE_FILES,
    REPO_ROOT,
    _evaluate_batch,
    _extracted_payload,
    _is_bare_expression,
    _parse_statements,
    _read_extracted_records,
    _read_sqlglot_pairs,
    _read_tpc_queries,
    _statement_payload,
)

if TYPE_CHECKING:
    from snowflake.connector.cursor import ResultMetadata

SNAPSHOT_PATH = Path(__file__).parent / "snowflake_10_44.json"
CACHE_DIRECTORY = REPO_ROOT / ".cache" / "snowflake_live"
MAXIMUM_STATEMENTS = 90
VECTORS_PER_STATEMENT = 90
EXPRESSIONS_PER_STATEMENT = 250
SQLGLOT_PAIRS_PER_STATEMENT = 60
TPC_QUERIES_PER_STATEMENT = 25
ALREADY_SUSPENDED_ERROR = 90064
INTERNAL_ERROR = 603
SAMPLE_DATABASE = "SNOWFLAKE_SAMPLE_DATA"
TPC_SAMPLE_SCHEMAS = {"tpc-ds": "TPCDS_SF10TCL", "tpc-h": "TPCH_SF1"}
SESSION_PARAMETERS = (
    "TIMESTAMP_TYPE_MAPPING",
    "TIMEZONE",
    "WEEK_OF_YEAR_POLICY",
    "WEEK_START",
)
POSITION_PATTERN = re.compile(
    r"^error line \d+ at position \d+\s*| line \d+ at position \d+", re.MULTILINE
)
MISSING_NAME_PATTERN = re.compile(
    r"Unknown (?:user-defined )?functions? ([\w.$]+)|Object '([^']+)' does not exist"
)
QUOTED_VALUE_PATTERN = re.compile(r"'([^']+)'")
DUCKDB_TO_SNOWFLAKE_TYPES = {"TIMESTAMP": "TIMESTAMP_NTZ"}
TYPE_NAMES = {
    1: "float",
    2: "varchar",
    3: "date",
    5: "variant",
    6: "timestamp_ltz",
    7: "timestamp_tz",
    8: "timestamp_ntz",
    9: "object",
    10: "array",
    11: "binary",
    12: "time",
    13: "boolean",
}
NESTED_TYPES = frozenset({"array", "object", "variant"})

SCALAR_PROBES = {
    "engine": {
        "varchar_cast": "CAST('abcdef' AS VARCHAR(3))",
        "char_cast": "CAST('ab' AS CHAR(4))",
        "char_cast_length": "LENGTH(CAST('ab' AS CHAR(4)))",
    },
    "temporal": {
        "date_plus_day_unit": "DATE '2024-01-01' + INTERVAL '3' DAY",
        "date_plus_day_text": "DATE '2024-01-01' + INTERVAL '3 day'",
        "date_plus_week_text": "DATE '2024-01-01' + INTERVAL '1 week'",
        "offset_timestamp": "CAST('2024-06-15 09:30:00 +05:00' AS TIMESTAMP_TZ)",
        "offset_timestamp_hour": "EXTRACT(HOUR FROM CAST('2024-06-15 09:30:00 +05:00' AS TIMESTAMP_TZ))",
        "offset_timestamp_compact_hour": "EXTRACT(HOUR FROM CAST('2024-06-15 09:30:00+05:00' AS TIMESTAMP_TZ))",
        "offset_timestamp_zone_hour": "DATE_PART(TIMEZONE_HOUR, CAST('2024-06-15 09:30:00 +05:00' AS TIMESTAMP_TZ))",
        "add_months_clamps": "ADD_MONTHS(DATE '2024-01-31', 1)",
        "add_months_from_month_end": "ADD_MONTHS(DATE '2024-02-29', 1)",
        "dateadd_from_month_end": "DATEADD(MONTH, 1, DATE '2024-02-29')",
        "extract_second_ntz_literal": "EXTRACT(SECOND FROM TIMESTAMP_NTZ '2024-06-15 09:30:12.345')",
        "extract_fractional_second": "EXTRACT(SECOND FROM TIMESTAMP '2024-06-15 09:30:12.345')",
        "dayofweekiso_sunday": "EXTRACT(DAYOFWEEKISO FROM DATE '2024-01-07')",
        "weekiso_monday": "EXTRACT(WEEKISO FROM DATE '2024-01-01')",
    },
    "numeric": {
        "decimal_tie_to_int": "CAST(2.5 AS INT)",
        "negative_decimal_tie_to_int": "CAST(-2.5 AS INT)",
        "odd_decimal_tie_to_int": "CAST(1.5 AS INT)",
        "float_tie_to_int": "CAST(2.5E0 AS INT)",
        "negative_float_tie_to_int": "CAST(-2.5E0 AS INT)",
        "odd_float_tie_to_int": "CAST(1.5E0 AS INT)",
        "typed_float_tie_to_int": "CAST(CAST(2.5 AS FLOAT) AS INT)",
        "typed_negative_float_tie_to_int": "CAST(CAST(-2.5 AS FLOAT) AS INT)",
        "try_cast_fraction_text": "TRY_CAST('2.7' AS INT)",
        "try_cast_invalid_text": "TRY_CAST('abc' AS INT)",
        "try_cast_padded_text": "TRY_CAST(' -42 ' AS INT)",
        "integer_slash": "1 / 2",
        "integer_division_third": "1 / 3",
        "integer_division_two_thirds": "2 / 3",
        "integer_division_pos_tie": "1 / 2000000",
        "integer_division_neg_tie": "-1 / 2000000",
        "integer_division_past_double": "9007199254740993 / 3",
        "truncated_division": "TRUNC(7 / 2)",
        "div0null_zero": "DIV0NULL(7, 0)",
        "decimal_division": "CAST(1 AS NUMBER(10, 2)) / CAST(3 AS NUMBER(10, 2))",
        "wide_decimal_division": "CAST(1 AS NUMBER(20, 4)) / CAST(3 AS NUMBER(10, 2))",
    },
    "text": {
        "concat_null": "CONCAT('a', NULL)",
        "concat_ws_null": "CONCAT_WS('-', 'a', NULL, 'b')",
        "greatest_null": "GREATEST(5, NULL, 2)",
        "least_null": "LEAST(5, NULL, 2)",
        "split_part_zero": "SPLIT_PART('a-b-c', '-', 0)",
        "split_part_first": "SPLIT_PART('a-b-c', '-', 1)",
        "split_part_last": "SPLIT_PART('a-b-c', '-', -1)",
        "substring_zero": "SUBSTRING('abcdef', 0, 3)",
        "substring_negative": "SUBSTRING('abcdef', -2, 2)",
        "trim_characters": "TRIM('00120030', '0')",
        "binary_equality": "'ABC' = 'abc'",
        "collated_equality": "COLLATE('ABC', 'en-ci') = 'abc'",
        "equal_null_nulls": "EQUAL_NULL(NULL, NULL)",
        "equal_null_value": "EQUAL_NULL('a', NULL)",
        "rlike_is_anchored": "'a1' RLIKE '[a-z]'",
        "regexp_instr_searches": "REGEXP_INSTR('a1', '[a-z]') > 0",
        "regexp_replace_group": r"REGEXP_REPLACE('a1b2', '([0-9])', '<\\1>')",
        "regexp_replace_dollar": r"REGEXP_REPLACE(TRIM('$$a$$b$', '$'), '\\$+', '$')",
        "regexp_replace_backslash": r"REGEXP_REPLACE(TRIM('\\\\a\\\\b\\', '\\'), '\\\\+', '\\\\')",
    },
    "function_map": {
        "startswith_match": "STARTSWITH('abcdef', 'abc')",
        "endswith_match": "ENDSWITH('abcdef', 'def')",
        "contains_match": "CONTAINS('abcdef', 'bcd')",
        "nvl2_value": "NVL2('x', 'yes', 'no')",
        "nvl2_null": "NVL2(NULL, 'yes', 'no')",
        "array_compact_nulls": "ARRAY_COMPACT(ARRAY_CONSTRUCT(1, NULL, 2, NULL, 3))",
        "to_date_default": "TO_DATE('2024-05-15')",
        "to_date_format": "TO_DATE('2024-05-15', 'YYYY-MM-DD')",
        "to_timestamp_ntz_default": "TO_TIMESTAMP_NTZ('2024-05-15 13:45:00')",
        "to_char_ntz_literal": "TO_CHAR(TIMESTAMP_NTZ '2024-05-15 13:45:09', 'YYYY-MM-DD HH24:MI:SS')",
        "to_char_pattern": "TO_CHAR(TIMESTAMP '2024-05-15 13:45:09', 'YYYY-MM-DD HH24:MI:SS')",
        "regexp_substr_group": "REGEXP_SUBSTR('a1_b2', '([a-z])([0-9])', 1, 1, 'e', 1)",
    },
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
QUERY_PROBES = {
    "average_of_integers": "WITH t AS (SELECT CAST(1 AS INT) AS v UNION ALL SELECT 1"
    " UNION ALL SELECT 2) SELECT AVG(v) AS m FROM t",
    "average_of_decimals": "WITH t AS (SELECT CAST(1 AS NUMBER(10, 2)) AS v"
    " UNION ALL SELECT CAST(1 AS NUMBER(10, 2)) UNION ALL SELECT CAST(2 AS NUMBER(10, 2)))"
    " SELECT AVG(v) AS m FROM t",
    "rollup": f"WITH t AS ({GROUPING_ROWS}) SELECT a, b, GROUPING(a) AS ga,"
    " GROUPING(b) AS gb, COUNT(*) AS n FROM t GROUP BY ROLLUP(a, b)",
    "cube": f"WITH t AS ({GROUPING_ROWS}) SELECT a, b, GROUPING(a) AS ga,"
    " GROUPING(b) AS gb, COUNT(*) AS n FROM t GROUP BY CUBE(a, b)",
    "grouping_sets": f"WITH t AS ({GROUPING_ROWS}) SELECT a, b, GROUPING(a) AS ga,"
    " GROUPING(b) AS gb, COUNT(*) AS n FROM t GROUP BY GROUPING SETS ((a), (b), ())",
    "sample_deviation": f"WITH t AS ({DEVIATION_ROWS})"
    " SELECT g, STDDEV_SAMP(v) AS d FROM t GROUP BY g",
    "listagg_ordered": f"WITH t AS ({COLLECTED_ROWS})"
    " SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY k) AS s FROM t",
    "listagg_distinct": f"WITH t AS ({COLLECTED_ROWS})"
    " SELECT LISTAGG(DISTINCT v, ',') WITHIN GROUP (ORDER BY v) AS s FROM t",
    "listagg_only_null": f"WITH t AS ({ONLY_NULL_ROWS})"
    " SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY v) AS s FROM t",
    "array_agg_ordered": f"WITH t AS ({COLLECTED_ROWS})"
    " SELECT ARRAY_AGG(v) WITHIN GROUP (ORDER BY k) AS xs FROM t",
    "array_agg_distinct": f"WITH t AS ({COLLECTED_ROWS})"
    " SELECT ARRAY_AGG(DISTINCT v) WITHIN GROUP (ORDER BY v) AS xs FROM t",
    "array_agg_only_null": f"WITH t AS ({ONLY_NULL_ROWS})"
    " SELECT ARRAY_AGG(v) WITHIN GROUP (ORDER BY v) AS xs FROM t",
}
EXPLAIN_CONTROLS = {
    "unknown_column": "SELECT nonexistent_col FROM customer",
    "wrong_argument_type": "SELECT ADD_MONTHS(TRUE, 1) FROM customer",
    "unknown_stub_column": 'WITH "STUB" AS (SELECT CAST(NULL AS VARCHAR) AS "A"'
    ' WHERE FALSE) SELECT nonexistent_col FROM "STUB"',
}


class CompiledForm(NamedTuple):
    """Source expression whose emitted Snowflake SQL runs live."""

    source_language: str
    text: str
    input_query: str | None = None
    column_types: dict[str, str] | None = None


class SqlglotPairCase(NamedTuple):
    """Deterministic table-free sqlglot pair compiled to Snowflake and DuckDB."""

    key: str
    source_sql: str
    mode: str
    snowflake_sql: str
    duckdb_sql: str


NON_DETERMINISTIC_PATTERN = re.compile(
    r"\b(?:CURRENT_TIMESTAMP|CURRENT_DATE|CURRENT_TIME|LOCALTIME|LOCALTIMESTAMP"
    r"|SYSDATE|GETDATE|CURRENT_USER|CURRENT_ROLE|CURRENT_WAREHOUSE|CURRENT_DATABASE"
    r"|CURRENT_SCHEMA|CURRENT_ACCOUNT|CURRENT_SESSION|CURRENT_VERSION|CURRENT_REGION"
    r"|CURRENT_CLIENT|CURRENT_IP_ADDRESS|RANDOM|RANDSTR|UUID_STRING|SEQ1|SEQ2|SEQ4"
    r"|SEQ8|NORMAL|UNIFORM|ZIPF|SYSTEM\$)\b",
    re.IGNORECASE,
)
NON_SCALAR_STATEMENT_PATTERN = re.compile(
    r"^\s*(?:ALTER|CALL|COPY|CREATE|DELETE|DESCRIBE|DROP|EXPLAIN|GET|GRANT|INSERT"
    r"|MERGE|PUT|REMOVE|REVOKE|RM|SET|SHOW|TRUNCATE|UNDROP|UNSET|UPDATE|USE)\b",
    re.IGNORECASE,
)
PRIVATE_TEXT_PATTERN = re.compile(
    r"snowflake\W?computing|dapi[0-9a-f]|azuredatabricks|cloud\.databricks"
    r"|warehouse_id|statement_id|Bearer|@\w+\.com|incident \d+"
    r"|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-",
    re.IGNORECASE,
)
TPCH_MICRO_SEED_CTES = (
    "region AS ("
    "SELECT CAST(0 AS INT) AS r_regionkey, CAST('EUROPE' AS VARCHAR) AS r_name,"
    " CAST('eu' AS VARCHAR) AS r_comment"
    " UNION ALL SELECT 1, 'ASIA', 'as'"
    " UNION ALL SELECT 2, 'AMERICA', 'am'"
    "), "
    "nation AS ("
    "SELECT CAST(1 AS INT) AS n_nationkey, CAST('FRANCE' AS VARCHAR) AS n_name,"
    " CAST(0 AS INT) AS n_regionkey, CAST('fr' AS VARCHAR) AS n_comment"
    " UNION ALL SELECT 2, 'GERMANY', 0, 'de'"
    " UNION ALL SELECT 3, 'SAUDI ARABIA', 1, 'sa'"
    " UNION ALL SELECT 4, 'BRAZIL', 2, 'br'"
    " UNION ALL SELECT 5, 'CANADA', 2, 'ca'"
    "), "
    "supplier AS ("
    "SELECT CAST(1 AS INT) AS s_suppkey, CAST('Supplier#1' AS VARCHAR) AS s_name,"
    " CAST('Addr 1' AS VARCHAR) AS s_address, CAST(1 AS INT) AS s_nationkey,"
    " CAST('13-111-1111' AS VARCHAR) AS s_phone,"
    " CAST(500.00 AS DECIMAL(12, 2)) AS s_acctbal, CAST('ok' AS VARCHAR) AS s_comment"
    " UNION ALL SELECT 2, 'Supplier#2', 'Addr 2', 2, '17-222-2222', 400.00, 'ok'"
    " UNION ALL SELECT 3, 'Supplier#3', 'Addr 3', 3, '18-333-3333', 600.00, 'ok'"
    " UNION ALL SELECT 4, 'Supplier#4', 'Addr 4', 4, '23-444-4444', 700.00, 'ok'"
    " UNION ALL SELECT 5, 'Supplier#5', 'Addr 5', 5, '29-555-5555', 800.00, 'ok'"
    "), "
    "customer AS ("
    "SELECT CAST(1 AS INT) AS c_custkey, CAST('Cust#1' AS VARCHAR) AS c_name,"
    " CAST('CAddr 1' AS VARCHAR) AS c_address, CAST(2 AS INT) AS c_nationkey,"
    " CAST('13-100-0001' AS VARCHAR) AS c_phone,"
    " CAST(100.00 AS DECIMAL(12, 2)) AS c_acctbal,"
    " CAST('BUILDING' AS VARCHAR) AS c_mktsegment, CAST('c1' AS VARCHAR) AS c_comment"
    " UNION ALL SELECT 2, 'Cust#2', 'CAddr 2', 3, '17-200-0002', 200.00, 'BUILDING', 'c2'"
    " UNION ALL SELECT 3, 'Cust#3', 'CAddr 3', 4, '18-300-0003', 300.00, 'AUTOMOBILE', 'c3'"
    " UNION ALL SELECT 4, 'Cust#4', 'CAddr 4', 1, '13-400-0004', 900.00, 'BUILDING', 'c4'"
    "), "
    "part AS ("
    "SELECT CAST(1 AS INT) AS p_partkey,"
    " CAST('forest green part' AS VARCHAR) AS p_name,"
    " CAST('Manufacturer#1' AS VARCHAR) AS p_mfgr,"
    " CAST('Brand#23' AS VARCHAR) AS p_brand,"
    " CAST('PROMO BRASS' AS VARCHAR) AS p_type, CAST(15 AS INT) AS p_size,"
    " CAST('MED BOX' AS VARCHAR) AS p_container,"
    " CAST(100.00 AS DECIMAL(12, 2)) AS p_retailprice,"
    " CAST('p1' AS VARCHAR) AS p_comment"
    " UNION ALL SELECT 2, 'steel green part', 'Manufacturer#2', 'Brand#12',"
    " 'ECONOMY ANODIZED STEEL', 3, 'SM BOX', 200.00, 'p2'"
    "), "
    "partsupp AS ("
    "SELECT CAST(1 AS INT) AS ps_partkey, CAST(1 AS INT) AS ps_suppkey,"
    " CAST(500 AS INT) AS ps_availqty,"
    " CAST(10.00 AS DECIMAL(12, 2)) AS ps_supplycost,"
    " CAST('ps1' AS VARCHAR) AS ps_comment"
    " UNION ALL SELECT 1, 2, 400, 12.00, 'ps2'"
    " UNION ALL SELECT 1, 5, 500, 15.00, 'ps3'"
    " UNION ALL SELECT 2, 3, 300, 20.00, 'ps4'"
    " UNION ALL SELECT 2, 4, 250, 25.00, 'ps5'"
    "), "
    "orders AS ("
    "SELECT CAST(1 AS INT) AS o_orderkey, CAST(1 AS INT) AS o_custkey,"
    " CAST('F' AS VARCHAR) AS o_orderstatus,"
    " CAST(5000.00 AS DECIMAL(12, 2)) AS o_totalprice,"
    " CAST('1993-08-15' AS DATE) AS o_orderdate,"
    " CAST('1-URGENT' AS VARCHAR) AS o_orderpriority,"
    " CAST('Clerk#1' AS VARCHAR) AS o_clerk, CAST(0 AS INT) AS o_shippriority,"
    " CAST('regular order' AS VARCHAR) AS o_comment"
    " UNION ALL SELECT 2, 2, 'F', 6000.00, CAST('1994-06-01' AS DATE),"
    " '2-HIGH', 'Clerk#2', 0, 'regular order'"
    " UNION ALL SELECT 3, 1, 'F', 7000.00, CAST('1995-03-10' AS DATE),"
    " '3-MEDIUM', 'Clerk#3', 0, 'regular order'"
    " UNION ALL SELECT 4, 3, 'F', 8000.00, CAST('1995-06-15' AS DATE),"
    " '1-URGENT', 'Clerk#4', 0, 'regular order'"
    " UNION ALL SELECT 5, 1, 'F', 9000.00, CAST('1993-11-15' AS DATE),"
    " '5-LOW', 'Clerk#5', 0, 'regular order'"
    "), "
    "lineitem AS ("
    "SELECT CAST(1 AS INT) AS l_orderkey, CAST(1 AS INT) AS l_partkey,"
    " CAST(1 AS INT) AS l_suppkey, CAST(1 AS INT) AS l_linenumber,"
    " CAST(5.00 AS DECIMAL(12, 2)) AS l_quantity,"
    " CAST(700.00 AS DECIMAL(12, 2)) AS l_extendedprice,"
    " CAST(0.06 AS DECIMAL(12, 2)) AS l_discount,"
    " CAST(0.02 AS DECIMAL(12, 2)) AS l_tax,"
    " CAST('R' AS VARCHAR) AS l_returnflag, CAST('F' AS VARCHAR) AS l_linestatus,"
    " CAST('1994-02-01' AS DATE) AS l_shipdate,"
    " CAST('1994-03-01' AS DATE) AS l_commitdate,"
    " CAST('1994-03-10' AS DATE) AS l_receiptdate,"
    " CAST('DELIVER IN PERSON' AS VARCHAR) AS l_shipinstruct,"
    " CAST('MAIL' AS VARCHAR) AS l_shipmode, CAST('l1' AS VARCHAR) AS l_comment"
    " UNION ALL SELECT 2, 1, 3, 1, 10.00, 1400.00, 0.06, 0.02, 'A', 'F',"
    " CAST('1994-06-10' AS DATE), CAST('1994-06-20' AS DATE),"
    " CAST('1994-06-25' AS DATE), 'DELIVER IN PERSON', 'SHIP', 'l2'"
    " UNION ALL SELECT 2, 2, 2, 2, 100.00, 2000.00, 0.05, 0.02, 'N', 'O',"
    " CAST('1994-06-12' AS DATE), CAST('1994-06-25' AS DATE),"
    " CAST('1994-06-20' AS DATE), 'DELIVER IN PERSON', 'AIR', 'l3'"
    " UNION ALL SELECT 3, 1, 1, 1, 1.00, 70.00, 0.05, 0.02, 'A', 'F',"
    " CAST('1995-09-10' AS DATE), CAST('1995-09-20' AS DATE),"
    " CAST('1995-09-25' AS DATE), 'DELIVER IN PERSON', 'AIR', 'l4'"
    " UNION ALL SELECT 3, 1, 5, 2, 310.00, 3100.00, 0.05, 0.02, 'A', 'F',"
    " CAST('1994-07-01' AS DATE), CAST('1994-07-10' AS DATE),"
    " CAST('1994-07-05' AS DATE), 'DELIVER IN PERSON', 'AIR', 'l5'"
    " UNION ALL SELECT 4, 2, 4, 1, 5.00, 1000.00, 0.04, 0.02, 'A', 'F',"
    " CAST('1996-02-01' AS DATE), CAST('1996-02-10' AS DATE),"
    " CAST('1996-02-15' AS DATE), 'DELIVER IN PERSON', 'AIR', 'l6'"
    " UNION ALL SELECT 5, 1, 1, 1, 20.00, 2000.00, 0.06, 0.02, 'R', 'F',"
    " CAST('1995-09-15' AS DATE), CAST('1995-09-20' AS DATE),"
    " CAST('1995-09-25' AS DATE), 'DELIVER IN PERSON', 'SHIP', 'l7'"
    ")"
)
ONE_TEXT_ROW = "SELECT 'a' AS raw_text"
COMPILED_FORMS = {
    "datastage_trim_dollar": CompiledForm(
        "datastage", "Trim(raw_text, '$')", "SELECT '$$a$$b$' AS raw_text"
    ),
    "datastage_trim_backslash": CompiledForm(
        "datastage", r"Trim(raw_text, '\')", r"SELECT '\\\\a\\\\b\\' AS raw_text"
    ),
    "integer_logical_or": CompiledForm("mysql", "1 OR 0"),
    "integer_logical_not": CompiledForm("mysql", "NOT 1"),
    "integer_case_condition": CompiledForm("mysql", "CASE WHEN 1 THEN 1 ELSE 0 END"),
    "dotted_text_to_timestamp": CompiledForm("atl", "cast('2024.01.01', 'datetime')"),
    "datetimeoffset_hour": CompiledForm(
        "tsql",
        "DATEPART(HOUR, CAST('2024-06-15 09:30:00 +05:00' AS DATETIMEOFFSET))",
    ),
    "databricks_date_plus_days": CompiledForm(
        "databricks", "DATE'2024-01-01' + INTERVAL '3' DAY"
    ),
    "duckdb_date_plus_days": CompiledForm(
        "duckdb", "DATE '2024-01-01' + INTERVAL 3 DAY"
    ),
    "databricks_try_cast_fraction_text": CompiledForm(
        "databricks", "TRY_CAST('2.7' AS INT)"
    ),
    "tsql_try_cast_fraction_text": CompiledForm("tsql", "TRY_CAST('2.7' AS INT)"),
    "bigquery_safe_cast_fraction_text": CompiledForm(
        "bigquery", "SAFE_CAST('2.7' AS INT64)"
    ),
    "tsql_char_cast_pads": CompiledForm(
        "tsql", "CAST(raw_text AS CHAR(3)) + 'b'", ONE_TEXT_ROW
    ),
    "databricks_listagg_only_null": CompiledForm(
        "databricks", "LISTAGG(v, ',')", ONLY_NULL_ROWS
    ),
    "postgres_string_agg_only_null": CompiledForm(
        "postgres", "STRING_AGG(v, ',')", ONLY_NULL_ROWS
    ),
    "tsql_string_agg_only_null": CompiledForm(
        "tsql", "STRING_AGG(v, ',')", ONLY_NULL_ROWS
    ),
    "composed_coalesce_listagg_nulls": CompiledForm(
        "databricks", "COALESCE(LISTAGG(v, ','), 'none')", ONLY_NULL_ROWS
    ),
    "composed_snowflake_coalesce_listagg_nulls": CompiledForm(
        "snowflake", "COALESCE(LISTAGG(v, ','), 'none')", ONLY_NULL_ROWS
    ),
    "composed_avg_try_cast_fraction": CompiledForm(
        "databricks",
        "AVG(TRY_CAST(s AS INT))",
        "SELECT '2.7' AS s UNION ALL SELECT '4' UNION ALL SELECT 'x'",
        {"s": "VARCHAR"},
    ),
    "composed_tsql_avg_try_cast_fraction": CompiledForm(
        "tsql",
        "AVG(TRY_CAST(s AS INT))",
        "SELECT '2.7' AS s UNION ALL SELECT '4' UNION ALL SELECT '5' UNION ALL SELECT 'x'",
        {"s": "VARCHAR"},
    ),
    "composed_tsql_char_pad_concat": CompiledForm(
        "tsql",
        "CAST(s AS CHAR(3)) + '!'",
        "SELECT 'a' AS s",
        {"s": "VARCHAR"},
    ),
    "composed_tsql_varchar_truncate_concat": CompiledForm(
        "tsql",
        "CAST(s AS VARCHAR(3)) + '!'",
        "SELECT 'abcdef' AS s",
        {"s": "VARCHAR"},
    ),
    "composed_greatest_round_null": CompiledForm(
        "snowflake", "GREATEST(CAST(ROUND(2.5, 0) AS INT), NULL)"
    ),
    "composed_greatest_round_values": CompiledForm(
        "snowflake", "GREATEST(CAST(ROUND(2.5, 0) AS INT), 2)"
    ),
}


class StatementError(TypedDict):
    """Error code and SQLSTATE that Snowflake reports for a rejected statement."""

    error_code: str
    sqlstate: str
    message: str


class StatementResult(TypedDict):
    """Sanitized response of one Snowflake statement."""

    column_types: list[str]
    rows: list[list[JsonValue]]
    error: StatementError | None


class QueryRecord(TypedDict):
    """Live rows and column types of one query."""

    sql: str
    column_types: list[str]
    rows: list[list[JsonValue]]


class ScalarRecord(TypedDict):
    """Live value and type of one expression."""

    group: str
    sql: str
    type: NotRequired[str]
    value: NotRequired[JsonValue]
    error: NotRequired[StatementError]


class SqlglotPairRecord(TypedDict):
    """Live value or error of one table-free sqlglot Snowflake pair."""

    source_sql: str
    mode: str
    snowflake_sql: str
    type: NotRequired[str]
    value: NotRequired[JsonValue]
    error: NotRequired[StatementError]


class TpchRowRecord(TypedDict):
    """Live rows and column types of one seeded TPC-H query."""

    sql: str
    sql_sha256: str
    column_types: list[str]
    rows: list[list[JsonValue]]
    error: NotRequired[StatementError]


class RowQuery(NamedTuple):
    """Query whose first column is the row position."""

    key: str
    sql: str
    column_count: int


class SnowflakeClient:
    """Runs statements on one connection and caches every sanitized response."""

    def __init__(self, profile: str, cache_directory: Path) -> None:
        """Connects and sets the session time zone.

        Args:
            profile: Connection name in the Snowflake connections file.
            cache_directory: Folder that keeps finished responses.
        """
        import snowflake.connector

        self.cache_directory = cache_directory
        cache_directory.mkdir(parents=True, exist_ok=True)
        self.connection = snowflake.connector.connect(
            connection_name=profile, server_session_keep_alive=False
        )
        self.schema: str | None = None
        self.warehouse = self.connection.warehouse
        self.private_names = self._read_private_names()
        self.connection.cursor().execute("ALTER SESSION SET TIMEZONE = 'UTC'")

    def __enter__(self) -> Self:
        """Returns the connected client."""
        return self

    def __exit__(
        self,
        error_type: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Suspends the warehouse and closes the connection.

        Args:
            error_type: Type of the raised error.
            error: Raised error.
            traceback: Traceback of the raised error.
        """
        try:
            self.suspend_warehouse()
        finally:
            self.connection.close()

    def run(
        self, statement: str, schema: str | None = None, is_described: bool = False
    ) -> StatementResult:
        """Runs one statement, or returns its cached response.

        Args:
            statement: Snowflake SQL text.
            schema: Default schema in the sample database.
            is_described: True when only the column types are needed.
        """
        from snowflake.connector.errors import ProgrammingError

        cache_key = json.dumps([statement, schema, is_described])
        digest = hashlib.sha256(cache_key.encode()).hexdigest()
        cache_path = self.cache_directory / f"{digest}.json"
        if cache_path.exists():
            return json.loads(cache_path.read_text(encoding="utf-8"))

        if self.count_statements() >= MAXIMUM_STATEMENTS:
            raise RuntimeError(f"The limit of {MAXIMUM_STATEMENTS} statements is used.")

        cursor = self.connection.cursor()
        if schema is not None and schema != self.schema:
            cursor.execute(f"USE SCHEMA {SAMPLE_DATABASE}.{schema}")
            self.schema = schema

        result: StatementResult = {"column_types": [], "rows": [], "error": None}
        try:
            if is_described:
                columns = cursor.describe(statement)
                result["column_types"] = [_describe_type(column) for column in columns]
            else:
                cursor.execute(statement)
            if not is_described and not statement.startswith("EXPLAIN"):
                types = [_describe_type(column) for column in cursor.description]
                result["column_types"] = types
                result["rows"] = [
                    [
                        _encode_cell(value, type_name)
                        for value, type_name in zip(row, types, strict=True)
                    ]
                    for row in cursor.fetchall()
                ]
        except ProgrammingError as error:
            if error.errno == INTERNAL_ERROR:
                raise
            result["error"] = _describe_error(error)

        cache_path.write_text(json.dumps(result), encoding="utf-8")
        return result

    def count_statements(self) -> int:
        """Counts the recorded statements without the session settings."""
        return sum(1 for _ in self.cache_directory.glob("*.json"))

    def clear_cache(self) -> None:
        """Deletes the cached responses, so that the next recording is live."""
        for path in self.cache_directory.glob("*.json"):
            path.unlink()

    def suspend_warehouse(self) -> None:
        """Suspends the warehouse of the session unless it is already suspended."""
        from snowflake.connector.errors import ProgrammingError

        if not self.warehouse:
            return
        name = self.warehouse.strip('"').replace('"', '""')
        try:
            self.connection.cursor().execute(f'ALTER WAREHOUSE "{name}" SUSPEND')
        except ProgrammingError as error:
            if error.errno != ALREADY_SUSPENDED_ERROR:
                raise

    def warehouse_state(self) -> str | None:
        """Reads the current warehouse state without resuming compute."""
        if not self.warehouse:
            return None
        name = self.warehouse.strip('"')
        cursor = self.connection.cursor()
        cursor.execute("SHOW WAREHOUSES LIKE %s", (name,))
        columns = [column.name.lower() for column in cursor.description]
        state_index = columns.index("state")
        rows = cursor.fetchall()
        return str(rows[0][state_index]) if rows else None

    def _read_private_names(self) -> set[str]:
        """Lists the account, user and database names that a snapshot must not hold."""
        names = [
            self.connection.account,
            self.connection.user,
            self.connection.database,
        ]
        parts = {
            part.lower()
            for name in names
            if name
            for part in re.split(r"[^A-Za-z0-9_]+", name)
        }
        return {part for part in parts if part and part != SAMPLE_DATABASE.lower()}


def _describe_type(column: ResultMetadata) -> str:
    """Names the Snowflake type of a result column.

    Args:
        column: Column metadata from the cursor.
    """
    if column.type_code == 0:
        return f"number({column.precision},{column.scale})"
    return TYPE_NAMES[column.type_code]


def _describe_error(error: Exception) -> StatementError:
    """Keeps the code, SQLSTATE and message of a Snowflake error.

    Args:
        error: Programming error from the connector.
    """
    message = str(error.raw_msg).removeprefix("SQL compilation error:").strip()
    return {
        "error_code": f"{error.errno:06d}",
        "sqlstate": str(error.sqlstate),
        "message": message[:400],
    }


def _parse_nested(text: str) -> JsonValue:
    """Parses the text of an array and reads undefined elements as null.

    Args:
        text: Array, object or variant text from the connector.
    """
    return json.loads(
        re.sub(r"^(\s*)undefined(,?)$", r"\1null\2", text, flags=re.MULTILINE)
    )


def _encode_cell(
    value: str | float | Decimal | dt.date | dt.time | None, type_name: str
) -> JsonValue:
    """Encodes one connector value the way that the truth vectors encode it.

    Args:
        value: Python value from the connector.
        type_name: Snowflake type of the column.
    """
    if value is None:
        return None
    if type_name in NESTED_TYPES:
        return _parse_nested(str(value))
    if type_name.startswith("number") and not type_name.endswith(",0)"):
        return {"decimal": format(Decimal(value).normalize() + 0, "f")}
    if isinstance(value, dt.datetime):
        key = "timestamp" if value.tzinfo is None else "timestamp_tz"
        return {key: value.isoformat()}
    if isinstance(value, dt.date):
        return {"date": value.isoformat()}
    if isinstance(value, dt.time):
        return value.isoformat()
    return value


def _decode_cell(value: JsonValue | Decimal, type_name: str) -> JsonValue:
    """Encodes one value of the JSON envelope like a connector value.

    Args:
        value: Value parsed from TO_JSON with exact decimals.
        type_name: Snowflake type of the column.
    """
    if value is None or type_name in NESTED_TYPES:
        return value
    if type_name == "float":
        return float(value)
    if type_name == "date":
        return _encode_cell(dt.date.fromisoformat(str(value)), type_name)
    if type_name.startswith("timestamp"):
        text = re.sub(r" ([+-]\d{4}|Z)$", r"\1", str(value))
        return _encode_cell(dt.datetime.fromisoformat(text), type_name)
    return _encode_cell(value, type_name)


def _envelope(query: RowQuery) -> str:
    """Wraps a query so that its ordered rows fit in one text row.

    Args:
        query: Query whose first column is the row position.
    """
    names = [f"c{index}" for index in range(1, query.column_count + 1)]
    cells = ", ".join(
        f"IFNULL(TO_VARIANT({name}), PARSE_JSON('null'))" for name in names
    )
    return (
        f"SELECT '{query.key}' AS id, TO_JSON(ARRAY_AGG(ARRAY_CONSTRUCT({cells}))"
        " WITHIN GROUP (ORDER BY c0)) AS row_values"
        f" FROM ({query.sql}) AS q (c0, {', '.join(names)})"
    )


def _describe_queries(
    client: SnowflakeClient, queries: list[RowQuery]
) -> dict[str, list[str]]:
    """Reads the column types of several queries without running them.

    Args:
        client: Snowflake client.
        queries: Queries that Snowflake accepts.
    """
    columns = [
        f"(SELECT ANY_VALUE(c{index}) FROM ({query.sql}) AS q"
        f" (c0, {', '.join(f'c{number}' for number in range(1, query.column_count + 1))}))"
        f" AS {query.key}_{index}"
        for query in queries
        for index in range(1, query.column_count + 1)
    ]
    column_list = ",\n".join(columns)
    result = client.run(f"SELECT\n{column_list}", is_described=True)
    if result["error"] is not None:
        raise RuntimeError(f"The types are unknown: {result['error']['message']}")

    types = iter(result["column_types"])
    return {
        query.key: [next(types) for _ in range(query.column_count)] for query in queries
    }


def _find_named_query(queries: list[NamedQuery], message: str) -> int | None:
    """Finds the first query that uses the function or table an error names.

    Args:
        queries: Queries of the failed statement.
        message: Error text without a line number.
    """
    match = MISSING_NAME_PATTERN.search(message)
    if match is None:
        return None

    name = (match.group(1) or match.group(2)).rstrip(".").rpartition(".")[2]
    pattern = re.compile(rf"\b{re.escape(name.strip('"'))}\b", re.IGNORECASE)
    return next(
        (index for index, query in enumerate(queries) if pattern.search(query.sql)),
        None,
    )


def _split_batch(
    queries: list[NamedQuery], message: str
) -> tuple[list[NamedQuery], list[NamedQuery]]:
    """Splits a failed batch by the value that the error quotes, or in the middle.

    Args:
        queries: Queries of the failed statement.
        message: Error text that names no line, function or table.
    """
    match = QUOTED_VALUE_PATTERN.search(message)
    if match is not None:
        suspects = [query for query in queries if match.group(1) in query.sql]
        others = [query for query in queries if match.group(1) not in query.sql]
        if suspects and others:
            return suspects, others
    middle = len(queries) // 2
    return queries[:middle], queries[middle:]


def _run_isolated(
    queries: list[NamedQuery],
    execute: Callable[[list[NamedQuery]], StatementResult],
    first_line: int,
) -> tuple[list[tuple[list[NamedQuery], StatementResult]], dict[str, StatementError]]:
    """Runs a batch, drops each query that an error names and splits it otherwise.

    Args:
        queries: Queries that each start on a new line of the statement.
        execute: Function that runs the queries in one statement.
        first_line: Line of the first query in the statement.
    """
    pending = [queries]
    results: list[tuple[list[NamedQuery], StatementResult]] = []
    errors: dict[str, StatementError] = {}
    while pending:
        batch = pending.pop()
        if not batch:
            continue
        result = execute(batch)
        error = result["error"]
        if error is None:
            results.append((batch, result))
            continue

        failed_index = 0 if len(batch) == 1 else None
        if failed_index is None:
            failed_index = _find_failed_query(batch, error["message"], first_line)
        if failed_index is None:
            failed_index = _find_named_query(batch, error["message"])
        if failed_index is None:
            pending += _split_batch(batch, error["message"])
            continue

        message = POSITION_PATTERN.sub("", error["message"]).strip()
        errors[batch[failed_index].key] = {**error, "message": message}
        pending.append(batch[:failed_index] + batch[failed_index + 1 :])

    return results, errors


def _record_queries(
    client: SnowflakeClient, queries: list[RowQuery], size: int
) -> tuple[dict[str, QueryRecord], dict[str, StatementError]]:
    """Runs queries in batches and decodes their rows.

    Args:
        client: Snowflake client.
        queries: Queries whose first column is the row position.
        size: Largest number of queries in one statement.
    """
    texts = {query.key: query.sql for query in queries}
    envelopes = [NamedQuery(query.key, _envelope(query)) for query in queries]

    def execute(batch: list[NamedQuery]) -> StatementResult:
        """Runs one batch of enveloped queries.

        Args:
            batch: Queries of the batch.
        """
        return client.run("\nUNION ALL ".join(query.sql for query in batch))

    records: dict[str, QueryRecord] = {}
    errors: dict[str, StatementError] = {}
    for batch in _batched(envelopes, size):
        results, batch_errors = _run_isolated(batch, execute, 1)
        errors |= batch_errors
        accepted_keys = {query.key for accepted, _ in results for query in accepted}
        column_types = _describe_queries(
            client, [query for query in queries if query.key in accepted_keys]
        )
        for _, result in results:
            for key, row_values in result["rows"]:
                types = column_types[str(key)]
                rows = json.loads(str(row_values), parse_float=Decimal)
                records[str(key)] = {
                    "sql": texts[str(key)],
                    "column_types": types,
                    "rows": [
                        [
                            _decode_cell(value, type_name)
                            for value, type_name in zip(row, types, strict=True)
                        ]
                        for row in rows
                    ],
                }
    return records, errors


def _record_query_probes(
    client: SnowflakeClient, baseline: dict[str, QueryRecord] | None = None
) -> dict[str, QueryRecord]:
    """Records the rows of every query probe.

    Args:
        client: Snowflake client.
        baseline: Previously recorded query probes from the same Snowflake version.
    """
    reusable = {
        key: baseline[key]
        for key, sql in QUERY_PROBES.items()
        if baseline is not None
        and key in baseline
        and baseline[key].get("sql") == sql
    }
    pending = {key: sql for key, sql in QUERY_PROBES.items() if key not in reusable}
    records: dict[str, QueryRecord] = dict(reusable)
    if pending:
        queries = [
            RowQuery(
                key,
                f"SELECT 0 AS row_position, * FROM ({sql}) AS result_rows",
                len(sqlglot.parse_one(sql, read="snowflake").selects),
            )
            for key, sql in pending.items()
        ]
        live_records, errors = _record_queries(client, queries, VECTORS_PER_STATEMENT)
        if errors:
            raise RuntimeError(f"Query probes failed: {errors}")
        for key, sql in pending.items():
            records[key] = {**live_records[key], "sql": sql}
    return {key: records[key] for key in QUERY_PROBES}


def _record_scalars(
    client: SnowflakeClient,
    group: str,
    probes: dict[str, str],
    baseline: dict[str, ScalarRecord] | None = None,
) -> dict[str, ScalarRecord]:
    """Records the value or error and the type of every expression in one group.

    Args:
        client: Snowflake client.
        group: Group name in the snapshot.
        probes: Expressions by probe name.
        baseline: Previously recorded scalar probes from the same Snowflake version.
    """
    reusable = {
        key: baseline[key]
        for key, sql in probes.items()
        if baseline is not None
        and key in baseline
        and baseline[key].get("group") == group
        and baseline[key].get("sql") == sql
    }
    pending = {key: sql for key, sql in probes.items() if key not in reusable}
    records: dict[str, ScalarRecord] = dict(reusable)
    if not pending:
        return records

    def execute(batch: list[NamedQuery]) -> StatementResult:
        """Runs one expression per output column.

        Args:
            batch: Expressions of the batch.
        """
        columns = ",\n".join(f"{query.sql} AS {query.key}" for query in batch)
        return client.run(f"SELECT\n{columns}")

    queries = [NamedQuery(key, sql) for key, sql in pending.items()]
    for batch in _batched(queries, SQLGLOT_PAIRS_PER_STATEMENT):
        results, errors = _run_isolated(batch, execute, 2)
        for key, error in errors.items():
            records[key] = {"group": group, "sql": pending[key], "error": error}
        for accepted, result in results:
            for query, type_name, value in zip(
                accepted, result["column_types"], result["rows"][0], strict=True
            ):
                records[query.key] = {
                    "group": group,
                    "sql": query.sql,
                    "type": type_name,
                    "value": value,
                }
    return records


def _compile_forms() -> dict[str, str]:
    """Compiles the source text of every compiled form to Snowflake."""
    payloads: list[dict[str, object]] = []
    for form in COMPILED_FORMS.values():
        payload: dict[str, object] = {
            "mode": "expr",
            "source_lang": form.source_language,
            "target_dialect": "snowflake",
            "text": form.text,
        }
        if form.column_types is not None:
            payload["column_types"] = form.column_types
        payloads.append(payload)
    responses = _evaluate_batch(payloads)
    return {
        key: response["sql"]
        for key, response in zip(COMPILED_FORMS, responses, strict=True)
        if response["status"] == "compiled"
    }


def _record_compiled_forms(
    client: SnowflakeClient, baseline: dict[str, ScalarRecord] | None = None
) -> dict[str, ScalarRecord]:
    """Records the live result of the SQL that bloodglot emits for known risks.

    Args:
        client: Snowflake client.
        baseline: Previously recorded scalar probes from the same Snowflake version.
    """
    compiled = _compile_forms()
    reusable = {
        key: baseline[key]
        for key, sql in compiled.items()
        if baseline is not None
        and key in baseline
        and baseline[key].get("group") == "compiled_form"
        and baseline[key].get("sql") == sql
        and "error" not in baseline[key]
    }
    probes = {}
    for key, sql in compiled.items():
        if key in reusable:
            continue
        input_query = COMPILED_FORMS[key].input_query
        probes[key] = (
            f"(SELECT {sql} FROM ({input_query}) AS inputs)" if input_query else sql
        )

    live_records = _record_scalars(client, "compiled_form", probes) if probes else {}
    records: dict[str, ScalarRecord] = dict(reusable)
    for key, record in live_records.items():
        records[key] = {**record, "sql": compiled[key]}
    return {key: records[key] for key in compiled}


def collect_table_free_snowflake_pairs() -> list[SqlglotPairCase]:
    """Collects deterministic table-free sqlglot Snowflake pairs compiled to both targets."""
    candidates: dict[str, bool] = {}
    for pair in _read_sqlglot_pairs():
        source_dialect = pair["source_dialect"]
        target_dialect = pair["target_dialect"]
        if source_dialect != "snowflake" and target_dialect != "snowflake":
            continue
        sql_text = (
            pair["source_sql"] if source_dialect == "snowflake" else pair["target_sql"]
        )
        candidates.setdefault(sql_text, True)

    filtered: list[tuple[str, str]] = []
    for sql_text in sorted(candidates):
        if (
            NON_DETERMINISTIC_PATTERN.search(sql_text)
            or NON_SCALAR_STATEMENT_PATTERN.match(sql_text)
            or PRIVATE_TEXT_PATTERN.search(sql_text)
        ):
            continue
        try:
            statements = _parse_statements(sql_text, "snowflake")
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
        is_expression = _is_bare_expression(sql_text, "snowflake")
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

    snowflake_responses = _evaluate_batch(
        [
            {
                "mode": mode,
                "source_lang": "snowflake",
                "target_dialect": "snowflake",
                "text": sql_text,
            }
            for sql_text, mode in filtered
        ]
    )
    duckdb_responses = _evaluate_batch(
        [
            {
                "mode": mode,
                "source_lang": "snowflake",
                "target_dialect": "duckdb",
                "text": sql_text,
            }
            for sql_text, mode in filtered
        ]
    )
    cases: list[SqlglotPairCase] = []
    for (sql_text, mode), snowflake_resp, duckdb_resp in zip(
        filtered, snowflake_responses, duckdb_responses, strict=True
    ):
        if (
            snowflake_resp["status"] == "compiled"
            and duckdb_resp["status"] == "compiled"
        ):
            cases.append(
                SqlglotPairCase(
                    f"pair_{_digest(sql_text)[:12]}",
                    sql_text,
                    mode,
                    snowflake_resp["sql"],
                    duckdb_resp["sql"],
                )
            )
    return cases


def _record_sqlglot_pairs(
    client: SnowflakeClient, baseline: dict[str, SqlglotPairRecord] | None = None
) -> dict[str, SqlglotPairRecord]:
    """Executes table-free Snowflake sqlglot pairs in batched SELECT statements.

    Args:
        client: Snowflake client.
        baseline: Previously recorded sqlglot pairs from the same Snowflake version.
    """
    cases = collect_table_free_snowflake_pairs()
    reusable = {
        case.key: baseline[case.key]
        for case in cases
        if baseline is not None
        and case.key in baseline
        and baseline[case.key].get("snowflake_sql") == case.snowflake_sql
        and "error" not in baseline[case.key]
    }
    probes = {
        case.key: case.snowflake_sql
        if case.mode == "expr"
        else f"({case.snowflake_sql})"
        for case in cases
        if case.key not in reusable
    }
    live_records = _record_scalars(client, "sqlglot_pair", probes) if probes else {}
    records: dict[str, SqlglotPairRecord] = {}
    for case in cases:
        if case.key in reusable:
            records[case.key] = reusable[case.key]
            continue
        live = live_records[case.key]
        entry: SqlglotPairRecord = {
            "source_sql": case.source_sql,
            "mode": case.mode,
            "snowflake_sql": case.snowflake_sql,
        }
        if "error" in live:
            entry["error"] = live["error"]
        else:
            entry["type"] = live["type"]
            entry["value"] = live["value"]
        records[case.key] = entry
    return records


def prepend_seed_ctes(sql: str, seed_ctes: str) -> str:
    """Prepends inline CTE definitions ahead of a query or existing WITH clause.

    Args:
        sql: Compiled SQL query.
        seed_ctes: Comma-separated CTE definitions without a leading WITH.
    """
    stripped = sql.lstrip()
    if stripped.upper().startswith("WITH "):
        return f"WITH {seed_ctes}, {stripped[5:]}"
    return f"WITH {seed_ctes} {sql}"


def _record_tpch_rows(
    client: SnowflakeClient, baseline: dict[str, TpchRowRecord] | None = None
) -> dict[str, TpchRowRecord]:
    """Executes all compiled TPC-H queries over the deterministic micro-dataset.

    Args:
        client: Snowflake client.
        baseline: Previously recorded TPC-H rows from the same Snowflake version.
    """
    responses = _evaluate_batch(
        [
            _statement_payload(query, "duckdb", "snowflake")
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
        if (
            baseline is not None
            and key in baseline
            and baseline[key].get("sql_sha256") == sql_sha256
            and "error" not in baseline[key]
        ):
            records[key] = baseline[key]
            continue

        result = client.run(prepend_seed_ctes(compiled_sql, TPCH_MICRO_SEED_CTES))
        if result["error"] is not None:
            records[key] = {
                "sql": compiled_sql,
                "sql_sha256": sql_sha256,
                "column_types": [],
                "rows": [],
                "error": result["error"],
            }
            continue
        records[key] = {
            "sql": compiled_sql,
            "sql_sha256": sql_sha256,
            "column_types": result["column_types"],
            "rows": result["rows"],
        }
    return records


def _vector_query(vector: TruthVector, compiled_sql: str) -> RowQuery:
    """Builds one self-contained query for a truth vector.

    Args:
        vector: Truth vector that supplies the rows and ordering.
        compiled_sql: Snowflake SQL that bloodglot emitted.
    """
    sql = _bind_parameters(compiled_sql, vector.get("param_values", {}))
    seeds = _seed_table_expressions(vector, DUCKDB_TO_SNOWFLAKE_TYPES)
    position = "0"
    if vector["order_by"] is not None:
        position = f"ROW_NUMBER() OVER (ORDER BY {vector['order_by']})"
    body = f"{sql} AS result_value FROM {vector['eval_table']}"
    if vector["mode"] == "stmt":
        body = f"* FROM ({sql}) AS result_rows"

    query = f"SELECT {position} AS row_position, {body}"
    expected_rows = vector["expected_rows"]
    return RowQuery(
        vector["id"],
        f"WITH {seeds} {query}" if seeds else query,
        len(expected_rows[0]) if expected_rows else 1,
    )


def _record_ordered_vector(
    client: SnowflakeClient, vector: TruthVector, compiled_sql: str
) -> StatementResult:
    """Runs one vector as its own statement, so that its row order is observed.

    Args:
        client: Snowflake client.
        vector: Truth vector whose compiled SQL has an ORDER BY clause.
        compiled_sql: Snowflake SQL that bloodglot emitted.
    """
    seeds = _seed_table_expressions(vector, DUCKDB_TO_SNOWFLAKE_TYPES)
    return client.run(f"WITH {seeds} {compiled_sql}")


def _record_vectors(
    client: SnowflakeClient, baseline: dict[str, JsonValue] | None = None
) -> dict[str, JsonValue]:
    """Runs every compiled truth vector and compares its live rows.

    Args:
        client: Snowflake client.
        baseline: Previously recorded vectors section from the same Snowflake version.
    """
    responses = _evaluate_vectors(
        [
            {**_request_payload(vector), "target_dialect": "snowflake"}
            for vector in VECTORS
        ]
    )
    runnable = {
        vector["id"]: vector
        for vector in VECTORS
        if responses[vector["id"]]["status"] == "compiled"
        and "SECRET(" not in responses[vector["id"]]["sql"]
    }
    baseline_results = baseline["results"] if baseline is not None else {}
    reusable = {
        key: baseline_results[key]
        for key in runnable
        if key in baseline_results
        and baseline_results[key].get("sql") == responses[key]["sql"]
        and baseline_results[key].get("outcome") in {"equal", "equal_values"}
    }
    pending = {key: vector for key, vector in runnable.items() if key not in reusable}
    ordered_keys = {
        key
        for key, vector in pending.items()
        if vector["order_by"] is None and "ORDER BY" in responses[key]["sql"]
    }
    queries = [
        _vector_query(vector, responses[key]["sql"])
        for key, vector in pending.items()
        if key not in ordered_keys
    ]
    records: dict[str, QueryRecord] = {}
    errors: dict[str, StatementError] = {}
    if queries:
        records, errors = _record_queries(client, queries, VECTORS_PER_STATEMENT)
    for key in sorted(ordered_keys):
        result = _record_ordered_vector(client, pending[key], responses[key]["sql"])
        if result["error"] is not None:
            errors[key] = result["error"]
            continue
        records[key] = {
            "sql": responses[key]["sql"],
            "column_types": result["column_types"],
            "rows": result["rows"],
        }

    results: dict[str, JsonValue] = {}
    for key, vector in runnable.items():
        if key in reusable:
            results[key] = reusable[key]
            continue
        compiled_sql = responses[key]["sql"]
        if key in errors:
            results[key] = {
                "sql": compiled_sql,
                "outcome": "error",
                "error": errors[key],
            }
            continue

        record = records[key]
        results[key] = {
            "sql": compiled_sql,
            "outcome": _classify_rows(record["rows"], vector["expected_rows"]),
            "column_types": record["column_types"],
            "rows": record["rows"],
        }
    skipped = {
        vector["id"]: responses[vector["id"]]["reason_code"] or "secret_reference"
        for vector in VECTORS
        if vector["id"] not in runnable
    }
    return {"results": results, "skipped": skipped}


def _explain_queries(
    client: SnowflakeClient,
    queries: list[NamedQuery],
    size: int,
    schema: str | None = None,
) -> dict[str, StatementError]:
    """Compiles queries as unused common table expressions of EXPLAIN statements.

    Args:
        client: Snowflake client.
        queries: Queries to compile.
        size: Largest number of queries in one statement.
        schema: Default schema in the sample database.
    """

    def execute(batch: list[NamedQuery]) -> StatementResult:
        """Explains one batch.

        Args:
            batch: Queries of the batch.
        """
        expressions = ",\n".join(f"{query.key} AS ({query.sql})" for query in batch)
        return client.run(
            f"EXPLAIN USING TEXT WITH\n{expressions}\nSELECT 1", schema=schema
        )

    errors: dict[str, StatementError] = {}
    for batch in _batched(queries, size):
        errors |= _run_isolated(batch, execute, 2)[1]
    return errors


def _record_tpc_plans(
    client: SnowflakeClient, baseline: dict[str, JsonValue] | None = None
) -> dict[str, JsonValue]:
    """Compiles every emitted TPC query on the Snowflake sample tables.

    Args:
        client: Snowflake client.
        baseline: Previously recorded TPC plans from the same Snowflake version.
    """
    plans: dict[str, JsonValue] = {}
    for benchmark, schema in TPC_SAMPLE_SCHEMAS.items():
        responses = _evaluate_batch(
            [
                _statement_payload(query, "duckdb", "snowflake")
                for query in _read_tpc_queries(benchmark)
            ]
        )
        queries = [
            NamedQuery(f"q{number}", response["sql"])
            for number, response in enumerate(responses, start=1)
            if response["status"] == "compiled"
        ]
        tables = f"{SAMPLE_DATABASE}.{schema}"
        sql_sha256 = {query.key: _digest(query.sql) for query in queries}
        if (
            baseline is not None
            and benchmark in baseline
            and baseline[benchmark].get("tables") == tables
            and baseline[benchmark].get("sql_sha256") == sql_sha256
            and baseline[benchmark].get("errors") == {}
        ):
            plans[benchmark] = baseline[benchmark]
            continue
        plans[benchmark] = {
            "tables": tables,
            "sql_sha256": sql_sha256,
            "errors": _explain_queries(
                client, queries, TPC_QUERIES_PER_STATEMENT, schema
            ),
        }
    return plans


def _quote_name(name: str) -> str:
    """Quotes a Snowflake identifier.

    Args:
        name: Identifier text.
    """
    return '"' + name.replace('"', '""') + '"'


def _render_stubs(stubs: StubColumns) -> str:
    """Writes stub tables as typed common table expressions without rows.

    Args:
        stubs: Tables and typed columns.
    """
    return ", ".join(
        f"{_quote_name(table)} AS (SELECT "
        + (
            ", ".join(
                f"CAST(NULL AS {type_name}) AS {_quote_name(name)}"
                for name, type_name in columns.values()
            )
            or "1 AS stub_column"
        )
        + " WHERE FALSE)"
        for table, columns in stubs.tables.items()
    )


def _stub_query(compiled_sql: str, is_statement: bool) -> str:
    """Builds a query that type checks a compiled text over empty typed tables.

    Args:
        compiled_sql: Snowflake SQL that bloodglot emitted.
        is_statement: True when the text is a statement.
    """
    sql = _bind_parameters(compiled_sql, {})
    tree = normalize_identifiers(
        sqlglot.parse_one(sql, read="snowflake"), dialect="snowflake"
    )
    stubs = _collect_stub_columns(tree, is_statement)
    tables = _render_stubs(stubs)
    if is_statement:
        return f"WITH {tables} SELECT * FROM ({sql})" if tables else sql

    sources = ", ".join(_quote_name(table) for table in stubs.tables)
    if not sources:
        return f"SELECT {sql} AS result_value"

    query = f"WITH {tables} SELECT {sql} AS result_value FROM {sources}"
    group_columns = _unaggregated_group_columns(tree, _quote_name)
    if group_columns:
        return f"{query} GROUP BY {', '.join(group_columns)}"
    return query


def _record_extracted_plans(
    client: SnowflakeClient, baseline: dict[str, JsonValue] | None = None
) -> dict[str, JsonValue]:
    """Compiles every emitted extracted record over empty typed tables.

    Args:
        client: Snowflake client.
        baseline: Previously recorded extracted plans from the same Snowflake version.
    """
    plans: dict[str, JsonValue] = {}
    queries: list[NamedQuery] = []
    for language in EXTRACTED_LANGUAGE_FILES:
        responses = _evaluate_batch(
            [
                _extracted_payload(record, language, "snowflake")
                for record in _read_extracted_records(language)
            ]
        )
        compiled = [
            response["sql"]
            for response in responses
            if response["status"] == "compiled"
        ]
        texts = {
            f"{language}_{_digest(sql)[:16]}": sql for sql in dict.fromkeys(compiled)
        }
        unique_keys = sorted(texts)
        if (
            baseline is not None
            and language in baseline
            and baseline[language].get("compiled") == len(compiled)
            and baseline[language].get("unique") == unique_keys
            and baseline[language].get("errors") == {}
        ):
            plans[language] = baseline[language]
            continue
        queries += [
            NamedQuery(key, _stub_query(sql, language == "sapopensql"))
            for key, sql in texts.items()
        ]
        plans[language] = {
            "compiled": len(compiled),
            "unique": unique_keys,
            "errors": {},
        }

    if queries:
        errors = _explain_queries(client, queries, EXPRESSIONS_PER_STATEMENT)
        for key, error in errors.items():
            plans[key.rpartition("_")[0]]["errors"][key] = error
    return plans


def _record_engine(
    client: SnowflakeClient, baseline: dict[str, JsonValue] | None = None
) -> tuple[dict[str, JsonValue], dict[str, JsonValue] | None]:
    """Records the version, session settings, and EXPLAIN controls.

    Args:
        client: Snowflake client.
        baseline: Existing snapshot whose byte-identical SQL may be reused on matching version.
    """
    version_result = client.run("SELECT CURRENT_VERSION()")
    live_version = version_result["rows"][0][0]
    active_baseline = (
        baseline
        if baseline is not None and baseline["engine"].get("version") == live_version
        else None
    )
    parameters = client.run("SHOW PARAMETERS IN SESSION")
    if (
        active_baseline is not None
        and set(active_baseline["engine"].get("explain_control_errors", {}))
        == set(EXPLAIN_CONTROLS)
    ):
        controls = active_baseline["engine"]["explain_control_errors"]
    else:
        controls = {}
        for key, sql in EXPLAIN_CONTROLS.items():
            errors = _explain_queries(
                client, [NamedQuery(key, sql)], 1, TPC_SAMPLE_SCHEMAS["tpc-h"]
            )
            if key not in errors:
                raise RuntimeError(f"EXPLAIN accepted the control query {key}.")
            controls[key] = errors[key]

    return {
        "version": live_version,
        "session": {
            str(row[0]).lower(): row[1]
            for row in parameters["rows"]
            if row[0] in SESSION_PARAMETERS
        },
        "recorded_on": dt.datetime.now(tz=dt.UTC).date().isoformat(),
        "explain_control_errors": controls,
    }, active_baseline


def _record_snapshot(
    client: SnowflakeClient, baseline: dict[str, JsonValue] | None = None
) -> dict[str, JsonValue]:
    """Runs every probe and assembles the snapshot.

    Args:
        client: Snowflake client.
        baseline: Existing snapshot whose byte-identical SQL may be reused on matching version.
    """
    engine, active_baseline = _record_engine(client, baseline)
    baseline_scalars = (
        active_baseline["scalar_probes"] if active_baseline is not None else None
    )
    scalar_records: dict[str, ScalarRecord] = {}
    for group, probes in SCALAR_PROBES.items():
        scalar_records |= _record_scalars(client, group, probes, baseline_scalars)
    snapshot = {
        "engine": engine,
        "scalar_probes": scalar_records
        | _record_compiled_forms(client, baseline_scalars),
        "query_probes": _record_query_probes(
            client,
            active_baseline["query_probes"] if active_baseline is not None else None,
        ),
        "vectors": _record_vectors(
            client, active_baseline["vectors"] if active_baseline is not None else None
        ),
        "sqlglot_pairs": _record_sqlglot_pairs(
            client,
            active_baseline.get("sqlglot_pairs")
            if active_baseline is not None
            else None,
        ),
        "tpc_h_rows": _record_tpch_rows(
            client,
            active_baseline.get("tpc_h_rows") if active_baseline is not None else None,
        ),
        "tpc_plans": _record_tpc_plans(
            client,
            active_baseline["tpc_plans"] if active_baseline is not None else None,
        ),
        "extracted_plans": _record_extracted_plans(
            client,
            active_baseline["extracted_plans"] if active_baseline is not None else None,
        ),
    }
    engine["statement_count"] = client.count_statements()
    return snapshot


def main() -> None:
    """Records the snapshot, or finishes an interrupted recording from the cache."""
    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument("--profile", default="free")
    parser.add_argument("--output", type=Path, default=SNAPSHOT_PATH)
    parser.add_argument("--cache-directory", type=Path, default=CACHE_DIRECTORY)
    parser.add_argument("--full", action="store_true")
    arguments = parser.parse_args()

    baseline = None
    if not arguments.full and arguments.output.exists():
        baseline = json.loads(arguments.output.read_text(encoding="utf-8"))

    with SnowflakeClient(arguments.profile, arguments.cache_directory) as client:
        snapshot = _record_snapshot(client, baseline)
        text = json.dumps(snapshot, indent=1, ensure_ascii=False, sort_keys=True)
        if any(name in text.lower() for name in client.private_names):
            raise RuntimeError("The snapshot holds an account, user or database name.")

        arguments.output.write_text(f"{text}\n", encoding="utf-8")
        statement_count = client.count_statements()
        client.clear_cache()
        client.suspend_warehouse()
        state = client.warehouse_state()
    sys.stdout.write(
        f"{statement_count} statements recorded (warehouse state: {state})\n"
    )


if __name__ == "__main__":
    main()
