"""Opt-in recorder that captures live Databricks SQL behavior for offline judges."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import re
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import NamedTuple, NotRequired, TypedDict

import duckdb
import sqlglot
from sqlglot import exp
from test_corpus_truth_vectors import (
    VECTORS,
    JsonValue,
    TruthVector,
    _comparable_rows,
    _request_payload,
)
from test_corpus_truth_vectors import _evaluate_batch as _evaluate_vectors
from test_external_judges import (
    EXTRACTED_LANGUAGE_FILES,
    REPO_ROOT,
    _evaluate_batch,
    _extracted_payload,
    _read_extracted_records,
    _read_tpc_queries,
    _statement_payload,
)
from test_schema_lineage_judges import _corpus_schemas

SNAPSHOT_PATH = Path(__file__).parent / "e4_databricks_2026_49.json"
CACHE_DIRECTORY = REPO_ROOT / ".cache" / "databricks_e4"
STATEMENT_ENDPOINT = "/api/2.0/sql/statements"
MAXIMUM_STATEMENTS = 60
VECTORS_PER_STATEMENT = 90
EXPRESSIONS_PER_STATEMENT = 250
TPC_QUERIES_PER_STATEMENT = 22
FINAL_STATES = frozenset({"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"})
PLAN_ERROR_MARKER = "Error occurred during query planning"
ERROR_CLASS_PATTERN = re.compile(r"\[([A-Z][A-Z0-9_]*(?:\.[A-Z0-9_]+)*)\]")
SQLSTATE_PATTERN = re.compile(r"SQLSTATE: ([0-9A-Z]{5})")
ERROR_LINE_PATTERN = re.compile(r"line (\d+)")
PARAMETER_PATTERN = re.compile(
    r"('(?:[^'\\]|\\.|'')*'|`[^`]*`)|(?<!:):([A-Za-z_]\w*)", re.DOTALL
)
TABLE_PATTERN = re.compile(r"CREATE TABLE (\w+)", re.IGNORECASE)
DUCKDB_TO_DATABRICKS_TYPES = {
    "BIGINT": "BIGINT",
    "BOOLEAN": "BOOLEAN",
    "DATE": "DATE",
    "DOUBLE": "DOUBLE",
    "INTEGER": "INT",
    "TIMESTAMP": "TIMESTAMP",
    "VARCHAR": "STRING",
}
TPC_SAMPLE_SCHEMAS = {"tpc-ds": "tpcds_sf1", "tpc-h": "tpch"}
TPC_TYPE_PATTERNS = {
    "STRING": re.compile(r"^d_current_"),
    "DATE": re.compile(
        r"^d_date$|^c_last_review_date$|_rec_(start|end)_date$|^[lo]_\w+date$"
    ),
    "INT": re.compile(
        r"_(sk|quantity|year|moy|dom|qoy|dow|seq|hour|minute|second|count)$"
        r"|_(on_hand|employees|floor_space|bound|sq_ft|purchase_estimate)$"
        r"|_(order|ticket|catalog|page)_number$|^t_time$|^c_birth_(day|month)$"
        r"|_(brand|class|category|manufact|manager|mkt|market|division|company)_id$"
        r"|^cc_(division|company)$|_(cust|nation|order|part|supp|region)key$"
        r"|^l_linenumber$|^o_shippriority$|^p_size$|^ps_availqty$"
    ),
    "DECIMAL(7, 2)": re.compile(
        r"_(price|cost|amt|amount|tax|profit|paid|fee|charge|cash|credit|loss)$"
        r"|_(gmt_offset|tax_percentage)$|_paid_inc_"
        r"|_(acctbal|discount|extendedprice|retailprice|supplycost|totalprice)$"
    ),
}
NUMBER_TYPE = "DECIMAL(18, 4)"
NUMBER_OPERATIONS = (
    exp.Abs,
    exp.Add,
    exp.Avg,
    exp.Ceil,
    exp.Div,
    exp.Floor,
    exp.IntDiv,
    exp.Mod,
    exp.Mul,
    exp.Neg,
    exp.Round,
    exp.Sub,
    exp.Sum,
)
TIMESTAMP_OPERATIONS = (
    exp.Date,
    exp.DateAdd,
    exp.DateDiff,
    exp.Day,
    exp.DayOfMonth,
    exp.DayOfWeek,
    exp.DayOfYear,
    exp.Extract,
    exp.Hour,
    exp.LastDay,
    exp.Minute,
    exp.Month,
    exp.Quarter,
    exp.Second,
    exp.TimeToStr,
    exp.TimestampTrunc,
    exp.TsOrDsAdd,
    exp.TsOrDsDiff,
    exp.TsOrDsToDate,
    exp.Week,
    exp.WeekOfYear,
    exp.Year,
)
NUMERIC_RESULT_EXPRESSIONS = (
    *NUMBER_OPERATIONS,
    exp.Count,
    exp.Day,
    exp.DayOfMonth,
    exp.DayOfWeek,
    exp.DayOfYear,
    exp.Extract,
    exp.Hour,
    exp.Length,
    exp.Minute,
    exp.Month,
    exp.Quarter,
    exp.Second,
    exp.Week,
    exp.WeekOfYear,
    exp.Year,
)

ENGINE_PROBES = {
    "varchar_cast": "CAST('abcdef' AS VARCHAR(3))",
    "char_cast": "CAST('ab' AS CHAR(4))",
}
COMPILED_FORM_PROBES = {
    "integer_logical_or": "1 OR 0",
    "integer_logical_not": "NOT 1",
    "integer_case_condition": "CASE WHEN 1 THEN 1 ELSE 0 END",
    "dotted_text_to_timestamp": "CAST('2024.01.01' AS TIMESTAMP)",
    "coalesce_date_with_zero": "COALESCE(DATE'2024-01-01', 0)",
    "secret_with_one_argument": "SECRET('EXAMPLE')",
}
SCALAR_PROBES = {
    "numeric": {
        "decimal_to_int": "CAST(2.7 AS INT)",
        "negative_decimal_to_int": "CAST(-2.7 AS INT)",
        "double_to_int": "CAST(2.5E0 AS INT)",
        "try_cast_fraction_text": "TRY_CAST('2.7' AS INT)",
        "try_cast_invalid_text": "TRY_CAST('abc' AS INT)",
        "bround_tie_down": "BROUND(2.5, 0)",
        "bround_tie_up": "BROUND(1.5, 0)",
        "bround_negative_tie": "BROUND(-2.5, 0)",
        "integer_slash": "1 / 2",
        "integer_div": "7 DIV 2",
        "try_divide_zero": "TRY_DIVIDE(7, 0)",
        "decimal_division": "CAST(1 AS DECIMAL(10, 2)) / CAST(3 AS DECIMAL(10, 2))",
        "integer_division_third": "1 / 3",
        "wide_decimal_division": "CAST(1 AS DECIMAL(20, 4)) / CAST(3 AS DECIMAL(10, 2))",
    },
    "text": {
        "concat_null": "CONCAT('a', NULL)",
        "concat_ws_null": "CONCAT_WS('-', 'a', NULL, 'b')",
        "greatest_null": "GREATEST(5, NULL, 2)",
        "least_null": "LEAST(5, NULL, 2)",
        "substring_zero": "SUBSTRING('abcdef', 0, 3)",
        "substring_negative": "SUBSTRING('abcdef', -2, 2)",
        "null_safe_value": "'a' <=> NULL",
        "null_safe_nulls": "NULL <=> NULL",
        "like_escaped_percent": r"'50%' LIKE '50\%%'",
        "binary_equality": "'ABC' = 'abc'",
        "lcase_equality": "'ABC' COLLATE UTF8_LCASE = 'abc'",
        "regex_escaped_dollar": r"REGEXP_REPLACE(TRIM(BOTH '$' FROM '$$a$$b$'), '\\$+', '\\$')",
        "regex_escaped_backslash": r"REGEXP_REPLACE(TRIM(BOTH '\\' FROM '\\\\a\\\\b\\'), '\\\\+', '\\\\')",
        "trim_characters_first": "TRIM('0', '00120030')",
    },
    "temporal": {
        "date_plus_day": "DATE'2024-01-01' + INTERVAL '1' DAY",
        "date_plus_week": "DATE'2024-01-01' + INTERVAL '1' WEEK",
        "date_add_date": "DATE_ADD(DATE'2024-01-01', 5)",
        "date_add_timestamp": "DATE_ADD(TIMESTAMP'2024-01-01 14:30:00', 5)",
        "date_sub_date": "DATE_SUB(DATE'2024-01-06', 5)",
        "add_months_clamps": "ADD_MONTHS(DATE'2024-01-31', 1)",
        "offset_timestamp": "TIMESTAMP'2024-06-15 09:30:00+05:00'",
        "offset_timestamp_hour": "EXTRACT(HOUR FROM TIMESTAMP'2024-06-15 09:30:00+05:00')",
        "extract_fractional_second": "EXTRACT(SECOND FROM TIMESTAMP'2024-06-15 09:30:12.345')",
        "dayofweek_sunday": "DAYOFWEEK(DATE'2024-01-07')",
        "weekofyear_monday": "WEEKOFYEAR(DATE'2024-01-01')",
    },
    "function_map": {
        "to_date_default": "TO_DATE('2024-05-15')",
        "to_date_format": "TO_DATE('2024-05-15', 'yyyy-MM-dd')",
        "to_date_null": "TO_DATE(NULL)",
        "to_timestamp_default": "TO_TIMESTAMP('2024-05-15 13:45:00')",
        "to_timestamp_epoch": "TO_TIMESTAMP(1659981729)",
        "date_format_pattern": "DATE_FORMAT(TIMESTAMP'2024-05-15 13:45:09', 'yyyy-MM-dd HH:mm:ss')",
        "regexp_extract_group": "REGEXP_EXTRACT('a1_b2', '([a-z])([0-9])', 1)",
        "regexp_extract_whole": "REGEXP_EXTRACT('a1_b2', '([a-z])([0-9])', 0)",
        "regexp_extract_default": "REGEXP_EXTRACT('a1_b2', '([a-z])([0-9])')",
        "regexp_extract_no_match": "REGEXP_EXTRACT('abc', '([0-9]+)', 1)",
        "regexp_extract_null": "REGEXP_EXTRACT(NULL, '([0-9]+)', 1)",
        "regexp_extract_all_group": "REGEXP_EXTRACT_ALL('a1_b2', '([a-z][0-9])', 1)",
        "regexp_extract_all_no_match": "REGEXP_EXTRACT_ALL('abc', '([0-9])', 1)",
        "json_nested": """GET_JSON_OBJECT('{"a":{"b":42},"c":null}', '$.a.b')""",
        "json_null_member": """GET_JSON_OBJECT('{"a":{"b":42},"c":null}', '$.c')""",
        "json_missing": """GET_JSON_OBJECT('{"a":1}', '$.missing')""",
        "endswith_match": "ENDSWITH('abcdef', 'def')",
        "endswith_null": "ENDSWITH('abcdef', NULL)",
        "startswith_match": "STARTSWITH('abcdef', 'abc')",
        "startswith_other_case": "STARTSWITH('abcdef', 'ABC')",
        "contains_match": "CONTAINS('abcdef', 'bcd')",
        "contains_empty": "CONTAINS('abcdef', '')",
        "nvl2_value": "NVL2('x', 'yes', 'no')",
        "nvl2_null": "NVL2(NULL, 'yes', 'no')",
        "array_compact_nulls": "ARRAY_COMPACT(ARRAY(1, NULL, 2, NULL, 3))",
        "substring_index_front": "SUBSTRING_INDEX('a.b.c.d', '.', 2)",
        "substring_index_back": "SUBSTRING_INDEX('a.b.c.d', '.', -2)",
        "substring_index_no_match": "SUBSTRING_INDEX('abcd', '.', 2)",
        "substring_index_zero": "SUBSTRING_INDEX('a.b', '.', 0)",
    },
}
GROUPING_ROWS = (
    "SELECT CAST(NULL AS STRING) AS a, 'x' AS b UNION ALL SELECT 'p', 'x'"
    " UNION ALL SELECT 'p', 'y'"
)
DEVIATION_ROWS = (
    "SELECT 1 AS g, CAST(5 AS DOUBLE) AS v UNION ALL SELECT 2, CAST(2 AS DOUBLE)"
    " UNION ALL SELECT 2, CAST(4 AS DOUBLE) UNION ALL SELECT 2, CAST(4 AS DOUBLE)"
)
COLLECTED_ROWS = (
    "SELECT 1 AS k, 'b' AS v UNION ALL SELECT 2, CAST(NULL AS STRING)"
    " UNION ALL SELECT 3, 'a'"
)
LISTAGG_ROWS = (
    "SELECT 1 AS k, 'b' AS v UNION ALL SELECT 2, CAST(NULL AS STRING)"
    " UNION ALL SELECT 3, 'a' UNION ALL SELECT 4, 'b'"
)
QUERY_PROBES = {
    "array_agg_nulls": f"WITH t AS ({COLLECTED_ROWS}) SELECT ARRAY_AGG(v) AS xs FROM t",
    "collect_list_nulls": f"WITH t AS ({COLLECTED_ROWS})"
    " SELECT COLLECT_LIST(v) AS xs FROM t",
    "average_of_decimals": "WITH t AS (SELECT CAST(1 AS DECIMAL(10, 2)) AS v"
    " UNION ALL SELECT CAST(1 AS DECIMAL(10, 2)) UNION ALL SELECT CAST(2 AS DECIMAL(10, 2)))"
    " SELECT AVG(v) AS m FROM t",
    "average_of_integers": "WITH t AS (SELECT 1 AS v UNION ALL SELECT 1 UNION ALL SELECT 2)"
    " SELECT AVG(v) AS m FROM t",
    "rollup": f"WITH t AS ({GROUPING_ROWS}) SELECT a, b, GROUPING(a) AS ga,"
    " GROUPING(b) AS gb, COUNT(*) AS n FROM t GROUP BY ROLLUP(a, b)",
    "cube": f"WITH t AS ({GROUPING_ROWS}) SELECT a, b, GROUPING(a) AS ga,"
    " GROUPING(b) AS gb, COUNT(*) AS n FROM t GROUP BY CUBE(a, b)",
    "grouping_sets": f"WITH t AS ({GROUPING_ROWS}) SELECT a, b, GROUPING(a) AS ga,"
    " GROUPING(b) AS gb, COUNT(*) AS n FROM t GROUP BY GROUPING SETS ((a), (b), ())",
    "sample_deviation": f"WITH t AS ({DEVIATION_ROWS})"
    " SELECT g, STDDEV_SAMP(v) AS d FROM t GROUP BY g",
    "listagg_ordered": f"WITH t AS ({LISTAGG_ROWS})"
    " SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY k) AS s FROM t",
    "listagg_distinct": f"WITH t AS ({LISTAGG_ROWS})"
    " SELECT LISTAGG(DISTINCT v, ',') WITHIN GROUP (ORDER BY v) AS s FROM t",
    "listagg_only_null": "WITH t AS (SELECT CAST(NULL AS STRING) AS v)"
    " SELECT LISTAGG(v, ',') WITHIN GROUP (ORDER BY v) AS s FROM t",
}

CONTROL_STATEMENT = (
    "EXPLAIN WITH good AS (SELECT 1 AS a), bad AS (SELECT missing FROM good) SELECT 1"
)


class StatementError(TypedDict):
    """Error class and SQLSTATE that Databricks reports for a rejected statement."""

    error_class: str
    sqlstate: str
    message: str


class StatementResult(TypedDict):
    """Sanitized response of one Databricks SQL statement."""

    state: str
    column_types: list[str]
    rows: list[list[str | None]]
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


class NamedQuery(NamedTuple):
    """Query text with the key that names it in the snapshot."""

    key: str
    sql: str


class StatementClient:
    """Runs statements on one warehouse and caches every sanitized response."""

    def __init__(self, profile: str, cache_directory: Path) -> None:
        """Prepares the client without calling Databricks.

        Args:
            profile: Databricks CLI profile.
            cache_directory: Folder that keeps finished responses.
        """
        self.profile = profile
        self.cache_directory = cache_directory
        self.warehouse_identifier: str | None = None
        cache_directory.mkdir(parents=True, exist_ok=True)

    def run(
        self, statement: str, catalog: str | None = None, schema: str | None = None
    ) -> StatementResult:
        """Runs one statement, or returns its cached response.

        Args:
            statement: Databricks SQL text.
            catalog: Default catalog of the statement.
            schema: Default schema of the statement.
        """
        cache_key = json.dumps([statement, catalog, schema])
        digest = hashlib.sha256(cache_key.encode()).hexdigest()
        cache_path = self.cache_directory / f"{digest}.json"
        if cache_path.exists():
            return json.loads(cache_path.read_text(encoding="utf-8"))

        if self.count_statements() >= MAXIMUM_STATEMENTS:
            raise RuntimeError(f"The limit of {MAXIMUM_STATEMENTS} statements is used.")

        payload = {
            "warehouse_id": self._find_warehouse(),
            "statement": statement,
            "wait_timeout": "50s",
            "format": "JSON_ARRAY",
            "disposition": "INLINE",
        }
        if catalog and schema:
            payload |= {"catalog": catalog, "schema": schema}

        response = self._post(payload)
        while response["status"]["state"] not in FINAL_STATES:
            time.sleep(3)
            response = self._call(
                "api", "get", f"{STATEMENT_ENDPOINT}/{response['statement_id']}"
            )

        result = _sanitize_response(response)
        cache_path.write_text(json.dumps(result), encoding="utf-8")
        return result

    def count_statements(self) -> int:
        """Counts the statements that reached Databricks for this recording."""
        return sum(1 for _ in self.cache_directory.glob("*.json"))

    def clear_cache(self) -> None:
        """Deletes the cached responses, so that the next recording is live."""
        for path in self.cache_directory.glob("*.json"):
            path.unlink()

    def _find_warehouse(self) -> str:
        """Finds the first SQL warehouse of the profile."""
        if self.warehouse_identifier is None:
            self.warehouse_identifier = self._call("warehouses", "list")[0]["id"]
        return self.warehouse_identifier

    def _post(self, payload: dict[str, str]) -> dict:
        """Sends one statement request.

        Args:
            payload: Body of the statement execution request.
        """
        with tempfile.NamedTemporaryFile("w", suffix=".json") as body:
            json.dump(payload, body)
            body.flush()
            return self._call(
                "api", "post", STATEMENT_ENDPOINT, "--json", f"@{body.name}"
            )

    def _call(self, *arguments: str) -> dict:
        """Runs one Databricks CLI command and parses its JSON output.

        Args:
            arguments: Command and options without the profile.
        """
        completed = subprocess.run(
            ["databricks", *arguments, "-p", self.profile, "--output", "json"],
            capture_output=True,
            text=True,
            check=True,
        )
        return json.loads(completed.stdout)


def _parse_error(message: str) -> StatementError:
    """Splits an error message into its class, SQLSTATE and first line.

    Args:
        message: Error text from Databricks.
    """
    error_class = ERROR_CLASS_PATTERN.search(message)
    sqlstate = SQLSTATE_PATTERN.search(message)
    return {
        "error_class": error_class.group(1) if error_class else "",
        "sqlstate": sqlstate.group(1) if sqlstate else "",
        "message": message.strip().split("\n")[0][:400],
    }


def _sanitize_response(response: dict) -> StatementResult:
    """Keeps the state, types, rows and error of a statement response.

    Args:
        response: Statement execution response.
    """
    status = response["status"]
    columns = response.get("manifest", {}).get("schema", {}).get("columns", [])
    rows = response.get("result", {}).get("data_array", [])
    message = status.get("error", {}).get("message")
    if rows and str(rows[0][0]).startswith(PLAN_ERROR_MARKER):
        message = "\n".join(str(row[0]) for row in rows).partition("\n")[2]
        rows = []

    if columns and columns[0]["name"] == "plan":
        rows = []

    return {
        "state": status["state"],
        "column_types": [column["type_text"] for column in columns],
        "rows": rows,
        "error": _parse_error(message) if message else None,
    }


def _quote_text(value: str) -> str:
    """Writes a Databricks string literal.

    Args:
        value: Text to quote.
    """
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    escaped = escaped.replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    return f"'{escaped}'"


def _bind_parameters(sql: str, values: dict[str, str]) -> str:
    """Replaces :name placeholders outside literals with text values.

    Args:
        sql: Compiled Databricks SQL.
        values: Parameter values by name.
    """
    return PARAMETER_PATTERN.sub(
        lambda match: (
            match.group(1) or _quote_text(values.get(match.group(2), "parameter"))
        ),
        sql,
    )


def _seed_table_expressions(
    vector: TruthVector, type_names: dict[str, str] = DUCKDB_TO_DATABRICKS_TYPES
) -> str:
    """Turns the seeded tables of a vector into typed common table expressions.

    Args:
        vector: Truth vector with DuckDB setup statements.
        type_names: Engine type names by DuckDB type name.
    """
    expressions = []
    with duckdb.connect() as connection:
        for statement in vector["setup_sql"]:
            connection.execute(statement)

        for statement in vector["setup_sql"]:
            table = TABLE_PATTERN.match(statement)
            if table is None:
                continue
            relation = connection.table(table.group(1))
            types = [type_names.get(str(name), str(name)) for name in relation.types]
            selects = [
                "SELECT "
                + ", ".join(
                    f"CAST({'NULL' if value is None else _quote_text(str(value))} AS {type_name}) AS {column}"
                    for value, type_name, column in zip(
                        row, types, relation.columns, strict=True
                    )
                )
                for row in relation.fetchall()
            ]
            expressions.append(f"{table.group(1)} AS ({' UNION ALL '.join(selects)})")

    return ", ".join(expressions)


def _vector_query(vector: TruthVector, compiled_sql: str) -> str:
    """Builds one self-contained query for a truth vector.

    A row_position column carries the order, because Databricks drops a nested sort.

    Args:
        vector: Truth vector that supplies the rows and ordering.
        compiled_sql: Databricks SQL that bloodglot emitted.
    """
    sql = _bind_parameters(compiled_sql, vector.get("param_values", {}))
    seeds = _seed_table_expressions(vector)
    position = f"ROW_NUMBER() OVER (ORDER BY {vector['order_by']})"
    if vector["mode"] == "expr":
        return (
            f"WITH {seeds} SELECT {position} AS row_position, {sql} AS result_value"
            f" FROM {vector['eval_table']}"
        )

    if sql.startswith("WITH RECURSIVE "):
        body = sql.removeprefix("WITH RECURSIVE ")
        return f"WITH RECURSIVE {seeds}, {body}" if seeds else sql
    if vector["order_by"] is not None:
        sql = f"SELECT {position} AS row_position, * FROM ({sql}) AS result_rows"
    return f"WITH {seeds} {sql}" if seeds else sql


def _envelope(query: NamedQuery) -> str:
    """Wraps a query so that its ordered rows and types fit in one text row.

    Args:
        query: Self-contained query.
    """
    rows = "COLLECT_LIST(STRUCT(q.*))"
    return (
        f"SELECT '{query.key}' AS id, TYPEOF({rows}) AS row_type,"
        f" TO_JSON({rows}, MAP('ignoreNullFields', 'false')) AS row_values"
        f" FROM ({query.sql}) AS q"
    )


def _split_struct_types(row_type: str) -> list[str]:
    """Lists the column types of an array of structs.

    Args:
        row_type: Type text such as array<struct<a:int,b:decimal(10,2)>>.
    """
    body = row_type.removeprefix("array<struct<").removesuffix(">>")
    parts = [""]
    depth = 0
    for character in body:
        depth += (character in "<(") - (character in ">)")
        if character == "," and depth == 0:
            parts.append("")
        else:
            parts[-1] += character

    return [part.partition(":")[2].strip() for part in parts]


def _decode_value(value: JsonValue | Decimal, type_name: str) -> JsonValue:
    """Encodes one JSON value the way that the truth vectors encode it.

    Args:
        value: Value parsed from TO_JSON with exact decimals.
        type_name: Databricks type of the column.
    """
    if value is None:
        return None
    if type_name.startswith("decimal"):
        return {"decimal": format(Decimal(value).normalize() + 0, "f")}
    if type_name.startswith("timestamp"):
        timestamp = dt.datetime.fromisoformat(str(value)).replace(tzinfo=None)
        return {"timestamp": timestamp.isoformat()}
    if type_name == "date":
        return {"date": str(value)}
    if type_name in {"double", "float"}:
        return float(value)
    return value


def _decode_text(value: str | None, type_name: str) -> JsonValue:
    """Decodes one value of the text result format.

    Args:
        value: Value text from the statement response.
        type_name: Lowercase Databricks type of the column.
    """
    if value is None or type_name in {"string", "date"}:
        return _decode_value(value, type_name)
    if type_name.startswith("timestamp"):
        return _decode_value(value, type_name)
    return _decode_value(json.loads(value, parse_float=Decimal), type_name)


def _decode_rows(sql: str, row_type: str, row_values: str) -> QueryRecord:
    """Decodes the envelope of one query.

    Args:
        sql: Query that produced the rows.
        row_type: Type text of the collected rows.
        row_values: JSON text of the collected rows.
    """
    column_types = _split_struct_types(row_type)
    objects = json.loads(
        row_values, parse_float=Decimal, object_pairs_hook=lambda pairs: pairs
    )
    has_position = bool(objects) and objects[0][0][0] == "row_position"
    if has_position:
        objects.sort(key=lambda pairs: pairs[0][1])

    rows = [
        [
            _decode_value(value, type_name)
            for (_, value), type_name in zip(pairs, column_types, strict=True)
        ][has_position:]
        for pairs in objects
    ]
    return {"sql": sql, "column_types": column_types[has_position:], "rows": rows}


def _batched(queries: list[NamedQuery], size: int) -> list[list[NamedQuery]]:
    """Splits queries into lists of a fixed size.

    Args:
        queries: Queries to split.
        size: Largest number of queries in one list.
    """
    return [queries[start : start + size] for start in range(0, len(queries), size)]


def _find_failed_query(
    queries: list[NamedQuery], message: str, first_line: int
) -> int | None:
    """Finds the query that an error message points at.

    Args:
        queries: Queries that each start on a new line.
        message: Error text with a line number.
        first_line: Line of the first query.
    """
    line_match = ERROR_LINE_PATTERN.search(message)
    if line_match is None:
        return None

    line = first_line
    for index, query in enumerate(queries):
        next_line = line + query.sql.count("\n") + 1
        if line <= int(line_match.group(1)) < next_line:
            return index
        line = next_line
    return None


def _run_resumable(
    queries: list[NamedQuery],
    execute: Callable[[list[NamedQuery]], StatementResult],
    first_line: int,
) -> tuple[StatementResult | None, dict[str, StatementError]]:
    """Runs a batch and drops each query that Databricks rejects.

    Args:
        queries: Queries of one batch.
        execute: Function that runs the remaining queries in one statement.
        first_line: Line of the first query in the statement.
    """
    remaining = list(queries)
    errors: dict[str, StatementError] = {}
    while remaining:
        result = execute(remaining)
        if result["error"] is None:
            return result, errors

        message = result["error"]["message"]
        failed_index = _find_failed_query(remaining, message, first_line)
        if failed_index is None:
            if len(remaining) > 1:
                raise RuntimeError(f"No query matches the error: {message}")
            failed_index = 0
        errors[remaining.pop(failed_index).key] = result["error"]

    return None, errors


def _record_queries(
    client: StatementClient, queries: list[NamedQuery], size: int
) -> tuple[dict[str, QueryRecord], dict[str, StatementError]]:
    """Runs queries in batches and decodes their rows.

    Args:
        client: Statement client.
        queries: Self-contained queries.
        size: Largest number of queries in one statement.
    """

    def execute(batch: list[NamedQuery]) -> StatementResult:
        """Runs one batch of enveloped queries.

        Args:
            batch: Queries of the batch.
        """
        return client.run("\nUNION ALL ".join(_envelope(query) for query in batch))

    records: dict[str, QueryRecord] = {}
    errors: dict[str, StatementError] = {}
    texts = {query.key: query.sql for query in queries}
    for batch in _batched(queries, size):
        result, batch_errors = _run_resumable(batch, execute, 1)
        errors |= batch_errors
        for key, row_type, row_values in result["rows"] if result else []:
            records[str(key)] = _decode_rows(
                texts[str(key)], str(row_type), str(row_values)
            )
    return records, errors


def _record_ordered_query(client: StatementClient, query: NamedQuery) -> QueryRecord:
    """Runs one query as its own statement, so that its row order is observed.

    Args:
        client: Statement client.
        query: Query with an ORDER BY clause.
    """
    result = client.run(query.sql)
    if result["error"] is not None:
        raise RuntimeError(f"{query.key}: {result['error']['message']}")

    column_types = [type_name.lower() for type_name in result["column_types"]]
    rows = [
        [
            _decode_text(value, type_name)
            for value, type_name in zip(row, column_types, strict=True)
        ]
        for row in result["rows"]
    ]
    return {"sql": query.sql, "column_types": column_types, "rows": rows}


def _record_scalars(client: StatementClient) -> dict[str, ScalarRecord]:
    """Records the value and type of every scalar probe.

    Args:
        client: Statement client.
    """
    records: dict[str, ScalarRecord] = {}
    batches = [("engine", {key: sql}) for key, sql in ENGINE_PROBES.items()]
    batches += [
        ("compiled_form", {key: sql}) for key, sql in COMPILED_FORM_PROBES.items()
    ]
    batches += list(SCALAR_PROBES.items())
    for group, probes in batches:
        columns = ", ".join(f"{sql} AS {key}" for key, sql in probes.items())
        result = client.run(f"SELECT {columns}")
        if result["error"] is not None and len(probes) > 1:
            raise RuntimeError(f"{group}: {result['error']['message']}")

        for index, (key, sql) in enumerate(probes.items()):
            if result["error"] is not None:
                records[key] = {"group": group, "sql": sql, "error": result["error"]}
                continue
            type_name = result["column_types"][index].lower()
            records[key] = {
                "group": group,
                "sql": sql,
                "type": type_name,
                "value": _decode_text(result["rows"][0][index], type_name),
            }
    return records


class StubColumns:
    """Tables and typed columns that one compiled expression reads."""

    def __init__(self) -> None:
        """Starts without tables."""
        self.tables: dict[str, dict[str, tuple[str, str]]] = {}

    def add(self, table: str, column: str, type_name: str) -> None:
        """Adds a column and keeps the first type that is not text.

        Args:
            table: Table or alias name.
            column: Column name.
            type_name: Databricks type that the expression implies.
        """
        columns = self.tables.setdefault(table, {})
        known_name, known_type = columns.get(column.lower(), (column, "STRING"))
        kept_type = known_type if known_type != "STRING" else type_name
        columns[column.lower()] = (known_name, kept_type)

    def render(self) -> str:
        """Writes the tables as typed common table expressions without rows."""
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
            for table, columns in self.tables.items()
        )


def _quote_name(name: str) -> str:
    """Quotes a Databricks identifier.

    Args:
        name: Identifier text.
    """
    return "`" + name.replace("`", "``") + "`"


def _is_numeric_expression(
    expression: exp.Expr | None, stubs: StubColumns | None
) -> bool:
    """Reports whether an expression node implies a numeric result type.

    Args:
        expression: Parsed SQL expression node.
        stubs: Collected stub tables and typed columns, when available.
    """
    node = expression
    while isinstance(node, exp.Paren | exp.Distinct | exp.Min | exp.Max):
        node = node.this

    if node is None:
        return False
    if node.is_number or isinstance(node, NUMERIC_RESULT_EXPRESSIONS):
        return True
    if stubs is None or not isinstance(node, exp.Column):
        return False

    column_key = node.name.lower()
    if node.table and node.table in stubs.tables:
        return stubs.tables[node.table].get(column_key, ("", "STRING"))[1] == NUMBER_TYPE
    return any(
        columns.get(column_key, ("", "STRING"))[1] == NUMBER_TYPE
        for columns in stubs.tables.values()
    )


def _is_temporal_expression(expression: exp.Expr | None) -> bool:
    """Reports whether an expression node produces a date or timestamp value.

    Args:
        expression: Parsed SQL expression node.
    """
    node = expression
    while isinstance(node, exp.Paren | exp.Distinct | exp.Min | exp.Max):
        node = node.this

    if node is None:
        return False
    if isinstance(node, (*TIMESTAMP_OPERATIONS, exp.CurrentDate, exp.CurrentTimestamp)):
        return True
    if isinstance(node, exp.Cast | exp.TryCast):
        target_text = node.to.sql().upper()
        return any(word in target_text for word in ("DATE", "TIME", "TIMESTAMP"))
    return False


def _infer_column_type(
    column: exp.Column, stubs: StubColumns | None = None
) -> str:
    """Infers a column type from the closest operation that uses the column.

    Args:
        column: Column node of a parsed expression.
        stubs: Collected stub tables and typed columns, when available.
    """
    node: exp.Expr = column
    parent = node.parent
    while True:
        if isinstance(
            parent, exp.Paren | exp.Coalesce | exp.Distinct | exp.Min | exp.Max
        ):
            siblings = [
                child for child in parent.iter_expressions() if child is not node
            ]
            if any(_is_numeric_expression(sibling, stubs) for sibling in siblings):
                return NUMBER_TYPE
            if any(_is_temporal_expression(sibling) for sibling in siblings):
                return "TIMESTAMP"
            if any(isinstance(sibling, exp.Boolean) for sibling in siblings):
                return "BOOLEAN"
            node, parent = parent, parent.parent
            continue
        if isinstance(parent, exp.If) and parent.this is not node:
            false_branch = parent.args.get("false")
            if isinstance(false_branch, exp.Expr) and false_branch is not node:
                if _is_numeric_expression(false_branch, stubs):
                    return NUMBER_TYPE
                if _is_temporal_expression(false_branch):
                    return "TIMESTAMP"
                if isinstance(false_branch, exp.Boolean):
                    return "BOOLEAN"
            node, parent = parent, parent.parent
            continue
        if isinstance(parent, exp.Case) and parent.this is not node:
            branches = [
                if_clause.args.get("true") for if_clause in parent.args.get("ifs", [])
            ] + [parent.args.get("default")]
            if any(
                isinstance(branch, exp.Expr) and _is_numeric_expression(branch, stubs)
                for branch in branches
            ):
                return NUMBER_TYPE
            if any(
                isinstance(branch, exp.Expr) and _is_temporal_expression(branch)
                for branch in branches
            ):
                return "TIMESTAMP"
            if any(isinstance(branch, exp.Boolean) for branch in branches):
                return "BOOLEAN"
            node, parent = parent, parent.parent
            continue
        break

    if isinstance(parent, NUMBER_OPERATIONS):
        return NUMBER_TYPE
    if isinstance(parent, TIMESTAMP_OPERATIONS):
        return "TIMESTAMP"
    if isinstance(parent, exp.And | exp.Or | exp.Not | exp.Where):
        return "BOOLEAN"
    if isinstance(parent, exp.If) and parent.this is node:
        return "BOOLEAN"
    if isinstance(parent, exp.Predicate):
        siblings = [
            sibling for sibling in parent.iter_expressions() if sibling is not node
        ]
        if any(_is_numeric_expression(sibling, stubs) for sibling in siblings):
            return NUMBER_TYPE
        if any(_is_temporal_expression(sibling) for sibling in siblings):
            return "TIMESTAMP"
        if any(isinstance(sibling, exp.Boolean) for sibling in siblings):
            return "BOOLEAN"
    return "STRING"


def _collect_stub_columns(tree: exp.Expr, is_statement: bool) -> StubColumns:
    """Collects the tables and columns that a compiled text reads.

    Args:
        tree: Parsed SQL text.
        is_statement: True when the text names its own tables.
    """
    stubs = StubColumns()
    common_names = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}
    for table in tree.find_all(exp.Table):
        if table.name.lower() not in common_names:
            stubs.tables.setdefault(table.name, {})

    columns = [
        column
        for column in tree.find_all(exp.Column)
        if not isinstance(column.this, exp.Star) and column.name != "*"
    ]
    if not is_statement:
        for _ in range(2):
            for column in columns:
                if column.table:
                    stubs.add(
                        column.table, column.name, _infer_column_type(column, stubs)
                    )
            for column in columns:
                if not column.table:
                    matching_tables = [
                        table_name
                        for table_name, table_columns in stubs.tables.items()
                        if table_name != "stub_source"
                        and column.name.lower() in table_columns
                    ]
                    target_table = (
                        matching_tables[0]
                        if len(matching_tables) == 1
                        else "stub_source"
                    )
                    stubs.add(
                        target_table, column.name, _infer_column_type(column, stubs)
                    )
        return stubs

    for _ in range(2):
        for column in columns:
            type_name = _infer_column_type(column, stubs)
            select = column.find_ancestor(exp.Select)
            while select is not None:
                tables = {
                    table.alias_or_name.lower(): table.name
                    for table in select.find_all(exp.Table)
                    if table.find_ancestor(exp.Select) is select
                    and table.name.lower() not in common_names
                }
                if not column.table and tables:
                    stubs.add(next(iter(tables.values())), column.name, type_name)
                    break
                if column.table.lower() in tables:
                    stubs.add(tables[column.table.lower()], column.name, type_name)
                    break
                select = select.find_ancestor(exp.Select)
    return stubs


def _unaggregated_group_columns(
    tree: exp.Expr, quote_name: Callable[[str], str]
) -> list[str]:
    """Lists outer unaggregated column references when an expression aggregates.

    Args:
        tree: Parsed SQL expression tree.
        quote_name: Dialect identifier quoting function.
    """
    has_outer_aggregate = any(
        aggregate.find_ancestor(exp.Window) is None
        and aggregate.find_ancestor(exp.Select) is None
        for aggregate in tree.find_all(exp.AggFunc)
    )
    if not has_outer_aggregate:
        return []

    return list(
        dict.fromkeys(
            f"{quote_name(column.table)}.{quote_name(column.name)}"
            if column.table
            else quote_name(column.name)
            for column in tree.find_all(exp.Column)
            if column.find_ancestor(exp.AggFunc) is None
            and column.find_ancestor(exp.Select) is None
        )
    )


def _stub_query(compiled_sql: str, is_statement: bool) -> str:
    """Builds a query that type checks a compiled text over empty typed tables.

    Args:
        compiled_sql: Databricks SQL that bloodglot emitted.
        is_statement: True when the text is a statement.
    """
    sql = _bind_parameters(compiled_sql, {})
    tree = sqlglot.parse_one(sql, read="databricks")
    stubs = _collect_stub_columns(tree, is_statement)
    tables = stubs.render()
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


def _explain_queries(
    client: StatementClient,
    queries: list[NamedQuery],
    size: int,
    catalog: str | None = None,
    schema: str | None = None,
    shared_tables: str = "",
) -> dict[str, StatementError]:
    """Analyzes queries as unused common table expressions of EXPLAIN statements.

    Args:
        client: Statement client.
        queries: Queries to analyze.
        size: Largest number of queries in one statement.
        catalog: Default catalog of the statements.
        schema: Default schema of the statements.
        shared_tables: Common table expressions that every query may read.
    """
    header = f"{shared_tables}," if shared_tables else ""

    def execute(batch: list[NamedQuery]) -> StatementResult:
        """Explains one batch.

        Args:
            batch: Queries of the batch.
        """
        expressions = ",\n".join(f"{query.key} AS ({query.sql})" for query in batch)
        return client.run(
            f"EXPLAIN WITH {header}\n{expressions}\nSELECT 1", catalog, schema
        )

    errors: dict[str, StatementError] = {}
    for batch in _batched(queries, size):
        errors |= _run_resumable(batch, execute, 2)[1]
    return errors


def _record_vectors(client: StatementClient) -> dict[str, JsonValue]:
    """Runs every compiled truth vector and compares its live rows.

    Args:
        client: Statement client.
    """
    responses = _evaluate_vectors(
        [
            {**_request_payload(vector), "target_dialect": "databricks"}
            for vector in VECTORS
        ]
    )
    runnable = {
        vector["id"]: vector
        for vector in VECTORS
        if responses[vector["id"]]["status"] == "compiled"
        and "SECRET(" not in responses[vector["id"]]["sql"]
    }
    queries = [
        NamedQuery(key, _vector_query(vector, responses[key]["sql"]))
        for key, vector in runnable.items()
    ]
    ordered_keys = {
        key
        for key, vector in runnable.items()
        if vector["order_by"] is None and "ORDER BY" in responses[key]["sql"]
    }
    records, errors = _record_queries(
        client,
        [query for query in queries if query.key not in ordered_keys],
        VECTORS_PER_STATEMENT,
    )
    for query in queries:
        if query.key in ordered_keys:
            records[query.key] = _record_ordered_query(client, query)

    results: dict[str, JsonValue] = {}
    for key, vector in runnable.items():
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


def _classify_rows(
    actual_rows: list[list[JsonValue]], expected_rows: list[list[JsonValue]]
) -> str:
    """Names how live rows differ from the expected vendor rows.

    Args:
        actual_rows: Encoded live rows.
        expected_rows: Encoded rows of the truth vector.
    """
    if json.dumps(actual_rows) == json.dumps(expected_rows):
        return "equal"
    if _comparable_rows(actual_rows) == _comparable_rows(expected_rows):
        return "equal_values"
    return "different"


def _render_tpc_tables(benchmark: str) -> str:
    """Writes the tables of a benchmark as typed common table expressions.

    Args:
        benchmark: Key of TPC_QUERY_COUNTS.
    """
    stubs = StubColumns()
    for table, columns in _corpus_schemas(benchmark).items():
        for column in columns:
            matching_types = [
                type_name
                for type_name, pattern in TPC_TYPE_PATTERNS.items()
                if pattern.search(column)
            ]
            stubs.add(table, column, matching_types[0] if matching_types else "STRING")
    return stubs.render()


def _record_tpc_plans(
    client: StatementClient, has_samples: bool = True
) -> dict[str, JsonValue]:
    """Analyzes every compiled TPC query over sample tables or typed stubs.

    Args:
        client: Statement client.
        has_samples: True when the engine has the Databricks samples catalog.
    """
    plans: dict[str, JsonValue] = {}
    for benchmark, sample_schema in TPC_SAMPLE_SCHEMAS.items():
        responses = _evaluate_batch(
            [
                _statement_payload(query, "duckdb", "databricks")
                for query in _read_tpc_queries(benchmark)
            ]
        )
        queries = [
            NamedQuery(f"q{number}", response["sql"])
            for number, response in enumerate(responses, start=1)
            if response["status"] == "compiled"
        ]
        if has_samples:
            errors = _explain_queries(
                client, queries, TPC_QUERIES_PER_STATEMENT, "samples", sample_schema
            )
        else:
            errors = _explain_queries(
                client,
                queries,
                TPC_QUERIES_PER_STATEMENT,
                shared_tables=_render_tpc_tables(benchmark),
            )
        plans[benchmark] = {
            "tables": f"samples.{sample_schema}" if has_samples else "typed_stubs",
            "sql_sha256": {query.key: _digest(query.sql) for query in queries},
            "errors": errors,
        }
    return plans


def _record_extracted_plans(client: StatementClient) -> dict[str, JsonValue]:
    """Analyzes every compiled extracted record over empty typed tables.

    Args:
        client: Statement client.
    """
    plans: dict[str, JsonValue] = {}
    queries: list[NamedQuery] = []
    for language in EXTRACTED_LANGUAGE_FILES:
        responses = _evaluate_batch(
            [
                _extracted_payload(record, language, "databricks")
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
        queries += [
            NamedQuery(key, _stub_query(sql, language == "sapopensql"))
            for key, sql in texts.items()
        ]
        plans[language] = {
            "compiled": len(compiled),
            "unique": sorted(texts),
            "errors": {},
        }

    errors = _explain_queries(client, queries, EXPRESSIONS_PER_STATEMENT)
    for key, error in errors.items():
        plans[key.rpartition("_")[0]]["errors"][key] = error
    return plans


def _digest(text: str) -> str:
    """Hashes a text with SHA-256.

    Args:
        text: Text to hash.
    """
    return hashlib.sha256(text.encode()).hexdigest()


def _record_snapshot(client: StatementClient) -> dict[str, JsonValue]:
    """Runs every probe and assembles the snapshot.

    Args:
        client: Statement client.
    """
    version = client.run("SELECT CURRENT_VERSION(), CURRENT_TIMEZONE()")
    schemas = client.run("SHOW SCHEMAS IN samples")
    control = client.run(CONTROL_STATEMENT)
    if control["error"] is None:
        raise RuntimeError("EXPLAIN accepted a query with an unknown column.")

    query_records, query_errors = _record_queries(
        client, [NamedQuery(key, sql) for key, sql in QUERY_PROBES.items()], 100
    )
    if query_errors:
        raise RuntimeError(f"Query probes failed: {query_errors}")

    snapshot = {
        "engine": {
            "version": json.loads(str(version["rows"][0][0])),
            "session_time_zone": version["rows"][0][1],
            "recorded_on": dt.datetime.now(tz=dt.UTC).date().isoformat(),
            "sample_tpc_schemas": sorted(
                str(row[0]) for row in schemas["rows"] if str(row[0]).startswith("tpc")
            ),
            "explain_control_error": control["error"],
        },
        "scalar_probes": _record_scalars(client),
        "query_probes": query_records,
        "vectors": _record_vectors(client),
        "tpc_plans": _record_tpc_plans(client),
        "extracted_plans": _record_extracted_plans(client),
    }
    snapshot["engine"]["statement_count"] = client.count_statements()
    return snapshot


def main() -> None:
    """Records the snapshot, or finishes an interrupted recording from the cache."""
    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument("--profile", default="free")
    parser.add_argument("--output", type=Path, default=SNAPSHOT_PATH)
    parser.add_argument("--cache-directory", type=Path, default=CACHE_DIRECTORY)
    arguments = parser.parse_args()

    client = StatementClient(arguments.profile, arguments.cache_directory)
    snapshot = _record_snapshot(client)
    text = json.dumps(snapshot, indent=1, ensure_ascii=False, sort_keys=True)
    arguments.output.write_text(f"{text}\n", encoding="utf-8")
    statement_count = client.count_statements()
    client.clear_cache()
    sys.stdout.write(f"{statement_count} statements recorded\n")


if __name__ == "__main__":
    main()
