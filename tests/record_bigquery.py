"""Opt-in recorder that captures live cloud BigQuery or local ZetaSQL behavior."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
import json
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from decimal import Decimal
from pathlib import Path
from types import TracebackType
from typing import NamedTuple, NotRequired, Protocol, Self, TypedDict

import duckdb
import sqlglot
from record_databricks_e4 import (
    NUMBER_TYPE,
    TPC_TYPE_PATTERNS,
    NamedQuery,
    StubColumns,
    _batched,
    _classify_rows,
    _collect_stub_columns,
    _digest,
    _unaggregated_group_columns,
)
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
    EXTRACTED_LANGUAGE_FILES,
    REPO_ROOT,
    TPC_QUERY_COUNTS,
    _evaluate_batch,
    _extracted_payload,
    _is_bare_expression,
    _parse_statements,
    _read_extracted_records,
    _read_sqlglot_pairs,
    _read_tpc_queries,
    _statement_payload,
)
from test_schema_lineage_judges import _corpus_schemas

SNAPSHOT_PATH = Path(__file__).parent / "bigquery_zetasql.json"
CACHE_DIRECTORY = REPO_ROOT / ".cache" / "bigquery_live"
DEFAULT_CREDENTIALS_PATH = (
    Path.home() / ".config" / "bloodglot" / "bigquery-free.json"
)
DEFAULT_IMAGE = "ghcr.io/goccy/bigquery-emulator:latest"
PROJECT_ID = "bloodglot-test"
DATASET_ID = "test"
MAXIMUM_BYTES_BILLED = "10485760"
EXPRESSIONS_PER_STATEMENT = 200
MAXIMUM_WORKERS = 12
DOT_PLACEHOLDER = "\uff0e"
TABLE_PATTERN = re.compile(r"CREATE TABLE (\w+)", re.IGNORECASE)
PARAMETER_PATTERN = re.compile(
    r"('(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`)|(?<!:):([A-Za-z_]\w*)",
    re.DOTALL,
)
BACKTICK_OR_LITERAL_PATTERN = re.compile(
    r"('(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\")|`([^`]*)`",
    re.DOTALL,
)
STUB_TO_BIGQUERY_TYPES = {
    "BOOLEAN": "BOOL",
    "DATE": "DATE",
    "DECIMAL(7, 2)": "NUMERIC",
    "INT": "INT64",
    NUMBER_TYPE: "NUMERIC",
    "STRING": "STRING",
    "TIMESTAMP": "DATETIME",
}
DUCKDB_TO_BIGQUERY_TYPES = {
    "BIGINT": "INT64",
    "BOOLEAN": "BOOL",
    "DATE": "DATE",
    "DOUBLE": "FLOAT64",
    "INTEGER": "INT64",
    "TIMESTAMP": "TIMESTAMP",
    "VARCHAR": "STRING",
}
TPCH_BIGQUERY_SEED_CTES = (
    TPCH_MICRO_SEED_CTES.replace("AS VARCHAR", "AS STRING")
    .replace("AS INT", "AS INT64")
    .replace("AS DECIMAL(12, 2)", "AS NUMERIC")
)

SCALAR_PROBES: dict[str, dict[str, str]] = {
    "engine": {
        "string_cast": "CAST('abcdef' AS STRING)",
        "char_length_keeps_spaces": "CHAR_LENGTH('ab  ')",
        "double_quoted_string": '"hello"',
        "string_concat_operator": "'ab' || '!'",
    },
    "numeric": {
        "integer_division_half": "1 / 2",
        "integer_division_seven_two": "7 / 2",
        "integer_division_negative": "-7 / 2",
        "integer_div_function": "DIV(7, 2)",
        "integer_div_negative": "DIV(-7, 2)",
        "safe_divide_zero": "SAFE_DIVIDE(7, 0)",
        "safe_divide_values": "SAFE_DIVIDE(7, 2)",
        "numeric_division": "CAST(1 AS NUMERIC) / CAST(3 AS NUMERIC)",
        "decimal_to_int_round_up": "CAST(NUMERIC '2.7' AS INT64)",
        "negative_decimal_to_int": "CAST(NUMERIC '-2.7' AS INT64)",
        "decimal_tie_even_to_int": "CAST(NUMERIC '2.5' AS INT64)",
        "decimal_tie_odd_to_int": "CAST(NUMERIC '1.5' AS INT64)",
        "negative_decimal_tie_to_int": "CAST(NUMERIC '-2.5' AS INT64)",
        "float_tie_even_to_int": "CAST(2.5 AS INT64)",
        "float_tie_odd_to_int": "CAST(1.5 AS INT64)",
        "negative_float_tie_to_int": "CAST(-2.5 AS INT64)",
        "float_fraction_to_int": "CAST(2.7 AS INT64)",
        "safe_cast_fraction_text": "SAFE_CAST('2.7' AS INT64)",
        "safe_cast_invalid_text": "SAFE_CAST('abc' AS INT64)",
        "round_float_tie_even": "ROUND(2.5, 0)",
        "round_float_tie_odd": "ROUND(1.5, 0)",
        "round_negative_float_tie": "ROUND(-2.5, 0)",
        "trunc_positive_float": "TRUNC(2.7)",
        "trunc_negative_float": "TRUNC(-2.7)",
    },
    "text": {
        "concat_null_propagates": "CONCAT('a', CAST(NULL AS STRING))",
        "concat_operator_null": "'a' || CAST(NULL AS STRING)",
        "greatest_null_propagates": "GREATEST(5, CAST(NULL AS INT64), 2)",
        "least_null_propagates": "LEAST(5, CAST(NULL AS INT64), 2)",
        "starts_with_match": "STARTS_WITH('abcdef', 'abc')",
        "starts_with_case": "STARTS_WITH('abcdef', 'ABC')",
        "starts_with_null": "STARTS_WITH('abcdef', CAST(NULL AS STRING))",
        "ends_with_match": "ENDS_WITH('abcdef', 'def')",
        "ends_with_null": "ENDS_WITH('abcdef', CAST(NULL AS STRING))",
        "strpos_match": "STRPOS('abcdef', 'bcd')",
        "strpos_empty": "STRPOS('abcdef', '')",
        "substr_zero_start": "SUBSTR('abcdef', 0, 3)",
        "substr_positive": "SUBSTR('abcdef', 2, 3)",
        "substr_negative": "SUBSTR('abcdef', -2, 2)",
        "trim_characters": "TRIM('00120030', '0')",
        "split_first": "SPLIT('a-b-c', '-')[SAFE_OFFSET(0)]",
        "split_second": "SPLIT('a-b-c', '-')[SAFE_OFFSET(1)]",
        "split_out_of_range": "SPLIT('a-b-c', '-')[SAFE_OFFSET(5)]",
        "regexp_replace_global": r"REGEXP_REPLACE('a1b2', r'([0-9])', r'<\1>')",
        "regexp_extract_group": r"REGEXP_EXTRACT('a1_b2', r'([a-z])[0-9]')",
        "regexp_contains_match": r"REGEXP_CONTAINS('a1b2', r'[0-9]')",
        "ifnull_fallback": "IFNULL(CAST(NULL AS STRING), 'fallback')",
        "coalesce_fallback": "COALESCE(CAST(NULL AS STRING), 'fallback')",
    },
    "temporal": {
        "date_add_days": "DATE_ADD(DATE '2024-01-01', INTERVAL 5 DAY)",
        "date_add_month_clamp": "DATE_ADD(DATE '2024-01-31', INTERVAL 1 MONTH)",
        "date_add_leap_month": "DATE_ADD(DATE '2024-02-29', INTERVAL 1 MONTH)",
        "date_sub_days": "DATE_SUB(DATE '2024-01-06', INTERVAL 5 DAY)",
        "date_diff_days": "DATE_DIFF(DATE '2024-01-06', DATE '2024-01-01', DAY)",
        "extract_dayofweek_sunday": "EXTRACT(DAYOFWEEK FROM DATE '2024-01-07')",
        "extract_isoweek_monday": "EXTRACT(ISOWEEK FROM DATE '2024-01-01')",
        "date_trunc_month": "DATE_TRUNC(DATE '2024-05-15', MONTH)",
        "format_date_iso": "FORMAT_DATE('%Y-%m-%d', DATE '2024-05-15')",
        "parse_date_iso": "PARSE_DATE('%Y-%m-%d', '2024-05-15')",
        "format_datetime_iso": "FORMAT_DATETIME('%Y-%m-%d %H:%M:%S', DATETIME '2024-05-15 13:45:09')",
    },
}

DEVIATION_ROWS = (
    "SELECT 1 AS g, CAST(5 AS FLOAT64) AS v UNION ALL SELECT 2, CAST(2 AS FLOAT64)"
    " UNION ALL SELECT 2, CAST(4 AS FLOAT64) UNION ALL SELECT 2, CAST(4 AS FLOAT64)"
)
COLLECTED_ROWS = (
    "SELECT 1 AS k, 'b' AS v UNION ALL SELECT 2, CAST(NULL AS STRING)"
    " UNION ALL SELECT 3, 'a' UNION ALL SELECT 4, 'b'"
)
ONLY_NULL_ROWS = "SELECT CAST(NULL AS STRING) AS v"

QUERY_PROBES: dict[str, str] = {
    "average_of_integers": (
        "WITH t AS (SELECT 1 AS v UNION ALL SELECT 1 UNION ALL SELECT 2)"
        " SELECT AVG(v) AS m FROM t"
    ),
    "average_of_numerics": (
        "WITH t AS (SELECT CAST(1 AS NUMERIC) AS v"
        " UNION ALL SELECT CAST(1 AS NUMERIC)"
        " UNION ALL SELECT CAST(2 AS NUMERIC))"
        " SELECT AVG(v) AS m FROM t"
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
    "array_agg_ignore_nulls_ordered": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT ARRAY_AGG(v IGNORE NULLS ORDER BY k) AS xs FROM t"
    ),
    "array_agg_distinct_ignore_nulls": (
        f"WITH t AS ({COLLECTED_ROWS})"
        " SELECT ARRAY_AGG(DISTINCT v IGNORE NULLS ORDER BY v) AS xs FROM t"
    ),
    "array_agg_only_null_ignore_nulls": (
        f"WITH t AS ({ONLY_NULL_ROWS})"
        " SELECT ARRAY_AGG(v IGNORE NULLS) IS NULL AS is_null,"
        " COALESCE(ARRAY_AGG(v IGNORE NULLS), ['empty']) AS xs FROM t"
    ),
    "sample_deviation": (
        f"WITH t AS ({DEVIATION_ROWS})"
        " SELECT g, STDDEV_SAMP(v) AS d FROM t GROUP BY g"
    ),
}


class CompiledForm(NamedTuple):
    """Source expression compiled to BigQuery and executed against ZetaSQL."""

    source_language: str
    text: str
    input_query: str | None = None
    column_types: dict[str, str] | None = None


COMPILED_FORMS: dict[str, CompiledForm] = {
    "databricks_try_cast_fraction": CompiledForm(
        "databricks", "TRY_CAST('2.7' AS INT)"
    ),
    "tsql_try_cast_fraction": CompiledForm("tsql", "TRY_CAST('2.7' AS INT)"),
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
}

VALIDATION_CONTROLS: dict[str, str] = {
    "unknown_column": "SELECT nonexistent_col FROM (SELECT 1 AS a) AS good",
    "unknown_stub_column": (
        "WITH `stub` AS (SELECT CAST(NULL AS STRING) AS `a` LIMIT 0),"
        " q1 AS (SELECT nonexistent_col FROM `stub`) SELECT 1"
    ),
    "wrong_argument_type": "SELECT DATE_TRUNC(TRUE, MONTH)",
}


class SqlglotPairCase(NamedTuple):
    """Deterministic table-free sqlglot BigQuery pair compiled to both targets."""

    key: str
    source_sql: str
    mode: str
    bigquery_sql: str
    duckdb_sql: str


class StatementError(TypedDict):
    """Sanitized BigQuery REST error code and message."""

    code: int
    reason: str
    message: str


class QueryRecord(TypedDict):
    """Live rows and column types of one BigQuery query."""

    sql: str
    column_types: list[str]
    rows: list[list[JsonValue]]


class ScalarRecord(TypedDict):
    """Live value, type, status or error of one BigQuery expression."""

    group: str
    sql: str
    status: NotRequired[str]
    reason_code: NotRequired[str]
    type: NotRequired[str]
    value: NotRequired[JsonValue]
    error: NotRequired[StatementError]


class SqlglotPairRecord(TypedDict):
    """Live value or error of one table-free sqlglot BigQuery pair."""

    source_sql: str
    mode: str
    bigquery_sql: str
    row_count: NotRequired[int]
    type: NotRequired[str]
    value: NotRequired[JsonValue]
    error: NotRequired[StatementError]


class TpchRowRecord(TypedDict):
    """Live rows and column types of one seeded TPC-H query in BigQuery."""

    sql: str
    sql_sha256: str
    column_types: list[str]
    rows: list[list[JsonValue]]
    error: NotRequired[StatementError]


class BigQueryClient(Protocol):
    """Protocol implemented by cloud and local-emulator BigQuery clients."""

    engine_backend: str
    private_names: set[str]

    def query(
        self, sql: str, dry_run: bool = False
    ) -> tuple[list[str], list[list[JsonValue]], StatementError | None]:
        """Executes or dry-runs one BigQuery Standard SQL statement.

        Args:
            sql: BigQuery Standard SQL text.
            dry_run: True when only compile-time validation is requested.
        """


class BigQueryEmulatorClient:
    """Manages an ephemeral ZetaSQL BigQuery emulator container over local REST v2."""

    def __init__(self, image: str = DEFAULT_IMAGE) -> None:
        """Initializes container configuration without starting Docker.

        Args:
            image: Docker image tag for goccy/bigquery-emulator.
        """
        self.image = image
        self.engine_backend = "zetasql-bigquery-emulator"
        self.private_names: set[str] = set()
        self.container_id: str | None = None
        self.endpoint_url: str = ""

    def __enter__(self) -> Self:
        """Starts the ephemeral BigQuery emulator container and waits for readiness."""
        self.container_id = subprocess.check_output(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "-p",
                "127.0.0.1::9050",
                self.image,
                f"--project={PROJECT_ID}",
                f"--dataset={DATASET_ID}",
            ],
            text=True,
        ).strip()

        try:
            port_output = subprocess.check_output(
                ["docker", "port", self.container_id, "9050/tcp"],
                text=True,
            ).strip()
            host_port = int(port_output.splitlines()[0].rsplit(":", 1)[1])
            self.endpoint_url = (
                f"http://127.0.0.1:{host_port}"
                f"/bigquery/v2/projects/{PROJECT_ID}/queries"
            )

            last_error: Exception | None = None
            for _ in range(60):
                try:
                    _, rows, error = self.query("SELECT 1 AS ready")
                    if error is None and rows == [[1]]:
                        break
                    last_error = RuntimeError(str(error))
                except Exception as error:
                    last_error = error
                time.sleep(0.25)
            else:
                raise RuntimeError(
                    f"BigQuery emulator failed to start: {last_error}"
                )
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
        """Forcibly removes the ephemeral BigQuery emulator container.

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
        self, sql: str, dry_run: bool = False
    ) -> tuple[list[str], list[list[JsonValue]], StatementError | None]:
        """Executes one Standard SQL query via local BigQuery REST v2 endpoint.

        Args:
            sql: BigQuery Standard SQL statement.
            dry_run: Unused on the local emulator, which runs in memory.
        """
        body = json.dumps(
            {"query": sql, "useLegacySql": False, "dryRun": dry_run}
        ).encode("utf-8")
        request = urllib.request.Request(
            self.endpoint_url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            raw_body = error.read().decode("utf-8", errors="replace")
            return [], [], _describe_http_error(int(error.code), raw_body)

        if "error" in payload and payload["error"] is not None:
            return [], [], _describe_payload_error(payload["error"])

        fields = payload.get("schema", {}).get("fields", [])
        column_types = [
            f"ARRAY<{field['type']}>"
            if field.get("mode") == "REPEATED"
            else str(field["type"])
            for field in fields
        ]
        raw_rows = payload.get("rows") or []
        encoded_rows = [
            [
                _encode_bigquery_cell(cell.get("v"), field)
                for cell, field in zip(row.get("f", []), fields, strict=True)
            ]
            for row in raw_rows
        ]
        return column_types, encoded_rows, None


class BigQueryCloudClient:
    """Runs cached Standard SQL queries and $0 dry-runs on Google Cloud BigQuery."""

    def __init__(self, credentials_path: Path, cache_directory: Path) -> None:
        """Loads service-account credentials and initializes an HTTPS connection pool.

        Args:
            credentials_path: Service-account JSON key file path.
            cache_directory: Directory holding sanitized response cache entries.
        """
        from google.auth.transport.requests import Request
        from google.oauth2 import service_account
        import requests
        from requests.adapters import HTTPAdapter

        self.engine_backend = "google-cloud-bigquery"
        self.cache_directory = cache_directory
        cache_directory.mkdir(parents=True, exist_ok=True)
        self._auth_lock = threading.Lock()
        self._request_adapter = Request()
        self.credentials = service_account.Credentials.from_service_account_file(
            str(credentials_path),
            scopes=["https://www.googleapis.com/auth/bigquery"],
        )
        self.credentials.refresh(self._request_adapter)
        self.project_id = str(self.credentials.project_id)
        self.service_account_email = str(self.credentials.service_account_email)
        self.endpoint_url = (
            f"https://bigquery.googleapis.com/bigquery/v2/projects"
            f"/{self.project_id}/queries"
        )
        self.private_names = {
            name.lower()
            for name in (self.project_id, self.service_account_email)
            if name and name.lower() != PROJECT_ID.lower()
        }

        self.session = requests.Session()
        adapter = HTTPAdapter(
            pool_connections=MAXIMUM_WORKERS + 4,
            pool_maxsize=MAXIMUM_WORKERS + 4,
        )
        self.session.mount("https://", adapter)

    def __enter__(self) -> Self:
        """Returns the initialized cloud BigQuery client."""
        return self

    def __exit__(
        self,
        error_type: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Closes the underlying HTTPS session pool.

        Args:
            error_type: Type of the raised error.
            error: Raised error.
            traceback: Traceback of the raised error.
        """
        self.session.close()

    def _bearer_headers(self) -> dict[str, str]:
        """Returns fresh OAuth2 bearer headers for BigQuery REST calls."""
        with self._auth_lock:
            if not self.credentials.valid or self.credentials.expired:
                self.credentials.refresh(self._request_adapter)
            token = str(self.credentials.token)
        return {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }

    def _sanitize_error(self, error: StatementError) -> StatementError:
        """Scrubs project and service-account identifiers from a BigQuery error.

        Args:
            error: Raw BigQuery StatementError.
        """
        message = error["message"]
        if self.project_id:
            message = re.sub(
                re.escape(self.project_id), PROJECT_ID, message, flags=re.IGNORECASE
            )
        if self.service_account_email:
            message = re.sub(
                re.escape(self.service_account_email),
                "redacted-service-account",
                message,
                flags=re.IGNORECASE,
            )
        return {
            "code": error["code"],
            "reason": error["reason"],
            "message": message[:400],
        }

    def clear_cache(self) -> None:
        """Removes cached responses after a completed snapshot write."""
        for cache_file in self.cache_directory.glob("*.json"):
            cache_file.unlink()

    def query(
        self, sql: str, dry_run: bool = False
    ) -> tuple[list[str], list[list[JsonValue]], StatementError | None]:
        """Executes or dry-runs one BigQuery Standard SQL statement via REST v2.

        Args:
            sql: BigQuery Standard SQL statement.
            dry_run: True to run compile-time validation at 0 bytes billed.
        """
        cache_key = json.dumps([sql, dry_run])
        cache_path = (
            self.cache_directory
            / f"{hashlib.sha256(cache_key.encode('utf-8')).hexdigest()}.json"
        )
        if cache_path.exists():
            cached = json.loads(cache_path.read_text(encoding="utf-8"))
            return cached["column_types"], cached["rows"], cached["error"]

        request_body: dict[str, object] = {
            "query": sql,
            "useLegacySql": False,
            "dryRun": dry_run,
        }
        if not dry_run:
            request_body["maximumBytesBilled"] = MAXIMUM_BYTES_BILLED
            request_body["timeoutMs"] = 30000

        response = self.session.post(
            self.endpoint_url,
            headers=self._bearer_headers(),
            json=request_body,
            timeout=60,
        )
        if response.status_code != 200:
            sanitized = self._sanitize_error(
                _describe_http_error(response.status_code, response.text)
            )
            cache_path.write_text(
                json.dumps({"column_types": [], "rows": [], "error": sanitized}),
                encoding="utf-8",
            )
            return [], [], sanitized

        payload = response.json()
        while not dry_run and not payload.get("jobComplete", True):
            job_ref = payload.get("jobReference", {})
            job_id = job_ref.get("jobId")
            location = job_ref.get("location")
            poll_url = f"{self.endpoint_url}/{job_id}"
            params = {"location": location} if location else None
            time.sleep(0.5)
            poll_resp = self.session.get(
                poll_url,
                headers=self._bearer_headers(),
                params=params,
                timeout=60,
            )
            if poll_resp.status_code != 200:
                sanitized = self._sanitize_error(
                    _describe_http_error(poll_resp.status_code, poll_resp.text)
                )
                cache_path.write_text(
                    json.dumps({"column_types": [], "rows": [], "error": sanitized}),
                    encoding="utf-8",
                )
                return [], [], sanitized
            payload = poll_resp.json()

        if "error" in payload and payload["error"] is not None:
            sanitized = self._sanitize_error(_describe_payload_error(payload["error"]))
            cache_path.write_text(
                json.dumps({"column_types": [], "rows": [], "error": sanitized}),
                encoding="utf-8",
            )
            return [], [], sanitized

        fields = payload.get("schema", {}).get("fields", [])
        column_types = [
            f"ARRAY<{field['type']}>"
            if field.get("mode") == "REPEATED"
            else str(field["type"])
            for field in fields
        ]
        if dry_run:
            cache_path.write_text(
                json.dumps({"column_types": column_types, "rows": [], "error": None}),
                encoding="utf-8",
            )
            return column_types, [], None

        raw_rows = payload.get("rows") or []
        encoded_rows = [
            [
                _encode_bigquery_cell(cell.get("v"), field)
                for cell, field in zip(row.get("f", []), fields, strict=True)
            ]
            for row in raw_rows
        ]
        cache_path.write_text(
            json.dumps(
                {"column_types": column_types, "rows": encoded_rows, "error": None}
            ),
            encoding="utf-8",
        )
        return column_types, encoded_rows, None


def _describe_http_error(code: int, raw_body: str) -> StatementError:
    """Parses a BigQuery REST HTTP error body into a deterministic StatementError.

    Args:
        code: HTTP status code.
        raw_body: Response body text.
    """
    try:
        parsed = json.loads(raw_body)
        if isinstance(parsed, dict) and isinstance(parsed.get("error"), dict):
            return _describe_payload_error(parsed["error"])
    except json.JSONDecodeError:
        pass
    first_line = raw_body.strip().splitlines()[0] if raw_body.strip() else ""
    return {"code": code, "reason": "http_error", "message": first_line[:400]}


def _describe_payload_error(error: dict[str, object]) -> StatementError:
    """Sanitizes a BigQuery REST error object into a deterministic StatementError.

    Args:
        error: BigQuery REST error payload.
    """
    errors_list = error.get("errors")
    reason = ""
    if isinstance(errors_list, list) and errors_list and isinstance(errors_list[0], dict):
        reason = str(errors_list[0].get("reason", ""))
    message = str(error.get("message", "")).strip()
    first_line = message.splitlines()[0] if message else ""
    first_line = re.sub(r"\s*\[at \d+:\d+\]$", "", first_line)
    return {
        "code": int(error.get("code", 400)),
        "reason": reason or "invalidQuery",
        "message": first_line[:400],
    }


def _encode_bigquery_cell(value: object, field: dict[str, object]) -> JsonValue:
    """Encodes a BigQuery REST v2 cell value according to its schema field.

    Args:
        value: Raw JSON value from row.f[i].v.
        field: Schema field dictionary with type and mode.
    """
    field_mode = str(field.get("mode", "NULLABLE")).upper()
    field_type = str(field.get("type", "STRING")).upper()
    if field_mode == "REPEATED":
        if value is None:
            return []
        item_field = {**field, "mode": "NULLABLE"}
        if isinstance(value, list):
            return [
                _encode_bigquery_cell(
                    item["v"] if isinstance(item, dict) and "v" in item else item,
                    item_field,
                )
                for item in value
            ]
        return []

    if value is None:
        return None

    if field_type in {"INTEGER", "INT64"}:
        return int(str(value))

    if field_type in {"FLOAT", "FLOAT64"}:
        text = str(value)
        if text in {"NaN", "Infinity", "-Infinity"}:
            return text
        return float(f"{float(text):.15g}")

    if field_type in {"NUMERIC", "BIGNUMERIC"}:
        return {"decimal": format(Decimal(str(value)).normalize() + 0, "f")}

    if field_type in {"BOOLEAN", "BOOL"}:
        if isinstance(value, bool):
            return value
        return str(value).lower() == "true"

    if field_type == "DATE":
        return {"date": str(value)}

    if field_type == "DATETIME":
        moment = dt.datetime.fromisoformat(str(value).replace(" ", "T"))
        return {"timestamp": moment.isoformat()}

    if field_type == "TIMESTAMP":
        text = str(value).strip()
        if re.fullmatch(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?", text):
            microseconds = int((Decimal(text) * Decimal(1_000_000)).to_integral_value())
            epoch = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)
            moment = epoch + dt.timedelta(microseconds=microseconds)
            return {"timestamp_tz": moment.isoformat()}
        normalized = text.replace(" ", "T")
        if normalized.endswith("Z"):
            normalized = normalized[:-1] + "+00:00"
        return {"timestamp_tz": dt.datetime.fromisoformat(normalized).isoformat()}

    return str(value)


def _quote_bigquery_text(value: str) -> str:
    """Writes a BigQuery single-quoted string literal with backslash escapes.

    Args:
        value: Text to quote.
    """
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    escaped = escaped.replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")
    return f"'{escaped}'"


def _bind_bigquery_parameters(sql: str, values: dict[str, str]) -> str:
    """Replaces :name placeholders outside quoted strings and backtick identifiers.

    Args:
        sql: Compiled BigQuery SQL.
        values: Parameter values keyed by name.
    """
    return PARAMETER_PATTERN.sub(
        lambda match: (
            match.group(1)
            or _quote_bigquery_text(values.get(match.group(2), "parameter"))
        ),
        sql,
    )


def _bigquery_type(duckdb_type: str) -> str:
    """Maps a DuckDB column type name to its BigQuery Standard SQL equivalent.

    Args:
        duckdb_type: Type name reported by DuckDB.
    """
    upper = duckdb_type.upper()
    if upper.startswith("DECIMAL"):
        return "NUMERIC"
    return DUCKDB_TO_BIGQUERY_TYPES.get(upper, upper)


def _bigquery_literal(value: object, bigquery_type: str) -> str:
    """Renders one typed BigQuery literal for inline seed CTEs.

    Args:
        value: Python value read from DuckDB.
        bigquery_type: Target BigQuery SQL type.
    """
    if value is None:
        return f"CAST(NULL AS {bigquery_type})"

    if isinstance(value, bool):
        return f"CAST({'TRUE' if value else 'FALSE'} AS BOOL)"

    if isinstance(value, dt.datetime):
        return f"TIMESTAMP '{value.isoformat(sep=' ')} UTC'"

    if isinstance(value, dt.date):
        return f"DATE '{value.isoformat()}'"

    if isinstance(value, Decimal):
        return f"NUMERIC '{format(value, 'f')}'"

    if isinstance(value, int | float):
        return f"CAST({value} AS {bigquery_type})"

    return f"CAST({_quote_bigquery_text(str(value))} AS {bigquery_type})"


def _seed_bigquery_ctes(vector: TruthVector) -> str:
    """Turns DuckDB setup tables of a truth vector into typed BigQuery CTEs.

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
            types = [_bigquery_type(str(name)) for name in relation.types]
            selects = [
                "SELECT "
                + ", ".join(
                    f"{_bigquery_literal(value, type_name)} AS {column}"
                    for value, type_name, column in zip(
                        row, types, relation.columns, strict=True
                    )
                )
                for row in relation.fetchall()
            ]
            expressions.append(f"{table_name} AS ({' UNION ALL '.join(selects)})")

    return ", ".join(expressions)


def _vector_query(vector: TruthVector, compiled_sql: str) -> str:
    """Builds one self-contained BigQuery query for a truth vector.

    Args:
        vector: Truth vector supplying mode, table, setup SQL and ordering.
        compiled_sql: BigQuery SQL emitted by bloodglot.
    """
    bound_sql = _bind_bigquery_parameters(compiled_sql, vector.get("param_values", {}))
    seeds = _seed_bigquery_ctes(vector)
    if vector["mode"] == "expr":
        query = f"SELECT {bound_sql} AS result_value FROM {vector['eval_table']}"
        if vector["order_by"] is not None:
            query = f"{query} ORDER BY {vector['order_by']}"
        return f"WITH {seeds} {query}" if seeds else query

    if vector["order_by"] is not None:
        if bound_sql.lstrip().upper().startswith("WITH RECURSIVE") and not seeds:
            return f"{bound_sql} ORDER BY {vector['order_by']}"
        query = (
            f"SELECT * FROM ({bound_sql}) AS result_rows ORDER BY {vector['order_by']}"
        )
        return f"WITH {seeds} {query}" if seeds else query

    return prepend_seed_ctes(bound_sql, seeds) if seeds else bound_sql


def _record_engine(client: BigQueryClient) -> dict[str, JsonValue]:
    """Records BigQuery engine metadata and negative validation controls.

    Args:
        client: Live BigQuery client.
    """
    controls: dict[str, StatementError] = {}
    for key, sql in VALIDATION_CONTROLS.items():
        _, _, error = client.query(sql, dry_run=(key == "unknown_stub_column"))
        if error is None:
            raise RuntimeError(f"BigQuery unexpectedly accepted control query {key}")
        controls[key] = error

    engine: dict[str, JsonValue] = {
        "dataset_id": DATASET_ID,
        "dialect": "bigquery",
        "engine_backend": client.engine_backend,
        "project_id": PROJECT_ID,
        "validation_control_errors": controls,
    }
    if isinstance(client, BigQueryEmulatorClient):
        engine["image"] = client.image
    return engine


def _record_scalar_probes(client: BigQueryClient) -> dict[str, ScalarRecord]:
    """Records the live BigQuery ZetaSQL value and type of every scalar probe.

    Args:
        client: Live BigQuery client.
    """
    probe_items = [
        (group, key, sql)
        for group, probes in SCALAR_PROBES.items()
        for key, sql in probes.items()
    ]

    def run_one(
        item: tuple[str, str, str],
    ) -> tuple[str, ScalarRecord]:
        """Executes one scalar probe.

        Args:
            item: Group name, probe key and SQL expression.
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

    with ThreadPoolExecutor(max_workers=MAXIMUM_WORKERS) as executor:
        return dict(executor.map(run_one, probe_items))


def _compile_forms() -> dict[str, dict[str, str]]:
    """Compiles every cross-dialect compiled form probe to BigQuery."""
    payloads: list[dict[str, object]] = []
    for form in COMPILED_FORMS.values():
        payload: dict[str, object] = {
            "mode": "expr",
            "source_lang": form.source_language,
            "target_dialect": "bigquery",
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


def _record_compiled_forms(client: BigQueryClient) -> dict[str, ScalarRecord]:
    """Records live execution or fail-closed status of cross-dialect forms in BigQuery.

    Args:
        client: Live BigQuery client.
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
        column_types, rows, error = client.query(executable)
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


def _record_query_probes(client: BigQueryClient) -> dict[str, QueryRecord]:
    """Records the live BigQuery ZetaSQL rows and column types of every query probe.

    Args:
        client: Live BigQuery client.
    """
    records: dict[str, QueryRecord] = {}
    for key, sql in QUERY_PROBES.items():
        column_types, rows, error = client.query(sql)
        if error is not None:
            raise RuntimeError(f"BigQuery query probe {key} failed: {error}")
        records[key] = {"sql": sql, "column_types": column_types, "rows": rows}

    return records


def _normalize_timestamp_for_classify(value: JsonValue) -> JsonValue:
    """Converts UTC timestamp_tz values to naive timestamps for truth vector matching.

    Args:
        value: Encoded JSON value.
    """
    if isinstance(value, list):
        return [_normalize_timestamp_for_classify(item) for item in value]
    if isinstance(value, dict) and "timestamp_tz" in value:
        moment = dt.datetime.fromisoformat(value["timestamp_tz"]).astimezone(dt.UTC)
        return {"timestamp": moment.replace(tzinfo=None).isoformat()}
    return value


def _record_vectors(
    client: BigQueryClient, vectors: list[TruthVector] = VECTORS
) -> dict[str, JsonValue]:
    """Executes every compiled truth vector in BigQuery ZetaSQL and classifies rows.

    Args:
        client: Live BigQuery client.
        vectors: Truth vectors to run.
    """
    responses = _evaluate_vectors(
        [
            {
                **_request_payload(vector),
                "target_dialect": "bigquery",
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

    def run_vector(
        item: tuple[TruthVector, str, str],
    ) -> tuple[str, dict[str, JsonValue]]:
        """Executes one runnable truth vector query.

        Args:
            item: Truth vector, compiled SQL and executable SQL.
        """
        vector, compiled_sql, query_sql = item
        column_types, rows, error = client.query(query_sql)
        if error is not None:
            return vector["id"], {
                "sql": compiled_sql,
                "outcome": "error",
                "error": error,
            }
        normalized_rows = [
            [_normalize_timestamp_for_classify(cell) for cell in row] for row in rows
        ]
        return vector["id"], {
            "sql": compiled_sql,
            "outcome": _classify_rows(normalized_rows, vector["expected_rows"]),
            "column_types": column_types,
            "rows": rows,
        }

    with ThreadPoolExecutor(max_workers=MAXIMUM_WORKERS) as executor:
        results = dict(executor.map(run_vector, runnable))

    return {"results": results, "skipped": skipped}


def collect_table_free_bigquery_pairs() -> list[SqlglotPairCase]:
    """Collects deterministic table-free sqlglot BigQuery pairs compiled to both targets."""
    candidates: dict[str, bool] = {}
    for pair in _read_sqlglot_pairs():
        source_dialect = pair["source_dialect"]
        target_dialect = pair["target_dialect"]
        if source_dialect == "bigquery":
            candidates.setdefault(pair["source_sql"], True)
        if target_dialect == "bigquery":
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
            statements = _parse_statements(sql_text, "bigquery")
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
        is_expression = _is_bare_expression(sql_text, "bigquery")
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

    bigquery_responses = _evaluate_batch(
        [
            {
                "mode": mode,
                "source_lang": "bigquery",
                "target_dialect": "bigquery",
                "text": sql_text,
            }
            for sql_text, mode in filtered
        ]
    )
    duckdb_responses = _evaluate_batch(
        [
            {
                "mode": mode,
                "source_lang": "bigquery",
                "target_dialect": "duckdb",
                "text": sql_text,
            }
            for sql_text, mode in filtered
        ]
    )

    cases: list[SqlglotPairCase] = []
    for (sql_text, mode), bigquery_resp, duckdb_resp in zip(
        filtered, bigquery_responses, duckdb_responses, strict=True
    ):
        if bigquery_resp["status"] == "compiled" and duckdb_resp["status"] == "compiled":
            cases.append(
                SqlglotPairCase(
                    f"pair_{_digest(sql_text)[:12]}",
                    sql_text,
                    mode,
                    bigquery_resp["sql"],
                    duckdb_resp["sql"],
                )
            )
    return cases


def _record_sqlglot_pairs(
    client: BigQueryClient,
) -> dict[str, SqlglotPairRecord]:
    """Executes every compiled table-free BigQuery sqlglot pair live against ZetaSQL.

    Args:
        client: Live BigQuery client.
    """
    cases = collect_table_free_bigquery_pairs()

    def run_case(case: SqlglotPairCase) -> tuple[str, SqlglotPairRecord]:
        """Executes one table-free sqlglot pair.

        Args:
            case: Compiled sqlglot pair case.
        """
        executable = (
            f"SELECT {case.bigquery_sql} AS value"
            if case.mode == "expr"
            else case.bigquery_sql
        )
        column_types, rows, error = client.query(executable)
        entry: SqlglotPairRecord = {
            "source_sql": case.source_sql,
            "mode": case.mode,
            "bigquery_sql": case.bigquery_sql,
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

    with ThreadPoolExecutor(max_workers=MAXIMUM_WORKERS) as executor:
        return dict(executor.map(run_case, cases))


def _record_tpch_rows(client: BigQueryClient) -> dict[str, TpchRowRecord]:
    """Executes every compiled TPC-H query targeting BigQuery over micro-seed CTEs.

    Args:
        client: Live BigQuery client.
    """
    responses = _evaluate_batch(
        [
            _statement_payload(query, "duckdb", "bigquery")
            for query in _read_tpc_queries("tpc-h")
        ]
    )
    compiled_items = [
        (f"q{number}", response["sql"])
        for number, response in enumerate(responses, start=1)
        if response["status"] == "compiled"
    ]

    def run_tpch(item: tuple[str, str]) -> tuple[str, TpchRowRecord]:
        """Executes one seeded TPC-H query.

        Args:
            item: Query key and compiled BigQuery SQL.
        """
        key, compiled_sql = item
        sql_sha256 = _digest(compiled_sql)
        seeded_sql = prepend_seed_ctes(compiled_sql, TPCH_BIGQUERY_SEED_CTES)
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

    with ThreadPoolExecutor(max_workers=MAXIMUM_WORKERS) as executor:
        return dict(executor.map(run_tpch, compiled_items))


def _quote_bigquery_identifier(name: str) -> str:
    """Quotes a BigQuery identifier with backticks.

    Args:
        name: Identifier text.
    """
    clean_name = name.replace(DOT_PLACEHOLDER, ".")
    escaped = clean_name.replace("\\", "\\\\").replace("`", "\\`")
    return f"`{escaped}`"


def _protect_backtick_dots(sql: str) -> str:
    """Masks dots inside backticked identifiers before sqlglot parsing.

    Args:
        sql: BigQuery SQL text.
    """
    return BACKTICK_OR_LITERAL_PATTERN.sub(
        lambda match: (
            match.group(1)
            if match.group(1) is not None
            else f"`{match.group(2).replace('.', DOT_PLACEHOLDER)}`"
        ),
        sql,
    )


def _bind_stub_parameters(sql: str, is_statement: bool) -> str:
    """Binds :name parameters to literals for statements or stub columns for expressions.

    Args:
        sql: Compiled BigQuery SQL.
        is_statement: True when sql is a standalone statement.
    """
    if is_statement:
        return _bind_bigquery_parameters(sql, {})
    return PARAMETER_PATTERN.sub(
        lambda match: (
            match.group(1)
            if match.group(1) is not None
            else f"`_bg_param_{match.group(2)}`"
        ),
        sql,
    )


def _render_bigquery_stubs(stubs: StubColumns) -> str:
    """Writes typed BigQuery stub tables as empty LIMIT 0 common table expressions.

    Args:
        stubs: Collected stub tables and typed columns.
    """
    definitions: list[str] = []
    for table_name, columns in stubs.tables.items():
        rendered_columns = (
            ", ".join(
                f"CAST(NULL AS {STUB_TO_BIGQUERY_TYPES.get(type_name, type_name)})"
                f" AS {_quote_bigquery_identifier(column_name)}"
                for column_name, type_name in columns.values()
                if column_name != "*"
            )
            or "1 AS stub_column"
        )
        definitions.append(
            f"{_quote_bigquery_identifier(table_name)}"
            f" AS (SELECT {rendered_columns} LIMIT 0)"
        )
    return ", ".join(definitions)


def _bigquery_stub_query(compiled_sql: str, is_statement: bool) -> str:
    """Builds a BigQuery type-check query over empty typed tables.

    Args:
        compiled_sql: BigQuery SQL emitted by bloodglot.
        is_statement: True when compiled_sql is a statement rather than an expression.
    """
    sql = _bind_stub_parameters(compiled_sql, is_statement)
    tree = sqlglot.parse_one(_protect_backtick_dots(sql), read="bigquery")
    stubs = _collect_stub_columns(tree, is_statement)
    tables = _render_bigquery_stubs(stubs)
    if is_statement:
        return f"WITH {tables} SELECT * FROM ({sql})" if tables else sql

    sources = ", ".join(
        _quote_bigquery_identifier(table_name) for table_name in stubs.tables
    )
    if not sources:
        return f"SELECT {sql} AS result_value"

    query = f"WITH {tables} SELECT {sql} AS result_value FROM {sources}"
    group_columns = _unaggregated_group_columns(tree, _quote_bigquery_identifier)
    if group_columns:
        return f"{query} GROUP BY {', '.join(group_columns)}"
    return query


def _dry_run_named_queries(
    client: BigQueryClient, queries: list[NamedQuery], batch_size: int
) -> dict[str, StatementError]:
    """Validates batches of named queries via BigQuery dryRun=True at 0 bytes billed.

    Args:
        client: Live BigQuery client.
        queries: Named queries to validate.
        batch_size: Maximum queries combined into one WITH dry-run statement.
    """
    errors: dict[str, StatementError] = {}
    batches = _batched(queries, batch_size)

    def check_batch(batch: list[NamedQuery]) -> dict[str, StatementError]:
        """Dry-runs one CTE batch and isolates individual failures when needed.

        Args:
            batch: Queries of one batch.
        """
        expressions = ",\n".join(f"`{query.key}` AS ({query.sql})" for query in batch)
        _, _, batch_error = client.query(
            f"WITH\n{expressions}\nSELECT 1", dry_run=True
        )
        if batch_error is None:
            return {}
        isolated: dict[str, StatementError] = {}
        for query in batch:
            _, _, item_error = client.query(query.sql, dry_run=True)
            if item_error is not None:
                isolated[query.key] = item_error
        return isolated

    with ThreadPoolExecutor(max_workers=MAXIMUM_WORKERS) as executor:
        for batch_errors in executor.map(check_batch, batches):
            errors |= batch_errors

    return errors


def _record_tpc_plans(client: BigQueryClient) -> dict[str, JsonValue]:
    """Dry-runs every compiled TPC-DS and TPC-H query over typed BigQuery stub CTEs.

    Args:
        client: Live BigQuery client.
    """
    plans: dict[str, JsonValue] = {}
    for benchmark in sorted(TPC_QUERY_COUNTS):
        stubs = StubColumns()
        for table_name, columns in _corpus_schemas(benchmark).items():
            for column_name in columns:
                matching_types = [
                    type_name
                    for type_name, pattern in TPC_TYPE_PATTERNS.items()
                    if pattern.search(column_name)
                ]
                stubs.add(
                    table_name,
                    column_name,
                    matching_types[0] if matching_types else "STRING",
                )
        shared_tables = _render_bigquery_stubs(stubs)
        responses = _evaluate_batch(
            [
                _statement_payload(query, "duckdb", "bigquery")
                for query in _read_tpc_queries(benchmark)
            ]
        )
        compiled_queries = [
            NamedQuery(f"q{number}", response["sql"])
            for number, response in enumerate(responses, start=1)
            if response["status"] == "compiled"
        ]

        def check_tpc_query(
            query: NamedQuery,
        ) -> tuple[str, StatementError | None]:
            """Dry-runs one compiled TPC query with shared typed table stubs.

            Args:
                query: Compiled TPC query.
            """
            seeded = prepend_seed_ctes(query.sql, shared_tables)
            _, _, error = client.query(seeded, dry_run=True)
            return query.key, error

        with ThreadPoolExecutor(max_workers=MAXIMUM_WORKERS) as executor:
            checked = list(executor.map(check_tpc_query, compiled_queries))

        plans[benchmark] = {
            "tables": "typed_stubs",
            "sql_sha256": {
                query.key: _digest(query.sql) for query in compiled_queries
            },
            "errors": {
                key: error for key, error in checked if error is not None
            },
        }
    return plans


def _record_extracted_plans(client: BigQueryClient) -> dict[str, JsonValue]:
    """Dry-runs every compiled extracted corpus record over typed BigQuery stub CTEs.

    Args:
        client: Live BigQuery client.
    """
    plans: dict[str, JsonValue] = {}
    queries: list[NamedQuery] = []
    for language in EXTRACTED_LANGUAGE_FILES:
        responses = _evaluate_batch(
            [
                _extracted_payload(record, language, "bigquery")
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
            NamedQuery(key, _bigquery_stub_query(sql, language == "sapopensql"))
            for key, sql in texts.items()
        ]
        plans[language] = {
            "compiled": len(compiled),
            "unique": sorted(texts),
            "errors": {},
        }

    errors = _dry_run_named_queries(client, queries, EXPRESSIONS_PER_STATEMENT)
    for key, error in errors.items():
        plans[key.rpartition("_")[0]]["errors"][key] = error
    return plans


def _assemble_snapshot(client: BigQueryClient) -> dict[str, JsonValue]:
    """Runs all probes, vectors, pairs, TPC-H rows, and dry-run plans on client.

    Args:
        client: Connected BigQuery cloud or emulator client.
    """
    scalar_probes = _record_scalar_probes(client) | _record_compiled_forms(client)
    return {
        "engine": _record_engine(client),
        "scalar_probes": scalar_probes,
        "query_probes": _record_query_probes(client),
        "vectors": _record_vectors(client),
        FORMS_SECTION: _record_vectors(client, target_vectors("bigquery")),
        "sqlglot_pairs": _record_sqlglot_pairs(client),
        "tpc_h_rows": _record_tpch_rows(client),
        "tpc_plans": _record_tpc_plans(client),
        "extracted_plans": _record_extracted_plans(client),
    }


def record_snapshot(image: str = DEFAULT_IMAGE) -> dict[str, JsonValue]:
    """Starts BigQuery ZetaSQL emulator, records all probes, and removes the container.

    Args:
        image: Docker image tag for goccy/bigquery-emulator.
    """
    with BigQueryEmulatorClient(image=image) as client:
        return _assemble_snapshot(client)


def main() -> None:
    """Records a deterministic BigQuery snapshot from Google Cloud or local Docker."""
    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument(
        "--credentials", type=Path, default=DEFAULT_CREDENTIALS_PATH
    )
    parser.add_argument("--cache-directory", type=Path, default=CACHE_DIRECTORY)
    parser.add_argument("--emulator", action="store_true")
    parser.add_argument("--image", default=DEFAULT_IMAGE)
    parser.add_argument("--output", type=Path, default=SNAPSHOT_PATH)
    arguments = parser.parse_args()

    use_cloud = not arguments.emulator and arguments.credentials.exists()
    if use_cloud:
        with BigQueryCloudClient(
            arguments.credentials, arguments.cache_directory
        ) as cloud_client:
            snapshot = _assemble_snapshot(cloud_client)
            text = json.dumps(snapshot, indent=1, ensure_ascii=False, sort_keys=True)
            if PRIVATE_TEXT_PATTERN.search(text) or any(
                name in text.lower() for name in cloud_client.private_names
            ):
                raise RuntimeError("Private or ephemeral text leaked into snapshot")
            arguments.output.write_text(f"{text}\n", encoding="utf-8")
            cloud_client.clear_cache()
    else:
        snapshot = record_snapshot(image=arguments.image)
        text = json.dumps(snapshot, indent=1, ensure_ascii=False, sort_keys=True)
        if PRIVATE_TEXT_PATTERN.search(text):
            raise RuntimeError("Private or ephemeral text leaked into snapshot")
        arguments.output.write_text(f"{text}\n", encoding="utf-8")

    vector_count = len(snapshot["vectors"]["results"])
    pair_count = len(snapshot["sqlglot_pairs"])
    tpch_count = len(snapshot["tpc_h_rows"])
    extracted_count = sum(
        plan["compiled"] for plan in snapshot["extracted_plans"].values()
    )
    sys.stdout.write(
        f"Recorded BigQuery ({snapshot['engine']['engine_backend']}): "
        f"{vector_count} vectors, {pair_count} sqlglot pairs, "
        f"{tpch_count} TPC-H queries, {extracted_count} extracted expressions\n"
    )


if __name__ == "__main__":
    main()
