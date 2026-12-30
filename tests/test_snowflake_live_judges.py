"""Offline judges that compare compiled SQL with a recorded Snowflake run."""

from __future__ import annotations

import datetime as dt
import json
import re
from decimal import Decimal

import duckdb
import pytest
from record_databricks_e4 import NamedQuery, _classify_rows, _digest
from record_snowflake import (
    COMPILED_FORMS,
    MAXIMUM_STATEMENTS,
    PRIVATE_TEXT_PATTERN,
    SAMPLE_DATABASE,
    SNAPSHOT_PATH,
    TPC_SAMPLE_SCHEMAS,
    TPCH_MICRO_SEED_CTES,
    QueryRecord,
    ScalarRecord,
    SqlglotPairCase,
    SqlglotPairRecord,
    StatementResult,
    TpchRowRecord,
    _compile_forms,
    _parse_nested,
    _run_isolated,
    _stub_query,
    collect_table_free_snowflake_pairs,
    prepend_seed_ctes,
)
from test_corpus_truth_vectors import (
    VECTORS,
    CompiledVector,
    DuckValue,
    JsonValue,
    _encode_value,
    _request_payload,
)
from test_corpus_truth_vectors import _evaluate_batch as _evaluate_vectors
from test_databricks_e4_judges import _known_defect_parameters, _sorted_result
from test_external_judges import (
    EXTRACTED_LANGUAGE_FILES,
    _evaluate_batch,
    _extracted_payload,
    _read_extracted_records,
    _read_tpc_queries,
    _statement_payload,
)

SNAPSHOT = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
VECTOR_RESULTS = SNAPSHOT["vectors"]["results"]
VECTORS_BY_ID = {vector["id"]: vector for vector in VECTORS}
SQLGLOT_PAIR_RESULTS: dict[str, SqlglotPairRecord] = SNAPSHOT["sqlglot_pairs"]
TPCH_ROW_RESULTS: dict[str, TpchRowRecord] = SNAPSHOT["tpc_h_rows"]
MAXIMUM_RECORDED_STATEMENTS = MAXIMUM_STATEMENTS
MINIMUM_CURRENT_SHARE = 0.75
MINIMUM_RUN_VECTORS = 253
MINIMUM_DUCKDB_PROBES = 57
MINIMUM_SNOWFLAKE_PROBES = 75
MINIMUM_SQLGLOT_PAIRS = 104
TPC_COMPILED_COUNTS = {"tpc-ds": 98, "tpc-h": 22}
MINIMUM_EXTRACTED_RECORDS = 4288
KNOWN_SNOWFLAKE_VECTOR_DEFECTS: dict[str, str] = {}
KNOWN_SNOWFLAKE_DUCKDB_DEFECTS: dict[str, str] = {}
REJECTED_SNOWFLAKE_FORMS: dict[str, str] = {}
EXPECTED_FORM_VALUES: dict[str, JsonValue] = {
    "bigquery_safe_cast_fraction_text": None,
    "composed_avg_try_cast_fraction": {"decimal": "4"},
    "composed_coalesce_listagg_nulls": "none",
    "composed_greatest_round_null": None,
    "composed_greatest_round_values": 3,
    "composed_snowflake_coalesce_listagg_nulls": "",
    "composed_tsql_avg_try_cast_fraction": 4,
    "composed_tsql_char_pad_concat": "a  !",
    "composed_tsql_varchar_truncate_concat": "abc!",
    "databricks_date_plus_days": {"date": "2024-01-04"},
    "databricks_listagg_only_null": None,
    "databricks_try_cast_fraction_text": None,
    "datastage_trim_backslash": "a\\b",
    "datastage_trim_dollar": "a$b",
    "datetimeoffset_hour": 9,
    "dotted_text_to_timestamp": {"timestamp": "2024-01-01T00:00:00"},
    "duckdb_date_plus_days": {"timestamp": "2024-01-04T00:00:00"},
    "integer_case_condition": 1,
    "integer_logical_not": False,
    "integer_logical_or": True,
    "postgres_string_agg_only_null": None,
    "tsql_char_cast_pads": "a  b",
    "tsql_string_agg_only_null": None,
    "tsql_try_cast_fraction_text": None,
}
TYPE_FAMILIES = {
    "bigint": "integer",
    "double": "float",
    "hugeint": "integer",
    "timestamp": "timestamp_ntz",
    "timestamp with time zone": "timestamp_tz",
    "smallint": "integer",
    "tinyint": "integer",
}

type ProbeRecord = ScalarRecord | QueryRecord

SCALAR_RECORDS: dict[str, ScalarRecord] = SNAPSHOT["scalar_probes"]
PROBES: dict[str, ProbeRecord] = {
    key: record
    for key, record in SCALAR_RECORDS.items()
    if record["group"] != "compiled_form"
} | SNAPSHOT["query_probes"]


def _compile_probes(target_dialect: str) -> dict[str, CompiledVector]:
    """Compiles every probe from Snowflake SQL to one target.

    Args:
        target_dialect: Target dialect name.
    """
    return _evaluate_vectors(
        [
            {
                "id": key,
                "mode": "stmt" if "rows" in record else "expr",
                "source_lang": "snowflake",
                "target_dialect": target_dialect,
                "text": record["sql"],
            }
            for key, record in PROBES.items()
        ]
    )


@pytest.fixture(scope="module")
def compiled_vectors() -> dict[str, CompiledVector]:
    """Compiles every truth vector to Snowflake."""
    return _evaluate_vectors(
        [
            {**_request_payload(vector), "target_dialect": "snowflake"}
            for vector in VECTORS
        ]
    )


@pytest.fixture(scope="module")
def duckdb_probes() -> dict[str, CompiledVector]:
    """Compiles every probe to DuckDB."""
    return _compile_probes("duckdb")


@pytest.fixture(scope="module")
def compiled_forms() -> dict[str, str]:
    """Compiles the source text of every compiled form to Snowflake."""
    return _compile_forms()


@pytest.fixture(scope="module")
def sqlglot_pair_cases() -> dict[str, SqlglotPairCase]:
    """Collects table-free Snowflake sqlglot pairs compiled to Snowflake and DuckDB."""
    return {case.key: case for case in collect_table_free_snowflake_pairs()}


@pytest.fixture(scope="module")
def compiled_tpch_queries() -> dict[str, tuple[str, str]]:
    """Compiles all 22 TPC-H queries to Snowflake and DuckDB."""
    queries = _read_tpc_queries("tpc-h")
    snowflake_responses = _evaluate_batch(
        [_statement_payload(query, "duckdb", "snowflake") for query in queries]
    )
    duckdb_responses = _evaluate_batch(
        [_statement_payload(query, "duckdb", "duckdb") for query in queries]
    )
    return {
        f"q{number}": (snowflake_resp["sql"], duckdb_resp["sql"])
        for number, (snowflake_resp, duckdb_resp) in enumerate(
            zip(snowflake_responses, duckdb_responses, strict=True), start=1
        )
        if snowflake_resp["status"] == "compiled"
        and duckdb_resp["status"] == "compiled"
    }


@pytest.fixture(scope="module")
def duckdb_connection() -> duckdb.DuckDBPyConnection:
    """Provides a UTC DuckDB connection without external access."""
    connection = duckdb.connect(config={"enable_external_access": "false"})
    connection.execute("SET TimeZone = 'UTC'")
    yield connection
    connection.close()


def _type_family(type_name: str) -> str:
    """Reduces a DuckDB or Snowflake type to a shared name.

    Integer widths, decimal precision and array element types count as equal.

    Args:
        type_name: Type text of either engine.
    """
    name = type_name.lower()
    if name.endswith("[]"):
        return "array"
    number = re.fullmatch(r"(?:number|decimal)\(\d+,\s*(\d+)\)", name)
    if number is not None:
        scale = number.group(1)
        return "integer" if scale == "0" else f"decimal scale {scale}"
    return TYPE_FAMILIES.get(name, name)


def _encode_duckdb_value(value: DuckValue) -> JsonValue:
    """Encodes a DuckDB value with UTC timestamps and 15 significant digits.

    Args:
        value: Python value returned by DuckDB.
    """
    if isinstance(value, dt.datetime) and value.tzinfo is not None:
        return {"timestamp_tz": value.astimezone(dt.UTC).isoformat()}
    if isinstance(value, dt.time):
        return value.isoformat()
    if isinstance(value, float):
        return float(f"{value:.15g}")
    return _encode_value(value)


def _run_duckdb_on(
    connection: duckdb.DuckDBPyConnection, sql: str
) -> tuple[list[list[JsonValue]], list[str]] | None:
    """Runs a query on an existing DuckDB connection and returns None on error.

    Args:
        connection: Open UTC DuckDB connection.
        sql: DuckDB query.
    """
    try:
        cursor = connection.execute(sql)
        rows = cursor.fetchall()
    except duckdb.Error:
        return None
    types = [_type_family(str(column[1])) for column in cursor.description]
    return [
        [
            int(value["decimal"])
            if family == "integer" and isinstance(value, dict)
            else value
            for value, family in zip(map(_encode_duckdb_value, row), types, strict=True)
        ]
        for row in rows
    ], types


def _run_duckdb(sql: str) -> tuple[list[list[JsonValue]], list[str]] | None:
    """Runs a query in DuckDB and returns None when DuckDB rejects it.

    Args:
        sql: DuckDB query.
    """
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        return _run_duckdb_on(connection, sql)


def _comparable_live_value(value: JsonValue) -> str:
    """Reduces a live or DuckDB encoded value to canonical comparable text.

    Args:
        value: Encoded JSON value.
    """
    normalized = _normalize_live_value(value)
    if isinstance(normalized, dict):
        if "decimal" in normalized:
            number = Decimal(normalized["decimal"]).normalize() + 0
            return f"number:{format(number, 'f')}"
        if "date" in normalized:
            return f"timestamp:{normalized['date']}T00:00:00"
        if "timestamp" in normalized:
            return f"timestamp:{normalized['timestamp']}"
        if "timestamp_tz" in normalized:
            return f"timestamp_tz:{normalized['timestamp_tz']}"
    if isinstance(normalized, int | float) and not isinstance(normalized, bool):
        number = Decimal(str(normalized)).normalize() + 0
        return f"number:{format(number, 'f')}"
    return json.dumps(normalized)


def _comparable_live_rows(rows: list[list[JsonValue]]) -> list[list[str]]:
    """Reduces a list of encoded rows to canonical comparable text.

    Args:
        rows: Encoded result rows.
    """
    return [[_comparable_live_value(cell) for cell in row] for row in rows]


def _normalize_live_value(value: JsonValue) -> JsonValue:
    """Writes a zoned timestamp in UTC and a float with 15 significant digits.

    Args:
        value: Recorded JSON value.
    """
    if isinstance(value, dict) and "timestamp_tz" in value:
        moment = dt.datetime.fromisoformat(value["timestamp_tz"])
        return {"timestamp_tz": moment.astimezone(dt.UTC).isoformat()}
    if isinstance(value, float):
        return float(f"{value:.15g}")
    return value


def _live_result(
    record: ProbeRecord,
) -> tuple[list[list[JsonValue]], list[str]] | None:
    """Returns the recorded rows and types, or None when Snowflake failed.

    Args:
        record: Recorded probe.
    """
    if "rows" in record:
        rows = [
            [_normalize_live_value(value) for value in row] for row in record["rows"]
        ]
        return rows, [_type_family(name) for name in record["column_types"]]
    if "error" in record:
        return None
    return [[_normalize_live_value(record["value"])]], [_type_family(record["type"])]


def test_recorder_reads_undefined_array_elements_as_null() -> None:
    """Checks that only a bare undefined element becomes null."""
    text = '[\n  1,\n  undefined,\n  "undefined",\n  undefined\n]'
    assert _parse_nested(text) == [1, None, "undefined", None]


def test_recorder_stub_query_merges_home_columns_and_groups_aggregates() -> None:
    """Checks Snowflake stub table deduplication, aggregate grouping and type propagation."""
    merged = _stub_query(
        'CASE WHEN "Country Region"."Country/Region" = \'x\' THEN \'y\' ELSE TRIM("Country/Region", \' \') END',
        False,
    )
    assert '"stub_source"' not in merged
    assert 'FROM "Country Region"' in merged

    grouped = _stub_query(
        'COALESCE("Date Ref".Date <= MAX("G/L Entries"."Posting Date"), FALSE)',
        False,
    )
    assert grouped.endswith('GROUP BY "Date Ref"."DATE"')

    typed = _stub_query(
        'CASE WHEN COUNT(Parameter."Order") = 1 THEN MIN(Parameter."Order") ELSE 0 END + YEAR(Calendar.Date)',
        False,
    )
    assert 'CAST(NULL AS DECIMAL(18, 4)) AS "Order"' in typed
    assert 'CAST(NULL AS TIMESTAMP) AS "DATE"' in typed


@pytest.mark.parametrize(
    "message",
    [
        "error line 3 at position 9\ninvalid identifier 'X'",
        "Unknown function BAD_NAME.",
        "String 'broken' is too long and would be truncated",
        "Division by zero",
    ],
)
def test_recorder_isolates_the_failing_query(message: str) -> None:
    """Checks that a line, a function name, a value or halving finds the bad query.

    Args:
        message: Error that the fake engine reports for the bad query.
    """
    bad = NamedQuery("bad", "SELECT BAD_NAME('broken')")
    queries = [NamedQuery("a", "SELECT 1"), bad, NamedQuery("c", "SELECT 3")]

    def execute(batch: list[NamedQuery]) -> StatementResult:
        """Rejects each batch that holds the bad query.

        Args:
            batch: Queries of the batch.
        """
        error = None
        if bad in batch:
            error = {"error_code": "1", "sqlstate": "42000", "message": message}
        return {"column_types": [], "rows": [], "error": error}

    results, errors = _run_isolated(queries, execute, 2)
    assert set(errors) == {"bad"}
    assert sorted(query.key for batch, _ in results for query in batch) == ["a", "c"]


def test_snapshot_describes_the_engine_and_holds_no_private_text() -> None:
    """Checks the engine version, the session, the call budget and the privacy."""
    engine = SNAPSHOT["engine"]
    assert engine["version"] == "10.44.109"
    assert engine["session"] == {
        "timestamp_type_mapping": "TIMESTAMP_NTZ",
        "timezone": "UTC",
        "week_of_year_policy": "0",
        "week_start": "0",
    }
    assert engine["statement_count"] <= MAXIMUM_RECORDED_STATEMENTS
    assert not PRIVATE_TEXT_PATTERN.search(SNAPSHOT_PATH.read_text(encoding="utf-8"))


def test_explain_controls_failed_live() -> None:
    """Checks that EXPLAIN binds columns and types inside unused table expressions."""
    controls = SNAPSHOT["engine"]["explain_control_errors"]
    codes = {
        key: (error["error_code"], error["sqlstate"]) for key, error in controls.items()
    }
    assert codes == {
        "unknown_column": ("000904", "42000"),
        "unknown_stub_column": ("000904", "42000"),
        "wrong_argument_type": ("001044", "42P13"),
    }


def test_snapshot_covers_every_runnable_vector() -> None:
    """Checks that each vector was run or skipped and that defects are named."""
    skipped = SNAPSHOT["vectors"]["skipped"]
    assert {*VECTOR_RESULTS, *skipped} == set(VECTORS_BY_ID)
    assert not VECTOR_RESULTS.keys() & skipped.keys()
    assert len(VECTOR_RESULTS) >= MINIMUM_RUN_VECTORS

    failed = {
        key
        for key, result in VECTOR_RESULTS.items()
        if result["outcome"] in {"different", "error"}
    }
    assert failed == set(KNOWN_SNOWFLAKE_VECTOR_DEFECTS)


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(sorted(VECTOR_RESULTS), KNOWN_SNOWFLAKE_VECTOR_DEFECTS),
)
def test_live_rows_match_vendor_rows(
    key: str, compiled_vectors: dict[str, CompiledVector]
) -> None:
    """Compares live rows with the vendor rows while the compiled SQL is unchanged.

    Args:
        key: Truth vector id.
        compiled_vectors: Snowflake batch-eval responses keyed by vector id.
    """
    result = VECTOR_RESULTS[key]
    outcome = _classify_rows(result["rows"], VECTORS_BY_ID[key]["expected_rows"])
    assert outcome == result["outcome"]
    assert outcome in {"equal", "equal_values"}
    if compiled_vectors[key]["sql"] != result["sql"]:
        pytest.skip("The compiled SQL changed. Run just record-snowflake.")


def test_most_vector_evidence_is_current(
    compiled_vectors: dict[str, CompiledVector],
) -> None:
    """Checks that most recorded SQL is still what the compiler emits.

    Args:
        compiled_vectors: Snowflake batch-eval responses keyed by vector id.
    """
    current = [
        key
        for key, result in VECTOR_RESULTS.items()
        if compiled_vectors[key]["sql"] == result["sql"]
    ]
    assert len(current) >= MINIMUM_CURRENT_SHARE * len(VECTOR_RESULTS)


@pytest.mark.parametrize(
    "key", _known_defect_parameters(sorted(PROBES), KNOWN_SNOWFLAKE_DUCKDB_DEFECTS)
)
def test_duckdb_probe_matches_live_value_and_type(
    key: str, duckdb_probes: dict[str, CompiledVector]
) -> None:
    """Runs the DuckDB form of a probe and compares it with the live result.

    Args:
        key: Probe name.
        duckdb_probes: DuckDB batch-eval responses keyed by probe name.
    """
    response = duckdb_probes[key]
    if response["status"] != "compiled":
        pytest.skip(f"The probe fails closed with {response['reason_code']}.")

    record = PROBES[key]
    sql = response["sql"] if "rows" in record else f"SELECT {response['sql']}"
    assert _sorted_result(_run_duckdb(sql)) == _sorted_result(_live_result(record))


def test_probe_compile_counts_do_not_drop(
    duckdb_probes: dict[str, CompiledVector],
) -> None:
    """Checks the lowest accepted number of compiled probes for both targets.

    Args:
        duckdb_probes: DuckDB batch-eval responses keyed by probe name.
    """
    duckdb_count, snowflake_count = (
        sum(response["status"] == "compiled" for response in responses.values())
        for responses in (duckdb_probes, _compile_probes("snowflake"))
    )
    assert duckdb_count >= MINIMUM_DUCKDB_PROBES
    assert snowflake_count >= MINIMUM_SNOWFLAKE_PROBES


@pytest.mark.parametrize("key", sorted(COMPILED_FORMS))
def test_compiled_form_returns_the_source_value(
    key: str, compiled_forms: dict[str, str]
) -> None:
    """Compares the live value of emitted SQL with the value of the source engine.

    Args:
        key: Name of the compiled form.
        compiled_forms: Emitted Snowflake SQL by form name.
    """
    record = SCALAR_RECORDS[key]
    assert "error" not in record
    assert record["value"] == EXPECTED_FORM_VALUES[key]
    if compiled_forms.get(key) != record["sql"]:
        pytest.skip("The compiled SQL changed. Run just record-snowflake.")


def test_rejected_forms_failed_live() -> None:
    """Checks that the list of rejected forms equals the forms that failed live."""
    failed = {
        key
        for key, expected in EXPECTED_FORM_VALUES.items()
        if "error" in SCALAR_RECORDS[key] or SCALAR_RECORDS[key]["value"] != expected
    }
    assert set(EXPECTED_FORM_VALUES) == set(COMPILED_FORMS)
    assert failed == set(REJECTED_SNOWFLAKE_FORMS)


def test_sqlglot_pairs_cover_table_free_snowflake_corpus(
    sqlglot_pair_cases: dict[str, SqlglotPairCase],
) -> None:
    """Checks that all table-free Snowflake sqlglot pairs ran live without errors.

    Args:
        sqlglot_pair_cases: Live table-free sqlglot pairs keyed by digest id.
    """
    assert len(SQLGLOT_PAIR_RESULTS) >= MINIMUM_SQLGLOT_PAIRS
    assert set(SQLGLOT_PAIR_RESULTS) == set(sqlglot_pair_cases)
    assert all("error" not in record for record in SQLGLOT_PAIR_RESULTS.values())
    current = [
        key
        for key, record in SQLGLOT_PAIR_RESULTS.items()
        if sqlglot_pair_cases[key].snowflake_sql == record["snowflake_sql"]
    ]
    assert len(current) >= MINIMUM_CURRENT_SHARE * len(SQLGLOT_PAIR_RESULTS)


@pytest.mark.parametrize("key", sorted(SQLGLOT_PAIR_RESULTS))
def test_sqlglot_pair_duckdb_matches_live_snowflake_value(
    key: str,
    sqlglot_pair_cases: dict[str, SqlglotPairCase],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB execution of a table-free sqlglot pair with live Snowflake.

    Args:
        key: Pair digest key.
        sqlglot_pair_cases: Table-free sqlglot pairs compiled to Snowflake and DuckDB.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    record = SQLGLOT_PAIR_RESULTS[key]
    assert "error" not in record
    case = sqlglot_pair_cases[key]
    if case.snowflake_sql != record["snowflake_sql"]:
        pytest.skip("The compiled SQL changed. Run just record-snowflake.")
    query = f"SELECT {case.duckdb_sql}" if case.mode == "expr" else case.duckdb_sql
    duckdb_result = _run_duckdb_on(duckdb_connection, query)
    assert duckdb_result is not None, query
    assert len(duckdb_result[0]) == 1
    assert len(duckdb_result[0][0]) == 1
    assert _comparable_live_value(duckdb_result[0][0][0]) == _comparable_live_value(
        record["value"]
    )


def test_tpch_rows_cover_all_queries(
    compiled_tpch_queries: dict[str, tuple[str, str]],
) -> None:
    """Checks that all 22 seeded TPC-H queries ran live on Snowflake and returned rows.

    Args:
        compiled_tpch_queries: Snowflake and DuckDB SQL pairs keyed by q1..q22.
    """
    expected_keys = {f"q{number}" for number in range(1, 23)}
    assert set(TPCH_ROW_RESULTS) == expected_keys
    assert set(compiled_tpch_queries) == expected_keys
    for key, record in TPCH_ROW_RESULTS.items():
        assert "error" not in record, (key, record.get("error"))
        assert len(record["rows"]) >= 1, key
    current = [
        key
        for key, record in TPCH_ROW_RESULTS.items()
        if _digest(compiled_tpch_queries[key][0]) == record["sql_sha256"]
    ]
    assert len(current) >= MINIMUM_CURRENT_SHARE * len(TPCH_ROW_RESULTS)


@pytest.mark.parametrize("query_number", range(1, 23))
def test_tpch_duckdb_rows_match_live_snowflake_rows(
    query_number: int,
    compiled_tpch_queries: dict[str, tuple[str, str]],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB TPC-H rows over the seeded micro-dataset with live Snowflake.

    Args:
        query_number: TPC-H query number from 1 to 22.
        compiled_tpch_queries: Snowflake and DuckDB SQL pairs keyed by q1..q22.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    key = f"q{query_number}"
    record = TPCH_ROW_RESULTS[key]
    snowflake_sql, duckdb_sql = compiled_tpch_queries[key]
    if _digest(snowflake_sql) != record["sql_sha256"]:
        pytest.skip("The compiled SQL changed. Run just record-snowflake.")
    duckdb_result = _run_duckdb_on(
        duckdb_connection, prepend_seed_ctes(duckdb_sql, TPCH_MICRO_SEED_CTES)
    )
    assert duckdb_result is not None, key
    assert _comparable_live_rows(duckdb_result[0]) == _comparable_live_rows(
        record["rows"]
    )


@pytest.mark.parametrize("benchmark", sorted(TPC_COMPILED_COUNTS))
def test_tpc_queries_passed_live_analysis(benchmark: str) -> None:
    """Checks that Snowflake compiled the emitted TPC queries on its sample tables.

    Args:
        benchmark: Key of the recorded TPC plans.
    """
    plans = SNAPSHOT["tpc_plans"][benchmark]
    assert plans["tables"] == f"{SAMPLE_DATABASE}.{TPC_SAMPLE_SCHEMAS[benchmark]}"
    assert len(plans["sql_sha256"]) == TPC_COMPILED_COUNTS[benchmark]
    assert plans["errors"] == {}

    responses = _evaluate_batch(
        [
            _statement_payload(query, "duckdb", "snowflake")
            for query in _read_tpc_queries(benchmark)
        ]
    )
    current = [
        name
        for name, digest in plans["sql_sha256"].items()
        if _digest(responses[int(name[1:]) - 1]["sql"]) == digest
    ]
    assert len(current) >= MINIMUM_CURRENT_SHARE * len(plans["sql_sha256"])


@pytest.mark.parametrize("language", sorted(EXTRACTED_LANGUAGE_FILES))
def test_extracted_records_passed_live_analysis(language: str) -> None:
    """Checks that Snowflake compiled the extracted records that the compiler emits.

    Args:
        language: Key of EXTRACTED_LANGUAGE_FILES.
    """
    plans = SNAPSHOT["extracted_plans"][language]
    assert plans["errors"] == {}

    responses = _evaluate_batch(
        [
            _extracted_payload(record, language, "snowflake")
            for record in _read_extracted_records(language)
        ]
    )
    emitted = {
        f"{language}_{_digest(response['sql'])[:16]}"
        for response in responses
        if response["status"] == "compiled"
    }
    current = emitted & set(plans["unique"])
    assert len(current) >= MINIMUM_CURRENT_SHARE * len(plans["unique"])


def test_extracted_record_count_does_not_drop() -> None:
    """Checks that the recorded run covered every compiled extracted record."""
    plans = SNAPSHOT["extracted_plans"].values()
    assert sum(plan["compiled"] for plan in plans) >= MINIMUM_EXTRACTED_RECORDS
