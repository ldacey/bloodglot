"""Offline judges that compare compiled SQL with a recorded Databricks SQL run."""

from __future__ import annotations

import datetime as dt
import json
import re

import duckdb
import pytest
from record_databricks_e4 import (
    SNAPSHOT_PATH,
    TPC_SAMPLE_SCHEMAS,
    NamedQuery,
    QueryRecord,
    ScalarRecord,
    _bind_parameters,
    _classify_rows,
    _digest,
    _find_failed_query,
    _split_struct_types,
    _stub_query,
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
from test_external_judges import (
    EXTRACTED_LANGUAGE_FILES,
    TPC_QUERY_COUNTS,
    _evaluate_batch,
    _extracted_payload,
    _read_extracted_records,
    _read_tpc_queries,
    _statement_payload,
)

SNAPSHOT = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
VECTOR_RESULTS = SNAPSHOT["vectors"]["results"]
VECTORS_BY_ID = {vector["id"]: vector for vector in VECTORS}
ENGINE_VERSION = "2026.49"
MAXIMUM_RECORDED_STATEMENTS = 60
MINIMUM_CURRENT_SHARE = 0.75
MINIMUM_RUN_VECTORS = 269
MINIMUM_DUCKDB_PROBES = 80
MINIMUM_DATABRICKS_PROBES = 81
MINIMUM_EXTRACTED_RECORDS = 4226
PRIVATE_TEXT_PATTERN = re.compile(
    r"dapi[0-9a-f]|azuredatabricks|cloud\.databricks|warehouse_id|statement_id|Bearer|@\w+\.com"
)
KNOWN_VECTOR_DEFECTS: dict[str, str] = {}
KNOWN_DUCKDB_DEFECTS: dict[str, str] = {}
REJECTED_COMPILED_FORMS = {
    "dotted_text_to_timestamp": ("atl", "cast('2024.01.01', 'datetime')"),
    "integer_case_condition": ("mysql", "CASE WHEN 1 THEN 1 ELSE 0 END"),
    "integer_logical_not": ("mysql", "NOT 1"),
    "integer_logical_or": ("mysql", "1 OR 0"),
}
TYPE_FAMILIES = {
    "bigint": "integer",
    "int": "integer",
    "smallint": "integer",
    "timestamp with time zone": "timestamp",
    "tinyint": "integer",
    "varchar": "string",
}

type ProbeRecord = ScalarRecord | QueryRecord

SCALAR_RECORDS: dict[str, ScalarRecord] = SNAPSHOT["scalar_probes"]
PROBES: dict[str, ProbeRecord] = {
    key: record
    for key, record in SCALAR_RECORDS.items()
    if record["group"] != "compiled_form"
} | SNAPSHOT["query_probes"]


def _known_defect_parameters(keys: list[str], defects: dict[str, str]) -> list[object]:
    """Builds one case per key and marks known defects as strict xfail.

    Args:
        keys: Case names.
        defects: Reasons by case name.
    """
    return [
        pytest.param(
            key,
            id=key,
            marks=pytest.mark.xfail(
                strict=True, raises=AssertionError, reason=defects[key]
            )
            if key in defects
            else (),
        )
        for key in keys
    ]


def _compile_probes(target_dialect: str) -> dict[str, CompiledVector]:
    """Compiles every probe from Databricks SQL to one target.

    Args:
        target_dialect: Target dialect name.
    """
    return _evaluate_vectors(
        [
            {
                "id": key,
                "mode": "stmt" if "rows" in record else "expr",
                "source_lang": "databricks",
                "target_dialect": target_dialect,
                "text": record["sql"],
            }
            for key, record in PROBES.items()
        ]
    )


@pytest.fixture(scope="module")
def compiled_vectors() -> dict[str, CompiledVector]:
    """Compiles every truth vector to Databricks."""
    return _evaluate_vectors(
        [
            {**_request_payload(vector), "target_dialect": "databricks"}
            for vector in VECTORS
        ]
    )


@pytest.fixture(scope="module")
def duckdb_probes() -> dict[str, CompiledVector]:
    """Compiles every probe to DuckDB."""
    return _compile_probes("duckdb")


def _type_family(type_name: str) -> str:
    """Reduces a DuckDB or Databricks type to a shared name.

    Integer widths, array spellings, and the two names of a zoned timestamp count as equal.

    Args:
        type_name: Type text of either engine.
    """
    name = re.sub(r"\s*([(,)])\s*", r"\1", type_name.lower())
    if name.endswith("[]"):
        return f"array<{_type_family(name[:-2])}>"
    if name.startswith("array<") and name.endswith(">"):
        return f"array<{_type_family(name[6:-1])}>"
    name = {"integer": "int"}.get(name, name)
    return TYPE_FAMILIES.get(name, name)


def _normalize_live_value(value: JsonValue, family: str) -> JsonValue:
    """Normalizes Databricks text-mode array elements to match typed JSON values.

    Args:
        value: Recorded JSON value.
        family: Reduced shared type family.
    """
    if family == "array<integer>" and isinstance(value, list):
        return [int(item) if isinstance(item, str) else item for item in value]
    return value


def _encode_duckdb_value(value: DuckValue) -> JsonValue:
    """Encodes a DuckDB value and drops the UTC offset of a zoned timestamp.

    Args:
        value: Python value returned by DuckDB.
    """
    if isinstance(value, dt.datetime) and value.tzinfo is not None:
        value = value.astimezone(dt.UTC).replace(tzinfo=None)
    return _encode_value(value)


def _run_duckdb(sql: str) -> tuple[list[list[JsonValue]], list[str]] | None:
    """Runs a query in DuckDB and returns None when DuckDB rejects it.

    Args:
        sql: DuckDB query.
    """
    with duckdb.connect() as connection:
        connection.execute("SET TimeZone = 'UTC'")
        try:
            cursor = connection.execute(sql)
            rows = cursor.fetchall()
        except duckdb.Error:
            return None
        types = [_type_family(str(column[1])) for column in cursor.description]

    return [[_encode_duckdb_value(value) for value in row] for row in rows], types


def _live_result(
    record: ProbeRecord,
) -> tuple[list[list[JsonValue]], list[str]] | None:
    """Returns the recorded rows and types, or None when Databricks failed.

    Args:
        record: Recorded probe.
    """
    if "rows" in record:
        families = [_type_family(name) for name in record["column_types"]]
        rows = [
            [
                _normalize_live_value(value, family)
                for value, family in zip(row, families, strict=True)
            ]
            for row in record["rows"]
        ]
        return rows, families
    if "error" in record:
        return None
    family = _type_family(record["type"])
    return [[_normalize_live_value(record["value"], family)]], [family]


def _sorted_result(
    result: tuple[list[list[JsonValue]], list[str]] | None,
) -> tuple[list[str], list[str]] | None:
    """Sorts rows by their JSON text, because the probes have no row order.

    Args:
        result: Rows and types of one engine.
    """
    if result is None:
        return None
    rows, types = result
    return sorted(json.dumps(row) for row in rows), types


@pytest.mark.parametrize(
    ("row_type", "expected_types"),
    [
        ("array<struct<a:int>>", ["int"]),
        (
            "array<struct<a:decimal(14,6),b:map<int,string>>>",
            ["decimal(14,6)", "map<int,string>"],
        ),
        (
            "array<struct<a:struct<x:int,y:date>,b:string>>",
            ["struct<x:int,y:date>", "string"],
        ),
    ],
)
def test_recorder_splits_struct_types(row_type: str, expected_types: list[str]) -> None:
    """Checks that nested types keep their own commas.

    Args:
        row_type: Type text of collected rows.
        expected_types: Column types in order.
    """
    assert _split_struct_types(row_type) == expected_types


@pytest.mark.parametrize(
    ("sql", "expected_sql"),
    [
        (":run || a", "'it\\'s' || a"),
        (r"'x\' :run' || :run", r"'x\' :run' || 'it\'s'"),
        ("a::INT = :other", "a::INT = 'parameter'"),
        ("`b:run`", "`b:run`"),
    ],
)
def test_recorder_binds_only_real_parameters(sql: str, expected_sql: str) -> None:
    """Checks that literals, casts and quoted names keep their colons.

    Args:
        sql: Compiled Databricks SQL.
        expected_sql: SQL with bound values.
    """
    assert _bind_parameters(sql, {"run": "it's"}) == expected_sql


def test_recorder_finds_the_query_of_an_error_line() -> None:
    """Checks that a line number leads to the query that spans it."""
    queries = [NamedQuery("a", "SELECT 1"), NamedQuery("b", "SELECT\n2")]
    lines = {
        line: _find_failed_query(queries, f"line {line} pos 1", 2)
        for line in range(1, 6)
    }
    assert lines == {1: None, 2: 0, 3: 1, 4: 1, 5: None}


def test_recorder_stub_query_merges_home_columns_and_groups_aggregates() -> None:
    """Checks stub table deduplication, aggregate grouping and type propagation."""
    merged = _stub_query(
        "CASE WHEN `Country Region`.`Country/Region` = 'x' THEN 'y' ELSE TRIM(`Country/Region`) END",
        False,
    )
    assert "`stub_source`" not in merged
    assert "FROM `Country Region`" in merged

    grouped = _stub_query(
        "COALESCE(`Date Ref`.Date <= MAX(`G/L Entries`.`Posting Date`), FALSE)",
        False,
    )
    assert grouped.endswith("GROUP BY `Date Ref`.`Date`")

    typed = _stub_query(
        "CASE WHEN COUNT(Parameter.`Order`) = 1 THEN MIN(Parameter.`Order`) ELSE 0 END + YEAR(Calendar.Date)",
        False,
    )
    assert "CAST(NULL AS DECIMAL(18, 4)) AS `Order`" in typed
    assert "CAST(NULL AS TIMESTAMP) AS `Date`" in typed


def test_snapshot_describes_the_engine_and_holds_no_private_text() -> None:
    """Checks the engine version, the call budget, the control and the privacy."""
    engine = SNAPSHOT["engine"]
    assert engine["version"]["dbsql_version"] == ENGINE_VERSION
    assert engine["session_time_zone"] == "Etc/UTC"
    assert engine["statement_count"] <= MAXIMUM_RECORDED_STATEMENTS
    assert engine["explain_control_error"]["sqlstate"] == "42703"
    assert not PRIVATE_TEXT_PATTERN.search(SNAPSHOT_PATH.read_text(encoding="utf-8"))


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
    assert failed == set(KNOWN_VECTOR_DEFECTS)


@pytest.mark.parametrize(
    "key",
    [key for key in VECTOR_RESULTS if key not in KNOWN_VECTOR_DEFECTS],
)
def test_live_rows_match_vendor_rows(
    key: str, compiled_vectors: dict[str, CompiledVector]
) -> None:
    """Compares live rows with the vendor rows while the compiled SQL is unchanged.

    Args:
        key: Truth vector id.
        compiled_vectors: Databricks batch-eval responses keyed by vector id.
    """
    result = VECTOR_RESULTS[key]
    outcome = _classify_rows(result["rows"], VECTORS_BY_ID[key]["expected_rows"])
    assert outcome == result["outcome"]
    assert outcome in {"equal", "equal_values"}

    if compiled_vectors[key]["sql"] != result["sql"]:
        pytest.skip("The compiled SQL changed. Run just record-databricks.")


@pytest.mark.parametrize("key", sorted(KNOWN_VECTOR_DEFECTS))
def test_known_vector_defect_is_fixed(
    key: str, compiled_vectors: dict[str, CompiledVector]
) -> None:
    """Asserts that the compiler no longer emits SQL that failed in the recorded run.

    Args:
        key: Truth vector id.
        compiled_vectors: Databricks batch-eval responses keyed by vector id.
    """
    assert compiled_vectors[key]["sql"] != VECTOR_RESULTS[key]["sql"]


def test_most_vector_evidence_is_current(
    compiled_vectors: dict[str, CompiledVector],
) -> None:
    """Checks that most recorded SQL is still what the compiler emits.

    Args:
        compiled_vectors: Databricks batch-eval responses keyed by vector id.
    """
    current = [
        key
        for key, result in VECTOR_RESULTS.items()
        if compiled_vectors[key]["sql"] == result["sql"]
    ]
    assert len(current) >= MINIMUM_CURRENT_SHARE * len(VECTOR_RESULTS)


@pytest.mark.parametrize(
    "key", _known_defect_parameters(sorted(PROBES), KNOWN_DUCKDB_DEFECTS)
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
    databricks_probes = _compile_probes("databricks")
    duckdb_count, databricks_count = (
        sum(response["status"] == "compiled" for response in responses.values())
        for responses in (duckdb_probes, databricks_probes)
    )
    assert duckdb_count >= MINIMUM_DUCKDB_PROBES
    assert databricks_count >= MINIMUM_DATABRICKS_PROBES


@pytest.mark.parametrize("key", REJECTED_COMPILED_FORMS)
def test_compiler_avoids_forms_that_databricks_rejects(key: str) -> None:
    """Asserts that every frontend avoids forms rejected in the recorded Databricks run.

    Args:
        key: Probe name of the rejected form.
    """
    record = SCALAR_RECORDS[key]
    language, text = REJECTED_COMPILED_FORMS[key]
    response = _evaluate_batch(
        [
            {
                "mode": "expr",
                "source_lang": language,
                "target_dialect": "databricks",
                "text": text,
            }
        ]
    )[0]
    assert "error" in record
    assert response["sql"] != record["sql"]


@pytest.mark.parametrize("benchmark", sorted(TPC_QUERY_COUNTS))
def test_tpc_queries_passed_live_analysis(benchmark: str) -> None:
    """Checks that Databricks analyzed the emitted TPC queries on its sample tables.

    Args:
        benchmark: Key of the recorded TPC plans.
    """
    plans = SNAPSHOT["tpc_plans"][benchmark]
    assert plans["tables"] == f"samples.{TPC_SAMPLE_SCHEMAS[benchmark]}"
    assert len(plans["sql_sha256"]) == TPC_QUERY_COUNTS[benchmark]
    assert plans["errors"] == {}

    responses = _evaluate_batch(
        [
            _statement_payload(query, "duckdb", "databricks")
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
    """Checks that Databricks analyzed the extracted records that the compiler emits.

    Args:
        language: Key of EXTRACTED_LANGUAGE_FILES.
    """
    plans = SNAPSHOT["extracted_plans"][language]
    assert plans["errors"] == {}

    responses = _evaluate_batch(
        [
            _extracted_payload(record, language, "databricks")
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
