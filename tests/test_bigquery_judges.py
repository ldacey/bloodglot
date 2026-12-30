"""Offline judges that compare compiled SQL with a recorded BigQuery ZetaSQL run."""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal

import duckdb
import pytest
from record_bigquery import (
    COMPILED_FORMS,
    DATASET_ID,
    PROJECT_ID,
    SNAPSHOT_PATH,
    VALIDATION_CONTROLS,
    QueryRecord,
    ScalarRecord,
    SqlglotPairCase,
    SqlglotPairRecord,
    TpchRowRecord,
    _bind_bigquery_parameters,
    _compile_forms,
    _normalize_timestamp_for_classify,
    collect_table_free_bigquery_pairs,
)
from record_databricks_e4 import _classify_rows, _digest
from record_postgres import PRIVATE_TEXT_PATTERN
from record_snowflake import TPCH_MICRO_SEED_CTES, prepend_seed_ctes
from test_corpus_truth_vectors import (
    VECTORS,
    CompiledVector,
    DuckValue,
    JsonValue,
    _encode_value,
    _request_payload,
)
from test_corpus_truth_vectors import _evaluate_batch as _evaluate_vectors
from test_databricks_e4_judges import _known_defect_parameters
from test_external_judges import (
    _evaluate_batch,
    _read_tpc_queries,
    _statement_payload,
)

SNAPSHOT = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
VECTOR_RESULTS = SNAPSHOT["vectors"]["results"]
VECTORS_BY_ID = {vector["id"]: vector for vector in VECTORS}
SQLGLOT_PAIR_RESULTS: dict[str, SqlglotPairRecord] = SNAPSHOT["sqlglot_pairs"]
TPCH_ROW_RESULTS: dict[str, TpchRowRecord] = SNAPSHOT["tpc_h_rows"]
MINIMUM_CURRENT_SHARE = 0.75
MINIMUM_RUN_VECTORS = 255
MINIMUM_DUCKDB_PROBES = 45
MINIMUM_BIGQUERY_PROBES = 45
MINIMUM_SQLGLOT_PAIRS = 80
MINIMUM_TPCH_QUERIES = 22

KNOWN_BIGQUERY_VECTOR_DEFECTS: dict[str, str] = {
    "m_query_int64_from_half_to_even": (
        "BigQuery ZetaSQL rejects 3-arg ROUND(FLOAT64, 0, 'ROUND_HALF_EVEN'); rounding_mode only supports NUMERIC/BIGNUMERIC."
    ),
}

BIGQUERY_EMULATOR_VECTOR_QUIRKS: dict[str, str] = {
    "bigquery_float_to_int64_rounds": (
        "goccy/bigquery-emulator SQLite backend truncates FLOAT64-to-INT64 instead of rounding."
    ),
    "bigquery_numeric_to_int64_rounds": (
        "goccy/bigquery-emulator SQLite backend returns scaled digits for CAST(NUMERIC AS INT64)."
    ),
    "bigquery_safe_cast_invalid_text": (
        "goccy/bigquery-emulator SQLite backend returns 0 instead of NULL on SAFE_CAST('   ' AS INT64)."
    ),
    "databricks_bround_half_to_even": (
        "goccy/bigquery-emulator SQLite UDF rejects valid 3-arg ROUND(NUMERIC, 0, 'ROUND_HALF_EVEN') after ZetaSQL accepts it."
    ),
    "databricks_like_escaped_percent": (
        "goccy/bigquery-emulator uses SQLite LIKE without ZetaSQL backslash escape default."
    ),
    "duckdb_decimal_to_integer_rounds": (
        "goccy/bigquery-emulator SQLite backend returns scaled digits for CAST(NUMERIC AS INT64)."
    ),
    "hive_bround_half_to_even": (
        "goccy/bigquery-emulator SQLite UDF rejects valid 3-arg ROUND(NUMERIC, 0, 'ROUND_HALF_EVEN') after ZetaSQL accepts it."
    ),
    "m_query_int64_from_decimal_half_to_even": (
        "goccy/bigquery-emulator SQLite UDF rejects valid 3-arg ROUND(NUMERIC, 0, 'ROUND_HALF_EVEN') after ZetaSQL accepts it."
    ),
    "m_query_round_half_to_even": (
        "goccy/bigquery-emulator SQLite UDF rejects valid 3-arg ROUND(NUMERIC, 0, 'ROUND_HALF_EVEN') after ZetaSQL accepts it."
    ),
    "m_query_round_half_to_even_one_digit": (
        "goccy/bigquery-emulator SQLite UDF rejects valid 3-arg ROUND(NUMERIC, 1, 'ROUND_HALF_EVEN') after ZetaSQL accepts it."
    ),
    "mysql_average_keeps_decimal_scale": (
        "goccy/bigquery-emulator SQLite backend leaks IEEE-754 float64 digits into BIGNUMERIC(38, 4) without rounding to scale."
    ),
    "mysql_decimal_to_signed_rounds": (
        "goccy/bigquery-emulator SQLite backend returns scaled digits for CAST(NUMERIC AS INT64)."
    ),
    "mysql_division_keeps_decimal_scale": (
        "goccy/bigquery-emulator SQLite backend leaks IEEE-754 float64 digits into BIGNUMERIC(38, 4) without rounding to scale."
    ),
    "mysql_truncate_toward_zero": (
        "goccy/bigquery-emulator SQLite UDF rejects valid two-argument TRUNC(x, 1) after ZetaSQL accepts it."
    ),
    "netezza_average_keeps_decimal_scale": (
        "goccy/bigquery-emulator SQLite backend leaks IEEE-754 float64 digits into BIGNUMERIC(38, 6) without rounding to scale."
    ),
    "oracle_number_to_integer_rounds": (
        "goccy/bigquery-emulator SQLite backend returns scaled digits for CAST(NUMERIC AS INT64)."
    ),
    "postgres_like_backslash_escape": (
        "goccy/bigquery-emulator uses SQLite LIKE without ZetaSQL backslash escape default."
    ),
    "postgres_numeric_to_integer_rounds": (
        "goccy/bigquery-emulator SQLite backend returns scaled digits for CAST(NUMERIC AS INT64)."
    ),
    "redshift_average_of_decimals_keeps_scale": (
        "goccy/bigquery-emulator SQLite backend leaks IEEE-754 float64 digits into BIGNUMERIC(38, 2) without rounding to scale."
    ),
    "snowflake_average_keeps_decimal_scale": (
        "goccy/bigquery-emulator SQLite backend leaks IEEE-754 float64 digits into BIGNUMERIC(38, 6) without rounding to scale."
    ),
    "snowflake_division_keeps_decimal_scale": (
        "goccy/bigquery-emulator SQLite backend leaks IEEE-754 float64 digits into BIGNUMERIC(38, 6) without rounding to scale."
    ),
    "snowflake_float_to_int_rounds": (
        "goccy/bigquery-emulator SQLite backend truncates FLOAT64-to-INT64 instead of rounding."
    ),
    "snowflake_listagg_only_null_is_empty": (
        "goccy/bigquery-emulator panics with nil pointer dereference on all-NULL STRING_AGG ORDER BY NULLS LAST."
    ),
    "snowflake_number_to_int_rounds": (
        "goccy/bigquery-emulator SQLite backend returns scaled digits for CAST(NUMERIC AS INT64)."
    ),
    "spark_bround_negative_ties": (
        "goccy/bigquery-emulator SQLite UDF rejects valid 3-arg ROUND(NUMERIC, 1, 'ROUND_HALF_EVEN') after ZetaSQL accepts it."
    ),
    "trino_average_of_decimals_keeps_scale": (
        "goccy/bigquery-emulator SQLite backend leaks IEEE-754 float64 digits into BIGNUMERIC(38, 2) without rounding to scale."
    ),
    "tsql_money_to_int_rounds": (
        "goccy/bigquery-emulator SQLite backend returns scaled digits for CAST(NUMERIC AS INT64)."
    ),
}

KNOWN_BIGQUERY_DUCKDB_DEFECTS: dict[str, str] = {
    "array_agg_only_null_ignore_nulls": (
        "BigQuery REST repeated field encodes empty ARRAY_AGG(IGNORE NULLS) as [] while DuckDB returns NULL."
    ),
}

KNOWN_BIGQUERY_PAIR_DEFECTS: dict[str, str] = {
    "pair_205620c41cc5": (
        "BigQuery ZetaSQL rejects DECIMAL(38, 0) because NUMERIC precision at scale 0 cannot exceed 29."
    ),
}

BIGQUERY_EMULATOR_PAIR_QUIRKS: dict[str, str] = {
    "pair_1779050fb648": (
        "goccy/bigquery-emulator evaluates unqualified TIMESTAMP casts in America/Los_Angeles instead of UTC."
    ),
    "pair_7844aec3b385": (
        "goccy/bigquery-emulator evaluates unqualified TIMESTAMP casts in America/Los_Angeles instead of UTC."
    ),
    "pair_94804cc6f6e8": (
        "goccy/bigquery-emulator drops the time component on DATE_ADD(DATETIME, INTERVAL 1 MONTH)."
    ),
    "pair_f510325c5899": (
        "goccy/bigquery-emulator SQLite UDF rejects valid two-argument TRUNC(3.14159, 2)."
    ),
}

KNOWN_BIGQUERY_FORM_DEFECTS: dict[str, str] = {}

FAIL_CLOSED_FORM_REASONS: dict[str, str] = {
    "databricks_greatest_null": "function_unsupported",
    "databricks_least_null": "function_unsupported",
}

EXPECTED_FORM_VALUES: dict[str, JsonValue] = {
    "databricks_concat_null": None,
    "databricks_concat_ws_null": "a-b",
    "databricks_contains": True,
    "databricks_date_add_days": {"date": "2024-01-06"},
    "databricks_endswith": True,
    "databricks_listagg_only_null": None,
    "databricks_regexp_replace_group": "a<1>b<2>",
    "databricks_startswith": True,
    "databricks_try_cast_fraction": None,
    "postgres_string_agg_only_null": None,
    "snowflake_listagg_only_null": "",
    "snowflake_split_part_first": "a",
    "tsql_char_cast_pads": "a  !",
    "tsql_try_cast_fraction": None,
    "tsql_varchar_cast_truncates": "abc!",
}

type ProbeRecord = ScalarRecord | QueryRecord

SCALAR_RECORDS: dict[str, ScalarRecord] = SNAPSHOT["scalar_probes"]
PROBES: dict[str, ProbeRecord] = {
    key: record
    for key, record in SCALAR_RECORDS.items()
    if record["group"] != "compiled_form"
} | SNAPSHOT["query_probes"]


def _compile_probes(target_dialect: str) -> dict[str, CompiledVector]:
    """Compiles every BigQuery probe to one target dialect.

    Args:
        target_dialect: Target dialect name.
    """
    return _evaluate_vectors(
        [
            {
                "id": key,
                "mode": "stmt" if "rows" in record else "expr",
                "source_lang": "bigquery",
                "target_dialect": target_dialect,
                "text": record["sql"],
            }
            for key, record in PROBES.items()
        ]
    )


@pytest.fixture(scope="module")
def compiled_vectors() -> dict[str, CompiledVector]:
    """Compiles every truth vector to BigQuery."""
    return _evaluate_vectors(
        [
            {
                **_request_payload(vector),
                "target_dialect": "bigquery",
            }
            for vector in VECTORS
        ]
    )


@pytest.fixture(scope="module")
def duckdb_probes() -> dict[str, CompiledVector]:
    """Compiles every BigQuery probe to DuckDB."""
    return _compile_probes("duckdb")


@pytest.fixture(scope="module")
def compiled_forms() -> dict[str, dict[str, str]]:
    """Compiles every cross-dialect compiled form to BigQuery."""
    return _compile_forms()


@pytest.fixture(scope="module")
def sqlglot_pair_cases() -> dict[str, SqlglotPairCase]:
    """Collects table-free BigQuery sqlglot pairs compiled to both targets."""
    return {case.key: case for case in collect_table_free_bigquery_pairs()}


@pytest.fixture(scope="module")
def compiled_tpch_queries() -> dict[str, tuple[str, str]]:
    """Compiles TPC-H queries to BigQuery and DuckDB."""
    queries = _read_tpc_queries("tpc-h")
    bigquery_responses = _evaluate_batch(
        [_statement_payload(query, "duckdb", "bigquery") for query in queries]
    )
    duckdb_responses = _evaluate_batch(
        [_statement_payload(query, "duckdb", "duckdb") for query in queries]
    )
    return {
        f"q{number}": (bigquery_resp["sql"], duckdb_resp["sql"])
        for number, (bigquery_resp, duckdb_resp) in enumerate(
            zip(bigquery_responses, duckdb_responses, strict=True), start=1
        )
        if bigquery_resp["status"] == "compiled"
        and duckdb_resp["status"] == "compiled"
    }


@pytest.fixture(scope="module")
def duckdb_connection() -> duckdb.DuckDBPyConnection:
    """Provides a UTC DuckDB connection without external access."""
    connection = duckdb.connect(config={"enable_external_access": "false"})
    connection.execute("SET TimeZone = 'UTC'")
    yield connection
    connection.close()


def _encode_duckdb_value(
    value: DuckValue | dt.time | dt.timedelta | list[object],
) -> JsonValue:
    """Encodes a DuckDB Python value into canonical snapshot JSON.

    Args:
        value: Python value returned by DuckDB.
    """
    if isinstance(value, list):
        return [_encode_duckdb_value(item) for item in value]
    if isinstance(value, dt.datetime) and value.tzinfo is not None:
        return {"timestamp_tz": value.astimezone(dt.UTC).isoformat()}
    if isinstance(value, dt.time):
        return value.isoformat()
    if isinstance(value, dt.timedelta):
        return str(value)
    if isinstance(value, float):
        return float(f"{value:.15g}")
    if isinstance(value, bytes | bytearray):
        return bytes(value).hex()
    return _encode_value(value)


def _run_duckdb_on(
    connection: duckdb.DuckDBPyConnection, sql: str
) -> list[list[JsonValue]] | None:
    """Runs a query on an existing UTC DuckDB connection and returns None on error.

    Args:
        connection: Open UTC DuckDB connection.
        sql: DuckDB query text.
    """
    try:
        cursor = connection.execute(sql)
        rows = cursor.fetchall()
    except duckdb.Error:
        return None
    return [[_encode_duckdb_value(value) for value in row] for row in rows]


def _comparable_value(value: JsonValue) -> str:
    """Reduces an encoded value to canonical comparable text across engines.

    Args:
        value: Encoded JSON value.
    """
    if isinstance(value, list):
        return "[" + ",".join(_comparable_value(item) for item in value) + "]"
    if isinstance(value, dict):
        if "decimal" in value:
            number = Decimal(value["decimal"]).normalize() + 0
            return f"number:{format(number, 'f')}"
        if "date" in value:
            return f"timestamp:{value['date']}T00:00:00"
        if "timestamp" in value:
            return f"timestamp:{value['timestamp']}"
        if "timestamp_tz" in value:
            moment = dt.datetime.fromisoformat(value["timestamp_tz"]).astimezone(dt.UTC)
            return f"timestamp:{moment.replace(tzinfo=None).isoformat()}"
    if isinstance(value, int | float) and not isinstance(value, bool):
        number = Decimal(str(value)).normalize() + 0
        return f"number:{format(number, 'f')}"
    return json.dumps(value)


def _comparable_rows(rows: list[list[JsonValue]]) -> list[list[str]]:
    """Reduces encoded rows to canonical comparable text.

    Args:
        rows: Encoded result rows.
    """
    return [[_comparable_value(cell) for cell in row] for row in rows]


def _sorted_rows(rows: list[list[JsonValue]] | None) -> list[str] | None:
    """Sorts comparable row strings for order-independent comparison.

    Args:
        rows: Encoded result rows or None on execution error.
    """
    if rows is None:
        return None
    return sorted(json.dumps(row) for row in _comparable_rows(rows))


@pytest.mark.parametrize(
    ("sql", "expected_sql"),
    [
        (":run || a", "'it\\'s' || a"),
        (r"'x\' :run' || :run", r"'x\' :run' || 'it\'s'"),
        ("`b:run`", "`b:run`"),
        ('":run" || :other', '":run" || \'parameter\''),
    ],
)
def test_recorder_binds_only_real_parameters(sql: str, expected_sql: str) -> None:
    """Checks that BigQuery literals and backtick names keep their colons.

    Args:
        sql: Compiled BigQuery SQL.
        expected_sql: SQL with bound values.
    """
    assert _bind_bigquery_parameters(sql, {"run": "it's"}) == expected_sql


def test_snapshot_describes_the_engine_and_holds_no_private_text() -> None:
    """Checks engine metadata, negative validation controls and snapshot privacy."""
    engine = SNAPSHOT["engine"]
    assert engine["dialect"] == "bigquery"
    assert engine["engine_backend"] == "zetasql-bigquery-emulator"
    assert engine["project_id"] == PROJECT_ID
    assert engine["dataset_id"] == DATASET_ID
    assert set(engine["validation_control_errors"]) == set(VALIDATION_CONTROLS)
    assert "nonexistent_col" in engine["validation_control_errors"]["unknown_column"]["message"]
    assert "DATE_TRUNC" in engine["validation_control_errors"]["wrong_argument_type"]["message"]
    assert "recorded_on" not in engine
    assert not PRIVATE_TEXT_PATTERN.search(SNAPSHOT_PATH.read_text(encoding="utf-8"))


def test_snapshot_covers_every_runnable_vector() -> None:
    """Checks that every truth vector was run or skipped and defects/quirks are disjoint."""
    skipped = SNAPSHOT["vectors"]["skipped"]
    assert {*VECTOR_RESULTS, *skipped} == set(VECTORS_BY_ID)
    assert not VECTOR_RESULTS.keys() & skipped.keys()
    assert len(VECTOR_RESULTS) >= MINIMUM_RUN_VECTORS
    assert not KNOWN_BIGQUERY_VECTOR_DEFECTS.keys() & BIGQUERY_EMULATOR_VECTOR_QUIRKS.keys()

    failed = {
        key
        for key, result in VECTOR_RESULTS.items()
        if result["outcome"] in {"different", "error"}
    }
    assert failed == (
        set(KNOWN_BIGQUERY_VECTOR_DEFECTS) | set(BIGQUERY_EMULATOR_VECTOR_QUIRKS)
    )


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(
        sorted(VECTOR_RESULTS),
        KNOWN_BIGQUERY_VECTOR_DEFECTS | BIGQUERY_EMULATOR_VECTOR_QUIRKS,
    ),
)
def test_live_rows_match_vendor_rows(
    key: str, compiled_vectors: dict[str, CompiledVector]
) -> None:
    """Compares live BigQuery ZetaSQL rows with truth vector rows.

    Args:
        key: Truth vector id.
        compiled_vectors: BigQuery batch-eval responses keyed by vector id.
    """
    result = VECTOR_RESULTS[key]
    assert result["outcome"] != "error", (
        f"{key} errored in BigQuery ZetaSQL: {result['error']}"
    )

    normalized_rows = [
        [_normalize_timestamp_for_classify(cell) for cell in row]
        for row in result["rows"]
    ]
    outcome = _classify_rows(normalized_rows, VECTORS_BY_ID[key]["expected_rows"])
    assert outcome == result["outcome"]
    assert outcome in {"equal", "equal_values"}, (result["rows"], result["sql"])
    if compiled_vectors[key]["sql"] != result["sql"]:
        pytest.skip("The compiled SQL changed. Re-run tests/record_bigquery.py.")


def test_most_vector_evidence_is_current(
    compiled_vectors: dict[str, CompiledVector],
) -> None:
    """Checks that most recorded BigQuery SQL still matches compiler output.

    Args:
        compiled_vectors: BigQuery batch-eval responses keyed by vector id.
    """
    current = [
        key
        for key, result in VECTOR_RESULTS.items()
        if compiled_vectors[key]["sql"] == result["sql"]
    ]
    assert len(current) >= MINIMUM_CURRENT_SHARE * len(VECTOR_RESULTS)


@pytest.mark.parametrize(
    "key", _known_defect_parameters(sorted(PROBES), KNOWN_BIGQUERY_DUCKDB_DEFECTS)
)
def test_duckdb_probe_matches_live_bigquery_value(
    key: str,
    duckdb_probes: dict[str, CompiledVector],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB execution of each BigQuery probe with live ZetaSQL.

    Args:
        key: Probe name.
        duckdb_probes: DuckDB batch-eval responses keyed by probe name.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    response = duckdb_probes[key]
    if response["status"] != "compiled":
        pytest.skip(f"The probe fails closed with {response['reason_code']}.")

    record = PROBES[key]
    sql = response["sql"] if "rows" in record else f"SELECT {response['sql']}"
    duckdb_rows = _run_duckdb_on(duckdb_connection, sql)
    live_rows = record["rows"] if "rows" in record else [[record["value"]]]
    assert _sorted_rows(duckdb_rows) == _sorted_rows(live_rows), sql


def test_probe_compile_counts_do_not_drop(
    duckdb_probes: dict[str, CompiledVector],
) -> None:
    """Checks minimum compiled probe counts for DuckDB and BigQuery targets.

    Args:
        duckdb_probes: DuckDB batch-eval responses keyed by probe name.
    """
    bigquery_probes = _compile_probes("bigquery")
    duckdb_count = sum(r["status"] == "compiled" for r in duckdb_probes.values())
    bigquery_count = sum(r["status"] == "compiled" for r in bigquery_probes.values())
    assert duckdb_count >= MINIMUM_DUCKDB_PROBES
    assert bigquery_count >= MINIMUM_BIGQUERY_PROBES


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(sorted(EXPECTED_FORM_VALUES), KNOWN_BIGQUERY_FORM_DEFECTS),
)
def test_compiled_form_returns_expected_source_value(
    key: str, compiled_forms: dict[str, dict[str, str]]
) -> None:
    """Checks cross-dialect forms executed live in BigQuery ZetaSQL.

    Args:
        key: Compiled form name.
        compiled_forms: Current bloodglot compilation output by form name.
    """
    record = SCALAR_RECORDS[key]
    assert record.get("status") == "compiled"
    assert "error" not in record, record.get("error")
    assert _comparable_value(record["value"]) == _comparable_value(
        EXPECTED_FORM_VALUES[key]
    ), record["sql"]
    if compiled_forms[key]["sql"] != record["sql"]:
        pytest.skip("The compiled SQL changed. Re-run tests/record_bigquery.py.")


@pytest.mark.parametrize("key", sorted(FAIL_CLOSED_FORM_REASONS))
def test_fail_closed_forms_stay_closed_on_bigquery(
    key: str, compiled_forms: dict[str, dict[str, str]]
) -> None:
    """Checks unsupported cross-dialect forms fail closed cleanly on BigQuery.

    Args:
        key: Compiled form name.
        compiled_forms: Current bloodglot compilation output by form name.
    """
    record = SCALAR_RECORDS[key]
    assert record.get("status") == "failed_closed"
    assert record.get("reason_code") == FAIL_CLOSED_FORM_REASONS[key]
    assert set(EXPECTED_FORM_VALUES) | set(FAIL_CLOSED_FORM_REASONS) == set(
        COMPILED_FORMS
    )
    if compiled_forms[key]["status"] != record["status"]:
        pytest.skip("The compiler status changed. Re-run tests/record_bigquery.py.")


def test_sqlglot_pairs_cover_table_free_bigquery_corpus(
    sqlglot_pair_cases: dict[str, SqlglotPairCase],
) -> None:
    """Checks table-free BigQuery sqlglot pair coverage and snapshot currency.

    Args:
        sqlglot_pair_cases: Table-free sqlglot pairs compiled to BigQuery and DuckDB.
    """
    assert len(SQLGLOT_PAIR_RESULTS) >= MINIMUM_SQLGLOT_PAIRS
    assert set(SQLGLOT_PAIR_RESULTS) == set(sqlglot_pair_cases)
    assert not KNOWN_BIGQUERY_PAIR_DEFECTS.keys() & BIGQUERY_EMULATOR_PAIR_QUIRKS.keys()
    current = [
        key
        for key, record in SQLGLOT_PAIR_RESULTS.items()
        if sqlglot_pair_cases[key].bigquery_sql == record["bigquery_sql"]
    ]
    assert len(current) >= MINIMUM_CURRENT_SHARE * len(SQLGLOT_PAIR_RESULTS)


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(
        sorted(SQLGLOT_PAIR_RESULTS),
        KNOWN_BIGQUERY_PAIR_DEFECTS | BIGQUERY_EMULATOR_PAIR_QUIRKS,
    ),
)
def test_sqlglot_pair_duckdb_matches_live_bigquery_value(
    key: str,
    sqlglot_pair_cases: dict[str, SqlglotPairCase],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB execution of a table-free sqlglot pair with live ZetaSQL.

    Args:
        key: Pair digest key.
        sqlglot_pair_cases: Table-free sqlglot pairs compiled to BigQuery and DuckDB.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    record = SQLGLOT_PAIR_RESULTS[key]
    case = sqlglot_pair_cases[key]
    if case.bigquery_sql != record["bigquery_sql"]:
        pytest.skip("The compiled SQL changed. Re-run tests/record_bigquery.py.")

    query = f"SELECT {case.duckdb_sql}" if case.mode == "expr" else case.duckdb_sql
    duckdb_rows = _run_duckdb_on(duckdb_connection, query)
    if "error" in record:
        assert duckdb_rows is None, (case.source_sql, duckdb_rows, record["error"])
        return

    assert duckdb_rows is not None, query
    if record.get("row_count", 1) == 0:
        assert duckdb_rows == []
        return

    assert len(duckdb_rows) == 1
    assert len(duckdb_rows[0]) == 1
    assert _comparable_value(duckdb_rows[0][0]) == _comparable_value(record["value"])


def test_tpch_rows_cover_compiled_bigquery_queries(
    compiled_tpch_queries: dict[str, tuple[str, str]],
) -> None:
    """Checks that all compiled TPC-H queries ran live in BigQuery ZetaSQL.

    Args:
        compiled_tpch_queries: BigQuery and DuckDB SQL pairs keyed by query id.
    """
    assert len(TPCH_ROW_RESULTS) >= MINIMUM_TPCH_QUERIES
    assert set(TPCH_ROW_RESULTS) == set(compiled_tpch_queries)
    for key, record in TPCH_ROW_RESULTS.items():
        assert "error" not in record, (key, record.get("error"))
        assert len(record["rows"]) >= 1, key
    current = [
        key
        for key, record in TPCH_ROW_RESULTS.items()
        if _digest(compiled_tpch_queries[key][0]) == record["sql_sha256"]
    ]
    assert len(current) >= MINIMUM_CURRENT_SHARE * len(TPCH_ROW_RESULTS)


@pytest.mark.parametrize("key", sorted(TPCH_ROW_RESULTS))
def test_tpch_duckdb_rows_match_live_bigquery_rows(
    key: str,
    compiled_tpch_queries: dict[str, tuple[str, str]],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB TPC-H micro-seed rows with live BigQuery ZetaSQL rows.

    Args:
        key: TPC-H query key such as q2.
        compiled_tpch_queries: BigQuery and DuckDB SQL pairs keyed by query id.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    record = TPCH_ROW_RESULTS[key]
    bigquery_sql, duckdb_sql = compiled_tpch_queries[key]
    if _digest(bigquery_sql) != record["sql_sha256"]:
        pytest.skip("The compiled SQL changed. Re-run tests/record_bigquery.py.")

    duckdb_rows = _run_duckdb_on(
        duckdb_connection, prepend_seed_ctes(duckdb_sql, TPCH_MICRO_SEED_CTES)
    )
    assert duckdb_rows is not None, key
    assert _comparable_rows(duckdb_rows) == _comparable_rows(record["rows"])
