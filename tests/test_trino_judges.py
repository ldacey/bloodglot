"""Offline judges that compare compiled SQL with a recorded Trino run."""

from __future__ import annotations

import datetime as dt
import json
import re
from decimal import Decimal

import duckdb
import pytest
from record_databricks_e4 import _classify_rows
from record_postgres import PRIVATE_TEXT_PATTERN
from record_snowflake import TPCH_MICRO_SEED_CTES, prepend_seed_ctes
from record_trino import (
    COMPILED_FORMS,
    DECIMAL_DIVISIONS,
    EXPLAIN_CONTROLS,
    SNAPSHOT_PATH,
    QueryRecord,
    ScalarRecord,
    SqlglotPairCase,
    SqlglotPairRecord,
    TpchRowRecord,
    _bind_trino_parameters,
    _compile_forms,
    collect_table_free_trino_pairs,
)
from test_corpus_truth_vectors import (
    VECTORS,
    CompiledVector,
    DuckValue,
    JsonValue,
    _encode_value,
)
from test_corpus_truth_vectors import _evaluate_batch as _evaluate_vectors
from test_databricks_e4_judges import _known_defect_parameters
from test_external_judges import (
    TPC_DATE_COLUMN_TYPES,
    _evaluate_batch,
    _read_tpc_queries,
    _statement_payload,
)

SNAPSHOT = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
VECTOR_RESULTS = SNAPSHOT["vectors"]["results"]
VECTORS_BY_ID = {vector["id"]: vector for vector in VECTORS}
SQLGLOT_PAIR_RESULTS: dict[str, SqlglotPairRecord] = SNAPSHOT["sqlglot_pairs"]
TPCH_ROW_RESULTS: dict[str, TpchRowRecord] = SNAPSHOT["tpc_h_rows"]
MINIMUM_RUN_VECTORS = 250
MINIMUM_DUCKDB_PROBES = 60
MINIMUM_TRINO_PROBES = 60
MINIMUM_SQLGLOT_PAIRS = 65
MINIMUM_TPCH_QUERIES = 22
TPCH_SEED_TABLES = tuple(re.findall(r"(\w+) AS \(SELECT", TPCH_MICRO_SEED_CTES))

KNOWN_TRINO_VECTOR_DEFECTS: dict[str, str] = {}

KNOWN_TRINO_DUCKDB_DEFECTS: dict[str, str] = {}
FAIL_CLOSED_PROBE_REASONS: dict[str, str] = {
    "date_format_pattern": "function_unsupported",
    "date_parse_pattern": "function_unsupported",
    "day_of_week_sunday": "function_unsupported",
    "json_extract_scalar_nested": "function_unsupported",
    "json_extract_scalar_null": "function_unsupported",
    "regexp_extract_all_group": "function_unsupported",
    "regexp_extract_group": "function_unsupported",
    "try_divide_zero": "function_unsupported",
    "week_monday": "function_unsupported",
}

KNOWN_TRINO_PAIR_DEFECTS: dict[str, str] = {}

KNOWN_TRINO_FORM_DEFECTS: dict[str, str] = {}

KNOWN_TRINO_TPCH_DEFECTS: dict[str, str] = {}

FAIL_CLOSED_FORM_REASONS: dict[str, str] = {
    "abap_decimal_division": "unsupported_construct",
    "atl_decimal_division": "unsupported_construct",
    "databricks_avg_untyped": "operator_ambiguous",
    "databricks_greatest_null": "function_unsupported",
    "databricks_least_null": "function_unsupported",
    "databricks_listagg_only_null": "unsupported_construct",
    "duckdb_month_of_text": "function_unsupported",
    "informatica_decimal_division": "unsupported_construct",
    "mysql_decimal_by_integer": "unsupported_construct",
    "mysql_month_of_impossible_date": "function_unsupported",
    "postgres_avg_decimal": "unsupported_construct",
    "postgres_decimal_by_integer": "unsupported_construct",
    "postgres_extract_year_of_text": "function_unsupported",
    "postgres_string_agg_only_null": "unsupported_construct",
    "snowflake_listagg_only_null": "unsupported_construct",
    "ssis_decimal_division": "unsupported_construct",
    "tsql_avg_decimal": "unsupported_construct",
    "tsql_decimal_by_integer": "unsupported_construct",
}

EXPECTED_FORM_VALUES: dict[str, JsonValue] = {
    "bigquery_avg_numeric": {"decimal": "1.333333333"},
    "bigquery_decimal_by_integer": {"decimal": "0.000080759"},
    "bigquery_safe_cast_fraction": None,
    "databricks_avg_decimal": {"decimal": "1.333333"},
    "databricks_avg_decimal_filter": {"decimal": "1.333333"},
    "databricks_concat_null": None,
    "sapopensql_utcl_current_outside_utc": 1,
    "databricks_concat_ws_null": "a-b",
    "databricks_contains": True,
    "databricks_date_add_days": {"date": "2024-01-06"},
    "databricks_day_of_text": 15,
    "databricks_decimal_by_bigint": {"decimal": "0.00283217594967189765928"},
    "databricks_endswith": True,
    "databricks_ratio_of_sums": {"decimal": "35.069260596336408611"},
    "databricks_regexp_replace_group": "a<1>b<2>",
    "databricks_startswith": True,
    "databricks_try_cast_fraction": None,
    "datastage_decimal_division": 0.333333333333333,
    "dax_divide_decimal": 0.333333333333333,
    "duckdb_avg_decimal": 1.33333333333333,
    "duckdb_decimal_by_integer": 0.00612690499995328,
    "hive_extract_month_of_text": 5,
    "m_query_decimal_division": 0.333333333333333,
    "mysql_extract_hour_of_text": 10,
    "mysql_month_of_text": 5,
    "snowflake_avg_bigint": {"decimal": "9007199254740993.333333"},
    "snowflake_avg_decimal": {"decimal": "1.33333333"},
    "snowflake_bigint_by_integer": {"decimal": "3002399751580331"},
    "snowflake_decimal_by_integer": {"decimal": "0.0061269"},
    "snowflake_int_columns_division": {"decimal": "0.462252"},
    "snowflake_split_part_first": "a",
    "spark_avg_decimal_window": {"decimal": "1.333333"},
    "spark_decimal_by_integer": {"decimal": "0.006126905"},
    "spark_decimal_by_literal": {"decimal": "874.276667"},
    "spark_year_of_text": 2024,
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
    """Compiles every Trino probe to one target dialect.

    Args:
        target_dialect: Target dialect name.
    """
    return _evaluate_vectors(
        [
            {
                "id": key,
                "mode": "stmt" if "rows" in record else "expr",
                "source_lang": "trino",
                "target_dialect": target_dialect,
                "text": record["sql"],
            }
            for key, record in PROBES.items()
        ]
    )


@pytest.fixture(scope="module")
def duckdb_probes() -> dict[str, CompiledVector]:
    """Compiles every Trino probe to DuckDB."""
    return _compile_probes("duckdb")


@pytest.fixture(scope="module")
def compiled_forms() -> dict[str, dict[str, str]]:
    """Compiles every cross-dialect compiled form to Trino."""
    return _compile_forms()


@pytest.fixture(scope="module")
def sqlglot_pair_cases() -> dict[str, SqlglotPairCase]:
    """Collects table-free Trino, Presto, and Athena sqlglot pairs."""
    return {case.key: case for case in collect_table_free_trino_pairs()}


@pytest.fixture(scope="module")
def compiled_tpch_queries() -> dict[str, tuple[str, str]]:
    """Compiles TPC-H queries to Trino and DuckDB."""
    queries = _read_tpc_queries("tpc-h")
    trino_responses = _evaluate_batch(
        [
            _statement_payload(query, "duckdb", "trino")
            | {"column_types": TPC_DATE_COLUMN_TYPES}
            for query in queries
        ]
    )
    duckdb_responses = _evaluate_batch(
        [
            _statement_payload(query, "duckdb", "duckdb")
            | {"column_types": TPC_DATE_COLUMN_TYPES}
            for query in queries
        ]
    )
    return {
        f"q{number}": (trino_resp["sql"], duckdb_resp["sql"])
        for number, (trino_resp, duckdb_resp) in enumerate(
            zip(trino_responses, duckdb_responses, strict=True), start=1
        )
        if trino_resp["status"] == "compiled" and duckdb_resp["status"] == "compiled"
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
        (":run || a", "'it''s' || a"),
        ("'x'' :run' || :run", "'x'' :run' || 'it''s'"),
        ('"b:run"', '"b:run"'),
        ("a = :other", "a = 'parameter'"),
    ],
)
def test_recorder_binds_only_real_parameters(sql: str, expected_sql: str) -> None:
    """Checks that Trino literals and quoted identifiers keep their colons.

    Args:
        sql: Compiled Trino SQL.
        expected_sql: SQL with bound values.
    """
    assert _bind_trino_parameters(sql, {"run": "it's"}) == expected_sql


def test_snapshot_describes_the_engine_and_holds_no_private_text() -> None:
    """Checks Trino version, UTC timezone, EXPLAIN controls and snapshot privacy."""
    engine = SNAPSHOT["engine"]
    assert engine["dialect"] == "trino"
    assert re.fullmatch(r"\d+", engine["version"])
    assert engine["session"] == {"timezone": "UTC"}
    assert set(engine["explain_control_errors"]) == set(EXPLAIN_CONTROLS)
    assert engine["explain_control_errors"]["unknown_column"]["error_name"] == (
        "COLUMN_NOT_FOUND"
    )
    assert engine["explain_control_errors"]["wrong_argument_type"]["error_name"] == (
        "FUNCTION_NOT_FOUND"
    )
    for control in ("month_of_text", "extract_of_text", "extract_hour_of_date"):
        assert engine["explain_control_errors"][control]["error_name"] in {
            "FUNCTION_NOT_FOUND",
            "TYPE_MISMATCH",
        }
    assert "recorded_on" not in engine
    assert not PRIVATE_TEXT_PATTERN.search(SNAPSHOT_PATH.read_text(encoding="utf-8"))


def test_snapshot_covers_every_runnable_vector() -> None:
    """Checks that every truth vector was run or skipped and defects are accounted for."""
    skipped = SNAPSHOT["vectors"]["skipped"]
    assert not VECTOR_RESULTS.keys() & skipped.keys()
    assert len(VECTOR_RESULTS) >= MINIMUM_RUN_VECTORS

    failed = {
        key
        for key, result in VECTOR_RESULTS.items()
        if result["outcome"] in {"different", "error"}
    }
    assert failed == set(KNOWN_TRINO_VECTOR_DEFECTS)


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(sorted(VECTOR_RESULTS), KNOWN_TRINO_VECTOR_DEFECTS),
)
def test_live_rows_match_vendor_rows(key: str) -> None:
    """Compares live Trino rows with truth vector rows.

    Args:
        key: Truth vector id.
    """
    result = VECTOR_RESULTS[key]
    assert result["outcome"] != "error", (
        f"{key} errored in Trino: {result['error']}"
    )

    outcome = _classify_rows(result["rows"], VECTORS_BY_ID[key]["expected_rows"])
    assert outcome == result["outcome"]
    assert outcome in {"equal", "equal_values"}, (result["rows"], result["sql"])


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(
        sorted(PROBES.keys() - FAIL_CLOSED_PROBE_REASONS.keys()), KNOWN_TRINO_DUCKDB_DEFECTS
    ),
)
def test_duckdb_probe_matches_live_trino_value(
    key: str,
    duckdb_probes: dict[str, CompiledVector],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB execution of each Trino probe with live Trino.

    Args:
        key: Probe name.
        duckdb_probes: DuckDB batch-eval responses keyed by probe name.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    response = duckdb_probes[key]
    assert response["status"] == "compiled", response["reason_code"]

    record = PROBES[key]
    sql = response["sql"] if "rows" in record else f"SELECT {response['sql']}"
    duckdb_rows = _run_duckdb_on(duckdb_connection, sql)
    live_rows = record["rows"] if "rows" in record else [[record["value"]]]
    assert _sorted_rows(duckdb_rows) == _sorted_rows(live_rows), sql


def _catalyst_division_type(
    dividend: tuple[int, int], divisor: tuple[int, int]
) -> tuple[int, int]:
    """Computes the Spark Catalyst DECIMAL type of a quotient.

    Args:
        dividend: Precision and scale of the dividend.
        divisor: Precision and scale of the divisor.
    """
    integer_digits = dividend[0] - dividend[1] + divisor[1]
    scale = max(6, dividend[1] + divisor[0] + 1)
    if integer_digits + scale > 38:
        scale = max(38 - integer_digits, min(scale, 6))
    return min(38, integer_digits + scale), scale


@pytest.mark.parametrize("key", sorted(DECIMAL_DIVISIONS))
def test_live_decimal_division_follows_the_catalyst_rule(key: str) -> None:
    """Checks that Trino types a quotient by the Catalyst rule and rounds it half away from zero.

    Args:
        key: Recorded division name.
    """
    from fractions import Fraction

    from reference_evaluators import round_fraction_half_away

    record = SNAPSHOT["decimal_divisions"][key]
    division = DECIMAL_DIVISIONS[key]
    assert record["sql"] == f"{division.dividend_sql} / {division.divisor_sql}"
    precision, scale = _catalyst_division_type(division.dividend_type, division.divisor_type)
    assert record["type"] == f"decimal({precision}, {scale})"

    dividend, divisor = {"tie": (1, 16384), "negative_tie": (-1, 16384)}.get(key, (2, 3))
    expected = round_fraction_half_away(Fraction(dividend, divisor), scale)
    assert Decimal(record["value"]["decimal"]) == expected


@pytest.mark.parametrize("key", sorted(FAIL_CLOSED_PROBE_REASONS))
def test_unproven_probe_fails_closed_on_duckdb(
    key: str, duckdb_probes: dict[str, CompiledVector]
) -> None:
    """Checks that a Trino probe without a proven DuckDB form keeps its closed reason.

    Args:
        key: Probe name.
        duckdb_probes: DuckDB batch-eval responses keyed by probe name.
    """
    response = duckdb_probes[key]
    assert response["status"] == "failed_closed", response["sql"]
    assert response["reason_code"] == FAIL_CLOSED_PROBE_REASONS[key]
    assert response["sql"] == ""


def test_probe_compile_counts_do_not_drop(
    duckdb_probes: dict[str, CompiledVector],
) -> None:
    """Checks minimum compiled probe counts for DuckDB and Trino targets.

    Args:
        duckdb_probes: DuckDB batch-eval responses keyed by probe name.
    """
    trino_probes = _compile_probes("trino")
    duckdb_count = sum(r["status"] == "compiled" for r in duckdb_probes.values())
    trino_count = sum(r["status"] == "compiled" for r in trino_probes.values())
    assert duckdb_count >= MINIMUM_DUCKDB_PROBES
    assert trino_count >= MINIMUM_TRINO_PROBES


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(sorted(EXPECTED_FORM_VALUES), KNOWN_TRINO_FORM_DEFECTS),
)
def test_compiled_form_returns_expected_source_value(key: str) -> None:
    """Checks cross-dialect forms executed live in Trino.

    Args:
        key: Compiled form name.
    """
    record = SCALAR_RECORDS[key]
    assert record.get("status") == "compiled"
    assert "error" not in record, record.get("error")
    assert _comparable_value(record["value"]) == _comparable_value(
        EXPECTED_FORM_VALUES[key]
    ), record["sql"]


@pytest.mark.parametrize("key", sorted(FAIL_CLOSED_FORM_REASONS))
def test_fail_closed_forms_stay_closed_on_trino(
    key: str, compiled_forms: dict[str, dict[str, str]]
) -> None:
    """Checks unsupported cross-dialect forms fail closed cleanly on Trino.

    Args:
        key: Compiled form name.
        compiled_forms: Current bloodglot compilation output by form name.
    """
    form = compiled_forms[key]
    assert form["status"] == "failed_closed", form
    assert form["reason_code"] == FAIL_CLOSED_FORM_REASONS[key], form
    assert set(EXPECTED_FORM_VALUES) | set(FAIL_CLOSED_FORM_REASONS) == set(
        COMPILED_FORMS
    )


def test_sqlglot_pairs_cover_table_free_trino_corpus() -> None:
    """Checks that the recorded run covered the table-free sqlglot pairs."""
    assert len(SQLGLOT_PAIR_RESULTS) >= MINIMUM_SQLGLOT_PAIRS


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(sorted(SQLGLOT_PAIR_RESULTS), KNOWN_TRINO_PAIR_DEFECTS),
)
def test_sqlglot_pair_duckdb_matches_live_trino_value(
    key: str,
    sqlglot_pair_cases: dict[str, SqlglotPairCase],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB execution of a table-free sqlglot pair with live Trino.

    Args:
        key: Pair digest key.
        sqlglot_pair_cases: Table-free sqlglot pairs compiled to Trino and DuckDB.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    record = SQLGLOT_PAIR_RESULTS[key]
    case = sqlglot_pair_cases[key]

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


def test_tpch_rows_cover_compiled_trino_queries(
    compiled_tpch_queries: dict[str, tuple[str, str]],
) -> None:
    """Checks that all compiled TPC-H queries ran live in Trino.

    Args:
        compiled_tpch_queries: Trino and DuckDB SQL pairs keyed by query id.
    """
    assert len(TPCH_ROW_RESULTS) >= MINIMUM_TPCH_QUERIES
    assert set(TPCH_ROW_RESULTS) == set(compiled_tpch_queries)
    errored = {key for key, record in TPCH_ROW_RESULTS.items() if "error" in record}
    assert errored == set(KNOWN_TRINO_TPCH_DEFECTS)
    for key, record in TPCH_ROW_RESULTS.items():
        if key not in KNOWN_TRINO_TPCH_DEFECTS:
            assert len(record["rows"]) >= 1, key


def test_tpch_date_columns_match_seed_tables(
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Checks that the declared TPC-H DATE columns are the DATE columns of the seed tables.

    Args:
        duckdb_connection: Shared UTC DuckDB connection.
    """
    assert len(TPCH_SEED_TABLES) == 8
    seeded_date_columns = {
        column_name
        for table_name in TPCH_SEED_TABLES
        for column_name, column_type, *_ in duckdb_connection.execute(
            f"DESCRIBE WITH {TPCH_MICRO_SEED_CTES} SELECT * FROM {table_name}"
        ).fetchall()
        if column_type == "DATE"
    }
    assert seeded_date_columns <= set(TPC_DATE_COLUMN_TYPES)
    assert set(TPC_DATE_COLUMN_TYPES.values()) == {"DATE"}


def test_tpch_date_text_is_typed_only_for_declared_date_columns(
    compiled_tpch_queries: dict[str, tuple[str, str]],
) -> None:
    """Checks that Trino gets DATE literals for declared DATE columns and fails closed without types.

    Args:
        compiled_tpch_queries: Trino and DuckDB SQL pairs keyed by query id.
    """
    typed_sql, duckdb_sql = compiled_tpch_queries["q3"]
    assert "o_orderdate < CAST('1995-03-15' AS DATE)" in typed_sql
    assert "l_shipdate > CAST('1995-03-15' AS DATE)" in typed_sql
    assert "o_orderdate < '1995-03-15'" in duckdb_sql

    untyped = _evaluate_batch(
        [_statement_payload(_read_tpc_queries("tpc-h")[2], "duckdb", "trino")]
    )[0]
    assert untyped["status"] == "failed_closed"
    assert untyped["reason_code"] == "operator_ambiguous"


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(sorted(TPCH_ROW_RESULTS), KNOWN_TRINO_TPCH_DEFECTS),
)
def test_tpch_duckdb_rows_match_live_trino_rows(
    key: str,
    compiled_tpch_queries: dict[str, tuple[str, str]],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB TPC-H micro-seed rows with live Trino rows.

    Args:
        key: TPC-H query key such as q2.
        compiled_tpch_queries: Trino and DuckDB SQL pairs keyed by query id.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    record = TPCH_ROW_RESULTS[key]
    assert "error" not in record, (key, record.get("error"))
    _, duckdb_sql = compiled_tpch_queries[key]

    duckdb_rows = _run_duckdb_on(
        duckdb_connection, prepend_seed_ctes(duckdb_sql, TPCH_MICRO_SEED_CTES)
    )
    assert duckdb_rows is not None, key
    assert _comparable_rows(duckdb_rows) == _comparable_rows(record["rows"])
