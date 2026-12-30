"""Offline judges that compare compiled SQL with a recorded PostgreSQL 17 run."""

from __future__ import annotations

import datetime as dt
import json
import re
from decimal import Decimal
from random import Random
from typing import NamedTuple

import duckdb
import pytest
from record_databricks_e4 import _classify_rows
from record_postgres import (
    COMPILED_FORMS,
    EXPLAIN_CONTROLS,
    PRIVATE_TEXT_PATTERN,
    SNAPSHOT_PATH,
    QueryRecord,
    ScalarRecord,
    SqlglotPairCase,
    SqlglotPairRecord,
    TpchRowRecord,
    _bind_postgres_parameters,
    _compile_forms,
    collect_table_free_postgres_pairs,
)
from record_snowflake import TPCH_MICRO_SEED_CTES, prepend_seed_ctes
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
    _evaluate_batch,
    _read_tpc_queries,
    _statement_payload,
)

SNAPSHOT = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
VECTOR_RESULTS = SNAPSHOT["vectors"]["results"]
VECTORS_BY_ID = {vector["id"]: vector for vector in VECTORS}
SQLGLOT_PAIR_RESULTS: dict[str, SqlglotPairRecord] = SNAPSHOT["sqlglot_pairs"]
TPCH_ROW_RESULTS: dict[str, TpchRowRecord] = SNAPSHOT["tpc_h_rows"]
MINIMUM_RUN_VECTORS = 245
MINIMUM_DUCKDB_PROBES = 70
MINIMUM_POSTGRES_PROBES = 70
MINIMUM_SQLGLOT_PAIRS = 70
MINIMUM_TPCH_QUERIES = 22

KNOWN_POSTGRES_VECTOR_DEFECTS: dict[str, str] = {}

KNOWN_POSTGRES_DUCKDB_DEFECTS: dict[str, str] = {}
FAIL_CLOSED_PROBE_REASONS: dict[str, str] = {
    "char_cast_octet_length": "function_unsupported",
    "regexp_replace_global": "function_unsupported",
    "to_char_timestamp": "function_unsupported",
    "to_date_pattern": "function_unsupported",
}

KNOWN_POSTGRES_PAIR_DEFECTS: dict[str, str] = {}

KNOWN_POSTGRES_FORM_DEFECTS: dict[str, str] = {}

FAIL_CLOSED_FORM_REASONS: dict[str, str] = {
    "try_cast_databricks_fail_closed": "function_unsupported",
    "try_cast_tsql_fail_closed": "function_unsupported",
    "try_cast_duckdb_fail_closed": "function_unsupported",
    "safe_cast_bigquery_fail_closed": "function_unsupported",
    "snowflake_array_agg_ignore_nulls": "unsupported_construct",
}

EXPECTED_FORM_VALUES: dict[str, JsonValue] = {
    "databricks_concat_null": None,
    "databricks_concat_ws_null": "a-b",
    "databricks_contains": True,
    "databricks_date_add_days": {"date": "2024-01-06"},
    "databricks_endswith": True,
    "databricks_greatest_null": 5,
    "databricks_least_null": 2,
    "databricks_listagg_only_null": None,
    "databricks_startswith": True,
    "sapopensql_utcl_current_outside_utc": 1,
    "snowflake_listagg_only_null": "",
    "snowflake_split_part_first": "a",
    "tsql_char_cast_pads": "a  !",
    "tsql_varchar_cast_truncates": "abc!",
}

LIVE_DIVISION_OPERANDS: dict[str, tuple[str, str]] = {
    "decimal_division": ("1.00", "3.00"),
    "wide_decimal_division": ("1.0000", "3.00"),
    "decimal_division_above_one": ("10.00", "3.00"),
    "decimal_division_equal_leading_digits": ("5.50", "5.30"),
    "decimal_division_large_quotient": ("123456789.00", "7.00"),
    "decimal_division_scale_floor": ("50000000000000000.00", "3.00"),
    "decimal_division_tie": ("393217.00", "131072.00"),
    "decimal_division_negative_tie": ("-393217.00", "131072.00"),
    "decimal_division_zero_numerator": ("0.00", "3.00"),
    "integer_over_decimal_division": ("1", "3.00"),
    "decimal_over_integer_division": ("2.00", "3"),
    "decimal_literal_division": ("1.0", "3"),
    "decimal_division_small_quotient": ("0.01", "300.00"),
    "decimal_division_smallest_quotient": ("0.01", "99999999.99"),
    "decimal_division_small_exact_quotient": ("0.0001", "100.00"),
}



class NumericShape(NamedTuple):
    """Declared operand types of one PostgreSQL division and how DuckDB carries its quotient."""

    dividend: tuple[int, int]
    divisor: tuple[int, int]
    result_scale: int
    is_guarded: bool
    fits_hugeint: bool = True


NUMERIC_SHAPES = [
    NumericShape((10, 2), (10, 2), 28, False),
    NumericShape((6, 6), (5, 5), 24, False),
    NumericShape((12, 2), (12, 2), 26, True),
    NumericShape((20, 4), (10, 2), 20, True),
    NumericShape((10, 2), (19, 0), 30, True),
    NumericShape((16, 0), (10, 2), 20, True),
    NumericShape((18, 17), (10, 2), 35, True),
    NumericShape((38, 2), (38, 2), 20, True, fits_hugeint=False),
    NumericShape((30, 10), (30, 10), 20, True, fits_hugeint=False),
]
OPERANDS_PER_SHAPE = 300

type ProbeRecord = ScalarRecord | QueryRecord

SCALAR_RECORDS: dict[str, ScalarRecord] = SNAPSHOT["scalar_probes"]
PROBES: dict[str, ProbeRecord] = {
    key: record
    for key, record in SCALAR_RECORDS.items()
    if record["group"] != "compiled_form"
} | SNAPSHOT["query_probes"]


def _compile_probes(target_dialect: str) -> dict[str, CompiledVector]:
    """Compiles every PostgreSQL probe to one target dialect.

    Args:
        target_dialect: Target dialect name.
    """
    return _evaluate_vectors(
        [
            {
                "id": key,
                "mode": "stmt" if "rows" in record else "expr",
                "source_lang": "postgres",
                "target_dialect": target_dialect,
                "text": record["sql"],
            }
            for key, record in PROBES.items()
        ]
    )


@pytest.fixture(scope="module")
def duckdb_probes() -> dict[str, CompiledVector]:
    """Compiles every PostgreSQL probe to DuckDB."""
    return _compile_probes("duckdb")


@pytest.fixture(scope="module")
def compiled_forms() -> dict[str, dict[str, str]]:
    """Compiles every cross-dialect compiled form to PostgreSQL."""
    return _compile_forms()


@pytest.fixture(scope="module")
def sqlglot_pair_cases() -> dict[str, SqlglotPairCase]:
    """Collects table-free PostgreSQL sqlglot pairs compiled to both targets."""
    return {case.key: case for case in collect_table_free_postgres_pairs()}


@pytest.fixture(scope="module")
def compiled_tpch_queries() -> dict[str, tuple[str, str]]:
    """Compiles TPC-H queries to PostgreSQL and DuckDB."""
    queries = _read_tpc_queries("tpc-h")
    postgres_responses = _evaluate_batch(
        [_statement_payload(query, "duckdb", "postgres") for query in queries]
    )
    duckdb_responses = _evaluate_batch(
        [_statement_payload(query, "duckdb", "duckdb") for query in queries]
    )
    return {
        f"q{number}": (postgres_resp["sql"], duckdb_resp["sql"])
        for number, (postgres_resp, duckdb_resp) in enumerate(
            zip(postgres_responses, duckdb_responses, strict=True), start=1
        )
        if postgres_resp["status"] == "compiled"
        and duckdb_resp["status"] == "compiled"
    }


@pytest.fixture(scope="module")
def duckdb_connection() -> duckdb.DuckDBPyConnection:
    """Provides a UTC DuckDB connection without external access."""
    connection = duckdb.connect(config={"enable_external_access": "false"})
    connection.execute("SET TimeZone = 'UTC'")
    yield connection
    connection.close()


def _encode_duckdb_value(value: DuckValue | dt.time | dt.timedelta | list[object]) -> JsonValue:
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
        ("a::INT = :other", "a::INT = 'parameter'"),
        ('"b:run"', '"b:run"'),
    ],
)
def test_recorder_binds_only_real_parameters(sql: str, expected_sql: str) -> None:
    """Checks that PostgreSQL literals, casts and quoted names keep their colons.

    Args:
        sql: Compiled PostgreSQL SQL.
        expected_sql: SQL with bound values.
    """
    assert _bind_postgres_parameters(sql, {"run": "it's"}) == expected_sql


def test_snapshot_describes_the_engine_and_holds_no_private_text() -> None:
    """Checks engine metadata, UTC session, EXPLAIN controls and snapshot privacy."""
    engine = SNAPSHOT["engine"]
    assert engine["dialect"] == "postgres"
    assert re.fullmatch(r"17\.\d+", engine["version"])
    assert engine["session"] == {
        "server_encoding": "UTF8",
        "standard_conforming_strings": "on",
        "timezone": "UTC",
    }
    assert set(engine["explain_control_errors"]) == set(EXPLAIN_CONTROLS)
    assert engine["explain_control_errors"]["unknown_column"]["sqlstate"] == "42703"
    assert engine["explain_control_errors"]["wrong_argument_type"]["sqlstate"] == "42883"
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
    assert failed == set(KNOWN_POSTGRES_VECTOR_DEFECTS)


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(sorted(VECTOR_RESULTS), KNOWN_POSTGRES_VECTOR_DEFECTS),
)
def test_live_rows_match_vendor_rows(key: str) -> None:
    """Compares live PostgreSQL 17 rows with truth vector rows.

    Args:
        key: Truth vector id.
    """
    result = VECTOR_RESULTS[key]
    assert result["outcome"] != "error", (
        f"{key} errored in PostgreSQL 17: {result['error']}"
    )

    outcome = _classify_rows(result["rows"], VECTORS_BY_ID[key]["expected_rows"])
    assert outcome == result["outcome"]
    assert outcome in {"equal", "equal_values"}, (result["rows"], result["sql"])


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(
        sorted(PROBES.keys() - FAIL_CLOSED_PROBE_REASONS.keys()), KNOWN_POSTGRES_DUCKDB_DEFECTS
    ),
)
def test_duckdb_probe_matches_live_postgres_value(
    key: str,
    duckdb_probes: dict[str, CompiledVector],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB execution of each PostgreSQL probe with live PostgreSQL 17.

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


def _compile_typed_division(shape: NumericShape) -> str:
    """Compiles a PostgreSQL division of two typed columns to DuckDB.

    Args:
        shape: Declared operand types.
    """
    response = _evaluate_vectors(
        [
            {
                "id": "division",
                "mode": "expr",
                "source_lang": "postgres",
                "target_dialect": "duckdb",
                "text": "n / d",
                "column_types": {
                    "n": f"NUMERIC({shape.dividend[0]}, {shape.dividend[1]})",
                    "d": f"NUMERIC({shape.divisor[0]}, {shape.divisor[1]})",
                },
            }
        ]
    )["division"]
    assert response["status"] == "compiled", response
    return response["sql"]


def _random_numeric(random: Random, precision: int, scale: int) -> Decimal:
    """Draws a signed decimal with a uniform digit count and frequent digit-group edges.

    Args:
        random: Seeded generator.
        precision: Declared precision.
        scale: Declared scale.
    """
    digits = random.randint(1, precision)
    unscaled = random.choice(
        [
            random.randrange(1, 10**digits),
            10 ** (digits - 1),
            10**digits - 1,
            random.randrange(1, 10) * 10 ** random.randrange(digits),
        ]
    )
    sign = random.choice((0, 1))
    return Decimal((sign, tuple(map(int, str(unscaled))), -scale))


@pytest.mark.parametrize("key", sorted(LIVE_DIVISION_OPERANDS))
def test_reference_division_matches_live_postgres_value(key: str) -> None:
    """Checks the select_div_scale reference evaluator against live PostgreSQL 17 values.

    Args:
        key: Recorded scalar probe name.
    """
    from reference_evaluators import eval_postgres_numeric_division

    numerator, denominator = LIVE_DIVISION_OPERANDS[key]
    reference = eval_postgres_numeric_division(Decimal(numerator), Decimal(denominator))
    assert _comparable_value({"decimal": str(reference)}) == _comparable_value(
        SCALAR_RECORDS[key]["value"]
    )


@pytest.mark.parametrize("shape", NUMERIC_SHAPES, ids=str)
def test_duckdb_division_matches_reference_or_raises(
    shape: NumericShape, duckdb_connection: duckdb.DuckDBPyConnection
) -> None:
    """Checks that typed divisions return the exact PostgreSQL value or raise, never another value.

    Args:
        shape: Declared operand types and expected result scale.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    from fractions import Fraction

    from reference_evaluators import eval_postgres_numeric_division

    division = _compile_typed_division(shape)
    assert ("CASE WHEN" in division) is shape.is_guarded
    dividend_type = f"DECIMAL({shape.dividend[0]}, {shape.dividend[1]})"
    divisor_type = f"DECIMAL({shape.divisor[0]}, {shape.divisor[1]})"
    query = (
        f"SELECT {division} AS quotient, typeof(quotient)"
        f" FROM (SELECT CAST(? AS {dividend_type}) AS n, CAST(? AS {divisor_type}) AS d)"
    )

    random = Random(17)
    compared = 0
    raised = 0
    for _ in range(OPERANDS_PER_SHAPE):
        dividend = _random_numeric(random, *shape.dividend)
        divisor = _random_numeric(random, *shape.divisor)
        expected = eval_postgres_numeric_division(dividend, divisor)
        exact = Fraction(dividend) / Fraction(divisor) * 10**shape.result_scale
        loses_digits = (
            -expected.as_tuple().exponent > shape.result_scale and exact.denominator > 1
        )
        try:
            value, type_name = duckdb_connection.execute(
                query, [str(dividend), str(divisor)]
            ).fetchone()
        except duckdb.Error:
            assert loses_digits or not shape.fits_hugeint, (dividend, divisor, expected)
            raised += 1
            continue
        assert not loses_digits, (dividend, divisor, value, expected)
        assert type_name == f"DECIMAL(38,{shape.result_scale})"
        assert Fraction(value) == Fraction(expected), (dividend, divisor, value)
        compared += 1
    assert compared >= OPERANDS_PER_SHAPE // 3
    assert (raised > 0) is shape.is_guarded


@pytest.mark.parametrize(
    ("dividend", "divisor", "message"),
    [
        ("0.01", "3000.00", "PostgreSQL keeps more than 20 fractional digits"),
        ("99999999999999999999.00", "0.01", "Overflow in multiplication of INT128"),
    ],
)
def test_duckdb_division_outside_the_result_type_raises(
    dividend: str, divisor: str, message: str, duckdb_connection: duckdb.DuckDBPyConnection
) -> None:
    """Checks that a quotient that DuckDB cannot hold raises instead of rounding.

    Args:
        dividend: NUMERIC(38, 2) value.
        divisor: NUMERIC(38, 2) value.
        message: Expected part of the DuckDB error.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    division = _compile_typed_division(NumericShape((38, 2), (38, 2), 20, True))
    with pytest.raises(duckdb.Error, match=message):
        duckdb_connection.execute(
            f"SELECT {division} FROM (SELECT CAST('{dividend}' AS DECIMAL(38, 2)) AS n,"
            f" CAST('{divisor}' AS DECIMAL(38, 2)) AS d)"
        ).fetchall()


def test_guarded_quotient_works_in_every_duckdb_clause(
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Checks that a guarded quotient can group, sort, filter, and order a window on DuckDB.

    Args:
        duckdb_connection: Shared UTC DuckDB connection.
    """
    source_sql = (
        "WITH t AS (SELECT 1 AS k, CAST(1 AS NUMERIC(20, 4)) AS n UNION ALL SELECT 2,"
        " CAST(2 AS NUMERIC(20, 4)) UNION ALL SELECT 2, CAST(2 AS NUMERIC(20, 4)))"
        " SELECT n / 3 AS share, COUNT(*) AS copies,"
        " SUM(MAX(n)) OVER (ORDER BY n / 3 ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
        " AS running FROM t WHERE n / 3 > 0 GROUP BY n / 3 HAVING n / 3 < 1 ORDER BY n / 3 DESC"
    )
    response = _evaluate_vectors(
        [
            {
                "id": "clauses",
                "mode": "stmt",
                "source_lang": "postgres",
                "target_dialect": "duckdb",
                "text": source_sql,
            }
        ]
    )["clauses"]
    assert response["status"] == "compiled", response
    assert "CASE WHEN" in response["sql"]
    assert duckdb_connection.execute(response["sql"]).fetchall() == [
        (Decimal("0.66666666666666666667"), 2, Decimal(3)),
        (Decimal("0.33333333333333333333"), 1, Decimal(1)),
    ]


@pytest.mark.parametrize(
    ("sql", "type_name"),
    [
        ("CAST(1 AS NUMERIC(10, 2)) / CAST(3 AS DOUBLE PRECISION)", "DOUBLE"),
        ("ROUND(CAST(1 AS NUMERIC(10, 2)) / CAST(3 AS NUMERIC(10, 2)), 4)", "DECIMAL(38,4)"),
        ("CAST(1 AS NUMERIC(10, 2)) / CAST(3 AS NUMERIC(10, 2)) + 1", "DECIMAL(38,28)"),
        ("CAST(1 AS NUMERIC(38, 18)) / CAST(3 AS NUMERIC(38, 18))", "DECIMAL(38,20)"),
        ("7 / 2", "INTEGER"),
    ],
)
def test_duckdb_type_around_postgres_numeric_division(
    sql: str, type_name: str, duckdb_connection: duckdb.DuckDBPyConnection
) -> None:
    """Checks the DuckDB result type of PostgreSQL expressions around numeric division.

    Args:
        sql: PostgreSQL expression text.
        type_name: Expected DuckDB result type.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    response = _evaluate_vectors(
        [
            {
                "id": "type",
                "mode": "expr",
                "source_lang": "postgres",
                "target_dialect": "duckdb",
                "text": sql,
            }
        ]
    )["type"]
    assert response["status"] == "compiled", response
    assert duckdb_connection.execute(f"SELECT typeof({response['sql']})").fetchone() == (
        type_name,
    )


@pytest.mark.parametrize(
    ("sql", "reason_code"),
    [
        ("u / v", "type_unsupported"),
        ("AVG(u)", "type_unsupported"),
        ("(a / b) * (b / a)", "type_unsupported"),
        ("(a / b) / a", "unsupported_construct"),
        ("AVG(a / b)", "unsupported_construct"),
        ("CAST(a / b AS TEXT)", "unsupported_construct"),
        ("a / x", "operator_ambiguous"),
        ("AVG(x)", "operator_ambiguous"),
    ],
)
def test_postgres_numerics_without_a_static_scale_fail_closed(
    sql: str, reason_code: str
) -> None:
    """Checks that no PostgreSQL numeric division or average falls back to DuckDB DOUBLE.

    Args:
        sql: PostgreSQL expression text.
        reason_code: Expected fail-closed reason.
    """
    response = _evaluate_vectors(
        [
            {
                "id": "closed",
                "mode": "expr",
                "source_lang": "postgres",
                "target_dialect": "duckdb",
                "text": sql,
                "column_types": {
                    "a": "NUMERIC(10, 2)",
                    "b": "NUMERIC(10, 2)",
                    "u": "NUMERIC",
                    "v": "NUMERIC",
                },
            }
        ]
    )["closed"]
    assert (response["status"], response["reason_code"]) == ("failed_closed", reason_code)


@pytest.mark.parametrize("key", sorted(FAIL_CLOSED_PROBE_REASONS))
def test_unproven_probe_fails_closed_on_duckdb(
    key: str, duckdb_probes: dict[str, CompiledVector]
) -> None:
    """Checks that a PostgreSQL probe without a proven DuckDB form keeps its closed reason.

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
    """Checks minimum compiled probe counts for DuckDB and PostgreSQL targets.

    Args:
        duckdb_probes: DuckDB batch-eval responses keyed by probe name.
    """
    postgres_probes = _compile_probes("postgres")
    duckdb_count = sum(r["status"] == "compiled" for r in duckdb_probes.values())
    postgres_count = sum(r["status"] == "compiled" for r in postgres_probes.values())
    assert duckdb_count >= MINIMUM_DUCKDB_PROBES
    assert postgres_count >= MINIMUM_POSTGRES_PROBES


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(sorted(EXPECTED_FORM_VALUES), KNOWN_POSTGRES_FORM_DEFECTS),
)
def test_compiled_form_returns_expected_source_value(key: str) -> None:
    """Checks cross-dialect forms executed live in PostgreSQL 17.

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
def test_fail_closed_forms_stay_closed_on_postgres(
    key: str, compiled_forms: dict[str, dict[str, str]]
) -> None:
    """Checks TRY_CAST and unsupported forms fail closed cleanly on PostgreSQL.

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


def test_sqlglot_pairs_cover_table_free_postgres_corpus() -> None:
    """Checks that the recorded run covered the table-free sqlglot pairs."""
    assert len(SQLGLOT_PAIR_RESULTS) >= MINIMUM_SQLGLOT_PAIRS


@pytest.mark.parametrize(
    "key",
    _known_defect_parameters(sorted(SQLGLOT_PAIR_RESULTS), KNOWN_POSTGRES_PAIR_DEFECTS),
)
def test_sqlglot_pair_duckdb_matches_live_postgres_value(
    key: str,
    sqlglot_pair_cases: dict[str, SqlglotPairCase],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB execution of a table-free sqlglot pair with live PostgreSQL 17.

    Args:
        key: Pair digest key.
        sqlglot_pair_cases: Table-free sqlglot pairs compiled to PostgreSQL and DuckDB.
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


def test_tpch_rows_cover_compiled_postgres_queries(
    compiled_tpch_queries: dict[str, tuple[str, str]],
) -> None:
    """Checks that all compiled TPC-H queries ran live in PostgreSQL 17.

    Args:
        compiled_tpch_queries: PostgreSQL and DuckDB SQL pairs keyed by query id.
    """
    assert len(TPCH_ROW_RESULTS) >= MINIMUM_TPCH_QUERIES
    assert set(TPCH_ROW_RESULTS) == set(compiled_tpch_queries)
    for key, record in TPCH_ROW_RESULTS.items():
        assert "error" not in record, (key, record.get("error"))
        assert len(record["rows"]) >= 1, key


@pytest.mark.parametrize("key", sorted(TPCH_ROW_RESULTS))
def test_tpch_duckdb_rows_match_live_postgres_rows(
    key: str,
    compiled_tpch_queries: dict[str, tuple[str, str]],
    duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    """Compares DuckDB TPC-H micro-seed rows with live PostgreSQL 17 rows.

    Args:
        key: TPC-H query key such as q2.
        compiled_tpch_queries: PostgreSQL and DuckDB SQL pairs keyed by query id.
        duckdb_connection: Shared UTC DuckDB connection.
    """
    record = TPCH_ROW_RESULTS[key]
    _, duckdb_sql = compiled_tpch_queries[key]

    duckdb_rows = _run_duckdb_on(
        duckdb_connection, prepend_seed_ctes(duckdb_sql, TPCH_MICRO_SEED_CTES)
    )
    assert duckdb_rows is not None, key
    assert _comparable_rows(duckdb_rows) == _comparable_rows(record["rows"])
