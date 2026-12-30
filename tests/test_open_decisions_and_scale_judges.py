"""Differential tests for E4 defects, decimal scale preservation, text case collation, and DATETIMEOFFSET."""

from __future__ import annotations

import datetime as dt
import json
import subprocess
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
from test_atl_and_cabi_judges import CabiJsonClient, CliBatchClient

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
SHARED_LIB_PATH = REPO_ROOT / "build" / "libbloodglot.so"


@pytest.fixture(scope="module")
def cli_client() -> CliBatchClient:
    """Starts a persistent batch-eval subprocess for this test module."""
    if not BINARY_PATH.exists():
        subprocess.run(["just", "cli"], cwd=REPO_ROOT, check=True)

    client = CliBatchClient(BINARY_PATH)
    yield client
    client.close()


@pytest.fixture(scope="module")
def cabi_client() -> CabiJsonClient:
    """Loads libbloodglot.so for C ABI parity verification."""
    if not SHARED_LIB_PATH.exists():
        subprocess.run(["just", "cabi"], cwd=REPO_ROOT, check=True)

    client = CabiJsonClient(SHARED_LIB_PATH)
    yield client
    client.close()


@pytest.mark.parametrize(
    ("source_lang", "expression", "expected_value"),
    [
        ("mysql", "1 OR 0", True),
        ("mysql", "0 OR 0", False),
        ("mysql", "1 AND 2", True),
        ("mysql", "1 AND 0", False),
        ("mysql", "NOT 1", False),
        ("mysql", "NOT 0", True),
        ("mysql", "CASE WHEN 1 THEN 1 ELSE 0 END", 1),
        ("mysql", "CASE WHEN 0 THEN 1 ELSE 0 END", 0),
        ("sqlite", "CASE WHEN 2 THEN 'y' ELSE 'n' END", "y"),
        ("sqlite", "NOT 0", True),
    ],
)
def test_mysql_and_sqlite_numeric_conditions_execute_in_duckdb(
    cli_client: CliBatchClient,
    source_lang: str,
    expression: str,
    expected_value: object,
) -> None:
    """Verifies coerced MySQL and SQLite numeric conditions execute accurately in DuckDB.

    Args:
        cli_client: Persistent batch-eval client.
        source_lang: Source dialect name.
        expression: Source SQL expression.
        expected_value: Expected DuckDB scalar value.
    """
    response = cli_client.evaluate(
        {
            "id": f"num_cond_{source_lang}",
            "mode": "expr",
            "source_lang": source_lang,
            "target_dialect": "duckdb",
            "text": expression,
        }
    )
    assert response["status"] == "compiled", response
    assert "<> 0" in response["sql"]

    with duckdb.connect() as connection:
        [(actual_value,)] = connection.execute(f"SELECT {response['sql']}").fetchall()
    assert actual_value == expected_value


def test_mysql_pipes_and_sqlite_where_having_conditions(
    cli_client: CliBatchClient,
) -> None:
    """Verifies untyped column and aggregate conditions compile for Databricks and DuckDB.

    Args:
        cli_client: Persistent batch-eval client.
    """
    pipes_databricks = cli_client.evaluate(
        {
            "id": "mysql_pipes_dbx",
            "mode": "expr",
            "source_lang": "mysql",
            "target_dialect": "databricks",
            "text": "IF(q || r, 'p', 'n')",
        }
    )
    assert pipes_databricks["status"] == "compiled", pipes_databricks
    assert "CAST(q AS BOOLEAN)" in pipes_databricks["sql"]
    assert "CAST(r AS BOOLEAN)" in pipes_databricks["sql"]

    where_response = cli_client.evaluate(
        {
            "id": "sqlite_where_num",
            "mode": "stmt",
            "source_lang": "sqlite",
            "target_dialect": "duckdb",
            "text": "SELECT id FROM items WHERE flag",
            "column_types": {"flag": "INTEGER"},
        }
    )
    assert where_response["status"] == "compiled", where_response
    assert "WHERE flag <> 0" in where_response["sql"]

    with duckdb.connect() as connection:
        connection.execute("CREATE TABLE items (id INTEGER, flag INTEGER)")
        connection.execute("INSERT INTO items VALUES (1, 0), (2, 1), (3, -2), (4, NULL)")
        rows = connection.execute(f"{where_response['sql']} ORDER BY id").fetchall()
    assert rows == [(2,), (3,)]


def test_atl_dotted_date_literals_and_dynamic_values_execute_in_duckdb(
    cli_client: CliBatchClient,
) -> None:
    """Verifies ATL dotted date literals and dynamic text columns normalize in DuckDB.

    Args:
        cli_client: Persistent batch-eval client.
    """
    literal_response = cli_client.evaluate(
        {
            "id": "atl_dotted_lit",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "cast('2024.01.01 13:45:00', 'datetime')",
        }
    )
    assert literal_response["status"] == "compiled", literal_response
    assert literal_response["sql"] == "CAST('2024-01-01 13:45:00' AS TIMESTAMP)"

    dynamic_duckdb = cli_client.evaluate(
        {
            "id": "atl_dotted_dyn_duck",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "cast(raw_dt, 'datetime')",
        }
    )
    assert dynamic_duckdb["status"] == "compiled", dynamic_duckdb
    assert "REGEXP_REPLACE" in dynamic_duckdb["sql"]
    assert r"\1-\2-\3" in dynamic_duckdb["sql"]

    dynamic_databricks = cli_client.evaluate(
        {
            "id": "atl_dotted_dyn_dbx",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "databricks",
            "text": "cast(raw_dt, 'datetime')",
        }
    )
    assert dynamic_databricks["status"] == "compiled", dynamic_databricks
    assert "$1-$2-$3" in dynamic_databricks["sql"]

    to_date_response = cli_client.evaluate(
        {
            "id": "atl_to_date_dotted",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "to_date(raw_dt, 'YYYY.MM.DD')",
        }
    )
    assert to_date_response["status"] == "compiled", to_date_response

    with duckdb.connect() as connection:
        connection.execute("CREATE TABLE t (row_id INTEGER, raw_dt VARCHAR)")
        connection.execute(
            "INSERT INTO t VALUES (0, '2024.01.01'), (1, '2024.01.01 13:45:00'), (2, '2024-06-15'), (3, NULL)"
        )
        timestamps = [
            row[0]
            for row in connection.execute(
                f"SELECT {dynamic_duckdb['sql']} FROM t ORDER BY row_id"
            ).fetchall()
        ]
        dates = [
            row[0]
            for row in connection.execute(
                f"SELECT {to_date_response['sql']} FROM t ORDER BY row_id"
            ).fetchall()
        ]

    assert timestamps == [
        dt.datetime.fromisoformat("2024-01-01T00:00:00"),
        dt.datetime.fromisoformat("2024-01-01T13:45:00"),
        dt.datetime.fromisoformat("2024-06-15T00:00:00"),
        None,
    ]
    assert dates == [
        dt.date(2024, 1, 1),
        dt.date(2024, 1, 1),
        dt.date(2024, 6, 15),
        None,
    ]


def test_double_cast_tie_rounding_uses_bround_or_fails_closed(
    cli_client: CliBatchClient,
) -> None:
    """Verifies Postgres and DuckDB DOUBLE integer casts emit BROUND on Spark family and fail closed elsewhere.

    Args:
        cli_client: Persistent batch-eval client.
    """
    for source_lang in ("postgres", "duckdb"):
        for target_dialect in ("databricks", "spark"):
            float_response = cli_client.evaluate(
                {
                    "id": f"tie_{source_lang}_{target_dialect}",
                    "mode": "expr",
                    "source_lang": source_lang,
                    "target_dialect": target_dialect,
                    "text": "CAST(CAST(2.5 AS DOUBLE) AS INT)"
                    if source_lang == "duckdb"
                    else "CAST(CAST(2.5 AS DOUBLE PRECISION) AS INT)",
                }
            )
            assert float_response["status"] == "compiled", float_response
            assert "BROUND(" in float_response["sql"]

            decimal_response = cli_client.evaluate(
                {
                    "id": f"dec_{source_lang}_{target_dialect}",
                    "mode": "expr",
                    "source_lang": source_lang,
                    "target_dialect": target_dialect,
                    "text": "CAST(2.5 AS INT)",
                }
            )
            assert decimal_response["status"] == "compiled", decimal_response
            assert "ROUND(2.5, 0)" in decimal_response["sql"]
            assert "BROUND(" not in decimal_response["sql"]

    for target_dialect in (
        "tsql",
        "mysql",
        "hive",
        "clickhouse",
        "sqlite",
        "netezza",
        "sapopensql",
        "teradata",
        "db2",
        "redshift",
    ):
        failed = cli_client.evaluate(
            {
                "id": f"tie_fail_{target_dialect}",
                "mode": "expr",
                "source_lang": "postgres",
                "target_dialect": target_dialect,
                "allow_unverified_target": True,
                "text": "CAST(CAST(2.5 AS DOUBLE PRECISION) AS INT)",
            }
        )
        assert failed["status"] == "failed_closed", (target_dialect, failed)
        assert failed["reason_code"] == "unsupported_construct"


@pytest.mark.parametrize("source_lang", ["databricks", "spark", "mysql", "hive"])
def test_infix_div_parses_and_executes_in_duckdb(
    cli_client: CliBatchClient, source_lang: str
) -> None:
    """Verifies infix DIV parses on Databricks, Spark, MySQL, and Hive and executes in DuckDB.

    Args:
        cli_client: Persistent batch-eval client.
        source_lang: Source dialect name.
    """
    response = cli_client.evaluate(
        {
            "id": f"div_{source_lang}",
            "mode": "expr",
            "source_lang": source_lang,
            "target_dialect": "duckdb",
            "text": "7 DIV 2",
        }
    )
    assert response["status"] == "compiled", response
    assert response["sql"] == "7 // 2"

    with duckdb.connect() as connection:
        [(value,)] = connection.execute(f"SELECT {response['sql']}").fetchall()
    assert value == 3


def test_decimal_scale_preservation_for_avg_and_division(
    cli_client: CliBatchClient,
) -> None:
    """Verifies Catalyst and warehouse decimal scales match expected values and types in DuckDB.

    Args:
        cli_client: Persistent batch-eval client.
    """
    cases = [
        (
            "databricks",
            "expr",
            "CAST(1 AS DECIMAL(10, 2)) / CAST(3 AS DECIMAL(10, 2))",
            {},
            "DECIMAL(23,13)",
            Decimal("0.3333333333333"),
        ),
        (
            "databricks",
            "expr",
            "CAST(1 AS DECIMAL(20, 4)) / CAST(3 AS DECIMAL(10, 2))",
            {},
            "DECIMAL(33,15)",
            Decimal("0.333333333333333"),
        ),
        (
            "databricks",
            "stmt",
            "WITH t AS (SELECT CAST(1 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(1 AS DECIMAL(10, 2)) UNION ALL SELECT CAST(2 AS DECIMAL(10, 2))) SELECT AVG(v) AS m FROM t",
            {},
            "DECIMAL(14,6)",
            Decimal("1.333333"),
        ),
        (
            "mysql",
            "stmt",
            "SELECT AVG(q) FROM mysql_nums",
            {"q": "INTEGER"},
            "DECIMAL(38,4)",
            Decimal("1.6667"),
        ),
    ]

    with duckdb.connect() as connection:
        connection.execute("CREATE TABLE mysql_nums (q INTEGER)")
        connection.execute("INSERT INTO mysql_nums VALUES (1), (2), (2)")
        for index, (
            source_lang,
            mode,
            text,
            column_types,
            expected_type,
            expected_value,
        ) in enumerate(cases):
            response = cli_client.evaluate(
                {
                    "id": f"dec_scale_{index}",
                    "mode": mode,
                    "source_lang": source_lang,
                    "target_dialect": "duckdb",
                    "text": text,
                    "column_types": column_types,
                }
            )
            assert response["status"] == "compiled", response
            query = response["sql"] if mode == "stmt" else f"SELECT {response['sql']}"
            [(actual_value,)] = connection.execute(query).fetchall()
            [(actual_type,)] = connection.execute(
                f"SELECT typeof(({query}))"
            ).fetchall()
            assert actual_type == expected_type
            assert actual_value == expected_value


def test_text_collation_warning_strict_mode_cli_and_cabi(
    cli_client: CliBatchClient, cabi_client: CabiJsonClient
) -> None:
    """Verifies text case collation warnings, strict_collation fail-closed mode, CLI flag, and C ABI parity.

    Args:
        cli_client: Persistent batch-eval client.
        cabi_client: Direct ctypes C ABI client.
    """
    warn_request: dict[str, object] = {
        "id": "collation_warn",
        "mode": "stmt",
        "source_lang": "tsql",
        "target_dialect": "duckdb",
        "text": "SELECT id FROM users WHERE name = 'Alice'",
    }
    cli_warn = cli_client.evaluate(warn_request)
    cabi_warn = cabi_client.evaluate(warn_request)
    assert cli_warn == cabi_warn
    assert cli_warn["status"] == "compiled"
    assert cli_warn["reason_code"] == ""
    assert "LOWER(" not in cli_warn["sql"]
    assert len(cli_warn["diagnostics"]) == 1
    assert cli_warn["diagnostics"][0]["severity"] == "warning"

    strict_request: dict[str, object] = {
        **warn_request,
        "id": "collation_strict",
        "strict_collation": True,
    }
    cli_strict = cli_client.evaluate(strict_request)
    cabi_strict = cabi_client.evaluate(strict_request)
    assert cli_strict == cabi_strict
    assert cli_strict["status"] == "failed_closed"
    assert cli_strict["reason_code"] == "unsupported_construct"
    assert cli_strict["diagnostics"][0]["severity"] == "error"

    cli_process = subprocess.run(
        [
            str(BINARY_PATH),
            "transpile",
            "--from",
            "mysql",
            "--to",
            "databricks",
            "--strict-collation",
            "SELECT id FROM users WHERE code BETWEEN 'a' AND 'z'",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_process.returncode == 1
    assert "unsupported_construct" in cli_process.stdout

    lineage_process = subprocess.run(
        [
            str(BINARY_PATH),
            "lineage",
            "--from",
            "tsql",
            "--to",
            "snowflake",
            "SELECT CASE status WHEN 'OPEN' THEN 1 ELSE 0 END FROM orders",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    lineage_payload = json.loads(lineage_process.stdout)
    assert lineage_payload["status"] == "compiled"
    assert lineage_payload["diagnostics"][0]["severity"] == "warning"


def test_tsql_datetimeoffset_lowering_and_extraction_fail_closed(
    cli_client: CliBatchClient,
) -> None:
    """Verifies T-SQL DATETIMEOFFSET type lowering and fail-closed local-clock extraction outside Snowflake.

    Args:
        cli_client: Persistent batch-eval client.
    """
    cast_expectations = [
        ("duckdb", "TIMESTAMPTZ"),
        ("postgres", "TIMESTAMPTZ"),
        ("databricks", "TIMESTAMP"),
        ("spark", "TIMESTAMP"),
        ("snowflake", "TIMESTAMP_TZ"),
    ]
    for target_dialect, expected_type in cast_expectations:
        cast_response = cli_client.evaluate(
            {
                "id": f"dto_cast_{target_dialect}",
                "mode": "expr",
                "source_lang": "tsql",
                "target_dialect": target_dialect,
                **(
                    {"allow_unverified_target": True}
                    if target_dialect not in {"databricks", "duckdb", "spark", "snowflake"}
                    else {}
                ),
                "text": "CAST('2024-06-15 09:30:00 +05:30' AS DATETIMEOFFSET)",
            }
        )
        assert cast_response["status"] == "compiled", (target_dialect, cast_response)
        assert expected_type in cast_response["sql"]

    extraction_queries = [
        "SELECT DATEPART(hour, ts) FROM events",
        "SELECT DATEPART(day, ts) FROM events",
        "SELECT DATEPART(tzoffset, ts) FROM events",
        "SELECT EXTRACT(MONTH FROM ts) FROM events",
        "SELECT YEAR(ts) FROM events",
        "SELECT MONTH(ts) FROM events",
        "SELECT DAY(ts) FROM events",
        "SELECT DATENAME(hour, ts) FROM events",
    ]
    for target_dialect in ("duckdb", "databricks", "spark", "postgres", "bigquery"):
        for query in extraction_queries:
            failed = cli_client.evaluate(
                {
                    "id": f"dto_fail_{target_dialect}",
                    "mode": "stmt",
                    "source_lang": "tsql",
                    "target_dialect": target_dialect,
                    **(
                        {"allow_unverified_target": True}
                        if target_dialect
                        not in {"databricks", "duckdb", "spark", "snowflake"}
                        else {}
                    ),
                    "text": query,
                    "column_types": {"ts": "DATETIMEOFFSET"},
                }
            )
            assert failed["status"] == "failed_closed", (target_dialect, query, failed)
            assert failed["reason_code"] == "unsupported_construct", (
                target_dialect,
                query,
                failed,
            )

    snowflake_ok = cli_client.evaluate(
        {
            "id": "dto_snowflake_ok",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "snowflake",
            "text": "SELECT DATEPART(hour, ts), YEAR(ts), MONTH(ts), DAY(ts) FROM events",
            "column_types": {"ts": "DATETIMEOFFSET"},
        }
    )
    assert snowflake_ok["status"] == "compiled", snowflake_ok


def test_fixed_scale_division_and_avg_preserve_exact_digits_on_duckdb(
    cli_client: CliBatchClient,
) -> None:
    """Verifies exact HUGEINT fixed-scale division and AVG past 53-bit DOUBLE on DuckDB.

    Args:
        cli_client: Persistent batch-eval client.
    """
    cases = [
        (
            "trino",
            "expr",
            "CAST(99999999.99 AS DECIMAL(10, 2)) / CAST(0.07 AS DECIMAL(10, 2))",
            {},
            "DECIMAL(23,13)",
            Decimal("1428571428.4285714285714"),
        ),
        (
            "databricks",
            "expr",
            "CAST(99999999.99 AS DECIMAL(10, 2)) / CAST(0.07 AS DECIMAL(10, 2))",
            {},
            "DECIMAL(23,13)",
            Decimal("1428571428.4285714285714"),
        ),
        (
            "trino",
            "expr",
            "CAST(1 AS DECIMAL(10, 2)) / 3",
            {},
            "DECIMAL(21,13)",
            Decimal("0.3333333333333"),
        ),
        (
            "trino",
            "expr",
            "1 / CAST(3 AS DECIMAL(10, 2))",
            {},
            "DECIMAL(23,11)",
            Decimal("0.33333333333"),
        ),
        (
            "databricks",
            "expr",
            "CAST(-1 AS DECIMAL(10, 2)) / CAST(16384 AS DECIMAL(10, 2))",
            {},
            "DECIMAL(23,13)",
            Decimal("-0.0000610351563"),
        ),
        (
            "snowflake",
            "expr",
            "9007199254740993 / 3",
            {},
            "DECIMAL(38,6)",
            Decimal("3002399751580331.000000"),
        ),
        (
            "snowflake",
            "expr",
            "-1 / 2000000",
            {},
            "DECIMAL(38,6)",
            Decimal("-0.000001"),
        ),
        (
            "bigquery",
            "expr",
            "CAST(99999999.99 AS NUMERIC) / CAST(0.07 AS NUMERIC)",
            {},
            "DECIMAL(38,9)",
            Decimal("1428571428.428571429"),
        ),
        (
            "databricks",
            "stmt",
            "WITH t AS (SELECT CAST(9999999999999999.01 AS DECIMAL(18, 2)) AS v) SELECT AVG(v) FROM t",
            {},
            "DECIMAL(22,6)",
            Decimal("9999999999999999.010000"),
        ),
        (
            "trino",
            "stmt",
            "WITH t AS (SELECT CAST(1 AS DECIMAL(10, 2)) AS v UNION ALL SELECT CAST(1 AS DECIMAL(10, 2)) UNION ALL SELECT CAST(2 AS DECIMAL(10, 2))) SELECT AVG(v) FROM t",
            {},
            "DECIMAL(10,2)",
            Decimal("1.33"),
        ),
        (
            "snowflake",
            "stmt",
            "WITH t AS (SELECT CAST(9007199254740993 AS BIGINT) AS v UNION ALL SELECT CAST(9007199254740993 AS BIGINT) UNION ALL SELECT CAST(9007199254740994 AS BIGINT)) SELECT AVG(v) FROM t",
            {},
            "DECIMAL(38,6)",
            Decimal("9007199254740993.333333"),
        ),
        (
            "bigquery",
            "stmt",
            "WITH t AS (SELECT CAST(0.000000001 AS NUMERIC) AS v UNION ALL SELECT CAST(0.000000002 AS NUMERIC)) SELECT AVG(v) FROM t",
            {},
            "DECIMAL(38,9)",
            Decimal("0.000000002"),
        ),
    ]
    with duckdb.connect() as connection:
        for index, (source_lang, mode, text, column_types, expected_type, expected_value) in enumerate(cases):
            response = cli_client.evaluate(
                {
                    "id": f"exact_fixed_{index}",
                    "mode": mode,
                    "source_lang": source_lang,
                    "target_dialect": "duckdb",
                    "text": text,
                    "column_types": column_types,
                }
            )
            assert response["status"] == "compiled", (source_lang, text, response)
            query = response["sql"] if mode == "stmt" else f"SELECT {response['sql']}"
            [(actual_value,)] = connection.execute(query).fetchall()
            [(actual_type,)] = connection.execute(f"SELECT typeof(({query}))").fetchall()
            assert actual_type == expected_type, (source_lang, text, actual_type)
            assert actual_value == expected_value, (source_lang, text, actual_value)

        div_zero = cli_client.evaluate(
            {
                "id": "exact_fixed_zero",
                "mode": "expr",
                "source_lang": "databricks",
                "target_dialect": "duckdb",
                "text": "CAST(1 AS DECIMAL(10, 2)) / CAST(0 AS DECIMAL(10, 2))",
            }
        )
        assert div_zero["status"] == "compiled", div_zero
        with pytest.raises(duckdb.Error, match="Division by zero"):
            connection.execute(f"SELECT {div_zero['sql']}").fetchall()


def test_cross_dialect_decimal_division_and_avg_fail_closed_boundaries(
    cli_client: CliBatchClient,
) -> None:
    """Verifies fail-closed boundaries across Postgres, Trino, DuckDB, and expression frontends.

    Args:
        cli_client: Persistent batch-eval client.
    """
    typed = {
        "a": "DECIMAL(10, 2)",
        "b": "DECIMAL(10, 2)",
        "k": "INT",
        "g": "BIGINT",
        "f": "DOUBLE PRECISION",
        "d": "DATE",
        "m": "MONEY",
    }
    for target in ("snowflake", "databricks", "spark", "bigquery", "trino"):
        for expr, expected_reason in (
            ("a / b", "unsupported_construct"),
            ("a / k", "unsupported_construct"),
            ("SUM(g) / 3", "unsupported_construct"),
            ("EXTRACT(YEAR FROM d) / 5", "unsupported_construct"),
            ("AVG(a)", "unsupported_construct"),
            ("AVG(k)", "unsupported_construct"),
            ("a / x", "operator_ambiguous"),
            ("AVG(x)", "operator_ambiguous"),
            ("m / 2", "type_unsupported"),
            ("AVG(m)", "type_unsupported"),
        ):
            resp = cli_client.evaluate(
                {
                    "id": f"pg_{target}_{expr}",
                    "mode": "stmt",
                    "source_lang": "postgres",
                    "target_dialect": target,
                    "text": f"SELECT {expr} FROM t",
                    "column_types": typed,
                }
            )
            assert (resp["status"], resp["reason_code"]) == ("failed_closed", expected_reason), (
                target,
                expr,
                resp,
            )

        float_ok = cli_client.evaluate(
            {
                "id": f"pg_float_{target}",
                "mode": "stmt",
                "source_lang": "postgres",
                "target_dialect": target,
                "text": "SELECT a / f, AVG(f) FROM t",
                "column_types": typed,
            }
        )
        assert float_ok["status"] == "compiled", (target, float_ok)

    for source_lang, expr, target, expected_reason in (
        ("databricks", "SELECT a / x FROM t", "duckdb", "operator_ambiguous"),
        ("trino", "SELECT AVG(x) FROM t", "duckdb", "operator_ambiguous"),
        ("databricks", "CREATE TABLE s (a DECIMAL(10, 2) CHECK (a / 3 > 1))", "duckdb", "unsupported_construct"),
        ("bigquery", "SELECT CAST(a AS DECIMAL(20, 12)) / b FROM t", "duckdb", "type_unsupported"),
        ("bigquery", "SELECT AVG(CAST(a AS DECIMAL(20, 12))) FROM t", "trino", "type_unsupported"),
        ("ssis", "(DT_NUMERIC, 10, 2)a / 3", "duckdb", "unsupported_construct"),
        ("ssis", "(DT_NUMERIC, 10, 2)a / 3", "trino", "unsupported_construct"),
        ("informatica", "TO_DECIMAL(a, 2) / 3", "duckdb", "unsupported_construct"),
        ("informatica", "TO_DECIMAL(a, 2) / 3", "trino", "unsupported_construct"),
        ("atl", "cast(a, 'decimal(10, 2)') / 3", "duckdb", "unsupported_construct"),
        ("atl", "cast(a, 'decimal(10, 2)') / 3", "trino", "unsupported_construct"),
        ("abap", "DATA lv_p TYPE p LENGTH 8 DECIMALS 2. lv_p = 10. RESULT = lv_p / 3.", "duckdb", "unsupported_construct"),
        ("abap", "DATA lv_p TYPE p LENGTH 8 DECIMALS 2. lv_p = 10. RESULT = lv_p / 3.", "trino", "unsupported_construct"),
    ):
        mode = "stmt" if expr.startswith(("SELECT", "CREATE")) else "expr"
        resp = cli_client.evaluate(
            {
                "id": f"closed_{source_lang}_{target}",
                "mode": mode,
                "source_lang": source_lang,
                "target_dialect": target,
                "text": expr,
                "column_types": {"a": "DECIMAL(10, 2)", "b": "DECIMAL(10, 2)"},
            }
        )
        assert (resp["status"], resp["reason_code"]) == ("failed_closed", expected_reason), (
            source_lang,
            target,
            expr,
            resp,
        )
