"""Judges for grouping sets, GROUPING, STDDEV_SAMP, 2-arg DATE_ADD/DATE_SUB, and bounded char casts."""

from __future__ import annotations

import datetime as dt
import math
import statistics

import duckdb
import pytest
import sqlglot
from conftest import compile_sql
from sqlglot import exp
from sqlglot_lineage import trace_inputs
from test_external_judges import (
    BatchEvaluatorClient,
    _assert_same_meaning,
    _sqlglot_physical_tables,
)

GROUPING_TARGETS = ("databricks", "spark", "snowflake", "postgres", "tsql", "trino")
GROUPING_QUERIES = (
    "SELECT region, category, SUM(amount) AS total FROM sales GROUP BY ROLLUP(region, category)",
    "SELECT region, category, SUM(amount) AS total FROM sales GROUP BY CUBE(region, category)",
    "SELECT region, category, SUM(amount) AS total FROM sales GROUP BY GROUPING SETS ((region, category), (region), ())",
    "SELECT region, category, channel, SUM(amount) AS total FROM sales GROUP BY region, ROLLUP(category, channel)",
    "SELECT region, category, channel, SUM(amount) AS total FROM sales GROUP BY ROLLUP(region, (category, channel))",
    "SELECT SUM(amount) AS total FROM sales GROUP BY ()",
)
SALES_ROWS = [
    ("east", "books", "web", 10.0),
    ("east", "books", "store", 20.0),
    ("east", "games", "web", 30.0),
    ("east", None, "web", 40.0),
    ("west", "books", "store", 50.0),
    (None, "books", "web", 60.0),
]
SALES_SCHEMA = {"sales": ["region", "category", "channel", "amount"]}


def _sales_connection() -> duckdb.DuckDBPyConnection:
    """Creates an in-memory DuckDB table populated with nullable grouping rows."""
    connection = duckdb.connect()
    connection.execute(
        "CREATE TABLE sales (region VARCHAR, category VARCHAR, channel VARCHAR, amount DOUBLE)"
    )
    connection.executemany("INSERT INTO sales VALUES (?, ?, ?, ?)", SALES_ROWS)

    return connection


def _sorted_rows(rows: list[tuple[object, ...]]) -> list[tuple[object, ...]]:
    """Sorts DuckDB result rows deterministically when columns contain NULL values.

    Args:
        rows: Result tuples returned by DuckDB.
    """
    return sorted(
        rows,
        key=lambda row: tuple((value is None, str(value)) for value in row),
    )


@pytest.mark.parametrize("query", GROUPING_QUERIES)
@pytest.mark.parametrize("target", GROUPING_TARGETS)
def test_grouping_sets_transpile_and_match_sqlglot_and_duckdb(
    evaluator: BatchEvaluatorClient,
    query: str,
    target: str,
) -> None:
    """Verifies ROLLUP, CUBE, GROUPING SETS, composite sets, and empty set across targets.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        query: Source DuckDB grouping query.
        target: Target SQL dialect.
    """
    response = compile_sql(evaluator, "duckdb", target, query, schemas=SALES_SCHEMA)
    assert response["status"] == "compiled", response

    emitted_sql = response["sql"]
    parsed_target = sqlglot.parse_one(emitted_sql, read=target)
    assert not isinstance(parsed_target, exp.Command)
    assert response["physical_tables"] == _sqlglot_physical_tables(query, "duckdb")

    expected_lineage = trace_inputs(query, SALES_SCHEMA, "duckdb")
    for output, (expected_name, expected_inputs) in zip(
        response["outputs"], expected_lineage, strict=True
    ):
        assert output["name"] == expected_name
        assert expected_inputs is None or set(output["inputs"]) == expected_inputs

    roundtrip = compile_sql(evaluator, target, "duckdb", emitted_sql)
    assert roundtrip["status"] == "compiled", roundtrip
    connection = _sales_connection()
    expected_rows = _sorted_rows(connection.execute(query).fetchall())
    actual_rows = _sorted_rows(connection.execute(roundtrip["sql"]).fetchall())
    connection.close()
    assert actual_rows == expected_rows


def test_grouping_distinguishes_data_null_from_super_aggregate_null(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies GROUPING(col) returns 0 for data NULL rows and 1 for subtotal rows in DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    query = (
        "SELECT region, category, "
        "GROUPING(region) AS grouping_region, "
        "GROUPING(category) AS grouping_category, "
        "GROUPING(region) + GROUPING(category) AS hierarchy_level, "
        "SUM(amount) AS total "
        "FROM sales "
        "GROUP BY ROLLUP(region, category)"
    )

    for target in ("databricks", "spark", "snowflake", "tsql", "postgres"):
        response = compile_sql(evaluator, "duckdb", target, query, schemas=SALES_SCHEMA)
        assert response["status"] == "compiled", response
        parsed = sqlglot.parse_one(response["sql"], read=target)
        assert not isinstance(parsed, exp.Command)
        assert set(response["row_columns"]) == {"region", "category"}

        expected_lineage = trace_inputs(query, SALES_SCHEMA, "duckdb")
        for output, (expected_name, expected_inputs) in zip(
            response["outputs"], expected_lineage, strict=True
        ):
            assert output["name"] == expected_name
            assert expected_inputs is None or set(output["inputs"]) == expected_inputs

    back_to_duckdb = compile_sql(
        evaluator,
        "databricks",
        "duckdb",
        compile_sql(evaluator, "duckdb", "databricks", query)["sql"],
    )
    assert back_to_duckdb["status"] == "compiled"

    connection = _sales_connection()
    rows = connection.execute(back_to_duckdb["sql"]).fetchall()
    connection.close()

    data_null_category = [
        row for row in rows if row[0] == "east" and row[1] is None and row[3] == 0
    ]
    subtotal_east = [
        row for row in rows if row[0] == "east" and row[1] is None and row[3] == 1
    ]
    data_null_region = [
        row for row in rows if row[0] is None and row[1] == "books" and row[2] == 0
    ]
    grand_total = [
        row for row in rows if row[0] is None and row[1] is None and row[2] == 1 and row[3] == 1
    ]

    assert data_null_category == [("east", None, 0, 0, 0, 40.0)]
    assert subtotal_east == [("east", None, 0, 1, 1, 100.0)]
    assert data_null_region == [(None, "books", 0, 0, 0, 60.0)]
    assert grand_total == [(None, None, 1, 1, 2, 210.0)]


def test_grouping_and_grouping_sets_fail_closed_where_unsupported(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies unsupported targets and multi-argument GROUPING fail closed across dialects.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    multi_arg = compile_sql(
        evaluator,
        "duckdb",
        "databricks",
        "SELECT GROUPING(region, category) FROM sales GROUP BY ROLLUP(region, category)",
    )
    assert multi_arg["status"] == "failed_closed"
    assert multi_arg["reason_code"] == "arity_invalid"

    for target in ("sqlite", "sapopensql"):
        rollup_resp = compile_sql(
            evaluator,
            "duckdb",
            target,
            "SELECT region, SUM(amount) FROM sales GROUP BY ROLLUP(region)",
        )
        assert rollup_resp["status"] == "failed_closed"
        assert rollup_resp["reason_code"] == "unsupported_construct"

        grouping_resp = compile_sql(
            evaluator,
            "duckdb",
            target,
            "SELECT GROUPING(region) FROM sales GROUP BY region",
        )
        assert grouping_resp["status"] == "failed_closed"
        assert grouping_resp["reason_code"] == "function_unsupported"


def test_stddev_samp_matches_python_reference_for_single_and_multi_row_groups(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies STDDEV_SAMP single-row NULL and multi-row value agreement in DuckDB and T-SQL.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    duckdb_to_tsql = compile_sql(
        evaluator,
        "duckdb",
        "tsql",
        "SELECT grp, STDDEV_SAMP(val) AS sample_sd FROM measurements GROUP BY grp",
    )
    assert duckdb_to_tsql["status"] == "compiled"
    assert "STDEV(val)" in duckdb_to_tsql["sql"]
    assert not isinstance(sqlglot.parse_one(duckdb_to_tsql["sql"], read="tsql"), exp.Command)

    tsql_to_duckdb = compile_sql(
        evaluator,
        "tsql",
        "duckdb",
        "SELECT grp, STDEV(val) AS sample_sd FROM measurements GROUP BY grp",
    )
    assert tsql_to_duckdb["status"] == "compiled"
    assert "STDDEV_SAMP(val)" in tsql_to_duckdb["sql"]

    for target in ("databricks", "spark", "snowflake", "postgres", "bigquery"):
        response = compile_sql(
            evaluator,
            "duckdb",
            target,
            "SELECT grp, STDDEV_SAMP(val) AS sample_sd FROM measurements GROUP BY grp",
        )
        assert response["status"] == "compiled", response
        assert not isinstance(sqlglot.parse_one(response["sql"], read=target), exp.Command)

    sqlite_resp = compile_sql(
        evaluator,
        "duckdb",
        "sqlite",
        "SELECT STDDEV_SAMP(val) FROM measurements",
    )
    assert sqlite_resp["status"] == "failed_closed"
    assert sqlite_resp["reason_code"] == "function_unsupported"

    connection = duckdb.connect()
    connection.execute("CREATE TABLE measurements (grp VARCHAR, val DOUBLE)")
    connection.executemany(
        "INSERT INTO measurements VALUES (?, ?)",
        [
            ("single", 42.0),
            ("all_null", None),
            ("multi", 10.0),
            ("multi", 20.0),
            ("multi", 30.0),
            ("multi", None),
        ],
    )
    result = dict(connection.execute(tsql_to_duckdb["sql"]).fetchall())
    connection.close()

    assert result["single"] is None
    assert result["all_null"] is None
    assert math.isclose(result["multi"], statistics.stdev([10.0, 20.0, 30.0]), rel_tol=1e-12)


def test_two_arg_date_add_and_date_sub_match_spark_databricks_semantics_in_duckdb(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies 2-arg DATE_ADD/DATEADD/DATE_SUB round-trips, DATE/TIMESTAMP lowering, and fail-closed checks.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    for dialect, sql in (
        ("databricks", "SELECT DATE_ADD('2020-01-01', 1)"),
        ("databricks", "SELECT DATEADD(e, 24) FROM t"),
        ("databricks", "SELECT DATE_SUB(e, 7) FROM t"),
        ("spark", "SELECT DATE_ADD(my_date_column, 1) FROM t"),
        ("spark", "SELECT DATE_SUB(x, 7) FROM t"),
        ("hive", "SELECT DATE_ADD('2020-01-01', 1)"),
        ("hive", "SELECT DATE_SUB('2020-01-01', 1)"),
    ):
        response = compile_sql(evaluator, dialect, dialect, sql)
        assert response["status"] == "compiled", response
        _assert_same_meaning(sql, response["sql"], dialect, f"{dialect}:{sql}")

    untyped_add = compile_sql(
        evaluator, "databricks", "duckdb", "SELECT DATE_ADD(start_dt, 5) FROM events"
    )
    assert untyped_add["status"] == "failed_closed"
    assert untyped_add["reason_code"] == "operator_ambiguous"

    untyped_sub = compile_sql(
        evaluator, "spark", "duckdb", "SELECT DATE_SUB(start_dt, 5) FROM events"
    )
    assert untyped_sub["status"] == "failed_closed"
    assert untyped_sub["reason_code"] == "operator_ambiguous"

    typed_query = (
        "SELECT row_id, "
        "DATE_ADD(event_date, day_offset) AS added_date, "
        "DATE_SUB(event_date, day_offset) AS subtracted_date, "
        "DATE_ADD(event_ts, day_offset) AS added_from_ts, "
        "DATE_SUB(event_ts, day_offset) AS subtracted_from_ts "
        "FROM events ORDER BY row_id"
    )
    lowered = compile_sql(
        evaluator,
        "databricks",
        "duckdb",
        typed_query,
        column_types={
            "event_date": "DATE",
            "event_ts": "TIMESTAMP",
            "day_offset": "INT",
        },
    )
    assert lowered["status"] == "compiled", lowered

    connection = duckdb.connect()
    connection.execute(
        "CREATE TABLE events (row_id INT, event_date DATE, event_ts TIMESTAMP, day_offset INT)"
    )
    connection.execute(
        "INSERT INTO events VALUES "
        "(1, DATE '2024-02-28', TIMESTAMP '2024-02-28 23:59:59', 1), "
        "(2, DATE '2024-03-01', TIMESTAMP '2024-03-01 18:30:00', -2), "
        "(3, NULL, NULL, 5), "
        "(4, DATE '2024-01-10', TIMESTAMP '2024-01-10 06:00:00', NULL)"
    )
    actual_rows = connection.execute(lowered["sql"]).fetchall()
    connection.close()

    expected_rows = [
        (1, dt.date(2024, 2, 29), dt.date(2024, 2, 27), dt.date(2024, 2, 29), dt.date(2024, 2, 27)),
        (2, dt.date(2024, 2, 28), dt.date(2024, 3, 3), dt.date(2024, 2, 28), dt.date(2024, 3, 3)),
        (3, None, None, None, None),
        (4, None, None, None, None),
    ]
    assert actual_rows == expected_rows
    for row in actual_rows[:2]:
        for value in row[1:]:
            assert type(value) is dt.date


def test_bounded_char_casts_lower_to_unbounded_text_across_dialects(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies unbounded-source bounded VARCHAR/CHAR casts lower to unbounded text across dialects.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sample_query = "SELECT CAST('abcdef' AS VARCHAR(3)) AS v, CAST('ab' AS CHAR(4)) AS c"
    connection = duckdb.connect()
    assert connection.execute(sample_query).fetchall() == [("abcdef", "ab")]

    for target in ("databricks", "spark"):
        response = compile_sql(evaluator, "duckdb", target, sample_query)
        assert response["status"] == "compiled", response
        assert response["sql"] == "SELECT CAST('abcdef' AS STRING) AS v, CAST('ab' AS STRING) AS c"
        parsed = sqlglot.parse_one(response["sql"], read=target)
        assert not isinstance(parsed, exp.Command)

        roundtrip = compile_sql(evaluator, target, target, "SELECT CAST(x AS VARCHAR(3)), CAST(x AS CHAR(4)) FROM t")
        assert roundtrip["status"] == "compiled", roundtrip
        assert roundtrip["sql"] == "SELECT CAST(x AS VARCHAR(3)), CAST(x AS CHAR(4)) FROM t"

        to_duckdb = compile_sql(evaluator, target, "duckdb", sample_query)
        assert to_duckdb["status"] == "compiled", to_duckdb
        assert to_duckdb["sql"] == "SELECT CAST('abcdef' AS VARCHAR) AS v, CAST('ab' AS VARCHAR) AS c"
        assert connection.execute(to_duckdb["sql"]).fetchall() == [("abcdef", "ab")]

        for truncating_target, expected_type in (
            ("postgres", "VARCHAR"),
            ("snowflake", "VARCHAR"),
            ("tsql", "VARCHAR(MAX)"),
        ):
            lowered = compile_sql(evaluator, target, truncating_target, sample_query)
            assert lowered["status"] == "compiled", lowered
            assert lowered["sql"] == f"SELECT CAST('abcdef' AS {expected_type}) AS v, CAST('ab' AS {expected_type}) AS c"
            assert not isinstance(sqlglot.parse_one(lowered["sql"], read=truncating_target), exp.Command)

    connection.close()
