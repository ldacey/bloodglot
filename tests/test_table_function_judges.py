"""Table function judges for round trips, rowset lineage, and unnested rows."""

from __future__ import annotations

import random
import time
from collections.abc import Iterator
from typing import TypedDict, cast

import duckdb
import pytest
import sqlglot
from conftest import compile_sql
from sqlglot import exp
from test_external_judges import (
    BatchEvaluatorClient,
    _assert_same_meaning,
)

ROUND_TRIPS = (
    ("duckdb", "SELECT t.id, x FROM t, UNNEST(t.items) AS u(x) WHERE x > 1"),
    ("duckdb", "SELECT t.id, u.x FROM t LEFT JOIN UNNEST(t.items) AS u(x) ON TRUE"),
    ("duckdb", "SELECT x, n FROM t, UNNEST(t.items) WITH ORDINALITY AS u(x, n)"),
    ("duckdb", "SELECT c.id FROM read_csv('a.csv', header = TRUE, delim = '|') AS c"),
    ("duckdb", "SELECT c.id FROM read_csv('a.csv', header := TRUE) AS c"),
    ("duckdb", "SELECT r.a FROM range(1, 5) AS r(a)"),
    ("postgres", "SELECT v, n FROM t, LATERAL UNNEST(t.a) WITH ORDINALITY AS r(v, n)"),
    (
        "databricks",
        "SELECT t.id, u.x FROM t LEFT JOIN LATERAL EXPLODE(t.items) AS u(x) ON TRUE",
    ),
    (
        "databricks",
        "SELECT * FROM READ_FILES('s3://bucket/x', format => 'csv', header => TRUE)",
    ),
    ("spark", "SELECT p, x FROM t, LATERAL POSEXPLODE(t.items) AS u(p, x)"),
    (
        "snowflake",
        "SELECT t.id, f.value FROM t, TABLE(FLATTEN(INPUT => t.c, OUTER => TRUE)) AS f",
    ),
    ("bigquery", "SELECT x, pos FROM t, UNNEST(t.a) AS x WITH OFFSET AS pos"),
    ("trino", "SELECT a.k, u.x FROM a CROSS JOIN UNNEST(a.arr) AS u(x)"),
    (
        "tsql",
        "SELECT j.a FROM OPENJSON(@doc) WITH (a INTEGER '$.a', b VARCHAR(20)) AS j",
    ),
    ("tsql", "SELECT f.a FROM dbo.recent_orders(7, 'x') AS f"),
)
SOURCE_ROWS = (
    (1, [10, 20, 20]),
    (2, []),
    (3, None),
    (4, [None, 5]),
    (5, [7]),
)
ELEMENT_QUERIES = (
    (
        "duckdb",
        "SELECT t.id, x FROM t, UNNEST(t.items) AS u(x)",
        False,
    ),
    (
        "duckdb",
        "SELECT t.id, u FROM t LEFT JOIN UNNEST(t.items) AS u ON TRUE",
        True,
    ),
    (
        "databricks",
        "SELECT t.id, x FROM t, LATERAL EXPLODE(t.items) AS u(x)",
        False,
    ),
    (
        "databricks",
        "SELECT t.id, u.x FROM t LEFT JOIN LATERAL EXPLODE(t.items) AS u(x) ON TRUE",
        True,
    ),
    ("bigquery", "SELECT t.id, x FROM t, UNNEST(t.items) AS x", False),
)
ROWSET_TYPES = (
    "INT",
    "BIGINT",
    "VARCHAR(100)",
    "NVARCHAR(MAX)",
    "DECIMAL(18, 2)",
    "DATETIME2(7)",
    "MONEY",
    "BIT",
)
LINEAGE_QUERIES = (
    "SELECT t.id, x, t.other FROM t, UNNEST(t.items) AS u(x)",
    "SELECT x + t.other AS shifted, t.id FROM t LEFT JOIN UNNEST(t.items) AS u(x) ON TRUE",
    "WITH c AS (SELECT id, items AS i FROM t) SELECT x, id FROM c, UNNEST(c.i) AS u(x)",
    "SELECT unnest, t.id FROM t, UNNEST(t.items) AS u",
)


class OutputEntry(TypedDict):
    """Lineage entry of one output column."""

    name: str
    kind: str
    inputs: list[str]
    unresolved: list[str]


class FunctionEntry(TypedDict):
    """Reported identity and file location of one table function."""

    id: str
    name: str
    alias: str
    locations: list[str]
    data_source: str
    format: str


class TableFunctionResponse(TypedDict):
    """Response fields that describe table functions."""

    outputs: list[OutputEntry]
    table_functions: list[FunctionEntry]
    physical_tables: list[str]
    row_columns: list[str]


def _compiled(
    evaluator: BatchEvaluatorClient, source: str, target: str, sql: str
) -> tuple[str, TableFunctionResponse]:
    """Compiles one statement that must succeed.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        target: Target dialect.
        sql: Source SQL.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "compiled", (sql, response["diagnostics"])
    return response["sql"], cast("TableFunctionResponse", response)


@pytest.mark.parametrize(("dialect", "sql"), ROUND_TRIPS)
def test_table_functions_round_trip(
    evaluator: BatchEvaluatorClient, dialect: str, sql: str
) -> None:
    """Verifies that sqlglot reads the same relation from source and output.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        dialect: Source and target dialect.
        sql: Source query.
    """
    emitted, response = _compiled(evaluator, dialect, dialect, sql)
    _assert_same_meaning(sql, emitted, dialect, sql)

    functions = {entry["id"] for entry in response["table_functions"]}
    assert len(functions) == 1
    assert not functions & set(response["physical_tables"])


def _normal_tokens(sql: str) -> list[tuple[str, str]]:
    """Splits T-SQL into token types and uppercase texts with the sqlglot tokenizer.

    Args:
        sql: T-SQL text.
    """
    return [
        (token.token_type.name, token.text.upper())
        for token in sqlglot.tokenize(sql, read="tsql")
    ]


def test_generated_rowset_views_keep_tokens_and_lineage(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies rowset views against the parts that each view was generated from.

    The sqlglot parser rejects the BULK argument, so its tokenizer compares the text.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    generator = random.Random(20260101)
    for index in range(120):
        names = generator.sample(["order_id", "Amount", "note", "ts", "flag"], 3)
        declared = []
        for position, name in enumerate(names, start=1):
            data_type = generator.choice(ROWSET_TYPES)
            collation = (
                " COLLATE Latin1_General_100_BIN2_UTF8" if "CHAR" in data_type else ""
            )
            suffix = generator.choice(["", f" {position}", f" '$.{name}'"])
            declared.append(f"[{name}] {data_type}{collation}{suffix}")
        path = f"zone/set_{index}/*.parquet"
        file_format = generator.choice(["PARQUET", "CSV", "DELTA"])
        sql = (
            f"CREATE OR ALTER VIEW [s].[v{index}] AS SELECT r.[{names[0]}], [{names[1]}] AS renamed, "
            f"CONCAT(r.[{names[0]}], r.[{names[2]}]) AS joined "
            f"FROM OPENROWSET(BULK '{path}', DATA_SOURCE = 'lake_{index}', FORMAT = '{file_format}') "
            f"WITH ({', '.join(declared)}) AS r"
        )

        emitted, response = _compiled(evaluator, "tsql", "tsql", sql)
        assert _normal_tokens(emitted) == _normal_tokens(sql)
        assert response["physical_tables"] == []
        (function,) = response["table_functions"]
        assert function == {
            "id": "openrowset#1",
            "name": "openrowset",
            "alias": "r",
            "locations": [path],
            "data_source": f"lake_{index}",
            "format": file_format,
        }
        inputs = [output["inputs"] for output in response["outputs"]]
        columns = [f"{function['id']}.{name.lower()}" for name in names]
        assert inputs == [[columns[0]], [columns[1]], sorted([columns[0], columns[2]])]
        assert all(not output["unresolved"] for output in response["outputs"])


def _unnested_rows(*, keeps_empty: bool) -> list[tuple[int, int | None]]:
    """Expands the source rows by the documented UNNEST and EXPLODE rules.

    Args:
        keeps_empty: Whether an empty or NULL array keeps its row, as in a LEFT JOIN.
    """
    rows: list[tuple[int, int | None]] = []
    for row_id, items in SOURCE_ROWS:
        elements = items or ([None] if keeps_empty else [])
        rows.extend((row_id, element) for element in elements)
    return rows


def _row_order(row: tuple[int, int | None]) -> tuple[int, bool, int]:
    """Sorts rows with NULL elements last.

    Args:
        row: Row identifier and array element.
    """
    return row[0], row[1] is None, row[1] or 0


@pytest.fixture
def array_rows() -> Iterator[duckdb.DuckDBPyConnection]:
    """Provides a DuckDB database with full, empty, and NULL arrays."""
    connection = duckdb.connect()
    connection.execute("CREATE TABLE t (id INT, items INT[], other INT)")
    connection.executemany(
        "INSERT INTO t VALUES (?, ?, 100)", [list(row) for row in SOURCE_ROWS]
    )
    yield connection
    connection.close()


@pytest.mark.parametrize("target", ["databricks", "duckdb", "spark"])
@pytest.mark.parametrize(("source", "sql", "keeps_empty"), ELEMENT_QUERIES)
def test_element_functions_keep_rows_of_empty_and_null_arrays(
    evaluator: BatchEvaluatorClient,
    array_rows: duckdb.DuckDBPyConnection,
    source: str,
    sql: str,
    keeps_empty: bool,
    target: str,
) -> None:
    """Verifies the rows of each lowering against the documented element rules.

    DuckDB runs an EXPLODE lowering under its own name for the same function.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        array_rows: DuckDB database with full, empty, and NULL arrays.
        source: Source dialect.
        sql: Source query.
        keeps_empty: Whether the query keeps a row without elements.
        target: Target dialect.
    """
    emitted, _ = _compiled(evaluator, source, target, sql)
    parsed = sqlglot.parse_one(emitted, read=target)
    assert not isinstance(parsed, exp.Command)

    is_spark = target != "duckdb"
    assert ("LATERAL EXPLODE(" in emitted) is is_spark
    runnable = emitted.replace("LATERAL EXPLODE(", "LATERAL UNNEST(")
    rows = array_rows.execute(runnable).fetchall()
    expected = _unnested_rows(keeps_empty=keeps_empty)
    assert sorted(rows, key=_row_order) == sorted(expected, key=_row_order)


def test_nested_element_functions_run_in_duckdb(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies that a struct element feeds the next element function.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sql = "SELECT t.id, y FROM t, UNNEST(t.parts) AS p, UNNEST(p.sizes) AS y"
    emitted, response = _compiled(evaluator, "bigquery", "duckdb", sql)
    connection = duckdb.connect()
    connection.execute("CREATE TABLE t (id INT, parts STRUCT(sizes INT[])[])")
    connection.execute(
        "INSERT INTO t VALUES (1, [{'sizes': [3, 4]}, {'sizes': NULL}]), (2, NULL)"
    )
    assert sorted(connection.execute(emitted).fetchall()) == [(1, 3), (1, 4)]
    assert response["outputs"][1]["inputs"] == ["t.parts"]


@pytest.mark.parametrize("sql", LINEAGE_QUERIES)
def test_unnest_lineage_covers_duckdb_perturbation(
    evaluator: BatchEvaluatorClient, array_rows: duckdb.DuckDBPyConnection, sql: str
) -> None:
    """Verifies that an output changes only when one of its reported inputs changes.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        array_rows: DuckDB database with full, empty, and NULL arrays.
        sql: DuckDB query.
    """
    emitted, response = _compiled(evaluator, "duckdb", "duckdb", sql)
    outputs = response["outputs"]
    assert "t.items" in response["row_columns"] or "c.i" in response["row_columns"]
    baseline = sorted(array_rows.execute(emitted).fetchall(), key=repr)
    changes = {
        "t.items": "UPDATE t SET items = list_transform(items, lambda e: e + 1000)",
        "t.id": "UPDATE t SET id = id + 1000",
        "t.other": "UPDATE t SET other = other + 1000",
    }

    for column, update in changes.items():
        array_rows.execute("BEGIN")
        array_rows.execute(update)
        changed = sorted(array_rows.execute(emitted).fetchall(), key=repr)
        array_rows.execute("ROLLBACK")
        for position, output in enumerate(outputs):
            before = sorted((row[position] for row in baseline), key=repr)
            after = sorted((row[position] for row in changed), key=repr)
            assert (before != after) == (column in output["inputs"]), (column, output)


@pytest.mark.parametrize(
    ("source", "target", "sql", "reason_code"),
    [
        (
            "tsql",
            "databricks",
            "SELECT r.a FROM OPENROWSET(BULK 'p', FORMAT = 'PARQUET') WITH (a INT) AS r",
            "function_unsupported",
        ),
        (
            "tsql",
            "tsql",
            "SELECT a.x FROM OPENROWSET('SQLNCLI', 'Server=x;', 'SELECT 1') AS a",
            "unsupported_construct",
        ),
        ("tsql", "tsql", "SELECT * FROM dbo.t (NOLOCK)", "unsupported_construct"),
        (
            "duckdb",
            "snowflake",
            "SELECT x FROM t, UNNEST(t.items) AS u(x)",
            "function_unsupported",
        ),
        (
            "postgres",
            "duckdb",
            "SELECT x FROM t, UNNEST(t.items) AS u(x)",
            "function_unsupported",
        ),
        (
            "bigquery",
            "duckdb",
            "SELECT * FROM t, UNNEST(t.items) AS x",
            "function_unsupported",
        ),
        (
            "databricks",
            "databricks",
            "SELECT * FROM IDENTIFIER('t')",
            "unsupported_construct",
        ),
    ],
)
def test_unproven_table_functions_fail_closed(
    evaluator: BatchEvaluatorClient,
    source: str,
    target: str,
    sql: str,
    reason_code: str,
) -> None:
    """Verifies the reason code of relations that have no proven lowering.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        target: Target dialect.
        sql: Source query.
        reason_code: Expected reason code.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "failed_closed", response["sql"]
    assert response["sql"] == ""
    assert response["reason_code"] == reason_code
    expected_table_functions = 1 if reason_code == "function_unsupported" else 0
    assert (
        len(cast("TableFunctionResponse", response)["table_functions"])
        == expected_table_functions
    )


def test_many_table_functions_compile_in_bounded_time(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies that a long list of lateral functions stays fast and traced.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    functions = "".join(f", UNNEST(t.a) AS u{index}(x)" for index in range(2000))
    started = time.perf_counter()
    _, response = _compiled(
        evaluator, "duckdb", "duckdb", f"SELECT u0.x FROM t{functions}"
    )
    assert time.perf_counter() - started < 2.0
    assert len(response["table_functions"]) == 2000
