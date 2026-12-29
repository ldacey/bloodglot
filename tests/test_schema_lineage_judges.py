"""Judges for column lineage that uses table schemas supplied by the caller."""

from __future__ import annotations

import json
import sqlite3
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import NotRequired, TypedDict

import duckdb
import pytest
from sqlglot_lineage import trace_inputs
from test_external_judges import (
    BINARY_PATH,
    TPC_QUERY_COUNTS,
    _evaluate_batch,
    _read_tpc_queries,
    _statement_payload,
)

type Schemas = dict[str, list[str]]

TPC_SCHEMAS: dict[str, Schemas] = json.loads(
    (Path(__file__).parent / "tpc_schemas.json").read_text(encoding="utf-8")
)
CORPUS_COLUMN_NAMES = {"c_last_review_date_sk": "c_last_review_date"}
TPC_RESOLVED_OUTPUTS = {"tpc-ds": (114, 608), "tpc-h": (25, 76)}
RESOLVED_KINDS = frozenset({"exact", "derived", "no_columns"})
TABLES: Schemas = {
    "t": ["k", "a", "b", "c"],
    "u": ["k", "v", "w"],
    "s": ["k", "a", "z"],
}
ROWS = {
    "t": [(1, 3, 40, 500), (2, 7, 20, 600), (3, 9, 10, 700)],
    "u": [(1, 11, 101), (2, 13, 103), (3, 17, 107)],
    "s": [(1, 3, 21), (2, 7, 23), (3, 9, 27)],
}
KEY_COLUMNS = frozenset({"t.k", "u.k", "s.k", "t.a", "s.a"})
STAR_QUERIES = (
    "SELECT * FROM t",
    "SELECT u.*, t.a FROM t JOIN u ON t.k = u.k",
    "SELECT * FROM t JOIN u USING (k)",
    "SELECT * FROM t LEFT JOIN s USING (a, k)",
    "SELECT * FROM t FULL JOIN u USING (k) WHERE t.b > 0",
    "SELECT * FROM t, u JOIN s USING (k)",
    "SELECT * FROM t SEMI JOIN u ON t.k = u.k",
    "WITH x AS (SELECT * FROM t) SELECT * FROM x JOIN u USING (k)",
    "SELECT * FROM (SELECT * FROM t WHERE b > 0) AS x CROSS JOIN u",
    "SELECT * FROM t UNION ALL SELECT k, v, w, k FROM u",
)
OWNER_QUERIES = (
    "SELECT b, w, z FROM t JOIN u ON t.k = u.k JOIN s ON s.k = u.k",
    "WITH x AS (SELECT b AS v, k FROM t) SELECT x.v, w FROM x JOIN u ON x.k = u.k",
    "WITH x AS (SELECT b AS m, k FROM t) SELECT m, v FROM x JOIN u ON x.k = u.k",
    "SELECT c + 1 AS b, b * 2 AS d FROM t",
    "SELECT z, (SELECT b + MAX(v) FROM u) AS m FROM t JOIN s ON t.k = s.k",
    "SELECT EXISTS (SELECT * FROM u WHERE u.k = t.k) AS e, b FROM t",
    "SELECT SUM(b) FILTER (WHERE w > 101) AS q FROM t JOIN u ON t.k = u.k",
)


class OutputEntry(TypedDict):
    """Lineage entry of one output column."""

    name: str
    kind: str
    inputs: list[str]
    unresolved: list[str]
    missing: NotRequired[list[str]]


class StatementEntry(TypedDict):
    """Kind and written target of one compiled statement."""

    kind: str
    target: str


class LineageResponse(TypedDict):
    """Fields of the batch-eval response that these judges read."""

    status: str
    reason_code: str
    sql: str
    fingerprint_sha256: str
    outputs: list[OutputEntry]
    statements: list[StatementEntry]


def _trace(sql: str, schemas: Schemas | None, dialect: str) -> LineageResponse:
    """Compiles one statement to its own dialect and returns the lineage response.

    Args:
        sql: Source SQL text.
        schemas: Table columns by table name, or None to leave the field out.
        dialect: Source and target dialect.
    """
    request = {
        "mode": "stmt",
        "source_lang": dialect,
        "target_dialect": dialect,
        "text": sql,
    }
    if schemas is not None:
        request["schemas"] = schemas
    completed = subprocess.run(
        [str(BINARY_PATH), "batch-eval", "--jsonl"],
        input=f"{json.dumps(request)}\n",
        capture_output=True,
        text=True,
        check=True,
    )

    return json.loads(completed.stdout)


def _corpus_schemas(benchmark: str) -> Schemas:
    """Returns the schemas with the column names that the corpus queries use.

    Args:
        benchmark: Key of TPC_SCHEMAS.
    """
    return {
        table: [CORPUS_COLUMN_NAMES.get(column, column) for column in columns]
        for table, columns in TPC_SCHEMAS[benchmark].items()
    }


def _count_resolved(responses: list[LineageResponse]) -> int:
    """Counts the output columns that name every base column.

    Args:
        responses: Compiled batch-eval responses.
    """
    return sum(
        output["kind"] in RESOLVED_KINDS
        for response in responses
        for output in response["outputs"]
    )


@pytest.mark.parametrize("benchmark", sorted(TPC_QUERY_COUNTS))
def test_tpc_outputs_resolve_fully_and_match_sqlglot(benchmark: str) -> None:
    """Verifies TPC lineage with schemas and that schemas change nothing else.

    Args:
        benchmark: Key of TPC_SCHEMAS.
    """
    schemas = _corpus_schemas(benchmark)
    queries = _read_tpc_queries(benchmark)
    payloads = [_statement_payload(query, "duckdb", "duckdb") for query in queries]
    plain = _evaluate_batch(payloads)
    described = _evaluate_batch(
        [{**payload, "schemas": schemas} for payload in payloads]
    )
    compiled = [
        (query, before, after)
        for query, before, after in zip(queries, plain, described, strict=True)
        if after["status"] == "compiled"
    ]

    resolved_before, total = TPC_RESOLVED_OUTPUTS[benchmark]
    assert _count_resolved([before for _, before, _ in compiled]) == resolved_before
    assert _count_resolved([after for _, _, after in compiled]) == total
    assert sum(len(after["outputs"]) for _, _, after in compiled) == total

    for number, (query, before, after) in enumerate(compiled, start=1):
        expected = trace_inputs(query, schemas, "duckdb")
        for output, (name, inputs) in zip(after["outputs"], expected, strict=True):
            assert inputs is None or set(output["inputs"]) == inputs, (
                f"{benchmark} compiled query {number}"
            )
            assert output["name"] == name or output["name"].startswith("col_")
        assert {
            **before,
            "outputs": [],
            "statements": [{**stmt, "outputs": []} for stmt in before["statements"]],
        } == {
            **after,
            "outputs": [],
            "statements": [{**stmt, "outputs": []} for stmt in after["statements"]],
        }


def test_outdated_schema_reports_the_missing_column() -> None:
    """Verifies that TPC-DS query 30 names the column that the specification renamed."""
    query = _read_tpc_queries("tpc-ds")[29]
    response = _trace(query, TPC_SCHEMAS["tpc-ds"], "duckdb")
    (outdated,) = [
        output for output in response["outputs"] if output["kind"] not in RESOLVED_KINDS
    ]

    assert outdated["kind"] == "missing"
    assert outdated.get("missing") == ["c_last_review_date"]
    assert outdated["inputs"] == outdated["unresolved"] == []


@pytest.fixture
def warehouse() -> Iterator[duckdb.DuckDBPyConnection]:
    """Provides a DuckDB connection that holds the sample tables."""
    connection = duckdb.connect()
    for table, columns in TABLES.items():
        definition = ", ".join(f"{column} INT" for column in columns)
        connection.execute(f"CREATE TABLE {table} ({definition})")
        _fill_table(connection, table)
    yield connection
    connection.close()


def _fill_table(connection: duckdb.DuckDBPyConnection, table: str) -> None:
    """Replaces the rows of one sample table.

    Args:
        connection: DuckDB connection that holds the sample tables.
        table: Table name.
    """
    markers = ", ".join("?" for _ in TABLES[table])
    connection.execute(f"DELETE FROM {table}")
    connection.executemany(f"INSERT INTO {table} VALUES ({markers})", ROWS[table])


def _column_values(
    connection: duckdb.DuckDBPyConnection, sql: str
) -> list[list[int | None]]:
    """Runs a query and returns the sorted values of each output column.

    Args:
        connection: DuckDB connection that holds the sample tables.
        sql: DuckDB query.
    """
    rows = connection.execute(sql).fetchall()
    return [
        sorted(values, key=lambda value: (value is None, value or 0))
        for values in zip(*rows, strict=True)
    ]


@pytest.mark.parametrize("sql", [*STAR_QUERIES, *OWNER_QUERIES])
def test_outputs_match_duckdb_columns_and_perturbation(
    warehouse: duckdb.DuckDBPyConnection, sql: str
) -> None:
    """Verifies output names against DuckDB and inputs by changing one column at a time.

    Args:
        warehouse: DuckDB connection that holds the sample tables.
        sql: DuckDB query.
    """
    outputs = _trace(sql, TABLES, "duckdb")["outputs"]
    names = [column[0].lower() for column in warehouse.execute(sql).description]
    assert [output["name"] for output in outputs] == names
    assert all(output["kind"] in RESOLVED_KINDS for output in outputs)

    baseline = _column_values(warehouse, sql)
    observed: list[set[str]] = [set() for _ in outputs]
    for table, columns in TABLES.items():
        for column in columns:
            if f"{table}.{column}" in KEY_COLUMNS:
                continue
            warehouse.execute(f"UPDATE {table} SET {column} = 5000 + 3 * {column}")
            changed = _column_values(warehouse, sql)
            for position, values in enumerate(changed):
                if values != baseline[position]:
                    observed[position].add(f"{table}.{column}")
            _fill_table(warehouse, table)

    for output, changed_columns in zip(outputs, observed, strict=True):
        assert set(output["inputs"]) - KEY_COLUMNS == changed_columns, output


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM t JOIN u USING (k)",
        "SELECT * FROM t JOIN s USING (a, k)",
        "SELECT * FROM t JOIN u USING (k) JOIN s USING (a)",
        "SELECT * FROM t, u JOIN s USING (k)",
    ],
)
def test_star_order_matches_sqlite(sql: str) -> None:
    """Compares the expanded star with the columns that SQLite returns.

    Args:
        sql: SQLite query.
    """
    connection = sqlite3.connect(":memory:")
    for table, columns in TABLES.items():
        connection.execute(f"CREATE TABLE {table} ({', '.join(columns)})")
    names = [column[0] for column in connection.execute(sql).description]
    connection.close()

    outputs = _trace(sql, TABLES, "sqlite")["outputs"]
    assert [output["name"] for output in outputs] == names


@pytest.mark.parametrize(
    ("dialect", "expected"),
    [
        ("postgres", ["a", "k", "b", "c", "z"]),
        ("snowflake", ["A", "K", "B", "C", "Z"]),
        ("databricks", ["a", "k", "b", "c", "z"]),
        ("trino", ["a", "k", "b", "c", "z"]),
        ("mysql", ["k", "a", "b", "c", "z"]),
    ],
)
def test_star_order_follows_vendor_documentation(
    dialect: str, expected: list[str]
) -> None:
    """Checks the documented position of USING columns in an expanded star.

    Args:
        dialect: Source dialect.
        expected: Output names in the documented order.
    """
    response = _trace("SELECT * FROM t JOIN s USING (a, k)", TABLES, dialect)
    assert [output["name"] for output in response["outputs"]] == expected


@pytest.mark.parametrize(
    ("sql", "tables", "kind", "unresolved", "missing"),
    [
        (
            "SELECT k FROM t JOIN u ON t.k = u.k",
            ("t", "u"),
            "ambiguous",
            ["t.k", "u.k"],
            [],
        ),
        (
            "SELECT v FROM t JOIN u ON t.k = u.k",
            ("u",),
            "ambiguous",
            ["t.v", "u.v"],
            [],
        ),
        ("SELECT * FROM u", ("t",), "star", ["u.*"], []),
        ("SELECT (SELECT MAX(b) FROM u) FROM t", ("t",), "partial", ["t.b", "u.b"], []),
        ("SELECT x.gone FROM t AS x", ("t",), "missing", [], ["t.gone"]),
        ("SELECT gone FROM t JOIN u ON t.k = u.k", ("t", "u"), "missing", [], ["gone"]),
    ],
)
def test_unproven_owners_are_never_inputs(
    sql: str,
    tables: tuple[str, ...],
    kind: str,
    unresolved: list[str],
    missing: list[str],
) -> None:
    """Verifies that an ambiguous, undescribed or outdated name is not an input.

    Args:
        sql: DuckDB query with one output.
        tables: Sample tables that the request describes.
        kind: Expected lineage kind.
        unresolved: Expected names without a proven owner.
        missing: Expected names that no schema lists.
    """
    schemas = {table: TABLES[table] for table in tables}
    (output,) = _trace(sql, schemas, "duckdb")["outputs"]

    assert output["kind"] == kind
    assert output["inputs"] == []
    assert output["unresolved"] == unresolved
    assert output.get("missing", []) == missing


def _compose(
    outputs: list[OutputEntry], known: dict[str, dict[str, set[str]]]
) -> dict[str, set[str]]:
    """Replaces inputs from earlier targets with the base columns behind them.

    Args:
        outputs: Lineage of one statement.
        known: Base columns by target name and column name.
    """
    composed: dict[str, set[str]] = {}
    for output in outputs:
        composed[output["name"]] = set()
        for name in output["inputs"]:
            table, column = name.rsplit(".", 1)
            composed[output["name"]] |= known.get(table, {}).get(column, {name})

    return composed


def test_statement_outputs_feed_the_schemas_of_later_statements(
    warehouse: duckdb.DuckDBPyConnection,
) -> None:
    """Chains a view and a table and compares the composed lineage with sqlglot.

    Args:
        warehouse: DuckDB connection that holds the sample tables.
    """
    view_query = "SELECT *, b + w AS total FROM t JOIN u USING (k)"
    table_query = "SELECT x.*, z FROM joined AS x JOIN s ON x.k = s.k"
    statements = [
        f"CREATE VIEW joined AS {view_query}",
        f"CREATE TABLE enriched AS {table_query}",
        "SELECT total, z, c FROM enriched",
    ]
    schemas = dict(TABLES)
    known: dict[str, dict[str, set[str]]] = {}
    composed: dict[str, set[str]] = {}

    for statement in statements:
        response = _trace(statement, schemas, "duckdb")
        outputs = response["outputs"]
        names = [output["name"] for output in outputs]
        assert all(output["kind"] in RESOLVED_KINDS for output in outputs)
        cursor = warehouse.execute(statement)

        composed = _compose(outputs, known)
        target = response["statements"][0]["target"]
        if target:
            schemas[target] = names
            known[target] = composed
            cursor = warehouse.execute(f"SELECT * FROM {target}")
        assert [column[0] for column in cursor.description] == names

    inlined = f"SELECT total, z, c FROM (SELECT x.*, z FROM ({view_query}) AS x JOIN s ON x.k = s.k) AS enriched"
    assert composed == dict(trace_inputs(inlined, TABLES, "duckdb"))
    assert composed["total"] == {"t.b", "u.w"}


@pytest.mark.parametrize(
    "schemas",
    [{"t": []}, {"t": ["a", "A"]}, {"t": ["a"], "T": ["a"]}, {"a.b.c.d": ["a"]}],
)
def test_contradictory_schemas_are_invalid_requests(schemas: Schemas) -> None:
    """Verifies that a schema which cannot be trusted rejects the request.

    Args:
        schemas: Invalid table description.
    """
    response = _trace("SELECT 1 AS a", schemas, "duckdb")

    assert response["status"] == "failed_closed"
    assert response["reason_code"] == "invalid_request"


def test_cli_lineage_reads_schemas() -> None:
    """Verifies the --schemas option of the lineage command and its error paths."""

    def run(*arguments: str) -> subprocess.CompletedProcess[str]:
        """Runs the command line tool.

        Args:
            arguments: Command and options.
        """
        return subprocess.run(
            [str(BINARY_PATH), *arguments], capture_output=True, text=True, check=False
        )

    listed = run("lineage", "--schemas", json.dumps(TABLES), "SELECT * FROM u")
    assert listed.returncode == 0
    assert [output["name"] for output in json.loads(listed.stdout)["outputs"]] == [
        "k",
        "v",
        "w",
    ]
    assert run("lineage", "--schemas", "[1]", "SELECT 1").returncode == 1
    assert run("lineage", "--schemas").returncode == 1
    assert run("transpile", "--schemas", "{}", "SELECT 1").returncode == 1
