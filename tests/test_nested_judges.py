"""Judges for nested types, list access, row values, VALUES, and column lists."""

from __future__ import annotations

from collections.abc import Iterator

import duckdb
import pytest
import sqlglot
from conftest import compile_sql
from test_external_judges import (
    BatchEvaluatorClient,
    _assert_same_meaning,
)

CREATE_SAMPLE = """
CREATE TABLE t AS SELECT * FROM (VALUES
    (1, [10, 20, 30], {'a': 1, 'b': {'c': 'x'}}, MAP {'k': 5}, 'abc', '[1, 2]'),
    (2, NULL, NULL, NULL, NULL, NULL),
    (-3, [], {'a': NULL, 'b': NULL}, MAP {}, '', '[]'),
    (20, [NULL, 20], {'a': 4, 'b': {'c': NULL}}, MAP {'z': 1}, 'z', '[null]')
) AS v(i, l, s, m, v, j)
"""
DUCKDB_QUERIES = (
    "SELECT l[1], l[-1], l[0], l[9], l[i] FROM t",
    "SELECT l[1:2], l[:2], l[2:], l[:], l[:-:2], l[1:3:2], l[-2:], l[:i] FROM t",
    "SELECT s.a, (s).b.c, s['a'], m['k'], v[1], v[1:2] FROM t",
    "SELECT CAST(l AS VARCHAR[]), l::BIGINT[]::VARCHAR[], j::JSON::INT[] FROM t",
    "SELECT TYPEOF(CAST(j AS JSON)::JSON[]), TYPEOF([1, 2, 3]::INT[3]) FROM t",
    'SELECT TYPEOF(CAST(NULL AS STRUCT(a INT[], "b c" MAP(VARCHAR, DATE))))',
    "SELECT {'a': i, b: v}, STRUCT_PACK(a := i), MAP {'k': i}, [i, 2], [] FROM t",
    "SELECT -l[1], -i::INT, (l || [4])[1], COALESCE(l, [])[1] FROM t",
    "SELECT CASE WHEN i > 0 THEN l ELSE [7] END[1], {'a': 7}.a FROM t",
    "SELECT i IN l, i NOT IN l, i IN l || [1], i IN l = true, i IN l IS NULL FROM t",
    "SELECT i FROM t WHERE (i, v) IN ((1, 'abc'), (2, 'x'), (20, 'z'))",
    "SELECT i FROM t WHERE (i, v) NOT IN (SELECT i, v FROM t WHERE i = 1)",
    "SELECT 7 // 2, -7 // 2, 7.5 // 2, 2 * 7 // 3 * 2, 8 / (4 // 2)",
    "SELECT i // 3, 10 - i // 2, 1_000 // i FROM t",
    "VALUES (1, 'a'), (2, NULL)",
    "SELECT col0, col1 FROM (VALUES (1, 'a'), (2, 'b'))",
    "SELECT w.y, w.x FROM (VALUES (1, 'a'), (2, 'b')) AS w(x, y)",
    "WITH c (a) AS (SELECT i, v FROM t) SELECT a, v FROM c",
    "SELECT w.a, w.l FROM t AS w(a)",
    "SELECT 5 IN (VALUES (5), (6)), EXISTS (VALUES (1))",
    "SELECT LEN(RANGE(3)), RANGE(1, 3)",
)
SELF_FORMS = (
    ("databricks", "SELECT CAST(x AS STRUCT<a: INT, b: ARRAY<MAP<STRING, INT>>>) FROM t"),
    ("databricks", "SELECT x[0], (x[0]).f, x['k'] FROM t"),
    ("databricks", "SELECT * FROM VALUES (1, 'a'), (2, 'b') AS w(x, y)"),
    ("spark", "SELECT CAST(x AS ARRAY<ARRAY<INT>>) FROM t"),
    ("snowflake", "SELECT x[0], x['k'], [1, 2], {'a': 1}, x::VARIANT FROM t"),
    ("bigquery", "SELECT CAST(x AS ARRAY<INT64>), [1, 2], (a, b) IN ((1, 2)) FROM t"),
    ("postgres", "SELECT x[1:2], x[:n], ARRAY[1, 2], CAST(x AS TEXT[]) FROM t"),
    ("trino", "SELECT x[1], ARRAY[1, 2], CAST(x AS ROW(a INTEGER)) FROM t"),
    ("tsql", "SELECT v.d FROM s CROSS JOIN (VALUES (1), (2)) AS v ([d])"),
    ("tsql", "WITH c (a, b) AS (SELECT x, y FROM s) SELECT a FROM c"),
)
FAIL_CLOSED = (
    ("duckdb", "spark", "SELECT x[0] FROM t", "unsupported_construct"),
    ("duckdb", "spark", "SELECT x[n] FROM t", "unsupported_construct"),
    ("duckdb", "spark", "SELECT x[1:2] FROM t", "unsupported_construct"),
    ("duckdb", "spark", "SELECT (a || b)[1] FROM t", "unsupported_construct"),
    ("duckdb", "snowflake", "SELECT x[1] FROM t", "unsupported_construct"),
    ("databricks", "duckdb", "SELECT x[0] FROM t", "unsupported_construct"),
    ("trino", "duckdb", "SELECT x[1] FROM t", "unsupported_construct"),
    ("postgres", "duckdb", "SELECT x[1] FROM t", "unsupported_construct"),
    ("duckdb", "spark", "SELECT CONCAT([1], [2])", "unsupported_construct"),
    ("duckdb", "spark", "SELECT CAST(['a', NULL] AS VARCHAR)", "unsupported_construct"),
    ("duckdb", "spark", "SELECT [1, 'a']", "operator_ambiguous"),
    ("duckdb", "spark", "SELECT a IN x FROM t", "unsupported_construct"),
    ("duckdb", "spark", "SELECT CAST(x AS VARCHAR[]) FROM t", "type_unsupported"),
    ("duckdb", "spark", "SELECT CAST(x AS JSON) FROM t", "type_unsupported"),
    ("duckdb", "spark", "SELECT a // 2 FROM t", "operator_ambiguous"),
    ("duckdb", "spark", "SELECT * FROM (VALUES (1))", "unsupported_construct"),
    ("tsql", "duckdb", "SELECT * FROM (VALUES (1), ('2')) AS v (x)", "operator_ambiguous"),
    ("duckdb", "bigquery", "WITH c(a) AS (SELECT * FROM t) SELECT a FROM c", "unsupported_construct"),
    ("spark", "spark", "SELECT (VALUES -1)", "unsupported_construct"),
)
LINEAGE_QUERIES = (
    "SELECT l[1] AS a, l[i:] AS b, (s).a AS c, {'q': i} AS d, i IN l AS e FROM t",
    "WITH c(p, q) AS (SELECT i, v FROM t) SELECT q, p FROM c",
    "SELECT w.p, w.v FROM (SELECT i, v FROM t) AS w(p)",
    "SELECT w.p, n.k FROM (SELECT v FROM t) AS w(p) CROSS JOIN (VALUES (1), (2)) AS n(k)",
    (
        "WITH RECURSIVE r(n, m) AS (SELECT i, v FROM t UNION ALL SELECT n + 100, m FROM r "
        "WHERE n < 50) SELECT n, m FROM r"
    ),
)


@pytest.fixture
def connection() -> Iterator[duckdb.DuckDBPyConnection]:
    """Provides a DuckDB connection with one table of nested values."""
    with duckdb.connect() as opened:
        opened.execute(CREATE_SAMPLE)
        yield opened


def _compiled_sql(
    evaluator: BatchEvaluatorClient, source: str, target: str, sql: str
) -> str:
    """Compiles one statement that must succeed and returns its SQL.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        target: Target dialect.
        sql: Source SQL.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "compiled", (sql, response)
    return response["sql"]


@pytest.mark.parametrize("sql", DUCKDB_QUERIES)
def test_duckdb_round_trips_return_the_same_rows(
    evaluator: BatchEvaluatorClient, connection: duckdb.DuckDBPyConnection, sql: str
) -> None:
    """Runs the source and the emitted query over full, empty, and NULL values.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        connection: DuckDB connection with the sample table.
        sql: DuckDB query.
    """
    emitted = _compiled_sql(evaluator, "duckdb", "duckdb", sql)
    expected = connection.execute(sql)
    names = [column[0] for column in expected.description]
    rows = expected.fetchall()
    actual = connection.execute(emitted)
    assert actual.fetchall() == rows
    if " AS " in sql:
        assert [column[0] for column in actual.description] == names


@pytest.mark.parametrize(("dialect", "sql"), SELF_FORMS)
def test_nested_forms_keep_their_sqlglot_tree(
    evaluator: BatchEvaluatorClient, dialect: str, sql: str
) -> None:
    """Compares the source and emitted trees on the source dialect.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        dialect: Source and target dialect.
        sql: Source SQL.
    """
    emitted = _compiled_sql(evaluator, dialect, dialect, sql)
    _assert_same_meaning(sql, emitted, dialect, sql)


@pytest.mark.parametrize("target", ["databricks", "spark"])
def test_list_positions_keep_their_base_on_spark(
    evaluator: BatchEvaluatorClient, connection: duckdb.DuckDBPyConnection, target: str
) -> None:
    """Runs the Spark lowering in DuckDB and proves that a plain subscript differs.

    Spark subscripts count from 0, so its `l[1]` is `l[2]` in DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        connection: DuckDB connection with the sample table.
        target: Spark dialect.
    """
    sql = "SELECT l[1], l[2], l[9] FROM t"
    lowered = _compiled_sql(evaluator, "duckdb", target, sql)
    translated = sqlglot.transpile(lowered, read=target, write="duckdb")[0]
    rows = connection.execute(sql).fetchall()
    assert connection.execute(translated).fetchall() == rows

    plain_subscripts = "SELECT l[2], l[3], l[10] FROM t"
    assert connection.execute(plain_subscripts).fetchall() != rows


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            (
                "SELECT s.q, v.days FROM (SELECT 1 AS q) AS s "
                "CROSS JOIN (VALUES (1), (NULL)) AS v ([days])"
            ),
            [(1, 1), (1, None)],
        ),
        ("WITH c (a, b) AS (SELECT 1, 'x') SELECT b, a FROM c", [("x", 1)]),
        ("SELECT p.b FROM (SELECT 1, 2) AS p (a, b)", [(2,)]),
    ],
)
def test_tsql_column_lists_run_on_duckdb(
    evaluator: BatchEvaluatorClient, sql: str, expected: list[tuple[object, ...]]
) -> None:
    """Runs lowered T-SQL row constructors and column lists.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: T-SQL query.
        expected: Rows that T-SQL returns.
    """
    lowered = _compiled_sql(evaluator, "tsql", "duckdb", sql)
    assert duckdb.execute(lowered).fetchall() == expected


@pytest.mark.parametrize(("source", "target", "sql", "reason"), FAIL_CLOSED)
def test_unproven_nested_forms_fail_closed(
    evaluator: BatchEvaluatorClient, source: str, target: str, sql: str, reason: str
) -> None:
    """Verifies that a form without a proven equivalent never emits SQL.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        target: Target dialect.
        sql: Source SQL.
        reason: Expected reason code.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "failed_closed", (sql, response["sql"])
    assert response["reason_code"] == reason


@pytest.mark.parametrize("sql", LINEAGE_QUERIES)
def test_nested_lineage_covers_duckdb_perturbation(
    evaluator: BatchEvaluatorClient, connection: duckdb.DuckDBPyConnection, sql: str
) -> None:
    """Changes one column at a time and checks that changed outputs list it.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        connection: DuckDB connection with the sample table.
        sql: DuckDB query.
    """
    outputs = compile_sql(evaluator, "duckdb", "duckdb", sql)["outputs"]
    assert all(not output["unresolved"] for output in outputs)
    baseline = connection.execute(sql).fetchall()
    seen: set[str] = set()

    for column, changed in (
        ("i", "i + 1"),
        ("l", "[77, 20]"),
        ("s", "{'a': 99, 'b': NULL}"),
        ("v", "'changed'"),
    ):
        replaced = f"(SELECT * REPLACE ({changed} AS {column}) FROM t)"
        connection.execute(f"CREATE OR REPLACE TEMP TABLE changed AS {replaced}")
        rows = connection.execute(sql.replace("FROM t", "FROM changed")).fetchall()
        for position, output in enumerate(outputs):
            before = sorted(repr(row[position]) for row in baseline)
            after = sorted(repr(row[position]) for row in rows)
            if before != after:
                assert f"t.{column}" in output["inputs"], (output, column)
                seen.add(output["name"])

    assert seen == {output["name"] for output in outputs if output["inputs"]}
