"""Column lineage judges that compare bloodglot with sqlglot and live DuckDB runs."""

from __future__ import annotations

from typing import TypedDict, cast

import duckdb
import pytest
from sqlglot_lineage import trace_inputs
from test_external_judges import BatchEvaluatorClient

SCHEMAS = {"t": ["k", "a", "b", "c"], "u": ["k", "v", "w"]}
VALUE_COLUMNS = (("t", "a"), ("t", "b"), ("t", "c"), ("u", "v"), ("u", "w"))
QUERIES = (
    "WITH x AS (SELECT t.a AS b, t.b AS a FROM t) SELECT a, b FROM x",
    "WITH x AS (SELECT k, a + b AS s FROM t), y AS (SELECT k, s * 2 AS d FROM x) SELECT d, k FROM y",
    "SELECT d.m FROM (SELECT t.c AS m FROM t) AS d",
    "WITH x AS (SELECT * FROM t) SELECT a, c + 1 AS n FROM x",
    "WITH x AS (SELECT a, b FROM t) SELECT * FROM x",
    "WITH t AS (SELECT b AS a FROM t) SELECT a FROM t",
    "WITH x AS (SELECT k, a FROM t), y AS (SELECT k, v AS a FROM u) SELECT x.a, y.a AS v FROM x JOIN y ON x.k = y.k",
    "SELECT t.a + u.v AS s, u.w FROM t LEFT JOIN u ON t.k = u.k",
    "SELECT a AS x, 0 AS z FROM t UNION ALL SELECT v, w FROM u",
    "SELECT t.k, (SELECT MAX(u.v) FROM u WHERE u.k = t.k) AS m FROM t",
    "SELECT k, SUM(a) OVER (PARTITION BY k ORDER BY b) AS r FROM t",
    "SELECT k, SUM(a) OVER (PARTITION BY k ORDER BY b ROWS 1 PRECEDING) AS r FROM t",
    "WITH x AS (SELECT k, MAX(a) AS top FROM t GROUP BY k) SELECT CASE WHEN x.top > 5 THEN u.v ELSE u.w END AS p FROM x JOIN u ON x.k = u.k",
)
DIRECT_EXPECTATIONS = (
    (
        "SELECT t.k, SUM(t.a) OVER w AS r, MAX(t.a) OVER (w ORDER BY t.c) AS m FROM t WINDOW w AS (PARTITION BY t.b)",
        {"k": ["t.k"], "r": ["t.a", "t.b"], "m": ["t.a", "t.b", "t.c"]},
    ),
    (
        "WITH RECURSIVE r(n, d) AS (SELECT t.k, t.a FROM t UNION ALL SELECT u.k + 1, r.d + u.v FROM r JOIN u ON r.n = u.k) SELECT n, d FROM r",
        {"n": ["t.k", "u.k"], "d": ["t.a", "u.v"]},
    ),
    (
        "SELECT q.n, q.t, q.answer, t.c FROM t CROSS JOIN LATERAL (VALUES ('1.1', 'content', t.a), ('1.2', 'other', t.b)) AS q(n, t, answer)",
        {"n": [], "t": [], "answer": ["t.a", "t.b"], "c": ["t.c"]},
    ),
)


class OutputEntry(TypedDict):
    """Lineage entry of one output column."""

    name: str
    kind: str
    inputs: list[str]
    unresolved: list[str]


def _bloodglot_outputs(
    evaluator: BatchEvaluatorClient, sql: str, dialect: str
) -> list[OutputEntry]:
    """Returns the output lineage that bloodglot reports for one query.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: Source SQL query text.
        dialect: Source and target dialect.
    """
    payload: dict[str, object] = {
        "id": "lineage",
        "mode": "stmt",
        "source_lang": dialect,
        "target_dialect": dialect,
        "text": sql,
    }
    if dialect not in {"databricks", "duckdb", "spark", "snowflake"}:
        payload["allow_unverified_target"] = True
    response = evaluator.evaluate(payload)
    assert response["status"] == "compiled", response["diagnostics"]

    return cast("dict[str, list[OutputEntry]]", response)["outputs"]


@pytest.mark.parametrize("dialect", ["duckdb", "databricks", "snowflake", "tsql"])
@pytest.mark.parametrize("sql", QUERIES)
def test_output_lineage_matches_sqlglot(
    evaluator: BatchEvaluatorClient, sql: str, dialect: str
) -> None:
    """Verifies that every resolved output has the same base columns as sqlglot.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: Source SQL query text.
        dialect: Source dialect.
    """
    outputs = _bloodglot_outputs(evaluator, sql, dialect)
    claimed = {
        output["name"].lower(): {name.lower() for name in output["inputs"]}
        for output in outputs
    }

    assert all(not output["unresolved"] for output in outputs)
    assert claimed == dict(trace_inputs(sql, SCHEMAS, dialect))


@pytest.mark.parametrize(("sql", "expected"), DIRECT_EXPECTATIONS)
def test_forms_that_sqlglot_traces_wrongly_match_direct_expectations(
    evaluator: BatchEvaluatorClient, sql: str, expected: dict[str, list[str]]
) -> None:
    """Verifies named windows, recursive CTEs, and LATERAL rows without a wrong reference.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: DuckDB query.
        expected: Base columns by output name.
    """
    outputs = _bloodglot_outputs(evaluator, sql, "duckdb")
    assert {output["name"]: output["inputs"] for output in outputs} == expected
    assert all(not output["unresolved"] for output in outputs)

    for name, inputs in trace_inputs(sql, SCHEMAS, "duckdb"):
        assert inputs is None or inputs == set(expected[name])


def test_reference_skips_recursive_and_lateral_columns_only() -> None:
    """Verifies which columns the sqlglot reference leaves to direct expectations."""
    skipped = [
        [inputs is None for _, inputs in trace_inputs(sql, SCHEMAS, "duckdb")]
        for sql, _ in DIRECT_EXPECTATIONS
    ]
    assert skipped == [
        [False, False, False],
        [True, True],
        [True, True, True, False],
    ]


@pytest.mark.parametrize("sql", [*QUERIES, *(sql for sql, _ in DIRECT_EXPECTATIONS)])
def test_output_lineage_covers_duckdb_perturbation(
    evaluator: BatchEvaluatorClient, sql: str
) -> None:
    """Verifies that an output changes only when one of its reported inputs changes.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        sql: Source SQL query text.
    """
    outputs = _bloodglot_outputs(evaluator, sql, "duckdb")
    connection = duckdb.connect()
    connection.execute("CREATE TABLE t (k INT, a INT, b INT, c INT)")
    connection.execute("CREATE TABLE u (k INT, v INT, w INT)")
    rows_t = [(1, 3, 40, 500), (2, 7, 20, 600), (2, 9, 10, 700)]
    rows_u = [(1, 11, 101), (2, 13, 103)]

    def run(table: str, column: str) -> list[list[int | str | None]]:
        """Returns the sorted values of each output after one column changes.

        Args:
            table: Table that holds the changed column.
            column: Column whose values change.
        """
        connection.execute("DELETE FROM t")
        connection.execute("DELETE FROM u")
        connection.executemany("INSERT INTO t VALUES (?, ?, ?, ?)", rows_t)
        connection.executemany("INSERT INTO u VALUES (?, ?, ?)", rows_u)
        if table:
            connection.execute(f"UPDATE {table} SET {column} = 5000 - 3 * {column}")
        rows = connection.execute(sql).fetchall()

        return [
            sorted(values, key=lambda value: (value is None, value or 0))
            for values in zip(*rows, strict=True)
        ]

    baseline = run("", "")
    assert len(baseline) == len(outputs)

    for table, column in VALUE_COLUMNS:
        changed = run(table, column)
        for output, before, after in zip(outputs, baseline, changed, strict=True):
            if before != after:
                assert f"{table}.{column}" in output["inputs"]


def test_unresolved_columns_are_never_reported_as_inputs(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies that a name that needs a schema to resolve stays unresolved.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    (joined,) = _bloodglot_outputs(
        evaluator, "SELECT a FROM t JOIN u ON t.k = u.k", "duckdb"
    )
    _, swapped = _bloodglot_outputs(evaluator, "SELECT a AS b, b AS a FROM t", "duckdb")

    assert joined["inputs"] == swapped["inputs"] == []
    assert joined["unresolved"] == ["t.a", "u.a"]
    assert swapped["unresolved"] == ["t.a", "t.b"]
