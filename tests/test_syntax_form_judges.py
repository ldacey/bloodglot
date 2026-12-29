"""Judges for raw strings, regular expression operators, GROUP BY ALL, and keyword names."""

from __future__ import annotations

import re
import sqlite3
from typing import cast

import duckdb
import pytest
import sqlglot
from conftest import compile_sql
from sqlglot import exp
from test_external_judges import (
    BatchEvaluatorClient,
    _assert_same_meaning,
)

RAW_TEXTS = (
    r"\d+",
    r"([^0-9])\s*$",
    r"C:\temp\new",
    r"\\server\share",
    "\\x41\\101\\z",
    r"100\%",
    'say "hi"',
    "ends\\",
    "two\nlines\tand a tab",
    "",
)
RAW_LITERALS = [
    (source, f"{prefix}{quote}{text}{quote}", text)
    for source, prefix, quote in (
        ("databricks", "r", "'"),
        ("spark", "R", "'"),
        ("databricks", "R", '"'),
        ("bigquery", "r", "'''"),
    )
    for text in RAW_TEXTS
    if quote[0] not in text and not (source == "bigquery" and text.endswith("\\"))
]
LITERAL_TARGETS = (
    "databricks",
    "spark",
    "snowflake",
    "bigquery",
    "hive",
    "mysql",
    "duckdb",
    "postgres",
)
KEYWORD_NAMES = (
    "GROUPS",
    "ROWS",
    "RANGE",
    "PERCENT",
    "TIES",
    "PARTITION",
    "OVER",
    "WINDOW",
    "PIVOT",
    "UNPIVOT",
    "OFFSET",
    "SET",
    "END",
    "QUALIFY",
    "VALUES",
    "LIMIT",
    "FETCH",
    "INNER",
    "OUTER",
    "CROSS",
    "LEFT",
    "RIGHT",
    "FULL",
    "SEMI",
    "ANTI",
)
RELATION_NAMES = frozenset(
    {
        "GROUPS",
        "ROWS",
        "RANGE",
        "PERCENT",
        "TIES",
        "PARTITION",
        "OVER",
        "WINDOW",
        "PIVOT",
        "UNPIVOT",
        "OFFSET",
        "SET",
        "END",
        "QUALIFY",
    }
)
SALES_ROWS = [("a", 1, 10), ("a", 1, 5), ("b", 2, None), (None, 2, 7)]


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
    assert response["status"] == "compiled", (sql, response["diagnostics"])
    return response["sql"]


def _literal_value(sql: str, dialect: str) -> str:
    """Evaluates a constant text expression through DuckDB after sqlglot translates it.

    Args:
        sql: Query with one text output.
        dialect: Dialect of the query.
    """
    translated = sqlglot.transpile(sql, read=dialect, write="duckdb")[0]
    row = duckdb.execute(translated).fetchone()
    assert row is not None
    return row[0]


@pytest.mark.parametrize("target", LITERAL_TARGETS)
@pytest.mark.parametrize(("source", "literal", "text"), RAW_LITERALS)
def test_raw_string_text_survives_on_every_target(
    evaluator: BatchEvaluatorClient, source: str, literal: str, text: str, target: str
) -> None:
    """Verifies that the lowered literal holds the exact characters between the raw quotes.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Dialect with raw strings.
        literal: Raw string literal.
        text: Characters between the delimiters.
        target: Target dialect.
    """
    emitted = _compiled_sql(evaluator, source, target, f"SELECT {literal} AS v")
    assert _literal_value(emitted, target) == text


def test_raw_string_patterns_replace_the_same_text_in_duckdb(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies that a raw pattern works in DuckDB while a decoded escape does not.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sql = "SELECT regexp_replace('ab12c3', r'\\d+', '#') AS v"
    lowered = _compiled_sql(evaluator, "databricks", "duckdb", sql)
    assert duckdb.execute(lowered).fetchall() == [
        (re.sub(r"\d+", "#", "ab12c3"),)
    ]

    plain = _compiled_sql(evaluator, "databricks", "duckdb", sql.replace("r'", "'"))
    assert duckdb.execute(plain).fetchall() == [("ab12c3",)]


@pytest.mark.parametrize("operator", ["RLIKE", "REGEXP"])
@pytest.mark.parametrize(
    "dialect", ["databricks", "spark", "hive", "mysql", "snowflake"]
)
def test_regular_expression_operators_keep_their_tree(
    evaluator: BatchEvaluatorClient, dialect: str, operator: str
) -> None:
    """Verifies the operands, the negation, and the binding of the operators.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        dialect: Source and target dialect.
        operator: Operator spelling.
    """
    sql = (
        f"SELECT CASE WHEN a {operator} '^x' THEN 1 END, a NOT {operator} b FROM t "
        f"WHERE NOT a {operator} 'y' OR a || b {operator} c AND d = 1"
    )
    emitted = _compiled_sql(evaluator, dialect, dialect, sql)
    _assert_same_meaning(sql, emitted, dialect, sql)
    swapped = emitted.replace(" NOT RLIKE ", " RLIKE ")
    with pytest.raises(AssertionError):
        _assert_same_meaning(sql, swapped, dialect, sql)


def test_sqlite_runs_the_emitted_regexp_operator(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies the operator in SQLite with a host function that searches the subject.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = sqlite3.connect(":memory:")
    connection.create_function(
        "REGEXP", 2, lambda pattern, text: re.search(pattern, text) is not None
    )
    sql = "SELECT 'abc' REGEXP '^b', 'abc' REGEXP 'b', 'abc' NOT REGEXP 'z'"
    emitted = _compiled_sql(evaluator, "sqlite", "sqlite", sql)
    assert connection.execute(emitted).fetchall() == [(0, 1, 1)]


def test_unproven_regular_expressions_fail_closed_across_engines(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies that a word boundary and an unlisted engine have no lowering.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sql = r"SELECT a RLIKE '\\ba' FROM t"
    for source, target in (
        ("databricks", "duckdb"),
        ("databricks", "snowflake"),
        ("snowflake", "databricks"),
        ("mysql", "duckdb"),
    ):
        response = compile_sql(evaluator, source, target, sql)
        assert response["reason_code"] == "unsupported_construct", (source, target)
    assert _compiled_sql(evaluator, "databricks", "spark", sql) == sql


@pytest.mark.parametrize("source", ["databricks", "spark", "snowflake", "duckdb"])
@pytest.mark.parametrize(
    ("outputs", "keys"),
    [
        ("region, SUM(amount) AS total", "region"),
        ("region, zone + 1 AS next_zone, COUNT(*) AS n", "region, zone + 1"),
        ("region, 'x' AS tag, MAX(amount) AS top", "region"),
        ("region, zone", "region, zone"),
        ("SUM(amount) + 1 AS total, COUNT(*) AS n", ""),
    ],
)
def test_group_by_all_returns_the_rows_of_explicit_keys(
    evaluator: BatchEvaluatorClient, source: str, outputs: str, keys: str
) -> None:
    """Verifies GROUP BY ALL in DuckDB against a query that names its keys.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        outputs: SELECT list.
        keys: Grouping keys that the vendor documents derive from the list.
    """
    connection = duckdb.connect()
    connection.execute("CREATE TABLE sales (region VARCHAR, zone INT, amount INT)")
    lowered = _compiled_sql(
        evaluator, source, "duckdb", f"SELECT {outputs} FROM sales GROUP BY ALL"
    )
    assert "GROUP BY ALL" in lowered
    explicit = f"SELECT {outputs} FROM sales" + (f" GROUP BY {keys}" if keys else "")

    for rows in ([], SALES_ROWS):
        if rows:
            connection.executemany("INSERT INTO sales VALUES (?, ?, ?)", rows)
        actual, expected = (
            sorted(connection.execute(sql).fetchall(), key=repr)
            for sql in (lowered, explicit)
        )
        assert actual == expected


@pytest.mark.parametrize(
    ("source", "target", "outputs"),
    [
        ("databricks", "duckdb", "region, SUM(amount) + zone AS mixed"),
        ("databricks", "duckdb", "1 AS one, COUNT(*) AS n"),
        ("databricks", "duckdb", "COUNT(*) AS n, n"),
        ("databricks", "duckdb", "region, SUM(amount) OVER () AS running"),
        ("databricks", "duckdb", "*"),
        ("databricks", "bigquery", "COUNT(*) AS n"),
        ("databricks", "tsql", "region, COUNT(*) AS n"),
        ("databricks", "postgres", "region, COUNT(*) AS n"),
    ],
)
def test_group_by_all_without_proven_keys_fails_closed(
    evaluator: BatchEvaluatorClient, source: str, target: str, outputs: str
) -> None:
    """Verifies that outputs whose keys differ between dialects do not compile.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        target: Target dialect.
        outputs: SELECT list.
    """
    sql = f"SELECT {outputs} FROM sales GROUP BY ALL"
    response = compile_sql(evaluator, source, target, sql)
    assert response["reason_code"] == "unsupported_construct", response["sql"]
    assert compile_sql(evaluator, source, source, sql)["status"] == "compiled"


def _name_query(word: str) -> str:
    """Builds a query that uses a keyword as every kind of name that it can be.

    Args:
        word: Keyword.
    """
    if word not in RELATION_NAMES:
        return f"SELECT t.{word}, {word} AS {word} FROM (SELECT 1 AS {word}) AS t"
    return (
        f"WITH {word} AS (SELECT 1 AS {word}) "
        f"SELECT {word}.{word}, {word} AS {word} FROM {word} AS {word}"
    )


@pytest.mark.parametrize("word", KEYWORD_NAMES)
def test_databricks_keyword_names_run_on_real_engines(
    evaluator: BatchEvaluatorClient, word: str
) -> None:
    """Verifies that lowered names parse and return their value in DuckDB and SQLite.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        word: Keyword used as a name.
    """
    sql = _name_query(word)
    duckdb_sql = _compiled_sql(evaluator, "databricks", "duckdb", sql)
    assert duckdb.execute(duckdb_sql).fetchall() == [(1, 1)], duckdb_sql

    sqlite_sql = _compiled_sql(evaluator, "databricks", "sqlite", sql)
    assert sqlite3.connect(":memory:").execute(sqlite_sql).fetchall() == [(1, 1)]

    for target in ("databricks", "snowflake", "bigquery", "postgres", "tsql"):
        emitted = _compiled_sql(evaluator, "databricks", target, sql)
        parsed = sqlglot.parse_one(emitted, read=target)
        assert isinstance(parsed, exp.Select)
        assert {name.lower() for name in parsed.named_selects} == {word.lower()}


@pytest.mark.parametrize("word", KEYWORD_NAMES)
def test_accepted_source_names_are_valid_in_their_engine(
    evaluator: BatchEvaluatorClient, word: str
) -> None:
    """Verifies that DuckDB and SQLite run every keyword name that the parser accepts for them.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        word: Keyword used as a name.
    """
    sql = _name_query(word)
    if compile_sql(evaluator, "duckdb", "duckdb", sql)["status"] == "compiled":
        assert duckdb.execute(sql).fetchall() == [(1, 1)]
        bare = f"SELECT 1 {word}"
        if compile_sql(evaluator, "duckdb", "duckdb", bare)["status"] == "compiled":
            assert duckdb.execute(bare).fetchall() == [(1,)]
    if compile_sql(evaluator, "sqlite", "sqlite", sql)["status"] == "compiled":
        assert sqlite3.connect(":memory:").execute(sql).fetchall() == [(1, 1)]


@pytest.mark.parametrize("dialect", ["databricks", "spark", "bigquery"])
def test_struct_fields_keep_their_names_and_lineage(
    evaluator: BatchEvaluatorClient, dialect: str
) -> None:
    """Verifies aliased struct fields against sqlglot and their base columns.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        dialect: Source and target dialect.
    """
    sql = "SELECT STRUCT(t.x AS name, t.y, STRUCT(CAST(t.z AS INT) AS inner_z) AS nested) AS packed FROM t"
    response = compile_sql(evaluator, dialect, dialect, sql)
    assert response["status"] == "compiled", response["diagnostics"]
    _assert_same_meaning(sql, response["sql"], dialect, sql)
    (output,) = cast("dict[str, list[dict[str, object]]]", response)["outputs"]
    assert output["inputs"] == ["t.x", "t.y", "t.z"]


def test_quoted_units_and_interval_names_run_in_duckdb(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies a text unit and the column name interval against the source query.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sql = (
        "SELECT EXTRACT('hour' FROM t.x) AS interval, t.x + INTERVAL 1 DAY AS later "
        "FROM (SELECT TIMESTAMP '2026-03-04 05:06:07' AS x) AS t ORDER BY interval"
    )
    response = compile_sql(evaluator, "duckdb", "duckdb", sql)
    assert response["status"] == "compiled", response["diagnostics"]
    assert (
        duckdb.execute(response["sql"]).fetchall() == duckdb.execute(sql).fetchall()
    )
    _assert_same_meaning(sql, response["sql"], "duckdb", sql)

    traced = compile_sql(evaluator, "duckdb", "duckdb", "SELECT t.x AS interval FROM t")
    (output,) = cast("dict[str, list[dict[str, object]]]", traced)["outputs"]
    assert (output["name"], output["inputs"]) == ("interval", ["t.x"])
