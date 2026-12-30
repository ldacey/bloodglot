"""Statement judges that check written targets, options, and stored rows."""

from __future__ import annotations

import datetime as dt
import re
from collections import Counter
from collections.abc import Iterator
from typing import TypedDict, cast

import duckdb
import pytest
import sqlglot
from conftest import compile_sql
from sqlglot import exp
from test_external_judges import (
    CORPUS_DIR,
    SQLGLOT_TO_BLOODGLOT_DIALECT,
    BatchEvaluatorClient,
    _assert_same_meaning,
    _canonical_ast,
    _evaluate_batch,
    _read_sqlglot_pairs,
    _sql_file_dialect,
    _statement_payload,
)

QUERY = "SELECT o.id, SUM(o.amt) AS total FROM src.orders AS o GROUP BY o.id"
CTE_QUERY = "WITH recent AS (SELECT id, amt FROM src.orders) SELECT id, amt FROM recent"
SELF_STATEMENTS = (
    (
        "databricks",
        f"CREATE OR REPLACE VIEW main.sales.v COMMENT 'It\\'s \"new\"\\n50\\\\%' AS {QUERY}",
    ),
    (
        "databricks",
        f"CREATE VIEW IF NOT EXISTS v (id COMMENT 'key', total) COMMENT 'c' TBLPROPERTIES ('k' = 'v', 'n' = 1) AS {QUERY}",
    ),
    (
        "databricks",
        f"CREATE OR REPLACE TABLE main.sales.t CLUSTER BY (id, total) COMMENT 'c' AS {QUERY}",
    ),
    (
        "databricks",
        f"CREATE TABLE t CLUSTER BY AUTO TBLPROPERTIES ('delta.appendOnly' = TRUE) AS {CTE_QUERY}",
    ),
    (
        "databricks",
        f"CREATE TABLE IF NOT EXISTS s.t USING DELTA PARTITIONED BY (id) LOCATION 's3://bucket/t' AS {QUERY}",
    ),
    ("databricks", f"INSERT INTO s.t (id, total) {QUERY}"),
    ("databricks", f"INSERT OVERWRITE TABLE s.t {QUERY}"),
    (
        "spark",
        f"CREATE TABLE t USING PARQUET PARTITIONED BY (id) COMMENT 'c' AS {QUERY}",
    ),
    (
        "spark",
        "WITH recent AS (SELECT id FROM src.orders) INSERT INTO t SELECT id FROM recent",
    ),
    (
        "hive",
        f"CREATE VIEW IF NOT EXISTS v (id COMMENT 'key', total) COMMENT 'c' AS {QUERY}",
    ),
    ("hive", f"INSERT OVERWRITE TABLE s.t {QUERY}"),
    (
        "snowflake",
        f"CREATE OR REPLACE VIEW s.v (id COMMENT 'key', total) COMMENT = 'c' AS {QUERY}",
    ),
    ("snowflake", f"CREATE OR REPLACE TABLE s.t COMMENT = 'c' AS {QUERY}"),
    ("snowflake", f"INSERT OVERWRITE INTO s.t (id, total) {QUERY}"),
    ("trino", f"CREATE OR REPLACE VIEW v COMMENT 'it''s' AS {QUERY}"),
    (
        "tsql",
        f"CREATE OR ALTER VIEW [src].[v] ([id], total) WITH SCHEMABINDING AS {QUERY}",
    ),
    (
        "tsql",
        "WITH recent AS (SELECT id FROM src.orders) INSERT INTO dbo.t (id) SELECT id FROM recent",
    ),
    ("teradata", f"REPLACE VIEW s.v AS {QUERY}"),
    (
        "bigquery",
        "CREATE TABLE d.t AS SELECT id FROM src.orders EXCEPT DISTINCT SELECT id FROM src.old",
    ),
    ("duckdb", f"CREATE OR REPLACE TABLE t AS {CTE_QUERY}"),
    ("sqlite", f"CREATE VIEW IF NOT EXISTS v AS {QUERY}"),
    ("mysql", f"INSERT INTO t (id, total) {QUERY}"),
    (
        "databricks",
        "CREATE SCHEMA IF NOT EXISTS main.sales COMMENT 'It\\'s \"new\"'",
    ),
    (
        "databricks",
        "CREATE DATABASE sales COMMENT 'c' LOCATION '/d'",
    ),
    ("spark", "CREATE SCHEMA IF NOT EXISTS sales"),
    ("hive", "CREATE DATABASE IF NOT EXISTS sales COMMENT 'c'"),
    ("snowflake", "CREATE OR REPLACE SCHEMA d.s COMMENT = 'c'"),
    ("snowflake", "CREATE DATABASE IF NOT EXISTS d"),
    ("tsql", "CREATE SCHEMA [Sales]"),
    ("duckdb", "CREATE SCHEMA IF NOT EXISTS c.s"),
    ("databricks", "INSERT INTO s.t (id, total) VALUES (1, 'a'), (-2, NULL)"),
    ("databricks", "INSERT OVERWRITE TABLE s.t VALUES (1.5, r'\\d', DATE '2020-01-01')"),
    ("spark", "INSERT INTO t VALUES ((SELECT MAX(id) FROM src.orders), 1)"),
    ("snowflake", "INSERT OVERWRITE INTO s.t (id) VALUES (1), (2)"),
    ("tsql", "INSERT INTO [dbo].[t] ([id], total) VALUES (@id, 1 + 2)"),
    ("oracle", "INSERT INTO t (id) VALUES (1)"),
    ("postgres", "INSERT INTO t VALUES (1, TRUE), (2, FALSE)"),
)
COMMENT_TARGETS = ("databricks", "spark", "hive", "snowflake", "trino")
PLAIN_TABLE_TARGETS = (
    "databricks",
    "spark",
    "duckdb",
    "snowflake",
    "trino",
    "postgres",
)
MIN_PAIR_STATEMENTS_COMPILED = {"CREATE": 20, "INSERT": 17, "REPLACE": 1}
MIN_SQLFLUFF_STATEMENT_FILES_COMPILED = 15


class StatementEntry(TypedDict):
    """Kind and write target of one compiled statement."""

    kind: str
    target: str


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


def _table_name(table: exp.Table) -> str:
    """Returns the dotted lowercase name of a table.

    Args:
        table: Parsed sqlglot table.
    """
    return ".".join(part.name for part in table.parts).lower()


def _expected_statement(statement: exp.Expr) -> tuple[StatementEntry, list[str]]:
    """Reads the kind, the target, and the read tables of a statement with sqlglot.

    Args:
        statement: Parsed CREATE or INSERT statement.
    """
    if isinstance(statement, exp.Create):
        kind = f"create_{statement.kind.lower()}"
    else:
        assert isinstance(statement, exp.Insert)
        kind = "insert_overwrite" if statement.args.get("overwrite") else "insert_into"
    target = statement.this
    table = target if isinstance(target, exp.Table) else target.find(exp.Table)

    cte_names = {cte.alias.lower() for cte in statement.find_all(exp.CTE)}
    scans = {
        _table_name(scan) for scan in statement.find_all(exp.Table) if scan is not table
    }
    return {"kind": kind, "target": _table_name(table)}, sorted(scans - cte_names)


@pytest.mark.parametrize(("dialect", "sql"), SELF_STATEMENTS)
def test_statement_round_trip_and_target_match_sqlglot(
    evaluator: BatchEvaluatorClient, dialect: str, sql: str
) -> None:
    """Verifies same-dialect meaning, the reported write target, and the read tables.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        dialect: Source and target dialect.
        sql: Source statement.
    """
    response = compile_sql(evaluator, dialect, dialect, sql)
    assert response["status"] == "compiled", response["diagnostics"]
    _assert_same_meaning(sql, response["sql"], dialect, sql)

    statement, read_tables = _expected_statement(sqlglot.parse_one(sql, read=dialect))
    (reported,) = cast("dict[str, list[StatementEntry]]", response)["statements"]
    assert {
        "kind": reported["kind"],
        "target": reported["target"].lower(),
    } == statement
    assert [name.lower() for name in response["physical_tables"]] == read_tables


def test_bare_cluster_column_gains_parentheses(evaluator: BatchEvaluatorClient) -> None:
    """Verifies that CLUSTER BY with one bare column means a list of that column.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    bare = f"CREATE OR REPLACE TABLE s.t CLUSTER BY id COMMENT 'c' AS {QUERY}"
    emitted = _compiled_sql(evaluator, "databricks", "databricks", bare)
    _assert_same_meaning(
        bare.replace("BY id COMMENT", "BY (id) COMMENT"), emitted, "databricks", bare
    )


@pytest.mark.parametrize("kind", ["VIEW", "TABLE"])
@pytest.mark.parametrize("target", COMMENT_TARGETS)
def test_comments_keep_their_text_on_every_target(
    evaluator: BatchEvaluatorClient, target: str, kind: str
) -> None:
    """Verifies that sqlglot reads the same comment text from each lowered statement.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Target dialect with a comment clause.
        kind: Created object kind.
    """
    sql = f"CREATE {kind} v COMMENT 'it\\'s a \\\\ path' AS SELECT 1 AS n"
    emitted = _compiled_sql(evaluator, "databricks", target, sql)
    parsed = sqlglot.parse_one(emitted, read=target)
    assert isinstance(parsed, exp.Create)

    comment = parsed.find(exp.SchemaCommentProperty)
    assert comment is not None
    assert comment.this.name == "it's a \\ path"


@pytest.mark.parametrize("target", PLAIN_TABLE_TARGETS)
def test_plain_table_statement_parses_on_every_target(
    evaluator: BatchEvaluatorClient, target: str
) -> None:
    """Verifies the statement kind and the query of a plain CREATE TABLE AS.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Target dialect with CREATE TABLE AS.
    """
    emitted = _compiled_sql(
        evaluator, "databricks", target, f"CREATE TABLE s.t AS {CTE_QUERY}"
    )
    parsed = sqlglot.parse_one(emitted, read=target)
    assert isinstance(parsed, exp.Create)
    assert parsed.kind == "TABLE"
    assert parsed.expression.sql() == CTE_QUERY

    formats = [prop.this.name for prop in parsed.find_all(exp.FileFormatProperty)]
    assert formats == (["DELTA"] if target == "spark" else [])


@pytest.fixture
def warehouse() -> Iterator[duckdb.DuckDBPyConnection]:
    """Provides a DuckDB database with one source table."""
    connection = duckdb.connect()
    connection.execute("CREATE SCHEMA src")
    connection.execute("CREATE TABLE src.orders (id INT, amt INT)")
    connection.execute("INSERT INTO src.orders VALUES (1, 10), (1, 5), (2, NULL)")
    yield connection
    connection.close()


def test_created_objects_hold_the_query_rows_in_duckdb(
    evaluator: BatchEvaluatorClient, warehouse: duckdb.DuckDBPyConnection
) -> None:
    """Verifies replace and if-not-exists rules by running the lowered SQL.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB database with one source table.
    """
    for kind in ("TABLE", "VIEW"):
        name = f"created_{kind.lower()}"
        totals = f"CREATE OR REPLACE {kind} {name} AS {QUERY}"
        ids = f"CREATE {kind} IF NOT EXISTS {name} AS SELECT id FROM src.orders"
        for sql in (totals, totals, ids):
            warehouse.execute(_compiled_sql(evaluator, "databricks", "duckdb", sql))
        rows = warehouse.execute(f"SELECT id, total FROM {name} ORDER BY id").fetchall()
        assert rows == [(1, 15), (2, None)]


@pytest.mark.parametrize(
    ("source", "sql"),
    [
        ("databricks", "INSERT INTO t (b, a) SELECT 7, 'x' UNION ALL SELECT 8, 'y'"),
        (
            "tsql",
            "WITH c AS (SELECT id FROM src.orders WHERE amt = 5) INSERT INTO t (b, a) SELECT 7, 'x' FROM c UNION ALL SELECT 8, 'y' FROM c",
        ),
        (
            "duckdb",
            "INSERT INTO t (b, a) WITH c AS (SELECT 7 AS n, 'x' AS s UNION ALL SELECT 8, 'y') SELECT n, s FROM c",
        ),
    ],
)
def test_insert_stores_named_columns_in_duckdb(
    evaluator: BatchEvaluatorClient,
    warehouse: duckdb.DuckDBPyConnection,
    source: str,
    sql: str,
) -> None:
    """Verifies the column mapping and the default of an omitted column.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB database with one source table.
        source: Source dialect.
        sql: Source INSERT statement.
    """
    warehouse.execute("CREATE TABLE t (a VARCHAR, b INT, c INT)")
    warehouse.execute(_compiled_sql(evaluator, source, "duckdb", sql))
    rows = warehouse.execute("SELECT a, b, c FROM t ORDER BY b").fetchall()
    assert rows == [("x", 7, None), ("y", 8, None)]


@pytest.mark.parametrize("source", ["databricks", "snowflake", "tsql"])
def test_schemas_and_value_rows_store_the_same_rows_in_duckdb(
    evaluator: BatchEvaluatorClient,
    warehouse: duckdb.DuckDBPyConnection,
    source: str,
) -> None:
    """Verifies a created schema and the rows that VALUES stores in it.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB database with one source table.
        source: Source dialect.
    """
    guard = "" if source == "tsql" else "IF NOT EXISTS "
    created = _compiled_sql(
        evaluator, source, "duckdb", f"CREATE SCHEMA {guard}landing"
    )
    for _ in range(2 if guard else 1):
        warehouse.execute(created)
    warehouse.execute("CREATE TABLE landing.t (a VARCHAR, b INT, d DATE, c INT)")

    rows = "(7, 'it''s', CAST('2020-01-31' AS DATE)), (-8, NULL, NULL)"
    if source == "databricks":
        rows = rows.replace("''", "\\'")
    sql = f"INSERT INTO landing.t (b, a, d) VALUES {rows}"
    warehouse.execute(_compiled_sql(evaluator, source, "duckdb", sql))
    assert warehouse.execute("SELECT * FROM landing.t ORDER BY b").fetchall() == [
        (None, -8, None, None),
        ("it's", 7, dt.date(2020, 1, 31), None),
    ]


def test_mixed_value_rows_fail_closed_because_duckdb_casts_each_row(
    evaluator: BatchEvaluatorClient, warehouse: duckdb.DuckDBPyConnection
) -> None:
    """Verifies that DuckDB stores rows of mixed types differently from one shared type.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB database with one source table.
    """
    warehouse.execute("CREATE TABLE texts (v VARCHAR)")
    warehouse.execute("INSERT INTO texts VALUES (1), (2.5)")
    stored = warehouse.execute("SELECT v FROM texts ORDER BY v").fetchall()
    shared = warehouse.execute(
        "SELECT CAST(v AS VARCHAR) FROM (VALUES (1), (2.5)) AS t(v) ORDER BY 1"
    ).fetchall()
    assert stored != shared

    for rows in ("(1), (2.5)", "(1), ('a')", "(1.5)"):
        response = compile_sql(
            evaluator, "databricks", "duckdb", f"INSERT INTO texts VALUES {rows}"
        )
        assert response["reason_code"] == "operator_ambiguous", rows


def test_insert_of_fractions_fails_closed_because_duckdb_rounds(
    evaluator: BatchEvaluatorClient, warehouse: duckdb.DuckDBPyConnection
) -> None:
    """Verifies the stored value that makes an untyped cross-dialect INSERT unsafe.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        warehouse: DuckDB database with one source table.
    """
    sql = "INSERT INTO whole SELECT amt FROM src.prices"
    warehouse.execute("CREATE TABLE whole (amt INT)")
    warehouse.execute("CREATE TABLE src.prices AS SELECT 2.7 AS amt")
    warehouse.execute(sql)
    databricks_value = int(2.7)
    assert warehouse.execute("SELECT amt FROM whole").fetchall() != [
        (databricks_value,)
    ]

    for column_types in ({}, {"amt": "DECIMAL(9, 2)"}):
        response = compile_sql(evaluator, "databricks", "duckdb", sql, column_types)
        assert response["reason_code"] == "operator_ambiguous"
    typed = compile_sql(evaluator, "databricks", "duckdb", sql, {"amt": "INT"})
    assert typed["sql"] == sql
    assert compile_sql(evaluator, "tsql", "databricks", sql)["sql"] == sql


@pytest.mark.parametrize(
    ("source", "target", "sql", "reason_code"),
    [
        (
            "databricks",
            "databricks",
            "CREATE SCHEMA s MANAGED LOCATION 's3://bucket/s'",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "CREATE SCHEMA s COMMENT 'c'",
            "unsupported_construct",
        ),
        (
            "databricks",
            "tsql",
            "CREATE SCHEMA IF NOT EXISTS s",
            "unsupported_construct",
        ),
        ("snowflake", "databricks", "CREATE DATABASE d", "unsupported_construct"),
        ("databricks", "databricks", "CREATE TABLE t LIKE u", "unsupported_statement"),
        (
            "databricks",
            "databricks",
            "CREATE FUNCTION f(s STRING) RETURNS STRING LANGUAGE PYTHON AS $$ return s $$",
            "unsupported_statement",
        ),
        (
            "databricks",
            "databricks",
            "MERGE INTO t USING u ON t.a = u.a WHEN MATCHED THEN DELETE",
            "unsupported_statement",
        ),
        ("databricks", "databricks", "GRANT SELECT ON TABLE t TO analyst", "unsupported_statement"),
        ("databricks", "databricks", "REVOKE SELECT ON TABLE t FROM analyst", "unsupported_statement"),
        ("databricks", "databricks", "SHOW TABLES", "unsupported_statement"),
        ("databricks", "databricks", "DESCRIBE TABLE t", "unsupported_statement"),
        ("databricks", "databricks", "EXPLAIN SELECT 1", "unsupported_statement"),
        ("postgres", "postgres", "SET search_path TO public", "unsupported_statement"),
        ("mysql", "duckdb", "USE analytics", "unsupported_statement"),
        ("tsql", "duckdb", "DECLARE @x INT", "unsupported_statement"),
        ("tsql", "duckdb", "BEGIN SELECT 1 END", "unsupported_statement"),
        (
            "postgres",
            "postgres",
            "CREATE PROCEDURE p() LANGUAGE SQL AS $$ SELECT 1 $$",
            "unsupported_statement",
        ),
        (
            "databricks",
            "databricks",
            "INSERT INTO t VALUES (DEFAULT)",
            "unsupported_construct",
        ),
        (
            "databricks",
            "databricks",
            "INSERT INTO t VALUES (1, 2), (3)",
            "arity_invalid",
        ),
        (
            "databricks",
            "snowflake",
            "INSERT INTO t VALUES (UPPER('a'))",
            "unsupported_construct",
        ),
        (
            "databricks",
            "databricks",
            "CREATE VIEW v WITH METRICS LANGUAGE YAML AS $$ version: 1 $$",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "CREATE VIEW v COMMENT 'c' AS SELECT 1 AS n",
            "unsupported_construct",
        ),
        (
            "databricks",
            "snowflake",
            "CREATE TABLE t CLUSTER BY (n) AS SELECT 1 AS n",
            "unsupported_construct",
        ),
        (
            "databricks",
            "snowflake",
            "CREATE VIEW v TBLPROPERTIES ('k' = 'v') AS SELECT 1 AS n",
            "unsupported_construct",
        ),
        (
            "databricks",
            "tsql",
            "CREATE TABLE t AS SELECT 1 AS n",
            "unsupported_construct",
        ),
        (
            "databricks",
            "duckdb",
            "INSERT OVERWRITE t SELECT 1 AS n",
            "unsupported_construct",
        ),
        (
            "tsql",
            "databricks",
            "CREATE VIEW v WITH SCHEMABINDING AS SELECT a FROM dbo.t",
            "unsupported_construct",
        ),
        (
            "databricks",
            "tsql",
            "INSERT INTO c WITH c AS (SELECT 1 AS n) SELECT n FROM c",
            "name_ambiguous",
        ),
    ],
)
def test_statements_without_an_equivalent_fail_closed(
    evaluator: BatchEvaluatorClient,
    source: str,
    target: str,
    sql: str,
    reason_code: str,
) -> None:
    """Verifies the reason code of statements that have no proven lowering.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect.
        target: Target dialect.
        sql: Source statement.
        reason_code: Expected reason code.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "failed_closed", response["sql"]
    assert response["sql"] == ""
    assert response["reason_code"] == reason_code
    statements = cast("dict[str, list[StatementEntry]]", response)["statements"]
    assert len(statements) == 1
    assert statements[0]["status"] == "failed_closed"


def test_corpus_statement_counts_do_not_drop() -> None:
    """Verifies how many corpus statements that create or insert still compile."""
    pairs = [
        pair
        for pair in _read_sqlglot_pairs()
        if pair["source_dialect"] in SQLGLOT_TO_BLOODGLOT_DIALECT
    ]
    dialects = [SQLGLOT_TO_BLOODGLOT_DIALECT[pair["source_dialect"]] for pair in pairs]
    responses = _evaluate_batch(
        [
            _statement_payload(pair["source_sql"], dialect, dialect)
            for pair, dialect in zip(pairs, dialects, strict=True)
        ]
    )
    compiled = Counter(
        pair["source_sql"].split(None, 1)[0].upper()
        for pair, response in zip(pairs, responses, strict=True)
        if response["status"] == "compiled"
    )
    for keyword, minimum in MIN_PAIR_STATEMENTS_COMPILED.items():
        assert compiled[keyword] >= minimum, (keyword, compiled[keyword])

    payloads: list[dict[str, object]] = []
    for path in sorted((CORPUS_DIR / "sql" / "sqlfluff").rglob("*.sql")):
        text = path.read_text(encoding="utf-8", errors="replace")
        body = re.sub(r"\A(\s|--[^\n]*\n|/\*.*?\*/)*", "", text, flags=re.DOTALL)
        if re.match(r"(CREATE|INSERT)\b", body, re.IGNORECASE):
            _, dialect = _sql_file_dialect(path)
            payloads.append(_statement_payload(text, dialect, dialect))
    file_count = sum(
        response["status"] == "compiled" for response in _evaluate_batch(payloads)
    )
    assert file_count >= MIN_SQLFLUFF_STATEMENT_FILES_COMPILED


@pytest.mark.parametrize(
    ("left", "right", "same_meaning"),
    [
        ("INSERT INTO t (SELECT 1)", "INSERT INTO t SELECT 1", True),
        ("INSERT INTO t (a) SELECT 1", "INSERT INTO t SELECT 1", False),
        ("INSERT INTO t SELECT 1", "INSERT INTO u SELECT 1", False),
        ("INSERT INTO t VALUES (1), (2)", "INSERT INTO t VALUES (1, 2)", False),
        ("CREATE SCHEMA s", "CREATE SCHEMA IF NOT EXISTS s", False),
        ("CREATE SCHEMA s", "CREATE DATABASE s", False),
        ("CREATE VIEW v AS SELECT 1", "CREATE OR REPLACE VIEW v AS SELECT 1", False),
        ("CREATE VIEW v AS SELECT 1", "CREATE VIEW v COMMENT 'c' AS SELECT 1", False),
    ],
)
def test_statement_comparison_detects_changed_headers(
    left: str, right: str, same_meaning: bool
) -> None:
    """Verifies that the sqlglot comparison sees targets, columns, and options.

    Args:
        left: First statement.
        right: Second statement.
        same_meaning: Whether both statements mean the same.
    """
    left_ast, right_ast = (
        _canonical_ast(sqlglot.parse_one(sql, read="databricks"), "databricks")
        for sql in (left, right)
    )
    assert (left_ast == right_ast) is same_meaning
