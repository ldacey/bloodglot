"""Differential and live-execution judges for schema-carrying DDL, TRANSLATE, and script CatalogEnv."""

from __future__ import annotations

import datetime as dt
from typing import cast

import duckdb
import pytest
import sqlglot
from conftest import compile_sql
from sqlglot import exp
from test_external_judges import BatchEvaluatorClient

TIER1_TARGETS = (
    "duckdb",
    "databricks",
    "spark",
    "snowflake",
    "postgres",
    "trino",
    "bigquery",
)

COMMENT_DDL_TARGETS = (
    "databricks",
    "spark",
    "snowflake",
    "trino",
    "bigquery",
)

ENFORCING_KEY_TARGETS = ("duckdb", "postgres")
UNENFORCED_KEY_DIALECTS = ("snowflake", "redshift", "netezza")


def _compile_ok(
    evaluator: BatchEvaluatorClient,
    source: str,
    target: str,
    sql: str,
) -> dict[str, object]:
    """Compiles a SQL program that must succeed and returns the response payload.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source SQL dialect name.
        target: Target SQL dialect name.
        sql: Input SQL text.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "compiled", (source, target, sql, response["diagnostics"])
    return response


@pytest.mark.parametrize("target", TIER1_TARGETS)
def test_basic_create_drop_truncate_ddl_across_all_tier1_targets(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Verifies portable CREATE TABLE, DROP TABLE, DROP VIEW, and TRUNCATE TABLE across all 7 targets.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Verified Tier 1 target SQL dialect.
    """
    script = (
        "CREATE TABLE IF NOT EXISTS analytics.orders (id BIGINT, amount DECIMAL(12, 2), label VARCHAR);\n"
        "TRUNCATE TABLE analytics.orders;\n"
        "DROP VIEW IF EXISTS analytics.orders_v;\n"
        "DROP TABLE IF EXISTS analytics.orders"
    )
    response = _compile_ok(evaluator, "duckdb", target, script)
    statements = cast("list[dict[str, object]]", response["statements"])
    assert [stmt["kind"] for stmt in statements] == [
        "create_table",
        "truncate_table",
        "drop_view",
        "drop_table",
    ]
    assert [str(stmt["target"]).lower() for stmt in statements] == [
        "analytics.orders",
        "analytics.orders",
        "analytics.orders_v",
        "analytics.orders",
    ]

    parsed = sqlglot.parse(cast("str", response["sql"]), read=target)
    assert len(parsed) == 4
    assert isinstance(parsed[0], exp.Create) and parsed[0].kind == "TABLE"
    assert isinstance(parsed[1], exp.TruncateTable)
    assert isinstance(parsed[2], exp.Drop) and parsed[2].args.get("kind") == "VIEW"
    assert isinstance(parsed[3], exp.Drop) and parsed[3].args.get("kind") == "TABLE"


@pytest.mark.parametrize("target", ENFORCING_KEY_TARGETS)
def test_constrained_create_table_parses_on_enforcing_targets(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Verifies NOT NULL, NULL, DEFAULT, PRIMARY KEY, UNIQUE, and TEMPORARY on enforcing targets.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Enforcing Tier 1 target dialect.
    """
    sql = (
        "CREATE TEMPORARY TABLE IF NOT EXISTS accounts ("
        "id BIGINT NOT NULL DEFAULT 0, "
        "email VARCHAR(120) UNIQUE, "
        "note VARCHAR NULL, "
        "CONSTRAINT pk_accounts PRIMARY KEY (id)"
        ")"
    )
    response = _compile_ok(evaluator, "postgres", target, sql)
    parsed = sqlglot.parse_one(cast("str", response["sql"]), read=target)
    assert isinstance(parsed, exp.Create)
    col_names = [col.name.lower() for col in parsed.find_all(exp.ColumnDef)]
    assert col_names == ["id", "email", "note"]


def test_snowflake_keeps_enforced_column_modifiers(evaluator: BatchEvaluatorClient) -> None:
    """Checks NOT NULL, NULL, DEFAULT, and TEMPORARY on Snowflake without key constraints.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sql = (
        "CREATE TEMPORARY TABLE IF NOT EXISTS accounts ("
        "id BIGINT NOT NULL DEFAULT 0, email VARCHAR(120), note VARCHAR NULL)"
    )
    response = _compile_ok(evaluator, "postgres", "snowflake", sql)
    parsed = sqlglot.parse_one(cast("str", response["sql"]), read="snowflake")
    assert isinstance(parsed, exp.Create)
    assert [column.name.lower() for column in parsed.find_all(exp.ColumnDef)] == ["id", "email", "note"]
    assert len(list(parsed.find_all(exp.NotNullColumnConstraint))) == 2
    assert len(list(parsed.find_all(exp.DefaultColumnConstraint))) == 1


@pytest.mark.parametrize("target", (*UNENFORCED_KEY_DIALECTS, "databricks", "spark", "trino", "bigquery"))
def test_enforced_keys_fail_closed_on_every_unenforcing_target(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Checks that no target silently drops the enforcement of a source PRIMARY KEY or UNIQUE.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Target dialect that stores or rejects keys without enforcing them.
    """
    for sql in (
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY)",
        "CREATE TABLE accounts (email VARCHAR(120) UNIQUE)",
        "CREATE TABLE accounts (id BIGINT, CONSTRAINT pk_accounts PRIMARY KEY (id))",
        "CREATE TABLE accounts (email VARCHAR(120), UNIQUE (email))",
    ):
        response = compile_sql(evaluator, "postgres", target, sql)
        assert response["status"] == "failed_closed", (target, sql, response["sql"])
        assert response["reason_code"] == "unsupported_construct"


@pytest.mark.parametrize("source", UNENFORCED_KEY_DIALECTS)
@pytest.mark.parametrize("target", UNENFORCED_KEY_DIALECTS)
def test_unenforced_keys_pass_between_unenforcing_dialects(
    evaluator: BatchEvaluatorClient,
    source: str,
    target: str,
) -> None:
    """Checks that informational keys compile when neither side enforces them.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source dialect with informational keys.
        target: Target dialect with informational keys.
    """
    response = _compile_ok(evaluator, source, target, "CREATE TABLE accounts (id BIGINT, PRIMARY KEY (id))")
    assert "PRIMARY KEY" in cast("str", response["sql"])


@pytest.mark.parametrize("target", COMMENT_DDL_TARGETS)
def test_column_and_table_comments_lower_across_comment_targets(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Verifies column and table comments including BigQuery OPTIONS(description=...) lowering.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Target dialect supporting inline column and table comments.
    """
    sql = "CREATE TABLE events (id BIGINT COMMENT 'event id', name VARCHAR) COMMENT 'raw events'"
    response = _compile_ok(evaluator, "databricks", target, sql)
    emitted = cast("str", response["sql"])
    parsed = sqlglot.parse_one(emitted, read=target)
    assert isinstance(parsed, exp.Create)
    if target == "bigquery":
        assert "OPTIONS (description = 'event id')" in emitted
        assert "OPTIONS (description = 'raw events')" in emitted
    else:
        assert "COMMENT 'event id'" in emitted


def test_bigquery_ddl_round_trip_options_cluster_and_partition(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies BigQuery OPTIONS(description=...), PARTITION BY, and bare CLUSTER BY round-trip.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sql = (
        "CREATE OR REPLACE TEMP TABLE d.events ("
        "id INT64 NOT NULL DEFAULT 1 OPTIONS (description = 'pk'), "
        "event_date DATE"
        ") PARTITION BY event_date CLUSTER BY id, event_date OPTIONS (description = 'event log')"
    )
    response = _compile_ok(evaluator, "bigquery", "bigquery", sql)
    emitted = cast("str", response["sql"])
    parsed = sqlglot.parse_one(emitted, read="bigquery")
    assert isinstance(parsed, exp.Create)
    assert "CLUSTER BY id, event_date" in emitted
    assert "PARTITION BY event_date" in emitted
    assert "OPTIONS (description = 'pk')" in emitted
    assert "OPTIONS (description = 'event log')" in emitted


def test_emitted_duckdb_ddl_executes_live_with_constraints_and_defaults(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies emitted DuckDB CREATE TABLE, INSERT, TRUNCATE, DROP VIEW, and DROP TABLE live.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    script = (
        "CREATE TABLE items ("
        "id INT NOT NULL PRIMARY KEY, "
        "code VARCHAR UNIQUE, "
        "status VARCHAR DEFAULT 'open'"
        ");\n"
        "CREATE VIEW open_items AS SELECT id, code, status FROM items;\n"
        "INSERT INTO items (id, code) VALUES (1, 'A'), (2, 'B');\n"
        "TRUNCATE TABLE items;\n"
        "INSERT INTO items (id, code) VALUES (3, 'C');\n"
        "SELECT id, code, status FROM open_items ORDER BY id"
    )
    response = _compile_ok(evaluator, "postgres", "duckdb", script)
    con = duckdb.connect()
    try:
        statements = cast("list[dict[str, object]]", response["statements"])
        for stmt in statements[:-1]:
            con.execute(cast("str", stmt["sql"]))
        rows = con.execute(cast("str", statements[-1]["sql"])).fetchall()
        assert rows == [(3, "C", "open")]

        teardown = _compile_ok(
            evaluator,
            "postgres",
            "duckdb",
            "DROP VIEW IF EXISTS open_items; DROP TABLE IF EXISTS items",
        )
        for stmt in cast("list[dict[str, object]]", teardown["statements"]):
            con.execute(cast("str", stmt["sql"]))
        remaining = con.execute("SHOW TABLES").fetchall()
        assert remaining == []
    finally:
        con.close()


@pytest.mark.parametrize(
    ("source", "target", "sql", "expected_code"),
    [
        ("postgres", "trino", "CREATE TABLE t (a INT NOT NULL)", "unsupported_construct"),
        ("postgres", "trino", "CREATE TABLE t (a INT DEFAULT 1)", "unsupported_construct"),
        ("postgres", "trino", "CREATE TABLE t (a INT PRIMARY KEY)", "unsupported_construct"),
        ("postgres", "trino", "CREATE TABLE t (a INT UNIQUE)", "unsupported_construct"),
        ("postgres", "trino", "CREATE TEMPORARY TABLE t (a INT)", "unsupported_construct"),
        ("postgres", "bigquery", "CREATE TEMPORARY TABLE t (a INT)", "unsupported_construct"),
        ("duckdb", "trino", "CREATE OR REPLACE TABLE t (a INT)", "unsupported_construct"),
        ("postgres", "bigquery", "CREATE TABLE t (a INT PRIMARY KEY)", "unsupported_construct"),
        ("postgres", "bigquery", "CREATE TABLE t (a INT, UNIQUE (a))", "unsupported_construct"),
        ("postgres", "bigquery", "CREATE TABLE t (a INT REFERENCES u(a))", "unsupported_construct"),
        ("postgres", "spark", "CREATE TABLE t (a INT REFERENCES u(a))", "unsupported_construct"),
        ("postgres", "trino", "CREATE TABLE t (a INT REFERENCES u(a))", "unsupported_construct"),
        (
            "postgres",
            "duckdb",
            "CREATE TABLE t (a INT REFERENCES u(a) ON DELETE CASCADE)",
            "unsupported_construct",
        ),
        (
            "postgres",
            "databricks",
            "CREATE TABLE t (a INT REFERENCES u(a) ON DELETE CASCADE)",
            "unsupported_construct",
        ),
        ("postgres", "bigquery", "CREATE TABLE t (a INT CHECK (a > 0))", "unsupported_construct"),
        ("postgres", "spark", "CREATE TABLE t (a INT CHECK (a > 0))", "unsupported_construct"),
        ("postgres", "snowflake", "CREATE TABLE t (a INT CHECK (a > 0))", "unsupported_construct"),
        ("postgres", "trino", "CREATE TABLE t (a INT CHECK (a > 0))", "unsupported_construct"),
        (
            "postgres",
            "databricks",
            "CREATE TABLE t (a INT, CHECK (a > 0))",
            "unsupported_construct",
        ),
        (
            "bigquery",
            "bigquery",
            "CREATE TABLE t (a INT64, PRIMARY KEY (a) NOT ENFORCED)",
            "unsupported_construct",
        ),
        (
            "bigquery",
            "bigquery",
            "CREATE TABLE t (a INT64 OPTIONS (rounding_mode = 'ROUND_HALF_EVEN'))",
            "unsupported_construct",
        ),
        ("duckdb", "postgres", "CREATE OR REPLACE TABLE t (a INT)", "unsupported_construct"),
        ("snowflake", "postgres", "CREATE TABLE t (a INT COMMENT 'c')", "unsupported_construct"),
        ("snowflake", "postgres", "CREATE TABLE t (a INT) COMMENT = 'c'", "unsupported_construct"),
        ("snowflake", "duckdb", "CREATE TABLE t (a INT COMMENT 'c')", "unsupported_construct"),
        ("snowflake", "duckdb", "CREATE TABLE t (a INT) COMMENT = 'c'", "unsupported_construct"),
        ("postgres", "spark", "CREATE TABLE t (a INT PRIMARY KEY)", "unsupported_construct"),
        ("postgres", "spark", "CREATE TABLE t (a INT DEFAULT 1)", "unsupported_construct"),
        ("postgres", "spark", "CREATE TEMPORARY TABLE t (a INT)", "unsupported_construct"),
        ("postgres", "databricks", "CREATE TABLE t (a INT PRIMARY KEY)", "unsupported_construct"),
        ("postgres", "databricks", "CREATE TABLE t (a INT UNIQUE)", "unsupported_construct"),
        ("postgres", "databricks", "CREATE TABLE t (a INT DEFAULT 1)", "unsupported_construct"),
        ("postgres", "databricks", "CREATE TEMPORARY TABLE t (a INT)", "unsupported_construct"),
        (
            "postgres",
            "duckdb",
            "CREATE TABLE t (a INT GENERATED ALWAYS AS IDENTITY)",
            "unsupported_construct",
        ),
        (
            "postgres",
            "spark",
            "CREATE TABLE t (a BIGINT GENERATED ALWAYS AS IDENTITY)",
            "unsupported_construct",
        ),
        (
            "postgres",
            "trino",
            "CREATE TABLE t (a BIGINT GENERATED ALWAYS AS IDENTITY)",
            "unsupported_construct",
        ),
        (
            "postgres",
            "bigquery",
            "CREATE TABLE t (a BIGINT GENERATED ALWAYS AS IDENTITY)",
            "unsupported_construct",
        ),
        ("postgres", "duckdb", "CREATE TABLE t (a SERIAL)", "unsupported_construct"),
        (
            "mysql",
            "duckdb",
            "CREATE TABLE t (a INT AUTO_INCREMENT) ENGINE = InnoDB",
            "unsupported_construct",
        ),
        (
            "mysql",
            "postgres",
            "CREATE TABLE t (s VARCHAR(20) CHARACTER SET latin1)",
            "unsupported_construct",
        ),
        ("sqlite", "duckdb", "CREATE TABLE t (a INT) WITHOUT ROWID", "unsupported_construct"),
        ("postgres", "duckdb", "DROP TABLE t CASCADE", "unsupported_construct"),
        ("postgres", "duckdb", "DROP VIEW v RESTRICT", "unsupported_construct"),
        ("postgres", "duckdb", "DROP TABLE a, b", "unsupported_construct"),
        ("postgres", "duckdb", "TRUNCATE TABLE t RESTART IDENTITY", "unsupported_construct"),
        ("postgres", "duckdb", "TRUNCATE TABLE t CASCADE", "unsupported_construct"),
        (
            "postgres",
            "duckdb",
            "UPDATE t SET a = u.a FROM u WHERE t.id = u.id",
            "unsupported_construct",
        ),
        (
            "postgres",
            "duckdb",
            "DELETE FROM t USING u WHERE t.id = u.id",
            "unsupported_construct",
        ),
        ("postgres", "trino", "DELETE FROM t AS a WHERE a.id = 1", "unsupported_construct"),
        ("postgres", "trino", "UPDATE t AS a SET x = 1 WHERE a.id = 1", "unsupported_construct"),
        ("postgres", "duckdb", "ALTER TABLE t RENAME TO t2", "unsupported_construct"),
    ],
)
def test_ddl_target_and_construct_fail_closed_boundaries(
    evaluator: BatchEvaluatorClient,
    source: str,
    target: str,
    sql: str,
    expected_code: str,
) -> None:
    """Verifies every unverified target capability and unmodeled DDL modifier fails closed.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Source SQL dialect name.
        target: Target SQL dialect name.
        sql: Input DDL statement.
        expected_code: Expected bloodglot fail-closed reason code.
    """
    response = compile_sql(evaluator, source, target, sql)
    assert response["status"] == "failed_closed", (source, target, sql, response["sql"])
    assert response["sql"] == ""
    assert response["reason_code"] == expected_code


def test_catalog_env_star_expansion_view_propagation_and_drop_invalidation(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies sequential CatalogEnv lineage across CREATE TABLE, CREATE VIEW, and DROP.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    script = (
        "CREATE TABLE sales (order_id BIGINT, region VARCHAR, revenue DECIMAL(10, 2));\n"
        "SELECT * FROM sales;\n"
        "CREATE VIEW regional_sales AS SELECT * FROM sales;\n"
        "SELECT * FROM regional_sales;\n"
        "DROP TABLE sales;\n"
        "SELECT * FROM sales;\n"
        "DROP VIEW regional_sales;\n"
        "SELECT * FROM regional_sales"
    )
    response = _compile_ok(evaluator, "duckdb", "duckdb", script)
    statements = cast("list[dict[str, object]]", response["statements"])
    assert len(statements) == 8

    s_select = cast("list[dict[str, object]]", statements[1]["outputs"])
    assert [(o["name"], o["kind"], o["inputs"]) for o in s_select] == [
        ("order_id", "exact", ["sales.order_id"]),
        ("region", "exact", ["sales.region"]),
        ("revenue", "exact", ["sales.revenue"]),
    ]

    v_create = cast("list[dict[str, object]]", statements[2]["outputs"])
    assert [o["name"] for o in v_create] == ["order_id", "region", "revenue"]

    v_select = cast("list[dict[str, object]]", statements[3]["outputs"])
    assert [(o["name"], o["kind"], o["inputs"]) for o in v_select] == [
        ("order_id", "exact", ["regional_sales.order_id"]),
        ("region", "exact", ["regional_sales.region"]),
        ("revenue", "exact", ["regional_sales.revenue"]),
    ]

    after_drop_table = cast("list[dict[str, object]]", statements[5]["outputs"])
    assert [(o["name"], o["kind"]) for o in after_drop_table] == [("*", "star")]

    after_drop_view = cast("list[dict[str, object]]", statements[7]["outputs"])
    assert [(o["name"], o["kind"]) for o in after_drop_view] == [("*", "star")]


@pytest.mark.parametrize(
    ("source", "target"),
    [
        ("databricks", "postgres"),
        ("databricks", "trino"),
        ("spark", "postgres"),
        ("bigquery", "trino"),
    ],
)
def test_catalog_env_type_directed_integer_division_with_and_without_alias(
    evaluator: BatchEvaluatorClient,
    source: str,
    target: str,
) -> None:
    """Verifies CREATE TABLE column types disambiguate integer division including aliased tables.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        source: Float-promoting source dialect.
        target: Truncating-division target dialect.
    """
    int_type = "INT64" if source == "bigquery" else "INT"
    script = (
        f"CREATE TABLE metrics (a {int_type}, b {int_type});\n"
        "SELECT a / b AS r1 FROM metrics;\n"
        "SELECT m.a / m.b AS r2 FROM metrics AS m"
    )
    response = _compile_ok(evaluator, source, target, script)
    statements = cast("list[dict[str, object]]", response["statements"])
    cast_type = "DOUBLE PRECISION" if target == "postgres" else "DOUBLE"
    assert f"CAST(a AS {cast_type}) / b" in cast("str", statements[1]["sql"])
    assert f"CAST(m.a AS {cast_type}) / m.b" in cast("str", statements[2]["sql"])
    parsed = sqlglot.parse(cast("str", response["sql"]), read=target)
    assert len(parsed) == 3


def test_catalog_env_char_rtrim_and_date_add_verified_live_in_duckdb(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies CatalogEnv-driven CHAR(4) RTRIM and DATE_ADD DATE preservation live in DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    char_script = (
        "CREATE TABLE codes (c CHAR(4));\n"
        "SELECT c = 'ab' AS m1, x.c = 'ab' AS m2 FROM codes AS x"
    )
    char_resp = _compile_ok(evaluator, "postgres", "duckdb", char_script)
    char_stmts = cast("list[dict[str, object]]", char_resp["statements"])
    assert "RTRIM(c) = 'ab'" in cast("str", char_stmts[1]["sql"])
    assert "RTRIM(x.c) = 'ab'" in cast("str", char_stmts[1]["sql"])

    char_bq = _compile_ok(evaluator, "trino", "bigquery", char_script)
    char_bq_stmts = cast("list[dict[str, object]]", char_bq["statements"])
    assert "RTRIM(c, ' ') = 'ab'" in cast("str", char_bq_stmts[1]["sql"])
    assert "RTRIM(x.c, ' ') = 'ab'" in cast("str", char_bq_stmts[1]["sql"])

    date_script = (
        "CREATE TABLE events (d DATE);\n"
        "SELECT DATE_ADD(d, INTERVAL 5 DAY) AS next_d FROM events"
    )
    date_resp = _compile_ok(evaluator, "bigquery", "duckdb", date_script)
    date_stmts = cast("list[dict[str, object]]", date_resp["statements"])
    assert "AS DATE)" in cast("str", date_stmts[1]["sql"])

    con = duckdb.connect()
    try:
        con.execute(cast("str", char_stmts[0]["sql"]))
        con.execute("INSERT INTO codes VALUES ('ab  '), ('cd  ')")
        char_rows = con.execute(cast("str", char_stmts[1]["sql"])).fetchall()
        assert char_rows == [(True, True), (False, False)]

        con.execute(cast("str", date_stmts[0]["sql"]))
        con.execute("INSERT INTO events VALUES (DATE '2026-03-10')")
        date_rows = con.execute(cast("str", date_stmts[1]["sql"])).fetchall()
        assert date_rows == [(dt.date(2026, 3, 15),)]
        assert type(date_rows[0][0]) is dt.date
    finally:
        con.close()


@pytest.mark.parametrize("target", TIER1_TARGETS)
def test_translate_compiles_and_parses_across_all_tier1_targets(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Verifies TRANSLATE(expr, from, to) compilation and AST parsing across all 7 targets.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Verified Tier 1 target SQL dialect.
    """
    sql = "SELECT TRANSLATE('hello world', 'lo', '12') AS t"
    response = _compile_ok(evaluator, "postgres", target, sql)
    emitted = cast("str", response["sql"])
    assert "TRANSLATE('hello world', 'lo', '12')" in emitted
    parsed = sqlglot.parse_one(emitted, read=target)
    assert parsed is not None


def test_translate_live_duckdb_value_parity(evaluator: BatchEvaluatorClient) -> None:
    """Verifies TRANSLATE replacement, deletion, empty strings, and NULL propagation live in DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    cases = (
        ("TRANSLATE('hello world', 'lo', '12')", "he112 w2r1d"),
        ("TRANSLATE('hello world', 'lo', '1')", "he11 wr1d"),
        ("TRANSLATE('hello world', 'lo', '')", "he wrd"),
        ("TRANSLATE('hello world', '', '12')", "hello world"),
        ("TRANSLATE('hello world', 'l', '123')", "he11o wor1d"),
        ("TRANSLATE('hello', 'll', '12')", "he11o"),
        ("TRANSLATE(NULL, 'ab', '12')", None),
        ("TRANSLATE('abc', NULL, '12')", None),
        ("TRANSLATE('abc', 'ab', NULL)", None),
    )
    con = duckdb.connect()
    try:
        for expr_sql, expected in cases:
            response = _compile_ok(evaluator, "snowflake", "duckdb", f"SELECT {expr_sql}")
            rows = con.execute(cast("str", response["sql"])).fetchall()
            assert rows == [(expected,)], (expr_sql, rows, expected)
    finally:
        con.close()

    bad = compile_sql(evaluator, "postgres", "duckdb", "SELECT TRANSLATE('abc', 'a')")
    assert bad["status"] == "failed_closed"
    assert bad["reason_code"] == "arity_invalid"


def test_db2_translate_matches_the_ibm_reference_examples(evaluator: BatchEvaluatorClient) -> None:
    """Runs the five TRANSLATE examples of the IBM Db2 11.5 SQL reference live in DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    examples = (
        ("TRANSLATE('Hanauma Bay')", "HANAUMA BAY"),
        ("TRANSLATE('Hanauma Bay', 'j', 'B')", "Hanauma jay"),
        ("TRANSLATE('Hanauma Bay', 'ei', 'aa')", "Heneume Bey"),
        ("TRANSLATE('Hanauma Bay', 'bA', 'Bay', '%')", "HAnAumA bA%"),
        ("TRANSLATE('Hanauma Bay', 'r', 'Bu')", "Hana ma ray"),
    )
    with duckdb.connect() as connection:
        for expression, expected in examples:
            response = _compile_ok(evaluator, "db2", "duckdb", f"SELECT {expression}")
            rows = connection.execute(cast("str", response["sql"])).fetchall()
            assert rows == [(expected,)], (expression, response["sql"], rows)

            emitted_db2 = _compile_ok(evaluator, "db2", "db2", f"SELECT {expression}")
            reparsed = _compile_ok(evaluator, "db2", "duckdb", cast("str", emitted_db2["sql"]))
            rows = connection.execute(cast("str", reparsed["sql"])).fetchall()
            assert rows == [(expected,)], (expression, emitted_db2["sql"], rows)


@pytest.mark.parametrize("target", TIER1_TARGETS)
def test_db2_translate_reorders_arguments_or_fails_closed(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Checks the Db2 argument order, its blank padding, and unprovable alphabets on every target.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Verified Tier 1 target SQL dialect.
    """
    expected = {
        "SELECT TRANSLATE(code, 'XYZ', 'abc') FROM t": ["abc", "XYZ"],
        "SELECT TRANSLATE(code, 'X', 'abc') FROM t": ["abc", "X  "],
        "SELECT TRANSLATE(code, 'XYZ', 'ab', '') FROM t": ["ab", "XY"],
    }
    for sql, alphabets in expected.items():
        response = _compile_ok(evaluator, "db2", target, sql)
        parsed = sqlglot.parse_one(cast("str", response["sql"]), read=target)
        assert [literal.this for literal in parsed.find_all(exp.Literal)] == alphabets

    for sql in (
        "SELECT TRANSLATE(code, to_alphabet, 'abc') FROM t",
        "SELECT TRANSLATE(code, 'XYZ', from_alphabet) FROM t",
        "SELECT TRANSLATE(code, 'X', 'abc', pad) FROM t",
        "SELECT TRANSLATE(code, 'X', 'abc', '--') FROM t",
    ):
        response = compile_sql(evaluator, "db2", target, sql)
        assert response["status"] == "failed_closed", response
        assert response["reason_code"] == "function_unsupported", response


def test_review_regressions_shadowing_if_not_exists_tsql_bigquery_translate_and_default_subquery(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies CTE/subquery shadowing, IF NOT EXISTS preservation, T-SQL DATETIME, BigQuery TRANSLATE dedup, and DEFAULT subquery guards.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    cte_char = _compile_ok(
        evaluator,
        "postgres",
        "duckdb",
        "CREATE TABLE codes (c CHAR(4));\n"
        "WITH codes AS (SELECT CAST(c AS VARCHAR) AS c FROM codes) "
        "SELECT codes.c = 'ab' AS q1, c = 'ab' AS q2 FROM codes",
    )
    cte_char_sql = cast("str", cast("list[dict[str, object]]", cte_char["statements"])[1]["sql"])
    assert "RTRIM" not in cte_char_sql

    sub_char = _compile_ok(
        evaluator,
        "postgres",
        "duckdb",
        "CREATE TABLE codes (c CHAR(4));\n"
        "SELECT codes.c = 'ab' AS q1 FROM (SELECT CAST(c AS VARCHAR) AS c FROM codes) AS codes",
    )
    sub_char_sql = cast("str", cast("list[dict[str, object]]", sub_char["statements"])[1]["sql"])
    assert "RTRIM" not in sub_char_sql

    sub_div = _compile_ok(
        evaluator,
        "databricks",
        "postgres",
        "CREATE TABLE metrics (a INT, b INT);\n"
        "SELECT metrics.a / metrics.b AS r FROM "
        "(SELECT CAST(a AS DECIMAL(10, 2)) AS a, CAST(b AS DECIMAL(10, 2)) AS b FROM metrics) AS metrics",
    )
    sub_div_sql = cast("str", cast("list[dict[str, object]]", sub_div["statements"])[1]["sql"])
    assert "DOUBLE PRECISION" not in sub_div_sql
    assert "ROUND(" in sub_div_sql

    if_not_exists_tbl = _compile_ok(
        evaluator,
        "databricks",
        "postgres",
        "CREATE TABLE metrics (a INT, b INT);\n"
        "CREATE TABLE IF NOT EXISTS metrics (z VARCHAR);\n"
        "SELECT * FROM metrics;\n"
        "SELECT a / b FROM metrics",
    )
    ine_tbl_stmts = cast("list[dict[str, object]]", if_not_exists_tbl["statements"])
    assert [o["name"] for o in cast("list[dict[str, object]]", ine_tbl_stmts[2]["outputs"])] == ["a", "b"]
    assert "CAST(a AS DOUBLE PRECISION) / b" in cast("str", ine_tbl_stmts[3]["sql"])

    if_not_exists_view = _compile_ok(
        evaluator,
        "databricks",
        "duckdb",
        "CREATE TABLE metrics (a INT, b INT);\n"
        "CREATE VIEW v AS SELECT a, b FROM metrics;\n"
        "CREATE VIEW IF NOT EXISTS v AS SELECT a FROM metrics;\n"
        "SELECT * FROM v",
    )
    ine_view_stmts = cast("list[dict[str, object]]", if_not_exists_view["statements"])
    assert [o["name"] for o in cast("list[dict[str, object]]", ine_view_stmts[3]["outputs"])] == ["a", "b"]

    tsql_dt = compile_sql(
        evaluator,
        "tsql",
        "duckdb",
        "SELECT TRANSLATE(CAST('2024-01-01' AS DATETIME), '-', '/')",
    )
    assert tsql_dt["status"] == "failed_closed"
    assert tsql_dt["reason_code"] == "unsupported_construct"

    bq_dedup = _compile_ok(
        evaluator,
        "postgres",
        "bigquery",
        "SELECT TRANSLATE('abca', 'aab', '12') AS t1, TRANSLATE('abca', 'aba', '123') AS t2",
    )
    bq_sql = cast("str", bq_dedup["sql"])
    assert "TRANSLATE('abca', 'ab', '1')" in bq_sql
    assert "TRANSLATE('abca', 'ab', '12')" in bq_sql
    assert sqlglot.parse_one(bq_sql, read="bigquery") is not None

    for bad_bq in (
        "SELECT TRANSLATE(s, from_col, '12') FROM t",
        "SELECT TRANSLATE(s, 'aa', to_col) FROM t",
    ):
        resp = compile_sql(evaluator, "postgres", "bigquery", bad_bq)
        assert resp["status"] == "failed_closed"
        assert resp["reason_code"] == "function_unsupported"

    clean_bq = _compile_ok(evaluator, "postgres", "bigquery", "SELECT TRANSLATE(s, 'ab', to_col) FROM t")
    assert "TRANSLATE(s, 'ab', to_col)" in cast("str", clean_bq["sql"])

    for bad_default in (
        "CREATE TABLE t (a INT DEFAULT (SELECT 1))",
        "CREATE TABLE t (a BOOLEAN DEFAULT EXISTS (SELECT 1))",
        "CREATE TABLE t (a BOOLEAN DEFAULT 1 IN (SELECT 1))",
    ):
        resp = compile_sql(evaluator, "postgres", "duckdb", bad_default)
        assert resp["status"] == "failed_closed"
        assert resp["reason_code"] == "unsupported_construct"


def test_mysql_ddl_varbinary_blob_and_char_max_rejection(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies MySQL DDL emits VARBINARY(n) and BLOB while CHAR/NCHAR/CHARACTER(MAX) fail closed.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    mysql_cases = [
        ("CREATE TABLE t (foo VARBINARY(5))", "CREATE TABLE t (foo VARBINARY(5))"),
        ("CREATE TABLE t (foo BLOB)", "CREATE TABLE t (foo BLOB)"),
        (
            "CREATE TABLE t (a VARBINARY(16), b BLOB)",
            "CREATE TABLE t (a VARBINARY(16), b BLOB)",
        ),
    ]
    for source_sql, expected_sql in mysql_cases:
        response = evaluator.evaluate(
            {
                "id": "mysql_ddl_bin",
                "mode": "stmt",
                "source_lang": "mysql",
                "target_dialect": "mysql",
                "allow_unverified_target": True,
                "text": source_sql,
            }
        )
        assert response["status"] == "compiled", (source_sql, response)
        assert response["sql"] == expected_sql
        parsed = sqlglot.parse_one(response["sql"], read="mysql")
        assert isinstance(parsed, exp.Create) and parsed.kind == "TABLE"

    for dialect in ("tsql", "postgres", "duckdb"):
        for invalid_sql in (
            "CREATE TABLE t (col CHAR(MAX))",
            "CREATE TABLE t (col NCHAR(MAX))",
            "CREATE TABLE t (col CHARACTER(MAX))",
            "SELECT CAST(x AS CHAR(MAX))",
            "SELECT CAST(x AS NCHAR(MAX))",
            "SELECT CAST(x AS CHARACTER(MAX))",
        ):
            rejected = compile_sql(evaluator, dialect, "duckdb", invalid_sql)
            assert rejected["status"] == "failed_closed", (dialect, invalid_sql, rejected)
            assert rejected["reason_code"] == "type_unsupported", (
                dialect,
                invalid_sql,
                rejected,
            )


@pytest.mark.parametrize("target", ("postgres", "snowflake", "databricks", "duckdb"))
def test_foreign_key_constraints_compile_and_parse_across_fk_targets(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Verifies inline REFERENCES and table-level FOREIGN KEY across FK-capable targets.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Target dialect supporting standard FOREIGN KEY syntax.
    """
    sql = (
        "CREATE TABLE child_orders ("
        "order_id BIGINT, "
        "customer_id BIGINT CONSTRAINT fk_cust REFERENCES customers(id) ON DELETE NO ACTION, "
        "region_id BIGINT, "
        "CONSTRAINT fk_region FOREIGN KEY (region_id) REFERENCES regions(id)"
        ")"
    )
    response = _compile_ok(evaluator, "postgres", target, sql)
    parsed = sqlglot.parse_one(cast("str", response["sql"]), read=target)
    assert isinstance(parsed, exp.Create) and parsed.kind == "TABLE"
    assert len(list(parsed.find_all(exp.Reference))) == 2


@pytest.mark.parametrize("target", ("postgres", "duckdb"))
def test_check_and_named_column_constraints_lower_and_execute_live(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Verifies named column constraints and cross-dialect expression lowering inside CHECK.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Enforcing target dialect supporting CHECK constraints.
    """
    sql = (
        "CREATE TABLE ledger ("
        "id INT CONSTRAINT nn_id NOT NULL CONSTRAINT pk_id PRIMARY KEY, "
        "code VARCHAR(16) CONSTRAINT uq_code UNIQUE, "
        "qty INT CONSTRAINT df_qty DEFAULT 1 CONSTRAINT ck_qty CHECK (qty > 0), "
        "total INT, "
        "CONSTRAINT ck_ratio CHECK (total / qty >= 1)"
        ")"
    )
    response = _compile_ok(evaluator, "databricks", target, sql)
    emitted = cast("str", response["sql"])
    parsed = sqlglot.parse_one(emitted, read=target)
    assert isinstance(parsed, exp.Create)
    if target == "postgres":
        assert "CAST(total AS DOUBLE PRECISION) / qty >= 1" in emitted
    else:
        assert "total / qty >= 1" in emitted

    char_check_resp = _compile_ok(
        evaluator,
        "postgres",
        target,
        "CREATE TABLE padded_codes (code CHAR(4) CONSTRAINT ck_code CHECK (code <> 'zz'))",
    )
    char_emitted = cast("str", char_check_resp["sql"])
    assert sqlglot.parse_one(char_emitted, read=target) is not None
    if target == "duckdb":
        assert "RTRIM(code) <> 'zz'" in char_emitted
        con = duckdb.connect()
        try:
            con.execute(emitted)
            con.execute("INSERT INTO ledger (id, code, total) VALUES (1, 'ab', 5)")
            with pytest.raises(duckdb.ConstraintException):
                con.execute("INSERT INTO ledger (id, code, qty, total) VALUES (2, 'cd', 0, 5)")
            with pytest.raises(duckdb.ConstraintException):
                con.execute("INSERT INTO ledger (id, code, qty, total) VALUES (3, 'ef', 4, 2)")

            con.execute(char_emitted)
            con.execute("INSERT INTO padded_codes VALUES ('ab  ')")
            with pytest.raises(duckdb.ConstraintException):
                con.execute("INSERT INTO padded_codes VALUES ('zz  ')")
        finally:
            con.close()


@pytest.mark.parametrize("target", ("postgres", "snowflake", "databricks"))
def test_identity_and_serial_modifiers_lower_to_identity_targets(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Verifies SERIAL, GENERATED AS IDENTITY, IDENTITY(seed, inc), and AUTO_INCREMENT lowering.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Target dialect supporting identity / auto-increment DDL.
    """
    serial_script = (
        "CREATE TABLE events (id SERIAL, big_id BIGSERIAL, small_id SMALLSERIAL);\n"
        "SELECT id / 2 AS half_id FROM events"
    )
    serial_resp = _compile_ok(evaluator, "postgres", target, serial_script)
    serial_stmts = cast("list[dict[str, object]]", serial_resp["statements"])
    assert sqlglot.parse_one(cast("str", serial_stmts[0]["sql"]), read=target) is not None

    tsql_resp = _compile_ok(
        evaluator,
        "tsql",
        target,
        "CREATE TABLE seq_tbl (id BIGINT IDENTITY(10, 5))",
    )
    assert sqlglot.parse_one(cast("str", tsql_resp["sql"]), read=target) is not None

    mysql_resp = _compile_ok(
        evaluator,
        "mysql",
        target,
        "CREATE TABLE auto_tbl (id BIGINT AUTO_INCREMENT)",
    )
    assert sqlglot.parse_one(cast("str", mysql_resp["sql"]), read=target) is not None

    gen_resp = _compile_ok(
        evaluator,
        "postgres",
        target,
        "CREATE TABLE gen_tbl (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 2))",
    )
    assert sqlglot.parse_one(cast("str", gen_resp["sql"]), read=target) is not None


def test_serial_fail_closed_target_preserves_source_lineage_facts(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies failed identity DDL on DuckDB/Spark/Trino still populates physical_tables and outputs.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    script = "CREATE TABLE accounts (id SERIAL, email VARCHAR);\nSELECT * FROM accounts"
    for target in ("duckdb", "spark", "trino", "bigquery"):
        resp = compile_sql(evaluator, "postgres", target, script)
        assert resp["status"] == "failed_closed"
        assert resp["reason_code"] == "unsupported_construct"
        assert resp["physical_tables"] == ["accounts"]
        outputs = cast("list[dict[str, object]]", resp["outputs"])
        assert [o["name"] for o in outputs] == ["id", "email"]


def test_charset_and_collate_column_clauses_respect_strict_collation(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies UTF-8 binary stripping, non-UTF8 rejection, and strict_collation enforcement.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    bin_resp = _compile_ok(
        evaluator,
        "mysql",
        "postgres",
        "CREATE TABLE docs (title VARCHAR(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin)",
    )
    assert bin_resp["sql"] == "CREATE TABLE docs (title VARCHAR(80))"
    assert bin_resp["diagnostics"] == []

    ci_default = evaluator.evaluate(
        {
            "id": "col_warn",
            "mode": "stmt",
            "source_lang": "mysql",
            "target_dialect": "duckdb",
            "strict_collation": False,
            "text": "CREATE TABLE docs (title VARCHAR(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci)",
        }
    )
    assert ci_default["status"] == "compiled"
    assert ci_default["sql"] == "CREATE TABLE docs (title VARCHAR(80))"
    assert len(ci_default["diagnostics"]) == 1
    assert ci_default["diagnostics"][0]["severity"] == "warning"

    ci_strict = evaluator.evaluate(
        {
            "id": "col_strict",
            "mode": "stmt",
            "source_lang": "mysql",
            "target_dialect": "duckdb",
            "strict_collation": True,
            "text": "CREATE TABLE docs (title VARCHAR(80) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci)",
        }
    )
    assert ci_strict["status"] == "failed_closed"
    assert ci_strict["reason_code"] == "unsupported_construct"


@pytest.mark.parametrize("target", TIER1_TARGETS)
def test_update_delete_and_alter_table_across_all_tier1_targets(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Verifies UPDATE, DELETE FROM, and ALTER TABLE ADD/DROP/RENAME COLUMN across all 7 targets.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Verified Tier 1 target dialect.
    """
    script = (
        "CREATE TABLE analytics.metrics (id BIGINT, a INT, legacy VARCHAR);\n"
        "ALTER TABLE analytics.metrics ADD COLUMN b INT;\n"
        "ALTER TABLE analytics.metrics DROP COLUMN legacy;\n"
        "ALTER TABLE analytics.metrics RENAME COLUMN a TO numerator;\n"
        "UPDATE analytics.metrics SET numerator = numerator + 1 WHERE numerator / b > 0;\n"
        "DELETE FROM analytics.metrics WHERE id = 42;\n"
        "SELECT * FROM analytics.metrics"
    )
    response = _compile_ok(evaluator, "databricks", target, script)
    statements = cast("list[dict[str, object]]", response["statements"])
    assert [s["kind"] for s in statements] == [
        "create_table",
        "alter_table",
        "alter_table",
        "alter_table",
        "update",
        "delete",
        "query",
    ]
    assert [str(s["target"]).lower() for s in statements[:6]] == ["analytics.metrics"] * 6
    assert statements[4]["physical_tables"] == ["analytics.metrics"]
    assert statements[4]["used_columns"] == ["b", "numerator"]
    assert statements[4]["row_columns"] == ["b", "numerator"]
    assert statements[5]["physical_tables"] == ["analytics.metrics"]
    assert statements[5]["used_columns"] == ["id"]
    assert statements[5]["row_columns"] == ["id"]
    star_outputs = cast("list[dict[str, object]]", statements[6]["outputs"])
    assert [o["name"] for o in star_outputs] == ["id", "numerator", "b"]
    if target in ("postgres", "trino"):
        assert "CAST(numerator AS " in cast("str", statements[4]["sql"])

    parsed = sqlglot.parse(cast("str", response["sql"]), read=target)
    assert len(parsed) == 7
    assert isinstance(parsed[4], exp.Update)
    assert isinstance(parsed[5], exp.Delete)


@pytest.mark.parametrize("target", TIER1_TARGETS)
def test_mysql_ordered_update_compiles_only_when_order_is_irrelevant(
    evaluator: BatchEvaluatorClient,
    target: str,
) -> None:
    """Checks that a MySQL UPDATE reading an earlier assignment fails closed on every target.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        target: Verified Tier 1 target dialect.
    """
    for sql in (
        "UPDATE t SET a = a + 1, b = a WHERE id = 1",
        "UPDATE t SET A = 5, c = 1, b = COALESCE(`a`, 0) WHERE id = 1",
        "UPDATE t SET t.a = 5, b = t.a + 1 WHERE id = 1",
        "UPDATE t SET a = 5, b = (SELECT MAX(u.x) FROM u WHERE u.k = t.a) WHERE id = 1",
    ):
        response = compile_sql(evaluator, "mysql", target, sql)
        assert response["status"] == "failed_closed", (target, sql, response["sql"])
        assert response["reason_code"] == "unsupported_construct", response

        reverse = compile_sql(evaluator, target, "mysql", sql.replace("`", ""))
        assert reverse["status"] == "failed_closed", (target, sql, reverse["sql"])

    for sql in (
        "UPDATE t SET b = a, a = a + 1 WHERE id = 1",
        "UPDATE t SET a = 5, b = (SELECT MAX(u.x) FROM u WHERE u.k = t.b) WHERE id = 1",
    ):
        _compile_ok(evaluator, "mysql", target, sql)
    _compile_ok(evaluator, "mysql", "mysql", "UPDATE t SET a = a + 1, b = a WHERE id = 1")


def test_emitted_duckdb_fk_update_delete_and_alter_execute_live(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies emitted DuckDB FOREIGN KEY, ALTER TABLE evolution, UPDATE, and DELETE live.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    script = (
        "CREATE TABLE customers (id INT PRIMARY KEY, tier CHAR(4));\n"
        "CREATE TABLE orders (id INT PRIMARY KEY, cust_id INT REFERENCES customers(id), amt INT, drop_col VARCHAR);\n"
        "ALTER TABLE orders ADD COLUMN bonus INT DEFAULT 10;\n"
        "ALTER TABLE orders DROP COLUMN drop_col;\n"
        "ALTER TABLE orders RENAME COLUMN amt TO amount;\n"
        "INSERT INTO customers VALUES (1, 'gold'), (2, 'base');\n"
        "INSERT INTO orders (id, cust_id, amount) VALUES (100, 1, 50), (101, 2, 20);\n"
        "UPDATE orders AS o SET amount = o.amount + o.bonus WHERE o.cust_id = 1;\n"
        "DELETE FROM orders AS o WHERE o.amount < 30;\n"
        "SELECT id, cust_id, amount, bonus FROM orders ORDER BY id"
    )
    response = _compile_ok(evaluator, "postgres", "duckdb", script)
    statements = cast("list[dict[str, object]]", response["statements"])
    con = duckdb.connect()
    try:
        for stmt in statements[:-1]:
            con.execute(cast("str", stmt["sql"]))
        rows = con.execute(cast("str", statements[-1]["sql"])).fetchall()
        assert rows == [(100, 1, 60, 10)]
    finally:
        con.close()

