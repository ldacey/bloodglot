"""External sqlglot, SQLite, and DuckDB differential tests for ClickHouse, SQLite, and Netezza."""

import sqlite3

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from test_external_judges import (
    CORPUS_DIR,
    BatchEvaluatorClient,
    BatchResponse,
    _assert_same_meaning,
    _canonical_ast,
    _evaluate_batch,
    _parse_statements,
    _read_sqlglot_pairs,
    _statement_payload,
)

CLICKHOUSE_SQLFLUFF_MIN = 6
SQLITE_SQLFLUFF_MIN = 4
CLICKHOUSE_SELF_PAIRS_MIN = 127
SQLITE_SELF_PAIRS_MIN = 135
CLICKHOUSE_TARGET_PAIRS_MIN = 97
SQLITE_TARGET_PAIRS_MIN = 92

KNOWN_SOURCE_DIALECTS = {
    "athena": "trino",
    "bigquery": "bigquery",
    "clickhouse": "clickhouse",
    "databricks": "databricks",
    "db2": "db2",
    "duckdb": "duckdb",
    "hive": "hive",
    "mariadb": "mysql",
    "mysql": "mysql",
    "oracle": "oracle",
    "postgres": "postgres",
    "presto": "trino",
    "redshift": "redshift",
    "snowflake": "snowflake",
    "spark": "spark",
    "spark2": "spark",
    "sqlite": "sqlite",
    "teradata": "teradata",
    "trino": "trino",
    "tsql": "tsql",
}

CLICKHOUSE_CAST_ALIAS_TYPES = {
    "toint8": "Int8",
    "toint16": "Int16",
    "toint32": "Int32",
    "toint64": "Int64",
    "tofloat32": "Float32",
    "tofloat64": "Float64",
    "tostring": "String",
    "todate": "Date",
}


def _assert_sqlglot_parses_cleanly(sql_text: str, dialect_name: str) -> exp.Expression:
    """Asserts that sqlglot parses emitted SQL without falling back to exp.Command.

    Args:
        sql_text: Emitted SQL string to parse.
        dialect_name: Target sqlglot dialect identifier.
    """
    parsed = sqlglot.parse_one(sql_text, read=dialect_name)
    assert not isinstance(parsed, exp.Command), (
        f"emitted SQL parsed as Command under {dialect_name}: {sql_text}"
    )
    return parsed


def _evaluate_statement(
    evaluator: BatchEvaluatorClient,
    request_id: str,
    source_language: str,
    target_dialect: str,
    sql_text: str,
    column_types: dict[str, str] | None = None,
) -> BatchResponse:
    """Submits one statement transpilation request to bloodglot batch-eval.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        request_id: Unique test request identifier.
        source_language: Source SQL dialect name.
        target_dialect: Target SQL dialect name.
        sql_text: SQL input statement.
        column_types: Optional mapping of column names to SQL types.
    """
    payload: dict[str, object] = {
        "id": request_id,
        "mode": "stmt",
        "source_lang": source_language,
        "target_dialect": target_dialect,
        "text": sql_text,
    }
    if target_dialect not in {"databricks", "duckdb", "spark", "snowflake"}:
        payload["allow_unverified_target"] = True
    if column_types is not None:
        payload["column_types"] = column_types
    return evaluator.evaluate(payload)


def _normalize_clickhouse_cast_aliases(expression: exp.Expression) -> exp.Expression:
    """Rewrites ClickHouse to* cast helper Anonymous calls to Cast for AST parity checks.

    Args:
        expression: Parsed ClickHouse sqlglot AST.
    """

    def _rewrite(node: exp.Expression) -> exp.Expression:
        if isinstance(node, exp.Anonymous) and len(node.expressions) == 1:
            target_type = CLICKHOUSE_CAST_ALIAS_TYPES.get(node.name.lower())
            if target_type is not None:
                return exp.Cast(
                    this=node.expressions[0].copy(),
                    to=exp.DataType.build(target_type, dialect="clickhouse"),
                )
        return node

    return expression.transform(_rewrite)


def test_clickhouse_transpilation_ast_parity_and_duckdb_execution(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies ClickHouse types, functions, case-sensitive identifiers, and DuckDB execution.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute(
        'CREATE TABLE ch_events ("Id" INT, "grp" VARCHAR, "Score" DOUBLE, "raw_num" VARCHAR, "note" VARCHAR)'
    )
    connection.execute(
        "INSERT INTO ch_events VALUES "
        "(1, 'a', 2.7, '42', 'alpha-key'), "
        "(2, 'a', -2.7, 'bad', 'beta'), "
        "(3, 'b', 5.9, '100', NULL)"
    )

    ch_query = (
        'SELECT `Id`, "Score", '
        'CAST("Score" AS Nullable(Int32)) AS trunc_score, '
        "multiIf(`Id` == 1, 'first', `Id` == 2, 'second', 'other') AS tier, "
        "if(`Id` > 1, 10, 20) AS flag_val, "
        "ifNull(\"note\", 'missing') AS safe_note, "
        "intDiv(`Id` * 5, 2) AS half_id, "
        "intDiv(7.5, 2) AS float_intdiv_pos, "
        "intDiv(-7.5, 2) AS float_intdiv_neg, "
        "5 / 2 AS float_div, "
        'toInt64OrNull("raw_num") AS parsed_num, '
        "toInt32(2.7) AS to_i32, "
        "toString(`Id`) AS id_str, "
        "position(ifNull(\"note\", ''), 'key') AS key_pos, "
        "lengthUTF8('héllo') AS utf8_len "
        "FROM ch_events "
        'QUALIFY ROW_NUMBER() OVER (PARTITION BY "grp" ORDER BY `Id` ASC) <= 2 '
        "ORDER BY `Id` LIMIT 10"
    )
    ch_to_duck = _evaluate_statement(
        evaluator,
        "ch_full_duck",
        "clickhouse",
        "duckdb",
        ch_query,
        column_types={"Id": "Int32", "Score": "Float64", "raw_num": "String"},
    )
    assert ch_to_duck["status"] == "compiled", ch_to_duck
    _assert_sqlglot_parses_cleanly(ch_to_duck["sql"], "duckdb")
    rows = connection.execute(ch_to_duck["sql"]).fetchall()
    assert rows == [
        (1, 2.7, 2, "first", 20, "alpha-key", 2, 3, -3, 2.5, 42, 2, "1", 7, 5),
        (2, -2.7, -2, "second", 10, "beta", 5, 3, -3, 2.5, None, 2, "2", 0, 5),
        (3, 5.9, 5, "other", 10, "missing", 7, 3, -3, 2.5, 100, 2, "3", 0, 5),
    ]

    ch_intdiv_dbx = _evaluate_statement(
        evaluator,
        "ch_intdiv_float_dbx",
        "clickhouse",
        "databricks",
        "SELECT intDiv(7.5, 2)",
    )
    assert ch_intdiv_dbx["status"] == "compiled", ch_intdiv_dbx
    assert "FLOOR(" in ch_intdiv_dbx["sql"]
    assert "CEIL(" in ch_intdiv_dbx["sql"]
    _assert_sqlglot_parses_cleanly(ch_intdiv_dbx["sql"], "databricks")

    ch_desc_duck = _evaluate_statement(
        evaluator,
        "ch_desc_duck",
        "clickhouse",
        "duckdb",
        'SELECT "note" FROM ch_events ORDER BY "note" DESC',
    )
    assert ch_desc_duck["status"] == "compiled", ch_desc_duck
    assert "NULLS FIRST" not in ch_desc_duck["sql"]
    assert connection.execute(ch_desc_duck["sql"]).fetchall() == [
        ("beta",),
        ("alpha-key",),
        (None,),
    ]

    for target_name, expected_frag in (
        ("postgres", "DESC NULLS LAST"),
        ("snowflake", "DESC NULLS LAST"),
        ("sqlite", "ORDER BY score DESC"),
    ):
        resp = _evaluate_statement(
            evaluator,
            f"ch_desc_{target_name}",
            "clickhouse",
            target_name,
            "SELECT score FROM t ORDER BY score DESC",
        )
        assert resp["status"] == "compiled", (target_name, resp)
        assert expected_frag in resp["sql"], (target_name, resp["sql"])
        if target_name == "sqlite":
            assert "NULLS" not in resp["sql"]

    pg_desc_to_ch = _evaluate_statement(
        evaluator,
        "pg_desc_to_ch",
        "postgres",
        "clickhouse",
        "SELECT score FROM t ORDER BY score DESC",
    )
    assert pg_desc_to_ch["status"] == "compiled", pg_desc_to_ch
    assert "DESC NULLS FIRST" in pg_desc_to_ch["sql"]
    _assert_sqlglot_parses_cleanly(pg_desc_to_ch["sql"], "clickhouse")

    duck_trycast_to_ch = _evaluate_statement(
        evaluator,
        "duck_trycast_to_ch",
        "duckdb",
        "clickhouse",
        "SELECT TRY_CAST(a AS INT), TRY_CAST(b AS BIGINT), TRY_CAST(c AS DOUBLE), TRY_CAST(d AS DATE) FROM t",
        column_types={"a": "VARCHAR", "b": "VARCHAR"},
    )
    assert duck_trycast_to_ch["status"] == "compiled", duck_trycast_to_ch
    assert "TRY_CAST" not in duck_trycast_to_ch["sql"]
    assert "toInt32OrNull(a)" in duck_trycast_to_ch["sql"]
    assert "toInt64OrNull(b)" in duck_trycast_to_ch["sql"]
    assert "toFloat64OrNull(c)" in duck_trycast_to_ch["sql"]
    assert "toDateOrNull(d)" in duck_trycast_to_ch["sql"]
    _assert_sqlglot_parses_cleanly(duck_trycast_to_ch["sql"], "clickhouse")

    duck_trycast_str_to_ch = _evaluate_statement(
        evaluator,
        "duck_trycast_str_to_ch",
        "duckdb",
        "clickhouse",
        "SELECT TRY_CAST(a AS VARCHAR) FROM t",
    )
    assert duck_trycast_str_to_ch["status"] == "failed_closed"
    assert duck_trycast_str_to_ch["reason_code"] == "function_unsupported"

    ch_alias_types = _evaluate_statement(
        evaluator,
        "ch_alias_types",
        "ch",
        "duckdb",
        (
            "SELECT CAST(1 AS Int8), CAST(200 AS UInt8), CAST(1000 AS UInt16), "
            "CAST(70000 AS UInt32), CAST('ab' AS FixedString(4)), "
            "CAST('2024-01-15' AS Date32), toDateOrNull('bad'), "
            "toFloat64OrNull('3.5'), toInt32OrNull('9'), toDate('2024-02-01')"
        ),
    )
    assert ch_alias_types["status"] == "compiled", ch_alias_types
    _assert_sqlglot_parses_cleanly(ch_alias_types["sql"], "duckdb")
    type_row = connection.execute(ch_alias_types["sql"]).fetchall()[0]
    assert type_row[:5] == (1, 200, 1000, 70000, "ab")
    assert type_row[6] is None
    assert type_row[7] == 3.5
    assert type_row[8] == 9

    ch_case_cols = _evaluate_statement(
        evaluator,
        "ch_case_cols",
        "clickhouse",
        "clickhouse",
        "SELECT Foo, foo FROM my_table",
    )
    assert ch_case_cols["status"] == "compiled", ch_case_cols
    assert ch_case_cols["used_columns"] == ["Foo", "foo"]

    ch_fp_upper = _evaluate_statement(
        evaluator, "ch_fp_upper", "clickhouse", "clickhouse", "SELECT Foo FROM my_table"
    )
    ch_fp_lower = _evaluate_statement(
        evaluator, "ch_fp_lower", "clickhouse", "clickhouse", "SELECT foo FROM my_table"
    )
    assert ch_fp_upper["status"] == "compiled"
    assert ch_fp_lower["status"] == "compiled"
    assert ch_fp_upper["fingerprint_sha256"] != ch_fp_lower["fingerprint_sha256"]

    ch_self = _evaluate_statement(
        evaluator,
        "ch_self",
        "clickhouse",
        "clickhouse",
        "SELECT intDiv(5, 2), position(a, 'x'), CAST(x AS UInt8), CAST(y AS FixedString(4)), toInt64OrNull(z) FROM t UNION DISTINCT SELECT 1, 1, 1, 'a', 0 FROM t",
    )
    assert ch_self["status"] == "compiled", ch_self
    assert "intDiv(5, 2)" in ch_self["sql"]
    assert "position(a, 'x')" in ch_self["sql"]
    assert "CAST(x AS Nullable(UInt8))" in ch_self["sql"]
    assert "CAST(y AS Nullable(FixedString(4)))" in ch_self["sql"]
    assert "toInt64OrNull(z)" in ch_self["sql"]
    assert "UNION DISTINCT" in ch_self["sql"]
    _assert_sqlglot_parses_cleanly(ch_self["sql"], "clickhouse")

    for case_id, bad_sql, expected_code in (
        ("ch_uint64", "SELECT CAST(x AS UInt64) FROM t", "type_unsupported"),
        (
            "ch_nullable_uint64",
            "SELECT CAST(x AS Nullable(UInt64)) FROM t",
            "type_unsupported",
        ),
        (
            "ch_multiif_even",
            "SELECT multiIf(a = 1, 10, a = 2, 20) FROM t",
            "arity_invalid",
        ),
        ("ch_final", "SELECT * FROM x FINAL", "unsupported_construct"),
        (
            "ch_array_join",
            "SELECT s, arr FROM arrays_test ARRAY JOIN arr",
            "unsupported_construct",
        ),
        (
            "ch_untyped_int_cast",
            'SELECT CAST("Score" AS Nullable(Int32)) FROM ch_events',
            "operator_ambiguous",
        ),
        ("ch_untyped_intdiv", "SELECT intDiv(a, 2) FROM t", "operator_ambiguous"),
        ("ch_byte_length", "SELECT length('héllo')", "function_unsupported"),
        ("ch_substr_zero", "SELECT SUBSTRING('abc', 0, 2)", "unsupported_construct"),
    ):
        resp = _evaluate_statement(evaluator, case_id, "clickhouse", "duckdb", bad_sql)
        assert resp["status"] == "failed_closed", (case_id, resp)
        assert resp["reason_code"] == expected_code, (case_id, resp)


def test_sqlite_transpilation_live_sqlite3_and_duckdb_parity(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies SQLite quoting, NULL ordering, integer division, MAX/MIN, and live parity.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sq_conn = sqlite3.connect(":memory:")
    duck_conn = duckdb.connect()
    setup_ddl = (
        'CREATE TABLE sq_items ("id" INTEGER, "score" INTEGER, '
        '"rate" REAL, "label" TEXT, "alt_score" INTEGER)'
    )
    insert_sql = (
        "INSERT INTO sq_items VALUES "
        "(1, 5, 2.7, 'hello', 10), "
        "(2, NULL, -2.7, 'world', 3), "
        "(3, 7, 1.9, NULL, NULL)"
    )
    sq_conn.execute(setup_ddl)
    sq_conn.execute(insert_sql)
    duck_conn.execute(setup_ddl)
    duck_conn.execute(insert_sql)

    sq_query = (
        'SELECT [id], `score`, "label", '
        "[score] / 2 AS half_score, "
        "5.0 / 2 AS frac_div, "
        "CAST([rate] AS INTEGER) AS trunc_rate, "
        "IFNULL([label], 'none') AS safe_lbl, "
        "IIF([id] == 1, 'one', 'other') AS tag3, "
        "IIF([id] == 1, 'only_one') AS tag2, "
        "INSTR(IFNULL([label], ''), 'll') AS pos, "
        "SUBSTR(IFNULL([label], 'abcd'), 1, 2) AS prefix, "
        "MAX([score], [alt_score]) AS hi_val, "
        "MIN([score], [alt_score]) AS lo_val, "
        "CHAR(65) AS letter "
        "FROM sq_items "
        "ORDER BY [score] ASC, [id] ASC"
    )
    sq_to_duck = _evaluate_statement(
        evaluator,
        "sq_full_duck",
        "sqlite",
        "duckdb",
        sq_query,
        column_types={"score": "INTEGER", "rate": "REAL"},
    )
    assert sq_to_duck["status"] == "compiled", sq_to_duck
    assert "NULLS FIRST" in sq_to_duck["sql"]
    _assert_sqlglot_parses_cleanly(sq_to_duck["sql"], "duckdb")

    sqlite_reference_query = (
        sq_query
        if sqlite3.sqlite_version_info >= (3, 48, 0)
        else sq_query.replace(
            "IIF([id] == 1, 'only_one')",
            "IIF([id] == 1, 'only_one', NULL)",
        )
    )
    expected_rows = sq_conn.execute(sqlite_reference_query).fetchall()
    actual_rows = duck_conn.execute(sq_to_duck["sql"]).fetchall()
    assert actual_rows == expected_rows
    assert actual_rows[0][0] == 2
    assert actual_rows[0][1] is None
    assert actual_rows[0][11] is None
    assert actual_rows[0][12] is None

    sq_agg = _evaluate_statement(
        evaluator,
        "sq_agg_max_min",
        "sqlite3",
        "duckdb",
        "SELECT MAX([score]), MIN([score]), AVG([score]) FROM sq_items",
        column_types={"score": "INTEGER"},
    )
    assert sq_agg["status"] == "compiled", sq_agg
    assert (
        duck_conn.execute(sq_agg["sql"]).fetchall()
        == sq_conn.execute(
            "SELECT MAX([score]), MIN([score]), AVG([score]) FROM sq_items"
        ).fetchall()
    )

    sq_prec = _evaluate_statement(
        evaluator,
        "sq_is_prec",
        "sqlite",
        "duckdb",
        "SELECT NULL IS NULL < FALSE, 1 IS 1, NULL IS NULL",
    )
    assert sq_prec["status"] == "compiled", sq_prec
    assert duck_conn.execute(sq_prec["sql"]).fetchall() == [(True, True, True)]

    sq_set_op = _evaluate_statement(
        evaluator,
        "sq_set_op",
        "sqlite",
        "duckdb",
        "SELECT 1 UNION SELECT 2 INTERSECT SELECT 2",
    )
    assert sq_set_op["status"] == "compiled", sq_set_op
    assert (
        duck_conn.execute(sq_set_op["sql"]).fetchall()
        == sq_conn.execute("SELECT 1 UNION SELECT 2 INTERSECT SELECT 2").fetchall()
    )

    sq_self = _evaluate_statement(
        evaluator,
        "sq_self",
        "sqlite",
        "sqlite",
        "SELECT MAX(a, b), INSTR(s, 'k'), CHAR(65), CAST(x AS BLOB), :p1, @p2 FROM t",
    )
    assert sq_self["status"] == "compiled", sq_self
    assert "MAX(a, b)" in sq_self["sql"]
    assert "INSTR(s, 'k')" in sq_self["sql"]
    assert "CHAR(65)" in sq_self["sql"]
    assert "CAST(x AS BLOB)" in sq_self["sql"]
    assert ":p1" in sq_self["sql"]
    assert "@p2" in sq_self["sql"]
    _assert_sqlglot_parses_cleanly(sq_self["sql"], "sqlite")

    sq_like_concat = _evaluate_statement(
        evaluator,
        "sq_like_concat",
        "sqlite",
        "duckdb",
        "SELECT 'ABC' LIKE 'abc', CONCAT('ABC', NULL, 'x'), CAST(100000 AS SMALLINT), CAST(100000 AS TINYINT), CAST(100000 AS INT2)",
    )
    assert sq_like_concat["status"] == "compiled", sq_like_concat
    assert "ILIKE" in sq_like_concat["sql"]
    _assert_sqlglot_parses_cleanly(sq_like_concat["sql"], "duckdb")
    assert duck_conn.execute(sq_like_concat["sql"]).fetchall() == [
        (True, "ABCx", 100000, 100000, 100000)
    ]
    assert sq_conn.execute(
        "SELECT 'ABC' LIKE 'abc', CONCAT('ABC', NULL, 'x'), CAST(100000 AS SMALLINT), CAST(100000 AS TINYINT), CAST(100000 AS INT2)"
    ).fetchall() == [(1, "ABCx", 100000, 100000, 100000)]

    sq_like_no_ilike_target = _evaluate_statement(
        evaluator,
        "sq_like_to_oracle",
        "sqlite",
        "oracle",
        "SELECT a LIKE 'abc' FROM t",
    )
    assert sq_like_no_ilike_target["status"] == "failed_closed"
    assert sq_like_no_ilike_target["reason_code"] == "unsupported_construct"

    pg_like_to_sq = _evaluate_statement(
        evaluator,
        "pg_like_to_sq",
        "postgres",
        "sqlite",
        "SELECT a LIKE 'abc' FROM t",
    )
    assert pg_like_to_sq["status"] == "failed_closed"
    assert pg_like_to_sq["reason_code"] == "unsupported_construct"

    duck_date_cast_to_sq = _evaluate_statement(
        evaluator,
        "duck_date_cast_to_sq",
        "duckdb",
        "sqlite",
        "SELECT CAST('2024-01-01' AS DATE)",
    )
    assert duck_date_cast_to_sq["status"] == "failed_closed"
    assert duck_date_cast_to_sq["reason_code"] == "type_unsupported"

    for case_id, bad_sql, expected_code in (
        ("sq_untyped_div", "SELECT a / b FROM t", "operator_ambiguous"),
        ("sq_substr_zero", "SELECT SUBSTR('abc', 0, 2)", "unsupported_construct"),
        ("sq_bare_numeric", "SELECT CAST(x AS NUMERIC) FROM t", "type_unsupported"),
        ("sq_cast_date", "SELECT CAST('2024-01-01' AS DATE)", "type_unsupported"),
        (
            "sq_cast_ts",
            "SELECT CAST('2024-01-01 00:00:00' AS TIMESTAMP)",
            "type_unsupported",
        ),
        ("sq_cast_time", "SELECT CAST('12:00:00' AS TIME)", "type_unsupported"),
        ("sq_cast_dec", "SELECT CAST(1.5 AS DECIMAL(10, 2))", "type_unsupported"),
        ("sq_cast_bool", "SELECT CAST(1 AS BOOLEAN)", "type_unsupported"),
        ("sq_cast_str_int", "SELECT CAST('12abc' AS INTEGER)", "operator_ambiguous"),
    ):
        resp = _evaluate_statement(evaluator, case_id, "sqlite", "duckdb", bad_sql)
        assert resp["status"] == "failed_closed", (case_id, resp)
        assert resp["reason_code"] == expected_code, (case_id, resp)


def test_netezza_transpilation_ast_parity_and_duckdb_execution(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies Netezza types, DECODE null matching, NVL2, truncation, and DuckDB execution.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    duck_conn = duckdb.connect()
    duck_conn.execute(
        "CREATE TABLE nz_sales (id INT, code VARCHAR, amount DOUBLE, qty INT)"
    )
    duck_conn.execute(
        "INSERT INTO nz_sales VALUES "
        "(1, 'A', 2.7, 5), "
        "(2, NULL, -2.7, 7), "
        "(3, 'Z', 9.9, 3)"
    )

    nz_query = (
        "SELECT id, "
        "CAST(id AS BYTEINT) AS b_id, "
        "CAST(amount AS INTEGER) AS trunc_amt, "
        "CAST(amount AS DOUBLE PRECISION) AS dbl_amt, "
        "CAST(NVL(code, 'abcdef') AS NATIONAL CHARACTER VARYING(3)) AS short_code, "
        "CAST(NVL(code, 'x') AS NCHAR(3)) AS padded_code, "
        "NVL(code, 'missing') AS safe_code, "
        "NVL2(code, 'has_code', 'no_code') AS presence, "
        "DECODE(code, NULL, 'was_null', 'A', 'alpha', 'fallback') AS decoded, "
        "INSTR(NVL(code, 'abc'), 'b') AS pos, "
        "qty / 2 AS half_qty "
        "FROM nz_sales "
        "ORDER BY code ASC, id ASC LIMIT 5"
    )
    nz_to_duck = _evaluate_statement(
        evaluator,
        "nz_full_duck",
        "netezza",
        "duckdb",
        nz_query,
        column_types={"id": "INTEGER", "amount": "DOUBLE PRECISION", "qty": "INTEGER"},
    )
    assert nz_to_duck["status"] == "compiled", nz_to_duck
    assert nz_to_duck["used_columns"] == ["AMOUNT", "CODE", "ID", "QTY"]
    assert "NULLS FIRST" in nz_to_duck["sql"]
    _assert_sqlglot_parses_cleanly(nz_to_duck["sql"], "duckdb")
    assert duck_conn.execute(nz_to_duck["sql"]).fetchall() == [
        (2, 2, -3, -2.7, "abc", "x  ", "missing", "no_code", "was_null", 2, 3),
        (1, 1, 3, 2.7, "A", "A  ", "A", "has_code", "alpha", 0, 2),
        (3, 3, 10, 9.9, "Z", "Z  ", "Z", "has_code", "fallback", 0, 1),
    ]

    nz_round_to_dbx = _evaluate_statement(
        evaluator,
        "nz_round_to_dbx",
        "netezza",
        "databricks",
        "SELECT CAST(2.7 AS INTEGER)",
    )
    assert nz_round_to_dbx["status"] == "compiled", nz_round_to_dbx
    assert "ROUND(2.7, 0)" in nz_round_to_dbx["sql"]

    nz_alias = _evaluate_statement(
        evaluator,
        "nz_alias_now",
        "nzsql",
        "duckdb",
        "SELECT NOW(), DECODE(NULL, NULL, 'matched', 'missed')",
    )
    assert nz_alias["status"] == "compiled", nz_alias
    assert "CURRENT_TIMESTAMP" in nz_alias["sql"]
    assert duck_conn.execute(nz_alias["sql"]).fetchall()[0][1] == "matched"

    nz_self = _evaluate_statement(
        evaluator,
        "nz_self",
        "netezza",
        "netezza",
        "SELECT CAST(a AS BYTEINT), CAST(b AS NVARCHAR(10)), CAST(c AS NCHAR(4)), CAST(d AS DOUBLE PRECISION), INSTR(b, 'x'), DECODE(b, NULL, 'none', 'other') FROM t",
    )
    assert nz_self["status"] == "compiled", nz_self
    assert "CAST(a AS BYTEINT)" in nz_self["sql"]
    assert "CAST(b AS NVARCHAR(10))" in nz_self["sql"]
    assert "CAST(c AS NCHAR(4))" in nz_self["sql"]
    assert "CAST(d AS DOUBLE PRECISION)" in nz_self["sql"]
    assert "INSTR(b, 'x')" in nz_self["sql"]
    assert "DECODE(b, NULL, 1, 0) = 1" in nz_self["sql"]
    assert "IS NOT DISTINCT FROM" not in nz_self["sql"]

    ora_self_decode = _evaluate_statement(
        evaluator,
        "ora_self_decode",
        "oracle",
        "oracle",
        "SELECT DECODE(code, NULL, 'was_null', 'A', 'alpha', 'other') FROM nz_sales",
    )
    assert ora_self_decode["status"] == "compiled", ora_self_decode
    assert "DECODE(code, NULL, 1, 0) = 1" in ora_self_decode["sql"]
    assert "IS NOT DISTINCT FROM" not in ora_self_decode["sql"]
    _assert_sqlglot_parses_cleanly(ora_self_decode["sql"], "oracle")

    duck_distinct_to_ora = _evaluate_statement(
        evaluator,
        "duck_distinct_to_ora",
        "duckdb",
        "oracle",
        "SELECT a IS DISTINCT FROM b FROM t",
    )
    assert duck_distinct_to_ora["status"] == "compiled", duck_distinct_to_ora
    assert "DECODE(a, b, 1, 0) = 0" in duck_distinct_to_ora["sql"]
    _assert_sqlglot_parses_cleanly(duck_distinct_to_ora["sql"], "oracle")

    oracle_decode = _evaluate_statement(
        evaluator,
        "oracle_decode_null",
        "oracle",
        "duckdb",
        "SELECT DECODE(code, NULL, 'was_null', 'A', 'alpha', 'other') FROM nz_sales ORDER BY id",
    )
    assert oracle_decode["status"] == "compiled", oracle_decode
    _assert_sqlglot_parses_cleanly(oracle_decode["sql"], "duckdb")
    assert duck_conn.execute(oracle_decode["sql"]).fetchall() == [
        ("alpha",),
        ("was_null",),
        ("other",),
    ]


def test_real_clickhouse_and_sqlite_corpus_sweeps_keep_parity_and_ratchets() -> None:
    """Sweeps all ClickHouse and SQLite sqlfluff files and sqlglot pairs with tight ratchets."""
    sqlfluff_expected_min = {
        "clickhouse": CLICKHOUSE_SQLFLUFF_MIN,
        "sqlite": SQLITE_SQLFLUFF_MIN,
    }
    for dialect_name, min_compiled in sqlfluff_expected_min.items():
        paths = sorted((CORPUS_DIR / "sql" / "sqlfluff" / dialect_name).glob("*.sql"))
        assert len(paths) >= 50, dialect_name
        texts = [path.read_text(encoding="utf-8", errors="replace") for path in paths]

        own_responses = _evaluate_batch(
            [_statement_payload(text, dialect_name, dialect_name) for text in texts]
        )
        duck_responses = _evaluate_batch(
            [_statement_payload(text, dialect_name, "duckdb") for text in texts]
        )

        own_compiled = 0
        for path, raw_text, own_resp, duck_resp in zip(
            paths, texts, own_responses, duck_responses, strict=True
        ):
            label = f"sqlfluff/{dialect_name}/{path.name}"
            if duck_resp["status"] == "compiled":
                for stmt in _parse_statements(duck_resp["sql"], "duckdb"):
                    assert not isinstance(stmt, exp.Command), label
            if own_resp["status"] != "compiled":
                continue
            own_compiled += 1
            for stmt in _parse_statements(own_resp["sql"], dialect_name):
                assert not isinstance(stmt, exp.Command), label
            if path.name == "select_set_operators.sql" and dialect_name == "clickhouse":
                continue
            _assert_same_meaning(raw_text.strip(), own_resp["sql"], dialect_name, label)

        assert own_compiled >= min_compiled, (dialect_name, own_compiled, min_compiled)

    pairs = _read_sqlglot_pairs()
    self_mins = {
        "clickhouse": CLICKHOUSE_SELF_PAIRS_MIN,
        "sqlite": SQLITE_SELF_PAIRS_MIN,
    }
    target_mins = {
        "clickhouse": CLICKHOUSE_TARGET_PAIRS_MIN,
        "sqlite": SQLITE_TARGET_PAIRS_MIN,
    }

    for dialect_name in ("clickhouse", "sqlite"):
        src_pairs = [pair for pair in pairs if pair["source_dialect"] == dialect_name]
        assert len(src_pairs) >= 200, dialect_name
        own_responses = _evaluate_batch(
            [
                _statement_payload(pair["source_sql"], dialect_name, dialect_name)
                for pair in src_pairs
            ]
        )
        self_compiled = 0
        for pair, resp in zip(src_pairs, own_responses, strict=True):
            if resp["status"] != "compiled":
                continue
            self_compiled += 1
            label = f"{pair['upstream_file']}:{pair['upstream_line']}"
            if dialect_name == "clickhouse":
                src_asts = [
                    _canonical_ast(_normalize_clickhouse_cast_aliases(s), dialect_name)
                    for s in _parse_statements(pair["source_sql"], dialect_name)
                ]
                out_asts = [
                    _canonical_ast(_normalize_clickhouse_cast_aliases(s), dialect_name)
                    for s in _parse_statements(resp["sql"], dialect_name)
                ]
                assert src_asts == out_asts, (
                    f"{label} ({dialect_name}) changed meaning: "
                    f"source={pair['source_sql']!r} emitted={resp['sql']!r}"
                )
            else:
                _assert_same_meaning(
                    pair["source_sql"], resp["sql"], dialect_name, label
                )
        assert self_compiled >= self_mins[dialect_name], (
            dialect_name,
            self_compiled,
            self_mins[dialect_name],
        )

        tgt_pairs = [
            pair
            for pair in pairs
            if pair["target_dialect"] == dialect_name
            and pair["source_dialect"] in KNOWN_SOURCE_DIALECTS
        ]
        tgt_responses = _evaluate_batch(
            [
                _statement_payload(
                    pair["source_sql"],
                    KNOWN_SOURCE_DIALECTS[pair["source_dialect"]],
                    dialect_name,
                )
                for pair in tgt_pairs
            ]
        )
        target_compiled = 0
        for resp in tgt_responses:
            if resp["status"] != "compiled":
                continue
            target_compiled += 1
            for stmt in _parse_statements(resp["sql"], dialect_name):
                assert not isinstance(stmt, exp.Command), resp["sql"]
        assert target_compiled >= target_mins[dialect_name], (
            dialect_name,
            target_compiled,
            target_mins[dialect_name],
        )


@pytest.mark.parametrize(
    ("source_dialect", "source_sql"),
    [
        ("clickhouse", "SELECT 2 AS x UNION ALL SELECT 1 AS x ORDER BY x LIMIT 1"),
        ("clickhouse", "SELECT 2 AS x UNION ALL SELECT 1 AS x LIMIT 1 OFFSET 1"),
        ("clickhouse", "SELECT 2 AS x LIMIT 0 UNION ALL SELECT 1 AS x"),
        ("clickhouse", "SELECT x FROM a INTERSECT SELECT x FROM b"),
        ("clickhouse", "SELECT x FROM a EXCEPT SELECT x FROM b"),
        ("clickhouse", "SELECT x FROM a EXCEPT DISTINCT SELECT x FROM b LIMIT 0"),
        ("duckdb", "SELECT 2 AS x UNION ALL SELECT 1 AS x ORDER BY x LIMIT 1"),
        ("duckdb", "SELECT 2 AS x UNION ALL (SELECT 1 AS x ORDER BY x LIMIT 0)"),
        ("duckdb", "SELECT x FROM a INTERSECT SELECT x FROM b ORDER BY x LIMIT 1"),
        ("duckdb", "SELECT x FROM a EXCEPT ALL SELECT x FROM b ORDER BY x LIMIT 1"),
    ],
)
def test_clickhouse_set_operation_clauses_keep_their_scope(
    source_dialect: str, source_sql: str
) -> None:
    """Compares set operations between ClickHouse and DuckDB with sqlglot on DuckDB.

    Args:
        source_dialect: Dialect of the source, which is compiled to the other one.
        source_sql: Set operation with trailing clauses or a bare operator.
    """
    target_dialect = "duckdb" if source_dialect == "clickhouse" else "clickhouse"
    responses = _evaluate_batch(
        [
            _statement_payload(source_sql, source_dialect, dialect)
            for dialect in (source_dialect, target_dialect)
        ]
    )
    texts = [(source_sql, source_dialect)]
    for response, dialect in zip(
        responses, (source_dialect, target_dialect), strict=True
    ):
        assert response["status"] == "compiled", response
        texts.append((response["sql"], dialect))

    connection = duckdb.connect()
    connection.execute("CREATE TABLE a AS SELECT UNNEST([1, 1, 1, 2, 3]) AS x")
    connection.execute("CREATE TABLE b AS SELECT UNNEST([1, 1, 2, 2]) AS x")
    expected_rows, own_rows, target_rows = (
        sorted(
            connection.execute(
                sqlglot.transpile(sql, read=dialect, write="duckdb")[0]
            ).fetchall()
        )
        for sql, dialect in texts
    )
    assert own_rows == expected_rows
    assert target_rows == expected_rows


def test_clickhouse_set_operations_fail_closed_without_an_equivalent() -> None:
    """Checks clauses that ClickHouse rejects and targets that drop duplicates."""
    cases = [
        ("(SELECT 1 AS x) ORDER BY x", "duckdb", "parse_incomplete"),
        ("SELECT 1 UNION ALL (SELECT 2) LIMIT 1", "duckdb", "parse_incomplete"),
        ("SELECT 1 INTERSECT SELECT 1", "snowflake", "unsupported_construct"),
        ("SELECT 1 EXCEPT ALL SELECT 1", "bigquery", "unsupported_construct"),
        (
            "SELECT 1 AS x UNION ALL SELECT 2 AS x ORDER BY x NULLS FIRST",
            "tsql",
            "unsupported_construct",
        ),
    ]
    responses = _evaluate_batch(
        [_statement_payload(sql, "clickhouse", target) for sql, target, _ in cases]
    )
    assert [response["reason_code"] for response in responses] == [
        reason_code for _, _, reason_code in cases
    ]
