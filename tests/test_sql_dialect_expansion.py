"""External sqlglot and DuckDB differential tests for SQL parity fixes and warehouse dialects."""

import duckdb
import sqlglot
from sqlglot import exp
from test_external_judges import BatchEvaluatorClient, BatchResponse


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


def test_part1_oracle_select_unique_and_dollar_hash_identifiers(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies Oracle SELECT UNIQUE and unquoted $/# identifiers against sqlglot and DuckDB.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    oracle_unique_self = _evaluate_statement(
        evaluator,
        "p1_oracle_unique_self",
        "oracle",
        "oracle",
        "SELECT UNIQUE col1, col2 FROM dup_tbl ORDER BY col1, col2",
    )
    assert oracle_unique_self["status"] == "compiled"
    assert "DISTINCT" in oracle_unique_self["sql"]
    assert "UNIQUE AS col1" not in oracle_unique_self["sql"]
    assert _assert_sqlglot_parses_cleanly(oracle_unique_self["sql"], "oracle").sql(
        "oracle"
    ) == sqlglot.parse_one(
        "SELECT UNIQUE col1, col2 FROM dup_tbl ORDER BY col1, col2", read="oracle"
    ).sql("oracle")

    oracle_unique_duck = _evaluate_statement(
        evaluator,
        "p1_oracle_unique_duck",
        "oracle",
        "duckdb",
        "SELECT UNIQUE col1, col2 FROM dup_tbl ORDER BY col1, col2",
    )
    assert oracle_unique_duck["status"] == "compiled"
    connection = duckdb.connect()
    connection.execute("CREATE TABLE dup_tbl (col1 INT, col2 VARCHAR)")
    connection.execute(
        "INSERT INTO dup_tbl VALUES (1, 'a'), (1, 'a'), (2, 'b'), (2, 'b')"
    )
    assert connection.execute(oracle_unique_duck["sql"]).fetchall() == [
        (1, "a"),
        (2, "b"),
    ]

    duck_unique_column = _evaluate_statement(
        evaluator,
        "p1_duck_unique_col",
        "duckdb",
        "duckdb",
        "SELECT unique FROM col_tbl",
    )
    assert duck_unique_column["status"] == "compiled"
    assert "DISTINCT" not in duck_unique_column["sql"]

    oracle_ident_self = _evaluate_statement(
        evaluator,
        "p1_oracle_ident_self",
        "oracle",
        "oracle",
        "SELECT a$x#b FROM special_tbl",
    )
    assert oracle_ident_self["status"] == "compiled"
    assert oracle_ident_self["sql"] == "SELECT a$x#b FROM special_tbl"
    assert oracle_ident_self["used_columns"] == ["A$X#B"]
    assert _assert_sqlglot_parses_cleanly(oracle_ident_self["sql"], "oracle").sql(
        "oracle"
    ) == sqlglot.parse_one("SELECT a$x#b FROM special_tbl", read="oracle").sql("oracle")

    oracle_ident_duck = _evaluate_statement(
        evaluator,
        "p1_oracle_ident_duck",
        "oracle",
        "duckdb",
        "SELECT a$x#b FROM special_tbl",
    )
    assert oracle_ident_duck["status"] == "compiled"
    assert '"a$x#b"' in oracle_ident_duck["sql"]
    connection.execute('CREATE TABLE special_tbl ("a$x#b" INT)')
    connection.execute("INSERT INTO special_tbl VALUES (77)")
    assert connection.execute(oracle_ident_duck["sql"]).fetchall() == [(77,)]

    tsql_temp = _evaluate_statement(
        evaluator,
        "p1_tsql_temp",
        "tsql",
        "duckdb",
        "SELECT a FROM #temp_rows",
    )
    assert tsql_temp["status"] == "compiled"
    assert '"#temp_rows"' in tsql_temp["sql"]


def test_part1_offset_fetch_coexistence_and_keyword_substring(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies OFFSET+FETCH coexistence across targets and all keyword SUBSTRING forms.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    oracle_query = (
        "SELECT * FROM page_tbl ORDER BY i "
        "OFFSET NVL(:v1, 10) ROWS FETCH NEXT NVL(:v2, 10) ROWS ONLY"
    )
    for target_name, expected_fragment in (
        (
            "oracle",
            "OFFSET COALESCE(:v1, 10) ROWS FETCH NEXT COALESCE(:v2, 10) ROWS ONLY",
        ),
        ("db2", "OFFSET COALESCE(:v1, 10) ROWS FETCH NEXT COALESCE(:v2, 10) ROWS ONLY"),
        ("duckdb", "LIMIT COALESCE(:v2, 10) OFFSET COALESCE(:v1, 10)"),
    ):
        response = _evaluate_statement(
            evaluator,
            f"p1_offset_fetch_{target_name}",
            "oracle",
            target_name,
            oracle_query,
        )
        assert response["status"] == "compiled", response
        assert expected_fragment in response["sql"], response["sql"]
        if target_name != "db2":
            _assert_sqlglot_parses_cleanly(response["sql"], target_name)

    tsql_offset_fetch = _evaluate_statement(
        evaluator,
        "p1_offset_fetch_tsql",
        "oracle",
        "tsql",
        (
            "SELECT * FROM page_tbl ORDER BY i NULLS FIRST "
            "OFFSET NVL(:v1, 10) ROWS FETCH NEXT NVL(:v2, 10) ROWS ONLY"
        ),
    )
    assert tsql_offset_fetch["status"] == "compiled", tsql_offset_fetch
    assert (
        "OFFSET COALESCE(@v1, 10) ROWS FETCH NEXT COALESCE(@v2, 10) ROWS ONLY"
        in tsql_offset_fetch["sql"]
    )
    _assert_sqlglot_parses_cleanly(tsql_offset_fetch["sql"], "tsql")

    teradata_offset = _evaluate_statement(
        evaluator,
        "p1_offset_teradata_reject",
        "oracle",
        "teradata",
        "SELECT * FROM page_tbl ORDER BY i OFFSET 2 ROWS FETCH NEXT 3 ROWS ONLY",
    )
    assert teradata_offset["status"] == "failed_closed"
    assert teradata_offset["reason_code"] == "unsupported_construct"

    literal_page_duck = _evaluate_statement(
        evaluator,
        "p1_offset_fetch_duck_exec",
        "oracle",
        "duckdb",
        "SELECT i FROM page_tbl ORDER BY i OFFSET 2 ROWS FETCH NEXT 3 ROWS ONLY",
    )
    assert literal_page_duck["status"] == "compiled"
    connection = duckdb.connect()
    connection.execute("CREATE TABLE page_tbl (i INT)")
    connection.execute("INSERT INTO page_tbl VALUES (1), (2), (3), (4), (5), (6)")
    assert connection.execute(literal_page_duck["sql"]).fetchall() == [(3,), (4,), (5,)]

    substring_cases = (
        ("sub_for_from", "SELECT SUBSTRING('Thomas' FOR 3 FROM 2)", "hom"),
        ("sub_from_for", "SELECT SUBSTRING('Thomas' FROM 2 FOR 3)", "hom"),
        ("sub_from_only", "SELECT SUBSTRING('Thomas' FROM 2)", "homas"),
        ("sub_for_only", "SELECT SUBSTRING('afafa' FOR 1)", "a"),
        ("sub_positional", "SELECT SUBSTRING('Thomas', 2, 3)", "hom"),
    )
    for case_id, sql_text, expected_value in substring_cases:
        response = _evaluate_statement(
            evaluator, case_id, "postgres", "duckdb", sql_text
        )
        assert response["status"] == "compiled", response
        _assert_sqlglot_parses_cleanly(response["sql"], "duckdb")
        assert connection.execute(response["sql"]).fetchall() == [(expected_value,)]

    duplicate_from = _evaluate_statement(
        evaluator,
        "sub_dup_from",
        "postgres",
        "duckdb",
        "SELECT SUBSTRING('Thomas' FROM 2 FROM 3)",
    )
    assert duplicate_from["status"] == "failed_closed"


def test_part1_table_modifiers_dialect_gates_and_cross_join_on(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies fail-closed guards for ONLY/STREAM, <=>, @ident, BIT, and CROSS JOIN ON.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    for case_id, source_dialect, sql_text in (
        ("p1_pg_only", "postgres", "SELECT * FROM ONLY t1"),
        ("p1_pg_only_paren", "postgres", "SELECT * FROM ONLY (t1)"),
        ("p1_pg_join_only", "postgres", "SELECT * FROM a JOIN ONLY b ON a.id = b.id"),
        ("p1_rs_only", "redshift", "SELECT * FROM ONLY t1"),
        ("p1_rs_only_paren", "redshift", "SELECT * FROM ONLY (t1)"),
        ("p1_dbx_stream", "databricks", "SELECT * FROM STREAM t"),
        ("p1_spark_stream", "spark", "SELECT * FROM STREAM db.t"),
        ("p1_cross_on", "duckdb", "SELECT * FROM a CROSS JOIN b ON a.id = b.id"),
        ("p1_cross_using", "duckdb", "SELECT * FROM a CROSS JOIN b USING (id)"),
        ("p1_mysql_straight_join", "mysql", "SELECT STRAIGHT_JOIN a FROM t"),
        ("p1_mysql_calc_rows", "mysql", "SELECT SQL_CALC_FOUND_ROWS a FROM t"),
        (
            "p1_mysql_distinct_calc_rows",
            "mysql",
            "SELECT DISTINCT SQL_CALC_FOUND_ROWS a FROM t",
        ),
        ("p1_pg_regex_substring", "postgres", "SELECT SUBSTRING('foobar' FROM 'o.b')"),
        (
            "p1_pg_regex_substring_for",
            "postgres",
            "SELECT SUBSTRING('foobar' FROM '%#\"o_b#\"%' FOR '#')",
        ),
    ):
        response = _evaluate_statement(
            evaluator, case_id, source_dialect, "duckdb", sql_text
        )
        assert response["status"] == "failed_closed", (case_id, response)
        assert response["reason_code"] == "unsupported_construct", (case_id, response)

    only_table_duck = _evaluate_statement(
        evaluator,
        "p1_only_table_name",
        "postgres",
        "duckdb",
        'SELECT val FROM "only"',
    )
    assert only_table_duck["status"] == "compiled"
    assert '"only"' in only_table_duck["sql"]
    assert only_table_duck["physical_tables"] == ["only"]
    _assert_sqlglot_parses_cleanly(only_table_duck["sql"], "duckdb")

    unquoted_only_table = _evaluate_statement(
        evaluator,
        "p1_unquoted_only_table",
        "duckdb",
        "duckdb",
        "SELECT val FROM only",
    )
    assert unquoted_only_table["status"] == "compiled"
    assert '"only"' in unquoted_only_table["sql"]
    connection = duckdb.connect()
    connection.execute('CREATE TABLE "only" (val INT)')
    connection.execute('INSERT INTO "only" VALUES (9)')
    assert connection.execute(unquoted_only_table["sql"]).fetchall() == [(9,)]

    for disallowed_dialect in (
        "duckdb",
        "postgres",
        "tsql",
        "oracle",
        "teradata",
        "trino",
        "redshift",
        "db2",
        "bigquery",
    ):
        ship_resp = _evaluate_statement(
            evaluator,
            f"p1_ship_reject_{disallowed_dialect}",
            disallowed_dialect,
            "duckdb",
            "SELECT a <=> b FROM t",
        )
        assert ship_resp["status"] == "failed_closed", (disallowed_dialect, ship_resp)
        assert ship_resp["reason_code"] == "lex_invalid_character"

    for allowed_dialect in ("databricks", "spark", "snowflake", "mysql", "hive"):
        ship_ok = _evaluate_statement(
            evaluator,
            f"p1_ship_ok_{allowed_dialect}",
            allowed_dialect,
            "duckdb",
            "SELECT NULL <=> NULL, 1 <=> NULL, 1 <=> 1",
        )
        assert ship_ok["status"] == "compiled", (allowed_dialect, ship_ok)
        assert connection.execute(ship_ok["sql"]).fetchall() == [(True, False, True)]

    for no_at_dialect in (
        "duckdb",
        "postgres",
        "databricks",
        "spark",
        "snowflake",
        "oracle",
        "teradata",
        "trino",
        "bigquery",
        "redshift",
        "db2",
        "hive",
    ):
        at_resp = _evaluate_statement(
            evaluator,
            f"p1_at_reject_{no_at_dialect}",
            no_at_dialect,
            "duckdb",
            "SELECT @col FROM t",
        )
        assert at_resp["status"] == "failed_closed", (no_at_dialect, at_resp)
        assert at_resp["reason_code"] == "lex_invalid_character"

    for at_dialect in ("tsql", "mysql", "sapopensql"):
        at_ok = _evaluate_statement(
            evaluator,
            f"p1_at_ok_{at_dialect}",
            at_dialect,
            "duckdb",
            "SELECT @p1 FROM t",
        )
        assert at_ok["status"] == "compiled", (at_dialect, at_ok)
        assert ":p1" in at_ok["sql"]

    sap_host_var = _evaluate_statement(
        evaluator,
        "p1_sap_host_var",
        "sapopensql",
        "duckdb",
        "SELECT carrid FROM scarr WHERE carrid = @lv_carrid",
    )
    assert sap_host_var["status"] == "compiled", sap_host_var
    assert ":lv_carrid" in sap_host_var["sql"]

    tsql_bit_ok = _evaluate_statement(
        evaluator,
        "p1_tsql_bit_ok",
        "tsql",
        "duckdb",
        "SELECT CAST(1 AS BIT), CAST(0 AS BIT)",
    )
    assert tsql_bit_ok["status"] == "compiled"
    assert connection.execute(tsql_bit_ok["sql"]).fetchall() == [(True, False)]

    for case_id, source_dialect, sql_text in (
        ("p1_tsql_bit_n", "tsql", "SELECT CAST(1 AS BIT(1))"),
        ("p1_pg_bit", "postgres", "SELECT CAST('0110010' AS BIT)"),
        ("p1_pg_bit_n", "postgres", "SELECT CAST('0110010' AS BIT(7))"),
        ("p1_duck_bit_n", "duckdb", "SELECT CAST('0110010' AS BIT(7))"),
    ):
        bit_resp = _evaluate_statement(
            evaluator, case_id, source_dialect, "duckdb", sql_text
        )
        assert bit_resp["status"] == "failed_closed", (case_id, bit_resp)
        assert bit_resp["reason_code"] == "type_unsupported", (case_id, bit_resp)

    duck_bit = _evaluate_statement(
        evaluator, "p1_duck_bit", "duckdb", "duckdb", "SELECT CAST('0110010' AS BIT)"
    )
    assert duck_bit["sql"] == "SELECT CAST('0110010' AS BIT)"


def test_part2_bigquery_and_redshift_transpilation_and_execution(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies BigQuery and Redshift transpilation, AST parity, and live DuckDB execution.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute("CREATE SCHEMA bq_ds")
    connection.execute(
        "CREATE TABLE bq_ds.metrics (id INT, grp VARCHAR, num DOUBLE, denom DOUBLE, raw_num VARCHAR)"
    )
    connection.execute(
        "INSERT INTO bq_ds.metrics VALUES "
        "(1, 'a', 10.0, 2.0, '42'), "
        "(2, 'a', 10.0, 0.0, 'bad'), "
        "(3, 'b', 9.0, 3.0, '7')"
    )

    bq_query = (
        "# BigQuery hash line comment\n"
        "SELECT id, "
        "SAFE_CAST(raw_num AS INT64) AS parsed_id, "
        "SAFE_DIVIDE(num, denom) AS ratio, "
        "IFNULL(SAFE_DIVIDE(num, denom), -1.0) AS safe_ratio, "
        'IF(denom > 0, "ok", "zero") AS status_label, '
        "CAST(id AS STRING) AS id_text "
        "FROM `bq_ds.metrics` "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) = 1 "
        "ORDER BY id"
    )
    bq_to_duck = _evaluate_statement(
        evaluator, "p2_bq_duck", "bigquery", "duckdb", bq_query
    )
    assert bq_to_duck["status"] == "compiled", bq_to_duck
    assert bq_to_duck["physical_tables"] == ["bq_ds.metrics"]
    _assert_sqlglot_parses_cleanly(bq_to_duck["sql"], "duckdb")
    assert connection.execute(bq_to_duck["sql"]).fetchall() == [
        (1, 42, 5.0, 5.0, "ok", "1"),
        (3, 7, 3.0, 3.0, "ok", "3"),
    ]

    bq_alias = _evaluate_statement(
        evaluator,
        "p2_bq_alias",
        "bq",
        "duckdb",
        "SELECT SAFE_CAST('nope' AS INT64), SAFE_DIVIDE(5, 0), CAST('abc' AS BYTES), CAST(1 AS BOOL), CAST(1.5 AS FLOAT64)",
    )
    assert bq_alias["status"] == "compiled", bq_alias
    rows_bq = connection.execute(bq_alias["sql"]).fetchall()
    assert rows_bq[0][0] is None
    assert rows_bq[0][1] is None
    assert rows_bq[0][3] is True
    assert rows_bq[0][4] == 1.5

    bq_self = _evaluate_statement(
        evaluator,
        "p2_bq_self",
        "bigquery",
        "bigquery",
        "SELECT SAFE_CAST(x AS INT64), SAFE_DIVIDE(a, b) FROM `proj.ds.tbl`",
    )
    assert bq_self["status"] == "compiled", bq_self
    assert bq_self["physical_tables"] == ["proj.ds.tbl"]
    assert "SAFE_CAST(" in bq_self["sql"]
    assert "SAFE_DIVIDE(" in bq_self["sql"]
    _assert_sqlglot_parses_cleanly(bq_self["sql"], "bigquery")

    bq_quotes = _evaluate_statement(
        evaluator,
        "p2_bq_quotes",
        "bigquery",
        "duckdb",
        "SELECT '', '''it's ok''', \"\"\"say \"hi\" \"\"\", 'a\\'b'",
    )
    assert bq_quotes["status"] == "compiled", bq_quotes
    assert connection.execute(bq_quotes["sql"]).fetchall() == [
        ("", "it's ok", 'say "hi" ', "a'b")
    ]

    bq_self_escape = _evaluate_statement(
        evaluator,
        "p2_bq_self_escape",
        "bigquery",
        "bigquery",
        "SELECT '''it's ok'''",
    )
    assert bq_self_escape["status"] == "compiled", bq_self_escape
    assert bq_self_escape["sql"] == "SELECT 'it\\'s ok'"
    _assert_sqlglot_parses_cleanly(bq_self_escape["sql"], "bigquery")

    bq_doubled_quote_reject = _evaluate_statement(
        evaluator,
        "p2_bq_doubled_reject",
        "bigquery",
        "duckdb",
        "SELECT 'a''b'",
    )
    assert bq_doubled_quote_reject["status"] == "failed_closed"

    rs_backslash = _evaluate_statement(
        evaluator,
        "p2_rs_backslash",
        "redshift",
        "duckdb",
        "SELECT 'it\\'s\\nok'",
    )
    assert rs_backslash["status"] == "compiled", rs_backslash
    assert connection.execute(rs_backslash["sql"]).fetchall() == [("it's\nok",)]

    connection.execute(
        "CREATE TABLE rs_events (id INT, label VARCHAR, score INT, created_at TIMESTAMP)"
    )
    connection.execute(
        "INSERT INTO rs_events VALUES "
        "(1, 'Alpha', 5, TIMESTAMP '2024-01-10 00:00:00'), "
        "(2, NULL, 3, TIMESTAMP '2024-01-20 00:00:00')"
    )
    rs_query = (
        "SELECT id, NVL(label, 'missing') AS lbl, "
        "NVL2(label, 'present', 'absent') AS presence, "
        "score / 2 AS half_score, "
        "CAST(NVL(label, 'x') AS VARCHAR(MAX)) AS full_lbl, "
        "DATEPART(year, created_at) AS yr, "
        "DATEDIFF(day, TIMESTAMP '2024-01-01 00:00:00', created_at) AS days_since, "
        "DATEADD(day, 1, created_at) AS next_day "
        'FROM "rs_events" '
        "WHERE NVL(label, 'missing') ILIKE '%a%' OR label IS NULL "
        "ORDER BY id LIMIT 5 OFFSET 0"
    )
    rs_to_duck = _evaluate_statement(
        evaluator,
        "p2_rs_duck",
        "redshift",
        "duckdb",
        rs_query,
        column_types={"score": "INT"},
    )
    assert rs_to_duck["status"] == "compiled", rs_to_duck
    _assert_sqlglot_parses_cleanly(rs_to_duck["sql"], "duckdb")
    rs_rows = connection.execute(rs_to_duck["sql"]).fetchall()
    assert len(rs_rows) == 2
    assert rs_rows[0][:7] == (1, "Alpha", "present", 2, "Alpha", 2024, 9)
    assert rs_rows[1][:7] == (2, "missing", "absent", 1, "x", 2024, 19)

    rs_getdate = _evaluate_statement(
        evaluator, "p2_rs_getdate", "redshift", "redshift", "SELECT GETDATE()"
    )
    assert rs_getdate["status"] == "compiled"
    assert rs_getdate["sql"] == "SELECT CURRENT_TIMESTAMP"
    _assert_sqlglot_parses_cleanly(rs_getdate["sql"], "redshift")


def test_part2_db2_mysql_and_hive_transpilation_and_execution(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies Db2, MySQL, and Hive transpilation, AST parity, and live DuckDB execution.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute("CREATE TABLE warehouse_t (id INT, a VARCHAR, b VARCHAR, n INT)")
    connection.execute(
        "INSERT INTO warehouse_t VALUES "
        "(1, 'hello', 'ell', 5), "
        "(2, NULL, 'x', 7), "
        "(3, 'world', 'or', 9)"
    )

    db2_query = (
        "SELECT id, VALUE(a, 'fallback') AS v1, NVL(a, 'fallback2') AS v2, "
        "LOCATE(b, VALUE(a, '')) AS pos, "
        "CAST(2.7 AS INT) AS trunc_val, "
        "n / 2 AS half_n "
        "FROM warehouse_t ORDER BY id OFFSET 1 ROWS FETCH NEXT 2 ROWS ONLY"
    )
    db2_to_duck = _evaluate_statement(
        evaluator,
        "p2_db2_duck",
        "db2",
        "duckdb",
        db2_query,
        column_types={"n": "INT"},
    )
    assert db2_to_duck["status"] == "compiled", db2_to_duck
    _assert_sqlglot_parses_cleanly(db2_to_duck["sql"], "duckdb")
    assert connection.execute(db2_to_duck["sql"]).fetchall() == [
        (2, "fallback", "fallback2", 0, 2, 3),
        (3, "world", "world", 2, 2, 4),
    ]

    db2_self = _evaluate_statement(
        evaluator,
        "p2_db2_self",
        "db2",
        "db2",
        "SELECT id FROM warehouse_t ORDER BY id OFFSET 1 ROWS FETCH NEXT 2 ROWS ONLY",
    )
    assert db2_self["status"] == "compiled"
    assert "OFFSET 1 ROWS FETCH NEXT 2 ROWS ONLY" in db2_self["sql"]

    db2_current = _evaluate_statement(
        evaluator,
        "p2_db2_current",
        "db2",
        "duckdb",
        "SELECT CURRENT DATE, CURRENT TIMESTAMP",
    )
    assert db2_current["status"] == "compiled", db2_current
    assert db2_current["sql"] == "SELECT CURRENT_DATE, CURRENT_TIMESTAMP"
    assert len(connection.execute(db2_current["sql"]).fetchall()) == 1

    for case_id, bad_db2_sql, expected_code in (
        ("p2_db2_cur_time", "SELECT CURRENT TIME", "unsupported_construct"),
        (
            "p2_db2_for_fetch",
            "SELECT id FROM warehouse_t FOR FETCH ONLY",
            "unsupported_construct",
        ),
        (
            "p2_db2_for_read",
            "SELECT id FROM warehouse_t FOR READ ONLY",
            "unsupported_construct",
        ),
        (
            "p2_db2_fetch_no_dir",
            "SELECT id FROM warehouse_t FETCH 5 ROWS ONLY",
            "parse_unexpected_token",
        ),
    ):
        bad_db2_resp = _evaluate_statement(
            evaluator, case_id, "db2", "duckdb", bad_db2_sql
        )
        assert bad_db2_resp["status"] == "failed_closed", (case_id, bad_db2_resp)
        assert bad_db2_resp["reason_code"] == expected_code, (case_id, bad_db2_resp)

    non_db2_value = _evaluate_statement(
        evaluator,
        "p2_pg_value_reject",
        "postgres",
        "duckdb",
        "SELECT VALUE(a, 'x') FROM warehouse_t",
    )
    assert non_db2_value["status"] == "failed_closed"
    assert non_db2_value["reason_code"] == "function_unsupported"

    mysql_query = (
        "# MySQL hash comment\n"
        'SELECT id, IFNULL(a, "none") AS v1, '
        'IF(n > 6, "high", "low") AS tier, '
        'LOCATE("or", IFNULL(a, "")) AS pos, '
        'CAST("42" AS SIGNED INTEGER) AS num_val, '
        "a <=> NULL AS is_missing, "
        "DATEDIFF(DATE '2024-01-10', DATE '2024-01-03') AS delta_days "
        "FROM `warehouse_t` ORDER BY id LIMIT 3"
    )
    mysql_to_duck = _evaluate_statement(
        evaluator, "p2_mysql_duck", "mysql", "duckdb", mysql_query
    )
    assert mysql_to_duck["status"] == "compiled", mysql_to_duck
    _assert_sqlglot_parses_cleanly(mysql_to_duck["sql"], "duckdb")
    assert connection.execute(mysql_to_duck["sql"]).fetchall() == [
        (1, "hello", "low", 0, 42, False, 7),
        (2, "none", "high", 0, 42, True, 7),
        (3, "world", "high", 2, 42, False, 7),
    ]

    mariadb_alias = _evaluate_statement(
        evaluator,
        "p2_mariadb_self",
        "mariadb",
        "mysql",
        "SELECT CAST(n AS SIGNED), a <=> b, @my_var FROM `warehouse_t`",
    )
    assert mariadb_alias["status"] == "compiled", mariadb_alias
    assert "CAST(n AS SIGNED)" in mariadb_alias["sql"]
    assert "<=>" in mariadb_alias["sql"]
    assert "@my_var" in mariadb_alias["sql"]
    _assert_sqlglot_parses_cleanly(mariadb_alias["sql"], "mysql")

    mysql_unsigned = _evaluate_statement(
        evaluator,
        "p2_mysql_unsigned_reject",
        "mysql",
        "duckdb",
        "SELECT CAST(-1 AS UNSIGNED)",
    )
    assert mysql_unsigned["status"] == "failed_closed"
    assert mysql_unsigned["reason_code"] == "type_unsupported"

    mysql_or_and_char = _evaluate_statement(
        evaluator,
        "p2_mysql_or_and_char",
        "mysql",
        "duckdb",
        "SELECT id = 1 || id = 3 AS matched, CAST('abcdef' AS CHAR) AS full_str, CAST('abcdef' AS CHAR(3)) AS short_str FROM `warehouse_t` ORDER BY id",
    )
    assert mysql_or_and_char["status"] == "compiled", mysql_or_and_char
    _assert_sqlglot_parses_cleanly(mysql_or_and_char["sql"], "duckdb")
    assert connection.execute(mysql_or_and_char["sql"]).fetchall() == [
        (True, "abcdef", "abc"),
        (False, "abcdef", "abc"),
        (True, "abcdef", "abc"),
    ]

    hive_query = (
        'SELECT id, NVL(a, "empty") AS v1, '
        "IF(a <=> NULL, 1, 0) AS null_flag, "
        'LOCATE("el", NVL(a, "")) AS pos, '
        "CAST(n AS STRING) AS n_str, "
        "DATEDIFF(DATE '2024-02-10', DATE '2024-02-01') AS delta_days "
        "FROM `warehouse_t` ORDER BY id LIMIT 3"
    )
    hive_to_duck = _evaluate_statement(
        evaluator, "p2_hive_duck", "hive", "duckdb", hive_query
    )
    assert hive_to_duck["status"] == "compiled", hive_to_duck
    _assert_sqlglot_parses_cleanly(hive_to_duck["sql"], "duckdb")
    assert connection.execute(hive_to_duck["sql"]).fetchall() == [
        (1, "hello", 0, 2, "5", 9),
        (2, "empty", 1, 0, "7", 9),
        (3, "world", 0, 0, "9", 9),
    ]

    impala_self = _evaluate_statement(
        evaluator,
        "p2_impala_self",
        "impala",
        "hive",
        "SELECT CAST(n AS STRING), a <=> b FROM `warehouse_t`",
    )
    assert impala_self["status"] == "compiled", impala_self
    assert "CAST(n AS STRING)" in impala_self["sql"]
    assert "<=>" in impala_self["sql"]
    _assert_sqlglot_parses_cleanly(impala_self["sql"], "hive")
