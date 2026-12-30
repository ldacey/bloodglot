"""Source forms whose PostgreSQL, Trino and BigQuery lowering is run on the real engine."""

from __future__ import annotations

from typing import NamedTuple

from test_corpus_truth_vectors import JsonValue, TruthVector, _execute_vector

FORMS_SECTION = "target_forms"
INTEGER_PAIRS = (
    "CREATE TABLE t AS SELECT * FROM (VALUES (1, 7, 2), (2, -7, 2), (3, 7, -2),"
    " (4, NULL, 2), (5, 7, NULL)) AS v(n, a, b)"
)
BIGINT_PAIRS = (
    "CREATE TABLE t AS SELECT n, a::BIGINT AS a, b::BIGINT AS b FROM"
    " (VALUES (1, 7, 2), (2, -7, 2), (3, 7, -2), (4, 9007199254740993, 2),"
    " (5, NULL, 2)) AS v(n, a, b)"
)
ZERO_DIVISORS = (
    "CREATE TABLE t AS SELECT * FROM (VALUES (1, 7, 2), (2, 1, 0), (3, NULL, 2))"
    " AS v(n, a, b)"
)
FLAG_PAIRS = (
    "CREATE TABLE t AS SELECT * FROM (VALUES (1, 1, 0), (2, 0, 0), (3, NULL, 1),"
    " (4, NULL, 0)) AS v(n, q, r)"
)
TEXTS = (
    "CREATE TABLE t AS SELECT * FROM (VALUES (1, 'x9abc12.csv'), (2, 'ABC.CSV'),"
    " (3, ''), (4, NULL), (5, 'a-b-c'), (6, 'é')) AS v(n, s)"
)
SPACED_TEXTS = (
    "CREATE TABLE t AS SELECT * FROM (VALUES (1, '  a  '), (2, chr(9) || ' b '),"
    " (3, NULL)) AS v(n, a)"
)
SHORT_TEXTS = (
    "CREATE TABLE t AS SELECT * FROM (VALUES (1, 'a'), (2, 'abcdef'), (3, NULL))"
    " AS v(n, s)"
)
TEXT_PAIRS = (
    "CREATE TABLE t AS SELECT * FROM (VALUES (1, 'x', 'y'), (2, NULL, 'y'),"
    " (3, NULL, NULL)) AS v(n, a, b)"
)
REPEATS = (
    "CREATE TABLE t AS SELECT * FROM (VALUES (1, 'ab', 2), (2, 'ab', 0),"
    " (3, 'ab', -1), (4, NULL, 2)) AS v(k, s, n)"
)
DATES = (
    "CREATE TABLE t AS SELECT n, d::DATE AS d FROM (VALUES (1, '2023-12-31'),"
    " (2, '2024-02-29'), (3, NULL)) AS v(n, d)"
)
TIMESTAMPS = (
    "CREATE TABLE t AS SELECT n, ts::TIMESTAMP AS ts FROM"
    " (VALUES (1, '2023-12-31 23:59:59.9'), (2, NULL)) AS v(n, ts)"
)
ZONED_TIMESTAMPS = (
    "CREATE TABLE t AS SELECT n, z::TIMESTAMPTZ AS z, w::TIMESTAMPTZ AS w FROM"
    " (VALUES (1, '2024-02-28 23:30:00+00', '2024-02-29 23:30:00+00'),"
    " (2, '2024-02-28 23:30:00+00', '2024-02-29 22:30:00+00')) AS v(n, z, w)"
)
DATE_PAIRS = (
    "CREATE TABLE t AS SELECT n, d1::TIMESTAMP AS d1, d2::TIMESTAMP AS d2 FROM"
    " (VALUES (1, '2023-12-31 23:00:00', '2024-01-01 01:00:00'),"
    " (2, '2024-01-31 00:00:00', '2024-03-01 00:00:00'),"
    " (3, NULL, '2024-01-01 00:00:00')) AS v(n, d1, d2)"
)
NULLABLE_VALUES = "CREATE TABLE t AS SELECT * FROM (VALUES (2), (NULL), (1)) AS v(a)"
KEYED_TEXTS = (
    "CREATE TABLE t AS SELECT * FROM (VALUES (2, 'b'), (1, 'a'), (3, NULL)) AS v(k, v)"
)
SAME_VALUES = "CREATE TABLE t AS SELECT * FROM (VALUES (4), (4)) AS v(x)"


class TargetForm(NamedTuple):
    """Source text, target engines, seed rows and the rows that the source engine returns."""

    targets: tuple[str, ...]
    source_language: str
    text: str
    setup_sql: str | None = None
    expected_rows: list[list[JsonValue]] | None = None
    semantics: str = "DuckDB runs the source text."
    mode: str = "expr"
    column_types: dict[str, str] | None = None
    order_by: str | None = None


def _single_column(*values: JsonValue) -> list[list[JsonValue]]:
    """Builds one-column rows.

    Args:
        values: Column values in row order.
    """
    return [[value] for value in values]


TARGET_FORMS: dict[str, TargetForm] = {
    "duckdb_integer_division": TargetForm(
        ("postgres", "trino", "bigquery"),
        "duckdb",
        "a // b",
        BIGINT_PAIRS,
        column_types={"a": "BIGINT", "b": "BIGINT"},
    ),
    "databricks_try_divide": TargetForm(
        ("postgres", "trino", "bigquery"),
        "databricks",
        "TRY_DIVIDE(a, b)",
        ZERO_DIVISORS,
        _single_column(3.5, None, None),
        "TRY_DIVIDE returns NULL when the divisor is 0 and a DOUBLE for integers.",
        column_types={"a": "INT", "b": "INT"},
    ),
    "duckdb_literal_division": TargetForm(("postgres", "trino"), "duckdb", "5 / 2"),
    "duckdb_column_division": TargetForm(
        ("postgres", "trino"), "duckdb", "a / b", INTEGER_PAIRS
    ),
    "dax_column_division": TargetForm(
        ("postgres", "trino"),
        "dax",
        "[a] / [b]",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1, 7, 2), (2, -7, 2)) AS v(n, a, b)",
        _single_column(3.5, -3.5),
        "The / operator returns a real number.",
    ),
    "databricks_bround": TargetForm(
        ("bigquery",),
        "databricks",
        "BROUND(2.5, 0)",
        expected_rows=_single_column(2),
        semantics="BROUND rounds a tie to the even digit.",
    ),
    "m_query_round": TargetForm(
        ("bigquery",),
        "m_query",
        "Number.Round([Price], 2)",
        "CREATE TABLE t AS SELECT n, p::DECIMAL(10, 3) AS Price FROM"
        " (VALUES (1, '0.125'), (2, '0.135'), (3, NULL)) AS v(n, p)",
        _single_column(0.12, 0.14, None),
        "Number.Round rounds a tie to the even digit.",
    ),
    "duckdb_split_part": TargetForm(
        ("bigquery",), "duckdb", "SPLIT_PART(s, '-', 2)", TEXTS
    ),
    "duckdb_split_part_literal": TargetForm(
        ("bigquery",), "duckdb", "SPLIT_PART('a-b', '-', 2)"
    ),
    "trino_split_part": TargetForm(
        ("bigquery",),
        "trino",
        "SPLIT_PART(s, '-', 2)",
        TEXTS,
        _single_column(None, None, None, None, "b", None),
        "SPLIT_PART returns NULL when the index is larger than the number of fields.",
    ),
    "duckdb_split_part_out_of_range": TargetForm(
        ("trino",), "duckdb", "SPLIT_PART('a-b', '-', 5)"
    ),
    "databricks_endswith_column": TargetForm(
        ("postgres", "trino", "bigquery"),
        "databricks",
        "ENDSWITH(s, '.csv')",
        TEXTS,
        _single_column(True, False, False, None, False, False),
        "ENDSWITH compares the exact suffix and returns NULL for a NULL argument.",
    ),
    "databricks_contains_column": TargetForm(
        ("postgres", "trino", "bigquery"),
        "databricks",
        "CONTAINS(s, 'abc')",
        TEXTS,
        _single_column(True, False, False, None, False, False),
        "CONTAINS is case-sensitive and returns NULL for a NULL argument.",
    ),
    "databricks_regexp_replace": TargetForm(
        ("postgres",),
        "databricks",
        "REGEXP_REPLACE(s, '[0-9]+', 'X')",
        TEXTS,
        _single_column("xXabcX.csv", "ABC.CSV", "", None, "a-b-c", "é"),
        "REGEXP_REPLACE replaces every match.",
    ),
    "duckdb_concat_ws": TargetForm(
        ("bigquery",), "duckdb", "CONCAT_WS(',', a, b)", TEXT_PAIRS
    ),
    "duckdb_repeat": TargetForm(("trino",), "duckdb", "REPEAT('ab', 3)"),
    "duckdb_repeat_negative": TargetForm(("trino",), "duckdb", "REPEAT('ab', -2)"),
    "duckdb_repeat_column": TargetForm(
        ("trino",), "duckdb", "REPEAT(s, n)", REPEATS, order_by="k"
    ),
    "duckdb_md5": TargetForm(
        ("postgres", "trino", "bigquery"), "duckdb", "MD5(s)", TEXTS
    ),
    "duckdb_sha256": TargetForm(
        ("postgres", "trino", "bigquery"), "duckdb", "SHA256(s)", TEXTS
    ),
    "duckdb_reverse": TargetForm(("bigquery",), "duckdb", "REVERSE(s)", TEXTS),
    "duckdb_any_value": TargetForm(
        ("trino",),
        "duckdb",
        "SELECT ANY_VALUE(x) AS x FROM t",
        SAME_VALUES,
        mode="stmt",
    ),
    "duckdb_date_literal_minus_days": TargetForm(
        ("postgres", "trino", "bigquery"),
        "duckdb",
        "DATE '1998-12-01' - INTERVAL '90' DAY",
    ),
    "databricks_date_plus_days": TargetForm(
        ("postgres",),
        "databricks",
        "d + INTERVAL '90' DAY",
        DATES,
        _single_column({"date": "2024-03-30"}, {"date": "2024-05-29"}, None),
        "The sum of a DATE and a day interval is a DATE.",
        column_types={"d": "DATE"},
    ),
    "databricks_date_minus_days": TargetForm(
        ("bigquery",),
        "databricks",
        "d - INTERVAL '90' DAY",
        DATES,
        _single_column({"date": "2023-10-02"}, {"date": "2023-12-01"}, None),
        "The difference of a DATE and a day interval is a DATE.",
        column_types={"d": "DATE"},
    ),
    "databricks_date_plus_weeks": TargetForm(
        ("trino",),
        "databricks",
        "d + INTERVAL '2' WEEK",
        DATES,
        _single_column({"date": "2024-01-14"}, {"date": "2024-03-14"}, None),
        "The sum of a DATE and a week interval is a DATE.",
        column_types={"d": "DATE"},
    ),
    "duckdb_date_plus_quarters": TargetForm(
        ("postgres",),
        "duckdb",
        "d + INTERVAL '2' QUARTER",
        DATES,
        column_types={"d": "DATE"},
    ),
    "snowflake_date_plus_quarter": TargetForm(
        ("trino",),
        "snowflake",
        "d + INTERVAL '1 quarter'",
        DATES,
        _single_column({"date": "2024-03-31"}, {"date": "2024-05-29"}, None),
        "A quarter is three months and the day falls back to the end of the month.",
        column_types={"d": "DATE"},
    ),
    "trino_date_plus_months": TargetForm(
        ("bigquery",),
        "trino",
        "d + INTERVAL '3' MONTH",
        DATES,
        _single_column({"date": "2024-03-31"}, {"date": "2024-05-29"}, None),
        "The sum of a DATE and a month interval is a DATE.",
        column_types={"d": "DATE"},
    ),
    "duckdb_zoned_timestamp_plus_day": TargetForm(
        ("postgres",),
        "duckdb",
        "z + INTERVAL '1' DAY = w",
        ZONED_TIMESTAMPS,
        column_types={"z": "TIMESTAMPTZ", "w": "TIMESTAMPTZ"},
    ),
    "duckdb_timestamp_plus_milliseconds": TargetForm(
        ("trino",),
        "duckdb",
        "ts + INTERVAL '250' MILLISECOND",
        TIMESTAMPS,
        column_types={"ts": "TIMESTAMP"},
    ),
    "duckdb_timestamp_plus_hour": TargetForm(
        ("bigquery",),
        "duckdb",
        "ts + INTERVAL '1' HOUR",
        TIMESTAMPS,
        column_types={"ts": "TIMESTAMP"},
    ),
    "duckdb_order_by_descending": TargetForm(
        ("postgres", "trino"),
        "duckdb",
        "SELECT a FROM t ORDER BY a DESC",
        NULLABLE_VALUES,
        mode="stmt",
    ),
    "duckdb_order_by_ascending": TargetForm(
        ("bigquery",),
        "duckdb",
        "SELECT a FROM t ORDER BY a",
        NULLABLE_VALUES,
        mode="stmt",
    ),
    "postgres_order_by_descending": TargetForm(
        ("bigquery",),
        "postgres",
        "SELECT a FROM t ORDER BY a DESC",
        NULLABLE_VALUES,
        _single_column(None, 2, 1),
        "NULL sorts first in descending order.",
        "stmt",
    ),
    "duckdb_string_agg": TargetForm(
        ("trino",),
        "duckdb",
        "SELECT STRING_AGG(v, ',' ORDER BY k) FROM t",
        KEYED_TEXTS,
        mode="stmt",
    ),
    "informatica_to_integer": TargetForm(
        ("postgres",),
        "informatica",
        "TO_INTEGER(x)",
        "CREATE TABLE t AS SELECT n, x::DECIMAL(10, 2) AS x FROM"
        " (VALUES (1, 2.5), (2, -2.5), (3, 2.4), (4, NULL)) AS v(n, x)",
        _single_column(3, -3, 2, None),
        "TO_INTEGER rounds when the flag is omitted.",
    ),
    "mysql_division_by_zero": TargetForm(
        ("postgres",),
        "mysql",
        "1 / 0",
        expected_rows=_single_column(None),
        semantics="Division by zero returns NULL.",
    ),
    "mysql_literal_division": TargetForm(
        ("postgres", "bigquery"),
        "mysql",
        "1 / 3",
        expected_rows=_single_column({"decimal": "0.3333"}),
        semantics="Division of integers keeps four decimals by default.",
    ),
    "snowflake_literal_division": TargetForm(
        ("postgres",),
        "snowflake",
        "1 / 3",
        expected_rows=_single_column({"decimal": "0.333333"}),
        semantics="Division of integers keeps six decimals.",
    ),
    "snowflake_average_of_integers": TargetForm(
        ("bigquery",),
        "snowflake",
        "SELECT AVG(q) FROM t",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1), (1), (2)) AS v(q)",
        _single_column({"decimal": "1.333333"}),
        "AVG over an integer column keeps six decimals.",
        "stmt",
        {"q": "INT"},
    ),
    "mysql_pipes_condition": TargetForm(
        ("postgres", "trino", "bigquery"),
        "mysql",
        "CASE WHEN q || r THEN 'p' ELSE 'n' END",
        FLAG_PAIRS,
        _single_column("p", "n", "p", "n"),
        "|| is logical OR in the default SQL mode.",
    ),
    "tsql_char_cast": TargetForm(
        ("postgres", "trino"),
        "tsql",
        "CAST(s AS CHAR(3)) + '!'",
        SHORT_TEXTS,
        _single_column("a  !", "abc!", None),
        "CHAR(n) pads with spaces to n characters and cuts longer text.",
    ),
    "tsql_recursive_expression": TargetForm(
        ("trino",),
        "tsql",
        "WITH c AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM c WHERE n < 4)"
        " SELECT n FROM c",
        expected_rows=_single_column(1, 2, 3, 4),
        semantics="A recursive table expression needs no RECURSIVE keyword.",
        mode="stmt",
        order_by="n",
    ),
    "informatica_ltrim": TargetForm(
        ("trino", "bigquery"),
        "informatica",
        "LTRIM(a)",
        SPACED_TEXTS,
        _single_column("a  ", "\t b ", None),
        "LTRIM without a trim set removes blanks only.",
    ),
    "ssis_trim": TargetForm(
        ("trino", "bigquery"),
        "ssis",
        "TRIM(a)",
        SPACED_TEXTS,
        _single_column("a", "\t b", None),
        "TRIM removes spaces and does not remove tabs.",
    ),
    "databricks_concat_null_argument": TargetForm(
        ("trino",),
        "databricks",
        "CONCAT('a', NULL, 'b')",
        expected_rows=_single_column(None),
        semantics="CONCAT returns NULL when any argument is NULL.",
    ),
    "duckdb_date_against_text": TargetForm(
        ("trino",),
        "duckdb",
        "WITH o AS (SELECT CAST('1995-03-14' AS DATE) AS o_orderdate)"
        " SELECT o_orderdate FROM o WHERE o_orderdate < '1995-03-15'",
        mode="stmt",
    ),
    "informatica_add_to_date": TargetForm(
        ("bigquery",),
        "informatica",
        "ADD_TO_DATE(d1, 'MM', 1)",
        DATE_PAIRS,
        _single_column(
            {"timestamp": "2024-01-31T23:00:00"}, {"timestamp": "2024-02-29T00:00:00"}, None
        ),
        "Adding a month falls back to the last day of a shorter month.",
    ),
    "ssis_datediff_month": TargetForm(
        ("bigquery",),
        "ssis",
        'DATEDIFF("MM", d1, d2)',
        DATE_PAIRS,
        _single_column(1, 2, None),
        "DATEDIFF counts month boundaries and returns NULL for a NULL argument.",
    ),
    "ssis_datediff_year": TargetForm(
        ("bigquery",),
        "ssis",
        'DATEDIFF("YYYY", d1, d2)',
        DATE_PAIRS,
        _single_column(1, 0, None),
        "DATEDIFF counts year boundaries and returns NULL for a NULL argument.",
    ),
    "clickhouse_union_limit": TargetForm(
        ("bigquery",),
        "clickhouse",
        "SELECT 2 AS x UNION ALL SELECT 1 AS x ORDER BY x LIMIT 1",
        expected_rows=_single_column(1, 2),
        semantics="ORDER BY and LIMIT apply to the last SELECT of a union.",
        mode="stmt",
        order_by="x",
    ),
    "bigquery_dateadd": TargetForm(
        ("postgres",),
        "bigquery",
        "DATEADD(day, 10, DATE '2020-05-01')",
        expected_rows=_single_column({"date": "2020-05-11"}),
        semantics="Adding days to a DATE returns a DATE.",
    ),
    "mysql_dateadd": TargetForm(
        ("postgres",),
        "mysql",
        "DATEADD(day, 10, DATE '2020-05-01')",
        expected_rows=_single_column({"date": "2020-05-11"}),
        semantics="Adding days to a DATE returns a DATE.",
    ),
    "dax_datediff_today": TargetForm(
        ("postgres",),
        "dax",
        "DATEDIFF([Birthday], TODAY(), YEAR) > 20",
        "CREATE TABLE t AS SELECT n, d::TIMESTAMP AS Birthday FROM"
        " (VALUES (1, '2000-12-31'), (2, '9999-01-01')) AS v(n, d)",
        _single_column(True, False),
        "DATEDIFF counts year boundaries and is negative for a later first date.",
    ),
    "tsql_datediff_null": TargetForm(
        ("postgres",),
        "tsql",
        "DATEDIFF(YEAR, NULL, '2021-01-01')",
        expected_rows=_single_column(None),
        semantics="DATEDIFF returns NULL for a NULL argument.",
    ),
    "postgres_char_equality": TargetForm(
        ("trino", "bigquery"),
        "postgres",
        "CAST('ab' AS CHAR(4)) = 'ab'",
        expected_rows=_single_column(True),
        semantics="Trailing spaces of a CHAR value do not count in a comparison.",
    ),
    "duckdb_column_list": TargetForm(
        ("bigquery",),
        "duckdb",
        "WITH c(x, y) AS (SELECT x, y FROM t ORDER BY x) SELECT x, y FROM c",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1, 2)) AS v(x, y)",
        mode="stmt",
    ),
    "bigquery_reserved_aliases": TargetForm(
        ("bigquery",),
        "bigquery",
        "SELECT 1 AS hash, 2 AS at",
        expected_rows=[[1, 2]],
        semantics="Both words are valid column aliases.",
        mode="stmt",
    ),
}


def _build_vector(key: str, form: TargetForm) -> TruthVector:
    """Builds a truth vector and runs a DuckDB source text for its expected rows.

    Args:
        key: Form name.
        form: Form to convert.
    """
    is_expression = form.mode == "expr"
    vector: TruthVector = {
        "id": key,
        "source_lang": form.source_language,
        "mode": form.mode,
        "text": form.text,
        "semantics": form.semantics,
        "setup_sql": [form.setup_sql or "CREATE TABLE t AS SELECT 1 AS n"],
        "eval_table": "t" if is_expression else None,
        "order_by": form.order_by or ("n" if is_expression else None),
        "expected_rows": form.expected_rows or [],
        "mutation_check": False,
        "column_types": form.column_types or {},
    }
    if form.setup_sql is None and not is_expression:
        vector["setup_sql"] = []
    if form.expected_rows is None:
        assert form.source_language == "duckdb", key
        vector["expected_rows"] = _execute_vector(vector, form.text)
    return vector


def target_vectors(target: str) -> list[TruthVector]:
    """Builds the truth vectors of every form that one engine runs.

    Args:
        target: Target engine name.
    """
    return [
        _build_vector(key, form)
        for key, form in TARGET_FORMS.items()
        if target in form.targets
    ]
