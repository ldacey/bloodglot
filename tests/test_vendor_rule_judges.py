"""DuckDB judges for source rules that differ from the target dialect without an error."""

import datetime as dt
import itertools
import random
import sqlite3
from collections.abc import Callable
from decimal import ROUND_HALF_UP, Decimal

import duckdb
import pytest
from test_external_judges import BatchResponse, _evaluate_batch

type Row = tuple[object, ...]

START_AND_LENGTH_ROWS = [
    (text, start, length)
    for text in ("abcdef", "x", "", None)
    for start in (-7, -2, -1, 0, 1, 3, 9)
    for length in (0, 1, 3, 8)
]
CALENDAR_DATES = [
    dt.date(2023, 12, 31),
    dt.date(2024, 1, 1),
    dt.date(2024, 1, 15),
    dt.date(2024, 1, 30),
    dt.date(2024, 1, 31),
    dt.date(2024, 2, 1),
    dt.date(2024, 2, 28),
    dt.date(2024, 2, 29),
    dt.date(2024, 3, 1),
    dt.date(2024, 3, 31),
    dt.date(2025, 2, 28),
]


def compile_text(
    text: str,
    source_lang: str,
    target_dialect: str,
    column_types: dict[str, str] | None = None,
) -> BatchResponse:
    """Compiles one statement or expression.

    Args:
        text: Source text. Text that starts with SELECT is a statement.
        source_lang: Source dialect or frontend name.
        target_dialect: Target dialect name.
        column_types: Types of base table columns.
    """
    payload: dict[str, object] = {
        "mode": "stmt" if text.startswith("SELECT") else "expr",
        "source_lang": source_lang,
        "target_dialect": target_dialect,
        "text": text,
        "column_types": column_types or {},
    }
    if target_dialect not in {"databricks", "duckdb", "spark", "snowflake"}:
        payload["allow_unverified_target"] = True
    return _evaluate_batch([payload])[0]


def run_on_rows(
    text: str,
    source_lang: str,
    table_sql: str,
    rows: list[Row],
    column_types: dict[str, str] | None = None,
) -> list[object]:
    """Compiles an expression to DuckDB and evaluates it for every row.

    Args:
        text: Source expression.
        source_lang: Source dialect or frontend name.
        table_sql: Column definitions of the input table.
        rows: Input rows.
        column_types: Types of base table columns.
    """
    response = compile_text(text, source_lang, "duckdb", column_types)
    assert response["status"] == "compiled", response

    with duckdb.connect() as connection:
        connection.execute(f"CREATE TABLE t (row_id INTEGER, {table_sql})")
        marks = ", ".join("?" for _ in range(len(rows[0]) + 1))
        connection.executemany(
            f"INSERT INTO t VALUES ({marks})",
            [(row_id, *row) for row_id, row in enumerate(rows)],
        )
        result = connection.execute(
            f"SELECT {response['sql']} FROM t ORDER BY row_id"
        ).fetchall()
    return [value for (value,) in result]


def cut_from_position(text: str | None, start: int, length: int) -> str | None:
    """Applies the SQL Server and Postgres rule for a start before the text.

    Args:
        text: Subject text.
        start: One-based start, which can be zero or negative.
        length: Number of positions, including positions before the text.
    """
    if text is None:
        return None
    first, end = max(start, 1), max(start + length, 1)
    return text[first - 1 : max(end, first) - 1]


def cut_counting_from_end(
    text: str | None, start: int, length: int, source_lang: str
) -> str | None:
    """Applies the rule for starts that count from the end of the text.

    Args:
        text: Subject text.
        start: One-based start, which can be zero or negative.
        length: Number of characters.
        source_lang: Dialect whose rule for zero and out-of-range starts applies.
    """
    if text is None:
        return None
    if start == 0 and source_lang in {"mysql", "trino"}:
        return ""
    is_early = -start > len(text)
    if is_early and source_lang in {"mysql", "trino", "snowflake", "hive"}:
        return ""

    first = start - 1 if start > 0 else len(text) + start
    if start == 0 or (is_early and source_lang == "bigquery"):
        first = 0
    return text[max(first, 0) : max(first + length, 0)]


def drop_characters(text: str | None, count: int, from_left: bool) -> str | None:
    """Applies the Postgres LEFT and RIGHT rule, where negatives drop characters.

    Args:
        text: Subject text.
        count: Characters to keep, or to drop when negative.
        from_left: Whether LEFT is evaluated.
    """
    if text is None:
        return None
    kept = count if count >= 0 else max(len(text) + count, 0)
    return text[:kept] if from_left else text[max(len(text) - kept, 0) :]


def elapsed_months(start: dt.date, end: dt.date) -> int:
    """Counts months that have fully passed, as the Databricks page defines them.

    Args:
        start: First date.
        end: Second date, which can be earlier.
    """
    if end < start:
        return -elapsed_months_forward(end, start, start.day, end.day)
    return elapsed_months_forward(start, end, end.day, start.day)


def elapsed_months_forward(
    earlier: dt.date, later: dt.date, reached_day: int, needed_day: int
) -> int:
    """Counts months between ordered dates and drops an unfinished one.

    Args:
        earlier: Earlier date.
        later: Later date.
        reached_day: Day of the month that the later date reached.
        needed_day: Day of the month that completes a month.
    """
    months = (later.year - earlier.year) * 12 + later.month - earlier.month
    return months - 1 if reached_day < needed_day else months


@pytest.mark.parametrize("source_lang", ["postgres", "tsql", "redshift"])
def test_early_substring_start_uses_up_the_length(source_lang: str) -> None:
    """Checks dynamic and literal starts before the first character.

    Args:
        source_lang: Dialect that counts positions before the text.
    """
    expected = [cut_from_position(*row) for row in START_AND_LENGTH_ROWS]
    columns = "s VARCHAR, p INTEGER, n INTEGER"
    assert (
        run_on_rows("SUBSTRING(s, p, n)", source_lang, columns, START_AND_LENGTH_ROWS)
        == expected
    )
    for start, length in itertools.product((-2, 0, 1, 2), (0, 1, 4)):
        rows = [(text,) for text in ("abcdef", "x", None)]
        assert run_on_rows(
            f"SUBSTRING(s, {start}, {length})", source_lang, "s VARCHAR", rows
        ) == [cut_from_position(text, start, length) for (text,) in rows]


@pytest.mark.parametrize(
    "source_lang",
    ["mysql", "trino", "snowflake", "hive", "bigquery", "databricks", "spark"],
)
def test_substring_starts_that_count_from_the_end(source_lang: str) -> None:
    """Checks zero, negative and out-of-range starts with and without a length.

    Args:
        source_lang: Dialect that counts negative starts from the end.
    """
    columns = "s VARCHAR, p INTEGER, n INTEGER"
    expected = [
        cut_counting_from_end(*row, source_lang) for row in START_AND_LENGTH_ROWS
    ]
    rows = START_AND_LENGTH_ROWS
    assert run_on_rows("SUBSTR(s, p, n)", source_lang, columns, rows) == expected

    whole = [(text, start, 99) for text, start, length in rows if length == 0]
    expected = [cut_counting_from_end(*row, source_lang) for row in whole]
    assert run_on_rows("SUBSTR(s, p)", source_lang, columns, whole) == expected
    for start in (-7, -2, 0, 2):
        actual = run_on_rows(f"SUBSTR(s, {start}, 3)", source_lang, columns, whole)
        assert actual == [
            cut_counting_from_end(text, start, 3, source_lang) for text, _, _ in whole
        ]


@pytest.mark.parametrize("name", ["LEFT", "RIGHT"])
def test_postgres_negative_counts_drop_characters(name: str) -> None:
    """Checks LEFT and RIGHT over positive, zero and negative counts.

    Args:
        name: Function name.
    """
    rows = [(text, n) for text in ("abc", "a", "", None) for n in (-9, -1, 0, 2)]
    actual = run_on_rows(f"{name}(s, n)", "postgres", "s VARCHAR, n INTEGER", rows)
    assert actual == [drop_characters(text, n, name == "LEFT") for text, n in rows]


@pytest.mark.parametrize("source_lang", ["bigquery", "snowflake", "oracle", "trino"])
@pytest.mark.parametrize("column_type", ["DOUBLE", "DECIMAL(20, 3)", "VARCHAR"])
def test_untyped_integer_casts_round_ties_away_from_zero(
    source_lang: str, column_type: str
) -> None:
    """Checks a cast without column types over float, decimal and text columns.

    Args:
        source_lang: Dialect that rounds ties away from zero.
        column_type: DuckDB type of the input column.
    """
    generator = random.Random(20)
    numbers = [Decimal(n) / 2 for n in range(-9, 10)]
    numbers += [Decimal(generator.randint(-(10**9), 10**9)) / 1000 for _ in range(300)]
    if column_type == "DOUBLE":
        numbers += [Decimal(2**60), Decimal(205545589405920512)]
    rows: list[Row] = [(str(number),) for number in numbers]
    expected = [int(n.quantize(Decimal(1), rounding=ROUND_HALF_UP)) for n in numbers]
    actual = run_on_rows("CAST(x AS BIGINT)", source_lang, f"x {column_type}", rows)
    assert actual == [*expected]


def test_typed_float_casts_round_ties_away_from_zero() -> None:
    """Checks the shorter form that a typed float column receives."""
    rows = [(0.5,), (1.5,), (2.5,), (-0.5,), (-2.5,), (None,)]
    actual = run_on_rows(
        "CAST(x AS INT64)", "bigquery", "x DOUBLE", rows, {"x": "FLOAT64"}
    )
    assert actual == [1, 2, 3, -1, -3, None]


@pytest.mark.parametrize("column_type", ["DOUBLE", "DECIMAL(10, 2)"])
def test_m_integer_conversion_rounds_ties_to_even(column_type: str) -> None:
    """Checks Int64.From over float and decimal columns.

    Args:
        column_type: DuckDB type of the input column.
    """
    rows = [(0.5,), (1.5,), (2.5,), (-0.5,), (-1.5,), (-2.5,), (3.25,), (None,)]
    actual = run_on_rows("Int64.From([x])", "m_query", f"x {column_type}", rows)
    assert actual == [0, 2, 2, 0, -2, -2, 3, None]
    assert run_on_rows('Int64.From("42")', "m_query", "x INTEGER", [(1,)]) == [42]


def test_oracle_concatenation_reads_null_as_empty_text() -> None:
    """Checks || chains over NULL and empty text, where an empty result is NULL."""
    values = ("a", "", None)
    rows = list(itertools.product(values, repeat=3))
    expected = ["".join(value or "" for value in row) or None for row in rows]
    columns = "a VARCHAR, b VARCHAR, c VARCHAR"
    assert run_on_rows("a || b || c", "oracle", columns, rows) == expected
    assert run_on_rows("a || '-' || b", "oracle", columns, rows) == [
        f"{a or ''}-{b or ''}" for a, b, _ in rows
    ]


@pytest.mark.parametrize("source_lang", ["databricks", "spark"])
def test_elapsed_months_match_the_calendar_rule(source_lang: str) -> None:
    """Checks every ordered pair of month-end dates in both directions.

    Args:
        source_lang: Dialect that counts whole elapsed months.
    """
    rows = list(itertools.product(CALENDAR_DATES, repeat=2))
    actual = run_on_rows(
        "DATEDIFF(MONTH, a, b)",
        source_lang,
        "a DATE, b DATE",
        rows,
        {"a": "DATE", "b": "DATE"},
    )
    assert actual == [elapsed_months(start, end) for start, end in rows]


@pytest.mark.parametrize(
    ("unit", "seconds"),
    [("SECOND", 1), ("MINUTE", 60), ("HOUR", 3600), ("DAY", 86_400), ("WEEK", 604_800)],
)
def test_elapsed_fixed_units_drop_the_remainder(unit: str, seconds: int) -> None:
    """Checks that fixed units count whole durations and not boundaries.

    Args:
        unit: DATEDIFF unit.
        seconds: Length of the unit.
    """
    start = dt.datetime.fromisoformat("2024-01-31T23:59:58")
    offsets = (0, 1, 3, 59, 61, 3_599, 86_399, 86_401, 604_799, 1_209_601)
    ends = [start + dt.timedelta(seconds=sign * n) for n in offsets for sign in (1, -1)]
    actual = run_on_rows(
        f"DATEDIFF({unit}, a, b)",
        "databricks",
        "a TIMESTAMP, b TIMESTAMP",
        [(start, end) for end in ends],
    )
    assert actual == [int((end - start).total_seconds() / seconds) for end in ends]


@pytest.mark.parametrize("target_dialect", ["databricks", "spark"])
def test_boundary_counts_survive_an_elapsed_target(target_dialect: str) -> None:
    """Runs the output with elapsed counting, which DATE_SUB has in DuckDB.

    Args:
        target_dialect: Dialect that counts whole elapsed units.
    """
    moments = [
        dt.datetime.fromisoformat("2024-01-31T23:00:00"),
        dt.datetime.fromisoformat("2024-02-01T01:00:00"),
    ]
    moments += [
        dt.datetime.fromisoformat("2024-12-31T12:00:00"),
        dt.datetime.fromisoformat("2025-01-01T00:00:00"),
    ]
    by_date = compile_text("DATEDIFF(day, a, b)", "tsql", target_dialect)
    assert by_date["sql"] == "DATEDIFF(b, a)"

    for unit in ("year", "quarter", "month", "hour", "minute"):
        response = compile_text(f"DATEDIFF({unit}, a, b)", "tsql", target_dialect)
        assert response["status"] == "compiled", response
        head = f"DATEDIFF({unit.upper()}, "
        assert response["sql"].startswith(head)
        elapsed_sql = f"DATE_SUB('{unit}', {response['sql'].removeprefix(head)}"

        with duckdb.connect() as connection:
            connection.execute("CREATE TABLE t (a TIMESTAMP, b TIMESTAMP)")
            connection.executemany(
                "INSERT INTO t VALUES (?, ?)", list(itertools.product(moments, moments))
            )
            actual = connection.execute(f"SELECT {elapsed_sql} FROM t").fetchall()
            expected = connection.execute(f"SELECT DATE_DIFF('{unit}', a, b) FROM t")
            assert actual == expected.fetchall(), unit


@pytest.mark.parametrize(
    ("text", "matches"),
    [
        ('[a] = "ABC"', lambda a: (a or "").lower() == "abc"),
        ('[a] <> "ABC"', lambda a: (a or "").lower() != "abc"),
        ('[a] == "ABC"', lambda a: a is not None and a.lower() == "abc"),
        ('[a] < "ABD"', lambda a: (a or "").lower() < "abd"),
        ('[a] IN {"ABC", "x"}', lambda a: (a or "").lower() in {"abc", "x"}),
        ('SWITCH([a], "ABC", TRUE(), FALSE())', lambda a: (a or "").lower() == "abc"),
    ],
)
def test_dax_text_comparisons_ignore_case(
    text: str, matches: Callable[[str | None], bool]
) -> None:
    """Checks DAX comparison forms in the default model collation.

    Args:
        text: DAX expression.
        matches: Reference rule for one value.
    """
    rows = [("abc",), ("ABC",), ("aBd",), ("X",), ("",), (None,)]
    actual = run_on_rows(text, "dax", "a VARCHAR", rows, {"a": "VARCHAR"})
    assert actual == [matches(value) for (value,) in rows]


@pytest.mark.parametrize(
    ("source_lang", "text", "expected"),
    [
        ("databricks", "LTRIM('Sp', 'SSparkSQLS')", "arkSQLS"),
        ("spark", "TRIM('SL', 'SSparkSQLS')", "parkSQ"),
        ("spark", "RTRIM('LQSa', 'SSparkSQLS')", "SSpark"),
        ("snowflake", "TRIM('*-*ABC-*-', '*-')", "ABC"),
        ("bigquery", "0xFF + 0x1", 256),
        ("clickhouse", "0x10", 16),
        ("clickhouse", "+'a'", "a"),
        ("snowflake", "DATEADD(y, 1, DATE '2024-01-31')", dt.date(2025, 1, 31)),
        (
            "snowflake",
            "DATEADD(m, 1, DATE '2024-01-31')",
            dt.datetime.fromisoformat("2024-01-31T00:01:00"),
        ),
        (
            "redshift",
            "DATEADD(m, 1, DATE '2024-01-31')",
            dt.datetime.fromisoformat("2024-01-31T00:01:00"),
        ),
        ("tsql", "DATEADD(m, 1, DATE '2024-01-31')", dt.date(2024, 2, 29)),
        ("tsql", "DATEADD(y, 1, DATE '2024-01-31')", dt.date(2024, 2, 1)),
        ("spark", "YEAR('2021-03-01') * 100 + MONTH('2021-03-01')", 202103),
        ("spark", "DATEDIFF('2024-01-02 01:00:00', '2024-01-01 23:00:00')", 1),
        ("databricks", "DATEDIFF(WEEK, '2024-01-07', '2024-01-08')", 0),
        ("teradata", "TRUNC(DATE '2024-05-15')", dt.date(2024, 5, 15)),
        ("snowflake", "ROUND(2.256, CAST(2 AS DECIMAL(38, 0)))", Decimal("2.26")),
        ("mysql", "COALESCE(7 % 0, 7 / 0, -1)", -1),
        (
            "trino",
            "TIMESTAMP '2024-01-01 00:00:00.1234'",
            dt.datetime.fromisoformat("2024-01-01T00:00:00.123400"),
        ),
    ],
)
def test_constant_expressions_return_the_vendor_value(
    source_lang: str, text: str, expected: object
) -> None:
    """Checks constants whose value follows from the vendor documentation.

    Args:
        source_lang: Source dialect name.
        text: Constant expression.
        expected: Vendor value.
    """
    response = compile_text(text, source_lang, "duckdb")
    assert response["status"] == "compiled", response
    with duckdb.connect() as connection:
        [(actual,)] = connection.execute(f"SELECT {response['sql']}").fetchall()
    if isinstance(actual, dt.datetime) and type(expected) is dt.date:
        actual = actual.date() if actual.time() == dt.time() else actual
    assert actual == expected


@pytest.mark.parametrize(
    ("source_lang", "target_dialect", "text", "reason_code"),
    [
        ("bigquery", "bigquery", "CAST(x AS CHAR)", "type_unsupported"),
        ("tsql", "tsql", "CAST(x AS TIMESTAMP)", "type_unsupported"),
        ("spark", "spark", "CAST(x AS TIMESTAMP_NTZ)", "type_unsupported"),
        ("postgres", "duckdb", "CAST(x AS MONEY)", "type_unsupported"),
        ("tsql", "snowflake", "CAST(x AS DATETIME2(3))", "type_unsupported"),
        ("mysql", "duckdb", "0xF", "unsupported_construct"),
        ("snowflake", "duckdb", "SYSDATE()", "function_unsupported"),
        ("snowflake", "duckdb", "ROUND(x, 1.8)", "operator_ambiguous"),
        ("trino", "duckdb", "DATE_DIFF('month', a, b)", "operator_ambiguous"),
        ("databricks", "tsql", "DATEDIFF(HOUR, a, b)", "operator_ambiguous"),
        ("spark", "trino", "DATEDIFF(YEAR, a, b)", "unsupported_construct"),
        ("oracle", "postgres", "CAST(x AS INTEGER)", "unsupported_construct"),
        ("postgres", "spark", "LEFT(a, n)", "unsupported_construct"),
        ("mysql", "tsql", "SUBSTRING(a, -1, 1)", "unsupported_construct"),
        (
            "snowflake",
            "duckdb",
            "DATEDIFF('day', a, '2024-01-01 00:00:00+07:00')",
            "unsupported_construct",
        ),
        (
            "trino",
            "duckdb",
            "DATE_TRUNC('hour', CAST(x AS TIME))",
            "function_unsupported",
        ),
    ],
)
def test_rules_without_a_proven_lowering_fail_closed(
    source_lang: str, target_dialect: str, text: str, reason_code: str
) -> None:
    """Checks the reason code of constructs that would change meaning.

    Args:
        source_lang: Source dialect name.
        target_dialect: Target dialect name.
        text: Source expression.
        reason_code: Expected reason code.
    """
    response = compile_text(text, source_lang, target_dialect)
    assert response["status"] == "failed_closed", response
    assert response["reason_code"] == reason_code


@pytest.mark.parametrize("operator", ["INTERSECT", "EXCEPT"])
def test_sqlite_rejects_set_operators_that_keep_duplicates(operator: str) -> None:
    """Confirms on SQLite why INTERSECT ALL and EXCEPT ALL fail closed there.

    Args:
        operator: Set operator name.
    """
    connection = sqlite3.connect(":memory:")
    assert connection.execute(f"SELECT 1 {operator} SELECT 2") is not None
    with pytest.raises(sqlite3.OperationalError):
        connection.execute(f"SELECT 1 {operator} ALL SELECT 2")
    connection.close()
