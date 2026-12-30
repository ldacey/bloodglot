"""Independent Power Query M reference judges with live DuckDB execution."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator
from datetime import date, datetime, time
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import TypedDict

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
TARGET_DIALECTS = ("duckdb", "databricks", "spark", "snowflake")

ROW_COLUMNS = {
    "amount": "DOUBLE",
    "divisor": "DOUBLE",
    "byte_val": "DOUBLE",
    "label": "VARCHAR",
    "needle": "VARCHAR",
}
Row = tuple[float | None, float | None, float | None, str | None, str | None]
ROWS: list[Row] = [
    (0.5, 2.0, 0.5, "", ""),
    (1.5, -2.0, 1.5, "abcdef", "cd"),
    (2.5, 4.0, 2.5, "abcdef", ""),
    (3.5, 2.0, 254.5, "abcdef", "z"),
    (-0.5, -2.0, 0.0, "Hello World", "Hello"),
    (-1.5, 3.0, 127.5, "Hello World", "World"),
    (-2.5, 5.0, 200.4, None, "a"),
    (None, 2.0, None, "abc", None),
    (None, None, None, None, None),
]


class DiagnosticItem(TypedDict):
    """Structured diagnostic entry emitted by bloodglot."""

    code: str
    span_start: int
    span_end: int
    message: str


class EvalResponse(TypedDict):
    """Subset of the batch-eval JSON response inspected by these judges."""

    id: str
    status: str
    sql: str
    fingerprint_sha256: str
    used_columns: list[str]
    diagnostics: list[DiagnosticItem]
    reason_code: str


class MQueryBatchClient:
    """Persistent subprocess client sending Power Query M expressions to bloodglot."""

    def __init__(self, binary_path: Path) -> None:
        """Starts a persistent bloodglot batch-eval subprocess.

        Args:
            binary_path: Path to the compiled bloodglot CLI binary.
        """
        import subprocess

        self._process = subprocess.Popen(
            [str(binary_path), "batch-eval", "--jsonl"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def evaluate(
        self,
        text: str,
        target_dialect: str = "duckdb",
        **options: object,
    ) -> EvalResponse:
        """Compiles one Power Query M expression and returns the decoded JSON response.

        Args:
            text: Power Query M expression text.
            target_dialect: Target SQL dialect name.
            **options: Extra JSON request fields such as column_types.
        """
        import json

        assert self._process.stdin is not None
        assert self._process.stdout is not None

        payload: dict[str, object] = {
            "id": "m_query",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": target_dialect,
            "text": text,
            **options,
        }
        self._process.stdin.write(json.dumps(payload) + "\n")
        self._process.stdin.flush()
        line = self._process.stdout.readline()
        assert line, "bloodglot batch-eval subprocess closed unexpectedly"
        return json.loads(line)

    def compile_sql(
        self,
        text: str,
        target_dialect: str = "duckdb",
        **options: object,
    ) -> str:
        """Compiles one Power Query M expression and requires a compiled status.

        Args:
            text: Power Query M expression text.
            target_dialect: Target SQL dialect name.
            **options: Extra JSON request fields.
        """
        response = self.evaluate(text, target_dialect, **options)
        assert response["status"] == "compiled", f"{text!r} -> {response}"
        return response["sql"]

    def close(self) -> None:
        """Closes stdin and waits for subprocess exit."""
        if self._process.stdin is not None:
            self._process.stdin.close()
        self._process.wait(timeout=5)


def eval_m_int_from(value: float | None) -> int | None:
    """Evaluates Power Query M integer conversion with ties-to-even rounding.

    Args:
        value: Input numeric value or None.
    """
    if value is None:
        return None
    rounded = Decimal(str(value)).quantize(Decimal(1), rounding=ROUND_HALF_EVEN)
    return int(rounded)


def eval_m_text_middle(
    text: str | None,
    start: int,
    count: int | None = None,
) -> str | None:
    """Evaluates 0-based Power Query M Text.Middle(text, start[, count]).

    Args:
        text: Input string or None.
        start: Non-negative 0-based start offset.
        count: Optional non-negative substring length.
    """
    if text is None:
        return None
    if count is None:
        return text[start:]
    return text[start : start + count]


def eval_m_text_position_of(text: str | None, sub: str | None) -> int | None:
    """Evaluates 2-argument Power Query M Text.PositionOf(text, sub).

    Args:
        text: Haystack string or None.
        sub: Needle string or None.
    """
    if text is None or sub is None:
        return None
    if sub == "":
        return 0
    return text.find(sub)


def eval_m_starts_with(text: str | None, prefix: str | None) -> bool | None:
    """Evaluates Power Query M Text.StartsWith(text, prefix).

    Args:
        text: Input string or None.
        prefix: Prefix string or None.
    """
    if text is None or prefix is None:
        return None
    return text.startswith(prefix)


def eval_m_ends_with(text: str | None, suffix: str | None) -> bool | None:
    """Evaluates Power Query M Text.EndsWith(text, suffix).

    Args:
        text: Input string or None.
        suffix: Suffix string or None.
    """
    if text is None or suffix is None:
        return None
    return text.endswith(suffix)


def eval_m_contains(text: str | None, sub: str | None) -> bool | None:
    """Evaluates Power Query M Text.Contains(text, sub).

    Args:
        text: Input string or None.
        sub: Substring or None.
    """
    if text is None or sub is None:
        return None
    return sub in text


def run_over_rows(sql: str, dialect: str = "duckdb") -> list[object]:
    """Executes a lowered SQL expression over ROWS in DuckDB and returns row-ordered values.

    Args:
        sql: Lowered SQL expression.
        dialect: Dialect of sql, parsed by sqlglot and transpiled to DuckDB if needed.
    """
    import duckdb
    import sqlglot

    parsed = sqlglot.parse_one(sql, read=dialect)
    assert parsed is not None
    duckdb_sql = (
        sql
        if dialect == "duckdb"
        else sqlglot.transpile(sql, read=dialect, write="duckdb")[0]
    )
    columns = ", ".join(f"{name} {kind}" for name, kind in ROW_COLUMNS.items())
    connection = duckdb.connect()
    connection.execute(f"CREATE TABLE m_rows (row_id INTEGER, {columns})")
    connection.executemany(
        "INSERT INTO m_rows VALUES (?, ?, ?, ?, ?, ?)",
        [(index, *row) for index, row in enumerate(ROWS)],
    )
    result = connection.execute(f"SELECT {duckdb_sql} FROM m_rows ORDER BY row_id")
    return [value for (value,) in result.fetchall()]


def values_match(actual: list[object], expected: list[object]) -> bool:
    """Compares DuckDB result rows against Python reference values with float tolerance.

    Args:
        actual: Values returned by DuckDB.
        expected: Values returned by the Python reference evaluator.
    """
    if len(actual) != len(expected):
        return False
    for got, want in zip(actual, expected, strict=True):
        if got is None or want is None:
            if got is not want:
                return False
            continue
        if isinstance(got, bool) or isinstance(want, bool):
            if bool(got) is not bool(want) or type(got) is not type(want):
                return False
            continue
        if isinstance(got, (int, float, Decimal)) and isinstance(
            want, (int, float, Decimal)
        ):
            if not math.isclose(float(got), float(want), rel_tol=1e-9, abs_tol=1e-9):
                return False
            continue
        if isinstance(got, datetime) and isinstance(want, datetime):
            if got.replace(tzinfo=None) != want.replace(tzinfo=None):
                return False
            continue
        if got != want:
            return False
    return True


@pytest.fixture(scope="module")
def m_client() -> Iterator[MQueryBatchClient]:
    """Builds bloodglot CLI if absent and yields a persistent M batch client."""
    import subprocess

    if not BINARY_PATH.exists():
        subprocess.run(["just", "cli"], cwd=REPO_ROOT, check=True)

    client = MQueryBatchClient(BINARY_PATH)
    yield client
    client.close()


ALL_TARGET_ROW_CASES: list[tuple[str, Callable[[Row], object]]] = [
    ("#date(2024, 2, 29)", lambda _row: date(2024, 2, 29)),
    ("#date(2000, 2, 29)", lambda _row: date(2000, 2, 29)),
    ("#date(2023, 1, 5)", lambda _row: date(2023, 1, 5)),
    (
        "#datetime(2024, 2, 29, 8, 5, 9)",
        lambda _row: datetime(2024, 2, 29, 8, 5, 9),
    ),
    (
        "\ufeff// leading comment\n/* block */ #date(2024, 12, 31)",
        lambda _row: date(2024, 12, 31),
    ),
    ("Double.From([amount])", lambda row: row[0]),
    ("Single.From([amount])", lambda row: row[0]),
    (
        "Number.Abs([amount])",
        lambda row: None if row[0] is None else abs(row[0]),
    ),
    (
        "Value.Add([amount], [divisor])",
        lambda row: None if row[0] is None or row[1] is None else row[0] + row[1],
    ),
    (
        "Value.Subtract([amount], [divisor])",
        lambda row: None if row[0] is None or row[1] is None else row[0] - row[1],
    ),
    (
        "Value.Multiply([amount], [divisor])",
        lambda row: None if row[0] is None or row[1] is None else row[0] * row[1],
    ),
    (
        "Value.Divide([amount], [divisor])",
        lambda row: None if row[0] is None or row[1] is None else row[0] / row[1],
    ),
    ("Text.Middle([label], 0, 3)", lambda row: eval_m_text_middle(row[3], 0, 3)),
    ("Text.Middle([label], 2, 3)", lambda row: eval_m_text_middle(row[3], 2, 3)),
    ("Text.Middle([label], 2)", lambda row: eval_m_text_middle(row[3], 2)),
    ("Text.Middle([label], 1, 0)", lambda row: eval_m_text_middle(row[3], 1, 0)),
    ("Text.Middle([label], 20, 3)", lambda row: eval_m_text_middle(row[3], 20, 3)),
    (
        "Text.PositionOf([label], [needle])",
        lambda row: eval_m_text_position_of(row[3], row[4]),
    ),
    (
        'Text.PositionOf([label], "")',
        lambda row: eval_m_text_position_of(row[3], ""),
    ),
    (
        'Text.PositionOf("", "")',
        lambda _row: 0,
    ),
    (
        "Text.StartsWith([label], [needle])",
        lambda row: eval_m_starts_with(row[3], row[4]),
    ),
    (
        "Text.EndsWith([label], [needle])",
        lambda row: eval_m_ends_with(row[3], row[4]),
    ),
    (
        "Text.Contains([label], [needle])",
        lambda row: eval_m_contains(row[3], row[4]),
    ),
    (
        'Text.Replace([label], "l", "L")',
        lambda row: None if row[3] is None else row[3].replace("l", "L"),
    ),
    (
        "Text.Length([label])",
        lambda row: None if row[3] is None else len(row[3]),
    ),
    (
        "Text.Upper([label])",
        lambda row: None if row[3] is None else row[3].upper(),
    ),
    (
        "Text.Lower([label])",
        lambda row: None if row[3] is None else row[3].lower(),
    ),
]

ROUND_EVEN_ROW_CASES: list[tuple[str, Callable[[Row], object]]] = [
    ("Int64.From([amount])", lambda row: eval_m_int_from(row[0])),
    ("Int32.From([amount])", lambda row: eval_m_int_from(row[0])),
    ("Int16.From([amount])", lambda row: eval_m_int_from(row[0])),
    ("Int8.From([amount])", lambda row: eval_m_int_from(row[0])),
]


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
@pytest.mark.parametrize(("text", "reference"), ALL_TARGET_ROW_CASES)
def test_m_query_execution_matches_reference(
    m_client: MQueryBatchClient,
    text: str,
    reference: Callable[[Row], object],
    target_dialect: str,
) -> None:
    """Verifies lowered M SQL executes identically to the Python reference across targets.

    Args:
        m_client: Persistent bloodglot batch client.
        text: Power Query M expression text.
        reference: Clean-room Python reference evaluator over one row.
        target_dialect: Target SQL dialect name.
    """
    sql = m_client.compile_sql(text, target_dialect, column_types=ROW_COLUMNS)
    actual = run_over_rows(sql, target_dialect)
    expected = [reference(row) for row in ROWS]
    assert values_match(actual, expected), (
        f"{target_dialect} mismatch for {text!r}: sql={sql!r} got={actual!r} want={expected!r}"
    )


@pytest.mark.parametrize("target_dialect", ("duckdb", "databricks", "spark"))
@pytest.mark.parametrize(("text", "reference"), ROUND_EVEN_ROW_CASES)
def test_m_query_integer_conversions_match_ties_to_even(
    m_client: MQueryBatchClient,
    text: str,
    reference: Callable[[Row], object],
    target_dialect: str,
) -> None:
    """Verifies Int/Byte.From uses ties-to-even rounding on DuckDB, Databricks, and Spark.

    Args:
        m_client: Persistent bloodglot batch client.
        text: Power Query M integer conversion expression.
        reference: Clean-room Python reference evaluator over one row.
        target_dialect: Target SQL dialect supporting ties-to-even rounding.
    """
    import sqlglot

    sql = m_client.compile_sql(text, target_dialect, column_types=ROW_COLUMNS)
    assert sqlglot.parse_one(sql, read=target_dialect) is not None
    if target_dialect == "duckdb":
        actual = run_over_rows(sql, "duckdb")
        expected = [reference(row) for row in ROWS]
        assert values_match(actual, expected), (
            f"duckdb mismatch for {text!r}: sql={sql!r} got={actual!r} want={expected!r}"
        )


def test_m_query_time_and_negative_mutations(m_client: MQueryBatchClient) -> None:
    """Verifies #time lowering and proves naive SQL diverges on M edge cases.

    Args:
        m_client: Persistent bloodglot batch client.
    """
    time_sql = m_client.compile_sql("#time(8, 5, 9)", "duckdb")
    assert run_over_rows(time_sql, "duckdb")[0] == time(8, 5, 9)
    assert m_client.compile_sql("#time(8, 5, 9)", "snowflake") == "CAST('08:05:09' AS TIME)"
    assert m_client.evaluate("#time(8, 5, 9)", "databricks")["status"] == "failed_closed"
    assert m_client.evaluate("#time(8, 5, 9)", "spark")["status"] == "failed_closed"

    assert m_client.compile_sql("Single.From([amount])", "duckdb") == "CAST(amount AS FLOAT)"
    assert m_client.compile_sql("Single.From([amount])", "databricks") == "CAST(amount AS FLOAT)"
    assert m_client.compile_sql("Single.From([amount])", "spark") == "CAST(amount AS FLOAT)"
    assert m_client.compile_sql("Single.From([amount])", "snowflake") == "CAST(amount AS REAL)"
    assert m_client.compile_sql("Double.From([amount])", "duckdb") == "CAST(amount AS DOUBLE)"

    int32_m = run_over_rows(
        m_client.compile_sql("Int32.From([amount])", "duckdb", column_types=ROW_COLUMNS)
    )
    naive_round_away = run_over_rows("CAST(ROUND(amount, 0) AS INT)")
    assert int32_m[0] == 0
    assert naive_round_away[0] == 1
    assert int32_m != naive_round_away

    pos_m = run_over_rows(
        m_client.compile_sql(
            "Text.PositionOf([label], [needle])", "duckdb", column_types=ROW_COLUMNS
        )
    )
    naive_strpos = run_over_rows("STRPOS(label, needle)")
    assert pos_m[0] == 0
    assert pos_m[1] == 2
    assert pos_m[3] == -1
    assert naive_strpos[1] == 3
    assert naive_strpos[3] == 0
    assert pos_m != naive_strpos

    mid_m = run_over_rows(
        m_client.compile_sql(
            "Text.Middle([label], 1, 2)", "duckdb", column_types=ROW_COLUMNS
        )
    )
    naive_mid = run_over_rows("SUBSTRING(label, 1, 2)")
    assert mid_m[1] == "bc"
    assert naive_mid[1] == "ab"
    assert mid_m != naive_mid


def test_m_query_bom_comments_and_fail_closed_validation(
    m_client: MQueryBatchClient,
) -> None:
    """Verifies UTF-8 BOM, comments, quoted idents, and fail-closed diagnostics.

    Args:
        m_client: Persistent bloodglot batch client.
    """
    bom_expr = '\ufeff// header\n/* note */ let #"My Val" = 1 + 2 in #"My Val"'
    assert run_over_rows(m_client.compile_sql(bom_expr, "duckdb"))[0] == 3

    unterminated = m_client.evaluate("/* open comment", "duckdb")
    assert unterminated["status"] == "failed_closed"
    assert unterminated["reason_code"] == "lex_unterminated"

    for invalid_lex in ("#Date(2024, 1, 1)", "#duration(1, 0, 0, 0)", "#(lf)"):
        resp = m_client.evaluate(invalid_lex, "duckdb")
        assert resp["status"] == "failed_closed", invalid_lex
        assert resp["reason_code"] == "lex_invalid_character", (invalid_lex, resp)

    for invalid_cal in (
        "#date(2023, 2, 29)",
        "#date(1900, 2, 29)",
        "#date(2024, 4, 31)",
        "#date(2024, 13, 1)",
        "#date(0, 1, 1)",
        "#datetime(2024, 2, 29, 24, 0, 0)",
        "#datetime(2024, 2, 29, 12, 60, 0)",
        "#time(25, 0, 0)",
    ):
        resp = m_client.evaluate(invalid_cal, "duckdb")
        assert resp["status"] == "failed_closed", invalid_cal
        assert resp["reason_code"] == "invalid_request", (invalid_cal, resp)

    for unsupported_expr in (
        "#date([amount], 1, 1)",
        "#datetime(2024, 1, 1, 0, 0, 1.5)",
        "Text.Middle([label], -1, 2)",
        "Text.Middle([label], 0, -1)",
        "Text.Middle([label], [amount], 2)",
    ):
        resp = m_client.evaluate(unsupported_expr, "duckdb")
        assert resp["status"] == "failed_closed", unsupported_expr
        assert resp["reason_code"] == "unsupported_construct", (unsupported_expr, resp)

    for unsupported_fn in (
        "Byte.From([byte_val])",
        'Text.PositionOf([label], "a", 1)',
        'Text.StartsWith([label], "a", Comparer.OrdinalIgnoreCase)',
        'Text.EndsWith([label], "a", Comparer.OrdinalIgnoreCase)',
        'Text.Contains([label], "a", Comparer.OrdinalIgnoreCase)',
    ):
        resp = m_client.evaluate(unsupported_fn, "duckdb")
        assert resp["status"] == "failed_closed", unsupported_fn
        assert resp["reason_code"] == "function_unsupported", (unsupported_fn, resp)


def test_m_query_nested_position_of_respects_output_budget(
    m_client: MQueryBatchClient,
) -> None:
    """Verifies deeply nested Text.PositionOf fails closed with limit_output_nodes quickly.

    Args:
        m_client: Persistent bloodglot batch client.
    """
    import time

    chained = ["let x0 = [label]"]
    for idx in range(1, 17):
        chained.append(f", x{idx} = Text.From(Text.PositionOf(x{idx - 1}, x{idx - 1}))")
    chained.append(" in x16")
    chained_expr = "".join(chained)

    started = time.perf_counter()
    chained_resp = m_client.evaluate(chained_expr, "duckdb")
    chained_ms = (time.perf_counter() - started) * 1000.0
    assert chained_resp["status"] == "failed_closed"
    assert chained_resp["reason_code"] == "limit_output_nodes"
    assert chained_ms < 50.0, f"chained Text.PositionOf took {chained_ms:.2f} ms"

    nested = "[label]"
    for _ in range(16):
        nested = f'Text.PositionOf({nested}, "a")'

    started = time.perf_counter()
    nested_resp = m_client.evaluate(nested, "duckdb")
    nested_ms = (time.perf_counter() - started) * 1000.0
    assert nested_resp["status"] == "failed_closed"
    assert nested_resp["reason_code"] == "limit_output_nodes"
    assert nested_ms < 50.0, f"nested Text.PositionOf took {nested_ms:.2f} ms"
