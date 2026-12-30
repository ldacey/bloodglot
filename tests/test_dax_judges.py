"""Independent Power BI DAX reference judges with live DuckDB execution and full corpus sweeps."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict

import pytest

if TYPE_CHECKING:
    from instruction_meter import InstructionMeter

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
DAX_CORPUS_ROOT = REPO_ROOT / "corpus" / "powerbi" / "dax"
EXTRACTED_PATH = REPO_ROOT / "corpus" / "extracted" / "powerbi_expressions.jsonl"
TARGET_DIALECTS = ("duckdb", "databricks", "spark", "snowflake")
ALL_TIER1_TARGETS = (
    "duckdb",
    "databricks",
    "spark",
    "snowflake",
    "postgres",
    "trino",
    "bigquery",
)

ROW_COLUMNS = {
    "amount": "DOUBLE",
    "divisor": "DOUBLE",
    "label": "VARCHAR",
    "flag": "BOOLEAN",
    "started": "TIMESTAMP",
    "ended": "TIMESTAMP",
}
Row = tuple[
    float | None,
    float | None,
    str | None,
    bool | None,
    datetime | None,
    datetime | None,
]
ROWS: list[Row] = [
    (
        0.0,
        2.0,
        "",
        False,
        datetime.fromisoformat("2024-01-15T08:15:45.900000"),
        datetime.fromisoformat("2024-03-20T12:30:10"),
    ),
    (
        None,
        0.0,
        None,
        None,
        datetime.fromisoformat("2024-02-10T00:00:00"),
        datetime.fromisoformat("2024-02-29T23:59:59"),
    ),
    (
        5.0,
        None,
        "  hello   world  ",
        True,
        datetime.fromisoformat("2023-12-31T23:59:59"),
        datetime.fromisoformat("2024-01-01T00:00:00"),
    ),
    (
        -8.9,
        -4.0,
        "US",
        False,
        datetime.fromisoformat("2024-05-01T14:22:33.750000"),
        datetime.fromisoformat("2024-05-01T14:25:00"),
    ),
    (
        8.9,
        3.0,
        "   a    b   c   ",
        True,
        None,
        datetime.fromisoformat("2024-06-01T00:00:00"),
    ),
    (
        -7.0,
        3.0,
        "CA",
        None,
        datetime.fromisoformat("2024-01-31T00:00:00"),
        None,
    ),
    (
        None,
        None,
        None,
        None,
        None,
        None,
    ),
]


class DiagnosticItem(TypedDict):
    """Structured diagnostic entry emitted by bloodglot."""

    code: str
    span_start: int
    span_end: int
    message: str


class StageItem(TypedDict):
    """Structured relational stage requirement emitted under needs_stage."""

    stage_id: int
    kind: str
    relation: str
    key_sql: str
    default_sql: str


class EvalResponse(TypedDict):
    """Subset of the batch-eval JSON response inspected by these judges."""

    id: str
    status: str
    sql: str
    fingerprint_sha256: str
    used_columns: list[str]
    stages: list[StageItem]
    diagnostics: list[DiagnosticItem]
    reason_code: str


class DaxBatchClient:
    """Persistent subprocess client sending DAX expressions to bloodglot batch-eval."""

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
        source_lang: str = "dax",
        **options: object,
    ) -> EvalResponse:
        """Compiles one DAX expression and returns the decoded JSON response.

        Args:
            text: DAX expression text.
            target_dialect: Target SQL dialect name.
            source_lang: Source language alias ("dax" or "powerbi_dax").
            **options: Extra JSON request fields such as column_types or secret_params.
        """
        import json

        assert self._process.stdin is not None
        assert self._process.stdout is not None

        payload: dict[str, object] = {
            "id": "dax",
            "mode": "expr",
            "source_lang": source_lang,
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
        source_lang: str = "dax",
        **options: object,
    ) -> str:
        """Compiles one DAX expression and requires a compiled status.

        Args:
            text: DAX expression text.
            target_dialect: Target SQL dialect name.
            source_lang: Source language alias ("dax" or "powerbi_dax").
            **options: Extra JSON request fields.
        """
        response = self.evaluate(text, target_dialect, source_lang, **options)
        assert response["status"] == "compiled", f"{text} -> {response}"
        return response["sql"]

    def close(self) -> None:
        """Closes stdin and waits for subprocess exit."""
        if self._process.stdin is not None:
            self._process.stdin.close()
        self._process.wait(timeout=5)


def eval_dax_eq(left: object, right: object) -> bool:
    """Evaluates legacy DAX '=' equality where BLANK equals 0, '', and FALSE.

    Args:
        left: Left scalar operand or None for BLANK().
        right: Right scalar operand or None for BLANK().
    """
    if left is None and right is None:
        return True
    if left is None:
        return (right in (0, 0.0, "", False) and not isinstance(right, bool)) or (
            isinstance(right, bool) and right is False
        )
    if right is None:
        return (left in (0, 0.0, "", False) and not isinstance(left, bool)) or (
            isinstance(left, bool) and left is False
        )
    if isinstance(left, bool) and isinstance(right, bool):
        return left is right
    return left == right


def eval_dax_strict_eq(left: object, right: object) -> bool:
    """Evaluates DAX '==' strict equality without BLANK coercion.

    Args:
        left: Left scalar operand or None for BLANK().
        right: Right scalar operand or None for BLANK().
    """
    if left is None or right is None:
        return left is None and right is None
    if isinstance(left, bool) != isinstance(right, bool):
        return False
    return left == right


def eval_dax_concat(left: object, right: object) -> str:
    """Evaluates DAX '&' concatenation where BLANK coerces to empty string.

    Args:
        left: Left scalar operand or None for BLANK().
        right: Right scalar operand or None for BLANK().
    """
    left_text = "" if left is None else str(left)
    right_text = "" if right is None else str(right)
    return left_text + right_text


def eval_dax_divide(
    numerator: float | None,
    denominator: float | None,
    alternate: float | None = None,
) -> float | None:
    """Evaluates DAX DIVIDE(numerator, denominator [, alternate]).

    Args:
        numerator: Numerator value or None for BLANK().
        denominator: Denominator value or None for BLANK().
        alternate: Fallback value returned when denominator is BLANK() or 0.
    """
    if denominator is None or denominator == 0:
        return alternate
    if numerator is None:
        return None
    return numerator / denominator


def eval_dax_trim(text: str | None) -> str | None:
    """Evaluates DAX TRIM, stripping outer ASCII spaces and collapsing interior space runs.

    Args:
        text: Input string or None for BLANK().
    """
    import re

    if text is None:
        return None
    return re.sub(r" +", " ", text.strip(" "))


def eval_dax_int_vs_trunc(value: float | None) -> tuple[int | None, int | None]:
    """Evaluates DAX INT(x) (floor) and TRUNC(x) (truncate toward zero).

    Args:
        value: Numeric value or None for BLANK().
    """
    if value is None:
        return (None, None)
    return (math.floor(value), math.trunc(value))


def eval_dax_mod(dividend: float | None, divisor: float | None) -> float | None:
    """Evaluates DAX MOD(n, d) = n - d * INT(n / d).

    Args:
        dividend: Dividend value or None.
        divisor: Non-zero divisor value or None.
    """
    if dividend is None or divisor is None:
        return None
    return dividend - divisor * math.floor(dividend / divisor)


def eval_dax_eomonth(value: datetime | None, months: int) -> date | None:
    """Evaluates DAX EOMONTH(date, months) returning the month-end calendar date.

    Args:
        value: Input timestamp or None.
        months: Integer month offset.
    """
    import calendar

    if value is None:
        return None
    total_months = (value.year * 12 + (value.month - 1)) + months
    year, month_zero = divmod(total_months, 12)
    month = month_zero + 1
    last_day = calendar.monthrange(year, month)[1]
    return date(year, month, last_day)


def eval_dax_sign(value: float | None) -> int:
    """Evaluates DAX SIGN(x) where BLANK coerces to 0.

    Args:
        value: Numeric value or None for BLANK().
    """
    effective = 0.0 if value is None else value
    if effective > 0:
        return 1
    if effective < 0:
        return -1
    return 0


def eval_dax_quotient(numerator: float | None, denominator: float) -> int:
    """Evaluates DAX QUOTIENT(numerator, denominator) truncating toward zero.

    Args:
        numerator: Numerator value or None for BLANK().
        denominator: Non-zero denominator value.
    """
    effective = 0.0 if numerator is None else numerator
    return math.trunc(effective / denominator)


def eval_dax_combinevalues(delimiter: str, *parts: object) -> str:
    """Evaluates DAX COMBINEVALUES coercing BLANK to empty string without skipping delimiters.

    Args:
        delimiter: Non-empty separator string.
        *parts: Values to coerce and join.
    """
    return delimiter.join("" if part is None else str(part) for part in parts)


def eval_dax_hasonevalue(values: list[int | None]) -> bool:
    """Evaluates DAX HASONEVALUE counting BLANK as a distinct value in non-empty tables.

    Args:
        values: Column values present in the current filter context.
    """
    if not values:
        return False
    return len(set(values)) == 1


def eval_dax_selectedvalue(
    values: list[int | None],
    alternate: int | None = None,
) -> int | None:
    """Evaluates DAX SELECTEDVALUE returning the sole distinct value or alternate.

    Args:
        values: Column values present in the current filter context.
        alternate: Fallback value returned when distinct value count is not 1.
    """
    if not eval_dax_hasonevalue(values):
        return alternate
    return values[0]


def eval_dax_exact(left: object, right: object) -> bool:
    """Evaluates DAX EXACT case-sensitive equality with BLANK coerced to empty string.

    Args:
        left: Left text value or None for BLANK().
        right: Right text value or None for BLANK().
    """
    left_text = "" if left is None else str(left)
    right_text = "" if right is None else str(right)
    return left_text == right_text


def eval_dax_containsstringexact(within: object, find: object) -> bool:
    """Evaluates DAX CONTAINSSTRINGEXACT case-sensitive literal substring containment.

    Args:
        within: Haystack value or None for BLANK().
        find: Needle value or None for BLANK().
    """
    within_text = "" if within is None else str(within)
    find_text = "" if find is None else str(find)
    return find_text in within_text


def eval_dax_containsstring(within: object, find: object) -> bool:
    """Evaluates DAX CONTAINSSTRING case-insensitive wildcard substring containment.

    Args:
        within: Haystack value or None for BLANK().
        find: Wildcard pattern supporting *, ?, and ~ escapes, or None for BLANK().
    """
    import re

    within_text = ("" if within is None else str(within)).lower()
    find_text = ("" if find is None else str(find)).lower()
    regex_parts: list[str] = []
    index = 0
    while index < len(find_text):
        char = find_text[index]
        if char == "~" and index + 1 < len(find_text):
            regex_parts.append(re.escape(find_text[index + 1]))
            index += 2
            continue
        if char == "*":
            regex_parts.append(".*")
        elif char == "?":
            regex_parts.append(".")
        else:
            regex_parts.append(re.escape(char))
        index += 1
    pattern = "".join(regex_parts)
    return re.search(pattern, within_text, re.DOTALL) is not None


def eval_dax_iseven(value: float | None) -> bool:
    """Evaluates DAX ISEVEN truncating toward zero with BLANK coerced to 0.

    Args:
        value: Numeric value or None for BLANK().
    """
    effective = 0.0 if value is None else value
    return math.trunc(effective) % 2 == 0


def eval_dax_isodd(value: float | None) -> bool:
    """Evaluates DAX ISODD truncating toward zero with BLANK coerced to 0.

    Args:
        value: Numeric value or None for BLANK().
    """
    return not eval_dax_iseven(value)


def eval_dax_even(value: float | None) -> int:
    """Evaluates DAX EVEN rounding away from zero to the nearest even integer.

    Args:
        value: Numeric value or None for BLANK().
    """
    effective = 0.0 if value is None else value
    if effective >= 0:
        return math.ceil(effective / 2.0) * 2
    return math.floor(effective / 2.0) * 2


def eval_dax_odd(value: float | None) -> int:
    """Evaluates DAX ODD rounding away from zero to the nearest odd integer.

    Args:
        value: Numeric value or None for BLANK().
    """
    effective = 0.0 if value is None else value
    if effective >= 0:
        return math.ceil((effective - 1.0) / 2.0) * 2 + 1
    return math.floor((effective + 1.0) / 2.0) * 2 - 1


def eval_dax_pathlength(path: object) -> int | None:
    """Evaluates DAX PATHLENGTH counting pipe-delimited segments with BLANK on empty.

    Args:
        path: Hierarchy path value or None for BLANK().
    """
    if path is None:
        return None
    text = str(path)
    if text == "":
        return None
    return text.count("|") + 1


def eval_dax_pathitem(
    path: object,
    position: int | None,
    return_integer: bool = False,
) -> str | int | None:
    """Evaluates DAX PATHITEM returning BLANK when path is empty or position is out of bounds.

    Args:
        path: Hierarchy path value or None for BLANK().
        position: 1-based segment index or None for BLANK().
        return_integer: Whether to return an integer instead of text.
    """
    if path is None or position is None or position < 1:
        return None
    text = str(path)
    if text == "":
        return None
    parts = text.split("|")
    if position > len(parts):
        return None
    segment = parts[position - 1]
    if segment == "":
        return None
    return int(segment) if return_integer else segment


def eval_dax_edate(value: datetime | date | None, months: int | None) -> date | None:
    """Evaluates DAX EDATE shifting calendar months and clamping month-end dates.

    Args:
        value: Input date or timestamp, or None for BLANK().
        months: Integer month offset, or None for BLANK() (coerced to 0).
    """
    import calendar

    if value is None:
        return None
    offset = 0 if months is None else months
    total_months = (value.year * 12 + (value.month - 1)) + offset
    year, month_zero = divmod(total_months, 12)
    month = month_zero + 1
    last_day = calendar.monthrange(year, month)[1]
    day = min(value.day, last_day)
    return date(year, month, day)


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
    connection.execute(f"CREATE TABLE dax_rows (row_id INTEGER, {columns})")
    connection.executemany(
        "INSERT INTO dax_rows VALUES (?, ?, ?, ?, ?, ?, ?)",
        [(index, *row) for index, row in enumerate(ROWS)],
    )
    result = connection.execute(f"SELECT {duckdb_sql} FROM dax_rows ORDER BY row_id")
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
def dax_client() -> Iterator[DaxBatchClient]:
    """Builds bloodglot CLI if absent and yields a persistent DAX batch client."""
    import subprocess

    if not BINARY_PATH.exists():
        subprocess.run(["just", "cli"], cwd=REPO_ROOT, check=True)

    client = DaxBatchClient(BINARY_PATH)
    yield client
    client.close()


ROW_CASES: list[tuple[str, Callable[[Row], object]]] = [
    ("[amount] = 0", lambda row: eval_dax_eq(row[0], 0)),
    ("[amount] <> 0", lambda row: not eval_dax_eq(row[0], 0)),
    ("[amount] = 5", lambda row: eval_dax_eq(row[0], 5)),
    ("NOT([amount] = 5)", lambda row: not eval_dax_eq(row[0], 5)),
    ("[amount] == 0", lambda row: eval_dax_strict_eq(row[0], 0)),
    ("[amount] == BLANK()", lambda row: eval_dax_strict_eq(row[0], None)),
    ("[amount] = BLANK()", lambda row: row[0] is None),
    ("[amount] <> BLANK()", lambda row: row[0] is not None),
    ('[label] = ""', lambda row: eval_dax_eq(row[2], "")),
    ('[label] <> ""', lambda row: not eval_dax_eq(row[2], "")),
    ('[label] == ""', lambda row: eval_dax_strict_eq(row[2], "")),
    ('[label] = "US"', lambda row: eval_dax_eq(row[2], "US")),
    ('NOT([label] = "US")', lambda row: not eval_dax_eq(row[2], "US")),
    ("[flag] = FALSE()", lambda row: eval_dax_eq(row[3], False)),
    ("[flag] <> FALSE()", lambda row: not eval_dax_eq(row[3], False)),
    ("[flag] == FALSE()", lambda row: eval_dax_strict_eq(row[3], False)),
    ("[flag] = TRUE()", lambda row: eval_dax_eq(row[3], True)),
    ("NOT([flag])", lambda row: not bool(row[3])),
    ("NOT [flag]", lambda row: not bool(row[3])),
    ("NOT [amount] = 5", lambda row: not eval_dax_eq(row[0], 5)),
    ('"Hello " & [label]', lambda row: eval_dax_concat("Hello ", row[2])),
    (
        'CONCATENATE("Hello ", BLANK()) & [label]',
        lambda row: eval_dax_concat(eval_dax_concat("Hello ", None), row[2]),
    ),
    ("[amount] + 5", lambda row: (0.0 if row[0] is None else row[0]) + 5.0),
    (
        "[amount] + [divisor]",
        lambda row: (
            None
            if row[0] is None and row[1] is None
            else (0.0 if row[0] is None else row[0])
            + (0.0 if row[1] is None else row[1])
        ),
    ),
    (
        "ISBLANK([amount] + [divisor])",
        lambda row: row[0] is None and row[1] is None,
    ),
    (
        "[amount] - [divisor]",
        lambda row: (
            None
            if row[0] is None and row[1] is None
            else (0.0 if row[0] is None else row[0])
            - (0.0 if row[1] is None else row[1])
        ),
    ),
    ("DIVIDE([amount], [divisor])", lambda row: eval_dax_divide(row[0], row[1])),
    (
        "DIVIDE([amount], [divisor], -1)",
        lambda row: eval_dax_divide(row[0], row[1], -1.0),
    ),
    ("TRIM([label])", lambda row: eval_dax_trim(row[2])),
    ("INT([amount])", lambda row: eval_dax_int_vs_trunc(row[0])[0]),
    ("TRUNC([amount])", lambda row: eval_dax_int_vs_trunc(row[0])[1]),
    ("ROUNDDOWN([amount], 0)", lambda row: eval_dax_int_vs_trunc(row[0])[1]),
    (
        "MOD([amount], 3)",
        lambda row: eval_dax_mod(row[0], 3.0),
    ),
    (
        "SIGN([amount])",
        lambda row: eval_dax_sign(row[0]),
    ),
    (
        "QUOTIENT([amount], 2)",
        lambda row: eval_dax_quotient(row[0], 2.0),
    ),
    (
        "QUOTIENT([amount], -3)",
        lambda row: eval_dax_quotient(row[0], -3.0),
    ),
    (
        'COMBINEVALUES(",", "a", BLANK(), "b")',
        lambda _row: eval_dax_combinevalues(",", "a", None, "b"),
    ),
    (
        'COMBINEVALUES("", "a", BLANK(), "b")',
        lambda _row: eval_dax_combinevalues("", "a", None, "b"),
    ),
    (
        'COMBINEVALUES("|", [label], BLANK(), "end")',
        lambda row: eval_dax_combinevalues("|", row[2], None, "end"),
    ),
    (
        'COMBINEVALUES("", [label], "end")',
        lambda row: eval_dax_combinevalues("", row[2], "end"),
    ),
    (
        'SWITCH([amount], 0, "zero", 5, "five", "other")',
        lambda row: (
            "zero"
            if eval_dax_eq(row[0], 0)
            else "five"
            if eval_dax_eq(row[0], 5)
            else "other"
        ),
    ),
    (
        'SWITCH(TRUE(), [amount] > 5, "high", [amount] > 0, "pos", "nonpos")',
        lambda row: (
            "high"
            if (0.0 if row[0] is None else row[0]) > 5
            else "pos"
            if (0.0 if row[0] is None else row[0]) > 0
            else "nonpos"
        ),
    ),
    (
        '[label] IN {"US", "CA"}',
        lambda row: row[2] in {"US", "CA"},
    ),
    (
        'NOT([label] IN {"US", "CA"})',
        lambda row: row[2] not in {"US", "CA"},
    ),
    (
        "[amount] IN {0, 1}",
        lambda row: row[0] in {0.0, 1.0},
    ),
    (
        '[label] IN {"", "a"}',
        lambda row: row[2] in {"", "a"},
    ),
    (
        "[amount] IN {BLANK(), 5}",
        lambda row: row[0] is None or row[0] == 5.0,
    ),
    (
        "SECOND([started])",
        lambda row: None if row[4] is None else row[4].second,
    ),
    (
        "EOMONTH([started], 0)",
        lambda row: eval_dax_eomonth(row[4], 0),
    ),
    (
        "DATEDIFF([started], [ended], DAY)",
        lambda row: (
            None
            if row[4] is None or row[5] is None
            else (row[5].date() - row[4].date()).days
        ),
    ),
    (
        "VAR a = [amount] + 1 VAR b = a * 2 RETURN b - 1",
        lambda row: ((0.0 if row[0] is None else row[0]) + 1.0) * 2.0 - 1.0,
    ),
    (
        "VAR a = (VAR t = 1 RETURN t) RETURN a",
        lambda _row: 1,
    ),
    (
        "VAR Total = [amount] VAR Adj = IF(Total > 0, VAR r = Total * 2 RETURN r, 0) RETURN Adj",
        lambda row: (
            row[0] * 2.0
            if (0.0 if row[0] is None else row[0]) > 0.0 and row[0] is not None
            else 0.0
        ),
    ),
    (
        "VAR t = 100 RETURN (VAR a = (VAR t = 1 RETURN t) VAR b = 2 RETURN t)",
        lambda _row: 100,
    ),
    (
        'EXACT([label], "US")',
        lambda row: eval_dax_exact(row[2], "US"),
    ),
    (
        'EXACT([label], "us")',
        lambda row: eval_dax_exact(row[2], "us"),
    ),
    (
        'EXACT([label], "")',
        lambda row: eval_dax_exact(row[2], ""),
    ),
    (
        'EXACT(BLANK(), "")',
        lambda _row: eval_dax_exact(None, ""),
    ),
    (
        'CONTAINSSTRINGEXACT([label], "hello")',
        lambda row: eval_dax_containsstringexact(row[2], "hello"),
    ),
    (
        'CONTAINSSTRINGEXACT([label], "HELLO")',
        lambda row: eval_dax_containsstringexact(row[2], "HELLO"),
    ),
    (
        'CONTAINSSTRINGEXACT([label], "")',
        lambda row: eval_dax_containsstringexact(row[2], ""),
    ),
    (
        'CONTAINSSTRINGEXACT(BLANK(), "")',
        lambda _row: eval_dax_containsstringexact(None, ""),
    ),
    (
        'CONTAINSSTRINGEXACT(BLANK(), "a")',
        lambda _row: eval_dax_containsstringexact(None, "a"),
    ),
    (
        'CONTAINSSTRING([label], "HELLO")',
        lambda row: eval_dax_containsstring(row[2], "HELLO"),
    ),
    (
        'CONTAINSSTRING([label], "H*D")',
        lambda row: eval_dax_containsstring(row[2], "H*D"),
    ),
    (
        'CONTAINSSTRING([label], "?s")',
        lambda row: eval_dax_containsstring(row[2], "?s"),
    ),
    (
        'CONTAINSSTRING([label], BLANK())',
        lambda row: eval_dax_containsstring(row[2], None),
    ),
    (
        'CONTAINSSTRING("50%*off", "50%~*OFF")',
        lambda _row: eval_dax_containsstring("50%*off", "50%~*OFF"),
    ),
    (
        "ISEVEN([amount])",
        lambda row: eval_dax_iseven(row[0]),
    ),
    (
        "ISODD([amount])",
        lambda row: eval_dax_isodd(row[0]),
    ),
    (
        "ISEVEN(BLANK())",
        lambda _row: eval_dax_iseven(None),
    ),
    (
        "ISEVEN(-2.9)",
        lambda _row: eval_dax_iseven(-2.9),
    ),
    (
        "ISODD(-3.9)",
        lambda _row: eval_dax_isodd(-3.9),
    ),
    (
        "EVEN([amount])",
        lambda row: eval_dax_even(row[0]),
    ),
    (
        "ODD([amount])",
        lambda row: eval_dax_odd(row[0]),
    ),
    (
        "EVEN(1.5) + EVEN(3) + EVEN(-1.5) + EVEN(0) + EVEN(BLANK())",
        lambda _row: (
            eval_dax_even(1.5)
            + eval_dax_even(3.0)
            + eval_dax_even(-1.5)
            + eval_dax_even(0.0)
            + eval_dax_even(None)
        ),
    ),
    (
        "ODD(1.5) + ODD(2) + ODD(0) + ODD(-1.5) + ODD(BLANK())",
        lambda _row: (
            eval_dax_odd(1.5)
            + eval_dax_odd(2.0)
            + eval_dax_odd(0.0)
            + eval_dax_odd(-1.5)
            + eval_dax_odd(None)
        ),
    ),
    (
        "CONVERT([amount], DOUBLE)",
        lambda row: None if row[0] is None else float(row[0]),
    ),
    (
        "CONVERT([amount], CURRENCY)",
        lambda row: None if row[0] is None else Decimal(str(row[0])),
    ),
    (
        "CONVERT(BLANK(), INTEGER)",
        lambda _row: None,
    ),
    (
        "CONVERT(BLANK(), STRING)",
        lambda _row: None,
    ),
    (
        "CONVERT([flag], BOOLEAN)",
        lambda row: row[3],
    ),
]


TRANSPILED_SCALAR_CASES: list[tuple[str, Callable[[Row], object]]] = [
    ('EXACT([label], "US")', lambda row: eval_dax_exact(row[2], "US")),
    ('EXACT(BLANK(), "")', lambda _row: eval_dax_exact(None, "")),
    (
        'CONTAINSSTRINGEXACT([label], "hello")',
        lambda row: eval_dax_containsstringexact(row[2], "hello"),
    ),
    (
        'CONTAINSSTRING([label], "HELLO")',
        lambda row: eval_dax_containsstring(row[2], "HELLO"),
    ),
    (
        'CONTAINSSTRING([label], "h*d")',
        lambda row: eval_dax_containsstring(row[2], "h*d"),
    ),
    ("ISEVEN([amount])", lambda row: eval_dax_iseven(row[0])),
    ("ISODD([amount])", lambda row: eval_dax_isodd(row[0])),
    ("EVEN([amount])", lambda row: eval_dax_even(row[0])),
    ("ODD([amount])", lambda row: eval_dax_odd(row[0])),
    ("CONVERT(2.9, INTEGER)", lambda _row: 3),
    ("CONVERT([amount], DOUBLE)", lambda row: None if row[0] is None else float(row[0])),
    ("CONVERT([amount], CURRENCY)", lambda row: None if row[0] is None else Decimal(str(row[0]))),
    ("CONVERT([flag], BOOLEAN)", lambda row: row[3]),
    (
        'CONVERT("2024-01-15 08:15:45", DATETIME)',
        lambda _row: datetime.fromisoformat("2024-01-15T08:15:45"),
    ),
    ("CONVERT(BLANK(), STRING)", lambda _row: None),
    ("PATHLENGTH([label])", lambda row: eval_dax_pathlength(row[2])),
    ("PATHLENGTH(BLANK())", lambda _row: eval_dax_pathlength(None)),
    ('PATHLENGTH("")', lambda _row: eval_dax_pathlength("")),
    ('PATHLENGTH("100")', lambda _row: eval_dax_pathlength("100")),
    ('PATHLENGTH("100|200|300")', lambda _row: eval_dax_pathlength("100|200|300")),
    ("PATHITEM([label], 1)", lambda row: eval_dax_pathitem(row[2], 1)),
    ("PATHITEM([label], 2, TEXT)", lambda row: eval_dax_pathitem(row[2], 2, False)),
    ("PATHITEM(BLANK(), 1)", lambda _row: eval_dax_pathitem(None, 1)),
    ('PATHITEM("", 1)', lambda _row: eval_dax_pathitem("", 1)),
    ('PATHITEM("100|200|300", 0)', lambda _row: eval_dax_pathitem("100|200|300", 0)),
    (
        'PATHITEM("100|200|300", -1, INTEGER)',
        lambda _row: eval_dax_pathitem("100|200|300", -1, True),
    ),
    ('PATHITEM("100", 1)', lambda _row: eval_dax_pathitem("100", 1)),
    ('PATHITEM("100", 2)', lambda _row: eval_dax_pathitem("100", 2)),
    (
        'PATHITEM("100|200|300", 2, INTEGER)',
        lambda _row: eval_dax_pathitem("100|200|300", 2, True),
    ),
    (
        'PATHITEM("100|200|300", 3, 1)',
        lambda _row: eval_dax_pathitem("100|200|300", 3, True),
    ),
    (
        'PATHITEM("100|200|300", 4, INTEGER)',
        lambda _row: eval_dax_pathitem("100|200|300", 4, True),
    ),
    ("EDATE([started], 0)", lambda row: eval_dax_edate(row[4], 0)),
    ("EDATE([started], 1)", lambda row: eval_dax_edate(row[4], 1)),
    ("EDATE([started], -1)", lambda row: eval_dax_edate(row[4], -1)),
    ("EDATE([started], 12)", lambda row: eval_dax_edate(row[4], 12)),
    ("EDATE([started], BLANK())", lambda row: eval_dax_edate(row[4], None)),
    ("EDATE(BLANK(), 2)", lambda _row: eval_dax_edate(None, 2)),
    (
        'EDATE("2023-01-31", 1)',
        lambda _row: eval_dax_edate(date(2023, 1, 31), 1),
    ),
]


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
@pytest.mark.parametrize(("text", "reference"), ROW_CASES)
def test_dax_execution_matches_reference_on_duckdb_after_transpile(
    dax_client: DaxBatchClient,
    text: str,
    reference: Callable[[Row], object],
    target_dialect: str,
) -> None:
    """Checks lowered DAX SQL on DuckDB after sqlglot transpiles each target dialect; no other engine runs.

    Args:
        dax_client: Persistent bloodglot batch client.
        text: DAX expression text.
        reference: Clean-room Python reference evaluator over one row.
        target_dialect: Target SQL dialect name.
    """
    sql = dax_client.compile_sql(text, target_dialect, column_types=ROW_COLUMNS)
    actual = run_over_rows(sql, target_dialect)
    expected = [reference(row) for row in ROWS]
    assert values_match(actual, expected), (
        f"{target_dialect} mismatch for {text!r}: sql={sql!r} got={actual!r} want={expected!r}"
    )


@pytest.mark.parametrize("target_dialect", ALL_TIER1_TARGETS)
@pytest.mark.parametrize(("text", "reference"), TRANSPILED_SCALAR_CASES)
def test_dax_new_scalars_match_reference_on_duckdb_after_transpile(
    dax_client: DaxBatchClient,
    text: str,
    reference: Callable[[Row], object],
    target_dialect: str,
) -> None:
    """Checks new DAX scalars on DuckDB after sqlglot transpiles each target dialect; no other engine runs.

    Args:
        dax_client: Persistent bloodglot batch client.
        text: DAX expression text.
        reference: Clean-room Python reference evaluator over one row.
        target_dialect: Target SQL dialect name.
    """
    sql = dax_client.compile_sql(text, target_dialect, column_types=ROW_COLUMNS)
    actual = run_over_rows(sql, target_dialect)
    expected = [reference(row) for row in ROWS]
    assert values_match(actual, expected), (
        f"{target_dialect} mismatch for {text!r}: sql={sql!r} got={actual!r} want={expected!r}"
    )


def test_dax_negative_mutations_diverge_from_naive_sql(
    dax_client: DaxBatchClient,
) -> None:
    """Proves naive SQL =, ||, TRIM, and CAST(... AS INT) disagree with DAX semantics.

    Args:
        dax_client: Persistent bloodglot batch client.
    """
    eq_zero_dax = run_over_rows(
        dax_client.compile_sql("[amount] = 0", "duckdb", column_types=ROW_COLUMNS)
    )
    eq_zero_naive = run_over_rows("amount = 0")
    assert eq_zero_dax[1] is True
    assert eq_zero_naive[1] is None
    assert eq_zero_dax != eq_zero_naive

    not_eq_five_dax = run_over_rows(
        dax_client.compile_sql("NOT([amount] = 5)", "duckdb", column_types=ROW_COLUMNS)
    )
    not_eq_five_naive = run_over_rows("NOT (amount = 5)")
    assert not_eq_five_dax[1] is True
    assert not_eq_five_naive[1] is None
    assert not_eq_five_dax != not_eq_five_naive

    concat_dax = run_over_rows(
        dax_client.compile_sql('"Hello " & [label]', "duckdb", column_types=ROW_COLUMNS)
    )
    concat_naive = run_over_rows("'Hello ' || label")
    assert concat_dax[1] == "Hello "
    assert concat_naive[1] is None
    assert concat_dax != concat_naive

    trim_dax = run_over_rows(
        dax_client.compile_sql("TRIM([label])", "duckdb", column_types=ROW_COLUMNS)
    )
    trim_naive = run_over_rows("TRIM(label)")
    assert trim_dax[2] == "hello world"
    assert trim_naive[2] == "hello   world"
    assert trim_dax != trim_naive

    int_dax = run_over_rows(
        dax_client.compile_sql("INT([amount])", "duckdb", column_types=ROW_COLUMNS)
    )
    trunc_dax = run_over_rows(
        dax_client.compile_sql("TRUNC([amount])", "duckdb", column_types=ROW_COLUMNS)
    )
    assert int_dax[3] == -9
    assert trunc_dax[3] == -8
    assert int_dax[3] != trunc_dax[3]

    int_neg_dax = run_over_rows(dax_client.compile_sql("INT(-8.4)", "duckdb"))
    naive_cast_neg = run_over_rows("CAST(-8.4 AS INTEGER)")
    assert int_neg_dax[0] == -9
    assert naive_cast_neg[0] == -8
    assert int_neg_dax != naive_cast_neg

    int_neg_lit_dax = run_over_rows(dax_client.compile_sql("INT(-8.9)", "duckdb"))
    naive_trunc_neg = run_over_rows("CAST(TRUNC(-8.9) AS INTEGER)")
    assert int_neg_lit_dax[0] == -9
    assert naive_trunc_neg[0] == -8
    assert int_neg_lit_dax != naive_trunc_neg

    combine_dax = run_over_rows(
        dax_client.compile_sql('COMBINEVALUES(",", "a", BLANK(), "b")', "duckdb")
    )
    naive_concat_ws = run_over_rows("CONCAT_WS(',', 'a', NULL, 'b')")
    assert combine_dax[0] == "a,,b"
    assert naive_concat_ws[0] == "a,b"
    assert combine_dax != naive_concat_ws

    exact_blank_dax = run_over_rows(
        dax_client.compile_sql('EXACT([label], "")', "duckdb", column_types=ROW_COLUMNS)
    )
    naive_eq_empty = run_over_rows("label = ''")
    assert exact_blank_dax[1] is True
    assert naive_eq_empty[1] is None
    assert exact_blank_dax != naive_eq_empty

    exact_case_dax = run_over_rows(
        dax_client.compile_sql('EXACT([label], "us")', "duckdb", column_types=ROW_COLUMNS)
    )
    loose_case_dax = run_over_rows(
        dax_client.compile_sql('[label] = "us"', "duckdb", column_types=ROW_COLUMNS)
    )
    assert exact_case_dax[3] is False
    assert loose_case_dax[3] is True

    isodd_neg_dax = run_over_rows(dax_client.compile_sql("ISODD(-3.9)", "duckdb"))
    naive_isodd_neg = run_over_rows("CAST(TRUNC(-3.9) AS BIGINT) % 2 = 1")
    assert isodd_neg_dax[0] is True
    assert naive_isodd_neg[0] is False


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
def test_dax_hasonevalue_and_selectedvalue_five_table_states(
    dax_client: DaxBatchClient,
    target_dialect: str,
) -> None:
    """Verifies HASONEVALUE and SELECTEDVALUE across all 5 table states including NULL and empty.

    Args:
        dax_client: Persistent bloodglot batch client.
        target_dialect: Target SQL dialect name.
    """
    import duckdb
    import sqlglot

    states: list[list[int | None]] = [
        [1, 1],
        [1, 2],
        [1, None],
        [None, None],
        [],
    ]
    stage_sql: list[str] = []
    for text, relation in (
        ("HASONEVALUE(Items[val])", "HASONEVALUE(Items.val)"),
        ("SELECTEDVALUE(Items[val])", "SELECTEDVALUE(Items.val)"),
        ("SELECTEDVALUE(Items[val], -999)", "SELECTEDVALUE(Items.val)"),
    ):
        response = dax_client.evaluate(text, target_dialect)
        assert response["status"] == "needs_stage", (target_dialect, response)
        assert [stage["relation"] for stage in response["stages"]] == [relation]
        assert response["used_columns"] == ["items.val"]
        stage_sql.append(response["stages"][0]["key_sql"])
    hov_sql, sv_default_sql, sv_alt_sql = stage_sql

    for sql in (hov_sql, sv_default_sql, sv_alt_sql):
        assert sqlglot.parse_one(sql, read=target_dialect) is not None

    hov_duck = (
        hov_sql
        if target_dialect == "duckdb"
        else sqlglot.transpile(hov_sql, read=target_dialect, write="duckdb")[0]
    )
    sv_default_duck = (
        sv_default_sql
        if target_dialect == "duckdb"
        else sqlglot.transpile(sv_default_sql, read=target_dialect, write="duckdb")[0]
    )
    sv_alt_duck = (
        sv_alt_sql
        if target_dialect == "duckdb"
        else sqlglot.transpile(sv_alt_sql, read=target_dialect, write="duckdb")[0]
    )

    for values in states:
        connection = duckdb.connect()
        connection.execute("CREATE TABLE Items (val INTEGER)")
        if values:
            connection.executemany(
                "INSERT INTO Items VALUES (?)",
                [(item,) for item in values],
            )
        hov_got = connection.execute(f"SELECT {hov_duck} FROM Items").fetchone()[0]
        sv_def_got = connection.execute(f"SELECT {sv_default_duck} FROM Items").fetchone()[
            0
        ]
        sv_alt_got = connection.execute(f"SELECT {sv_alt_duck} FROM Items").fetchone()[0]
        assert hov_got is eval_dax_hasonevalue(values), (target_dialect, values, hov_got)
        assert sv_def_got == eval_dax_selectedvalue(values), (
            target_dialect,
            values,
            sv_def_got,
        )
        assert sv_alt_got == eval_dax_selectedvalue(values, -999), (
            target_dialect,
            values,
            sv_alt_got,
        )

    if target_dialect == "duckdb":
        connection = duckdb.connect()
        connection.execute("CREATE TABLE Items (val INTEGER)")
        connection.executemany("INSERT INTO Items VALUES (?)", [(1,), (None,)])
        naive_hov = connection.execute(
            "SELECT COUNT(DISTINCT Items.val) = 1 FROM Items"
        ).fetchone()[0]
        dax_hov = connection.execute(f"SELECT {hov_duck} FROM Items").fetchone()[0]
        assert naive_hov is True
        assert dax_hov is False


def test_dax_related_calculate_secrets_and_safety_budgets(
    dax_client: DaxBatchClient, instruction_meter: InstructionMeter
) -> None:
    """Verifies RELATED, CALCULATE, secret placeholders, VAR cycles, and exponential doubling.

    Args:
        dax_client: Persistent bloodglot batch client.
        instruction_meter: WebAssembly instruction meter.
    """
    rel_resp = dax_client.evaluate(
        "RELATED('DimProduct'[Category])", "duckdb", source_lang="powerbi_dax"
    )
    assert rel_resp["status"] == "needs_stage"
    assert rel_resp["stages"] == [
        {
            "stage_id": 0,
            "kind": "lookup_join",
            "relation": "DimProduct",
            "key_sql": "DimProduct.Category",
            "default_sql": "",
            "return_sql": "DimProduct.Category",
            "span_start": 0,
            "span_end": 31,
        }
    ]
    assert rel_resp["physical_tables"] == ["dimproduct"]
    assert rel_resp["used_columns"] == ["dimproduct.category"]

    calc_resp = dax_client.evaluate(
        "CALCULATE(SUM('Sales'[Amount]), 'Date'[Year] = 2024, 'Region'[Code] = \"US\")",
        "duckdb",
        source_lang="dax",
    )
    assert calc_resp["status"] == "needs_stage"
    assert len(calc_resp["stages"]) == 1
    assert calc_resp["stages"][0]["kind"] == "filtered_measure"
    assert calc_resp["stages"][0]["relation"] == "SUM(Sales.Amount)"
    assert "COALESCE(Date.Year, 0) = 2024" in calc_resp["stages"][0]["key_sql"]
    assert (
        "LOWER(CAST(COALESCE(Region.Code, '') AS VARCHAR)) = 'us'"
        in calc_resp["stages"][0]["key_sql"]
    )
    assert set(calc_resp["used_columns"]) == {
        "date.year",
        "region.code",
        "sales.amount",
    }

    calc_sv_resp = dax_client.evaluate(
        "CALCULATE(SELECTEDVALUE('DimProduct'[Category], \"All\"), 'Date'[Year] = 2024)",
        "duckdb",
        source_lang="dax",
    )
    assert calc_sv_resp["status"] == "needs_stage"
    assert calc_sv_resp["stages"][0]["kind"] == "filtered_measure"
    assert calc_sv_resp["stages"][0]["relation"] == "SELECTEDVALUE(DimProduct.Category)"

    lv_resp = dax_client.evaluate(
        "LOOKUPVALUE('DimProduct'[Category], 'DimProduct'[Code], 'Sales'[ProductCode], \"Unknown\")",
        "duckdb",
        source_lang="powerbi_dax",
    )
    assert lv_resp["status"] == "needs_stage"
    assert lv_resp["reason_code"] == "needs_lookup"
    assert lv_resp["stages"] == [
        {
            "stage_id": 0,
            "kind": "lookup_join",
            "relation": "DimProduct",
            "key_sql": "DimProduct.Code IS NOT DISTINCT FROM Sales.ProductCode",
            "default_sql": "'Unknown'",
            "return_sql": "DimProduct.Category",
            "span_start": 0,
            "span_end": 88,
        }
    ]
    assert lv_resp["physical_tables"] == ["dimproduct"]
    assert set(lv_resp["used_columns"]) == {
        "dimproduct.category",
        "dimproduct.code",
        "sales.productcode",
    }

    lv_mismatch = dax_client.evaluate(
        "LOOKUPVALUE('DimA'[X], 'DimB'[Y], [k])", "duckdb"
    )
    assert lv_mismatch["status"] == "failed_closed"
    assert lv_mismatch["reason_code"] == "unsupported_construct"

    lv_multi = dax_client.evaluate(
        "LOOKUPVALUE('DimA'[X], 'DimA'[Y], [k1], 'DimA'[Z], [k2])", "duckdb"
    )
    assert lv_multi["status"] == "failed_closed"
    assert lv_multi["reason_code"] == "function_unsupported"

    for invalid_col_fn in (
        "HASONEVALUE([amount])",
        "SELECTEDVALUE([amount] + 1)",
        'COMBINEVALUES([label], "a", "b")',
        "[amount] ^ 2",
    ):
        bad_resp = dax_client.evaluate(invalid_col_fn, "duckdb")
        assert bad_resp["status"] == "failed_closed", invalid_col_fn
        assert bad_resp["reason_code"] == "unsupported_construct", (
            invalid_col_fn,
            bad_resp,
        )

    secret_resp = dax_client.evaluate(
        '"key=" & [SecretToken]',
        "duckdb",
        secret_params=["SecretToken"],
    )
    assert secret_resp["status"] == "compiled"
    assert "SECRET('SecretToken')" in secret_resp["sql"]

    cycle_resp = dax_client.evaluate("VAR a = a + 1 RETURN a", "duckdb")
    assert cycle_resp["status"] == "failed_closed"
    assert cycle_resp["reason_code"] == "dependency_cycle"

    leak_resp = dax_client.evaluate("VAR a = (VAR t = 1 RETURN t) RETURN t", "duckdb")
    assert leak_resp["status"] == "failed_closed"
    assert leak_resp["reason_code"] == "name_unresolved"

    temporal_add_resp = dax_client.evaluate(
        "[started] + 1", "duckdb", column_types=ROW_COLUMNS
    )
    assert temporal_add_resp["status"] == "failed_closed"
    assert temporal_add_resp["reason_code"] == "unsupported_construct"

    temporal_sub_resp = dax_client.evaluate(
        "[ended] - [started]", "duckdb", column_types=ROW_COLUMNS
    )
    assert temporal_sub_resp["status"] == "failed_closed"
    assert temporal_sub_resp["reason_code"] == "unsupported_construct"

    lines = ["VAR a0 = [x]"]
    for idx in range(1, 30):
        lines.append(f"VAR a{idx} = a{idx - 1} & a{idx - 1}")
    lines.append("RETURN a29")
    bomb = "\n".join(lines)
    metered = instruction_meter.compile_within_budget("dax", bomb)
    assert metered["reason_code"] == "limit_output_nodes"

    bomb_resp = dax_client.evaluate(bomb, "duckdb")
    assert bomb_resp["status"] == "failed_closed"
    assert bomb_resp["reason_code"] == "limit_output_nodes"

    for unsupported in (
        "IFERROR([amount], 0)",
        'FORMAT([amount], "0.0")',
        "UNION('Sales', 'Sales')",
        'DATATABLE("x", INTEGER, {{1}})',
        "GENERATESERIES(1, 10)",
        "CONTAINSSTRING([label], [label])",
        'CONTAINSSTRING([label], "50%*")',
        "PATHITEM([label], [amount])",
        "EDATE([started], [divisor])",
        "EDATE([started], 1.5)",
    ):
        resp = dax_client.evaluate(unsupported, "duckdb")
        assert resp["status"] == "failed_closed", unsupported
        assert resp["reason_code"] == "function_unsupported", (unsupported, resp)

    evaluate_query = dax_client.evaluate("EVALUATE 'Sales'", "duckdb")
    assert evaluate_query["status"] == "failed_closed"
    assert evaluate_query["reason_code"] == "name_unresolved"

    validation_failures = (
        ("DATEADD('Date'[Date], -1)", "arity_invalid"),
        ("DATEADD('Date'[Date], -1, HOUR)", "invalid_request"),
        ("DATEADD([amount], -1, YEAR)", "unsupported_construct"),
        ("PARALLELPERIOD('Date'[Date], -1)", "arity_invalid"),
        ("PARALLELPERIOD('Date'[Date], -1, DAY)", "invalid_request"),
        ("PARALLELPERIOD([amount], -1, MONTH)", "unsupported_construct"),
        ("DATESINPERIOD('Date'[Date], TODAY(), -1, HOUR)", "invalid_request"),
        ("USERELATIONSHIP('Sales'[ShipDate])", "arity_invalid"),
        ("USERELATIONSHIP([amount], 'Date'[Date])", "unsupported_construct"),
        ("CROSSFILTER('Sales'[Id], 'Dim'[Id], BADDIR)", "invalid_request"),
        ("ALLEXCEPT('Sales')", "arity_invalid"),
        ("ALLEXCEPT('Sales'[Region], 'Sales'[Year])", "unsupported_construct"),
        ("ALLEXCEPT('Sales', 'Date'[Year])", "unsupported_construct"),
        ("CONVERT([amount], VARIANT)", "type_unsupported"),
        ("CONVERT([amount], 123)", "parse_unexpected_token"),
        ("CONVERT([amount], INTEGER", "parse_unexpected_token"),
        ("DATEADD('Date'[Date], -1, YEAR", "parse_unexpected_token"),
        ("DATESINPERIOD('Date'[Date], TODAY(), -1, MONTH", "parse_unexpected_token"),
        ("CROSSFILTER('Sales'[Id], 'Dim'[Id], BOTH", "parse_unexpected_token"),
        ('TOTALQTD([amount], \'Date\'[Date], "6/30")', "unsupported_construct"),
        ('TOTALMTD([amount], \'Date\'[Date], "6/30")', "unsupported_construct"),
        (
            'TOTALQTD([amount], \'Date\'[Date], \'Region\'[Code] = "US", "6/30")',
            "arity_invalid",
        ),
        (
            'TOTALMTD([amount], \'Date\'[Date], \'Region\'[Code] = "US", "6/30")',
            "arity_invalid",
        ),
        ("ISINSCOPE('Dim')", "unsupported_construct"),
        ("CALCULATETABLE()", "arity_invalid"),
        ("COUNTROWS()", "arity_invalid"),
        ("COUNTROWS('Sales', 'Date')", "arity_invalid"),
        ("COUNTROWS('Sales'[Amount])", "unsupported_construct"),
        ("SUMX('Sales')", "arity_invalid"),
        ("FILTER('Sales')", "arity_invalid"),
        ('ADDCOLUMNS(\'Sales\', "Col")', "arity_invalid"),
        ("ADDCOLUMNS('Sales', 123, [Amount])", "unsupported_construct"),
        ('SELECTCOLUMNS(\'Sales\', "Col", [Amount], "Orphan")', "arity_invalid"),
        ("SUMMARIZE('Sales')", "arity_invalid"),
        ("SUMMARIZE('Sales', [Unqualified])", "unsupported_construct"),
        ("TOPN(5)", "arity_invalid"),
        ("TOPN(5, 'Sales', [Amount], BADDIR)", "invalid_request"),
        ("RANKX('Sales', [Amount], , BADDIR)", "invalid_request"),
        ("RANKX('Sales', [Amount], , DESC, BADTIES)", "invalid_request"),
        ("SELECTEDMEASURE(1)", "arity_invalid"),
        ("ISSELECTEDMEASURE()", "arity_invalid"),
        ("ISSELECTEDMEASURE('Sales'[Amount])", "unsupported_construct"),
        ("USERCULTURE(1)", "arity_invalid"),
        ("PATHLENGTH()", "arity_invalid"),
        ("PATHITEM([label], 1, BADTYPE)", "invalid_request"),
        ("PATHITEM([label], 1, 2)", "invalid_request"),
        ("[label] IN 123", "parse_unexpected_token"),
        ("[label] IN 'Sales'[Col]", "unsupported_construct"),
    )
    for invalid_expr, expected_code in validation_failures:
        resp = dax_client.evaluate(invalid_expr, "duckdb")
        assert resp["status"] == "failed_closed", (invalid_expr, resp)
        assert resp["reason_code"] == expected_code, (invalid_expr, resp)


@pytest.mark.parametrize("target_dialect", ALL_TIER1_TARGETS)
def test_dax_filter_context_and_time_intelligence_staging_across_all_seven_targets(
    dax_client: DaxBatchClient,
    target_dialect: str,
) -> None:
    """Verifies DAX time-intelligence, filter-modifier, and scope staging across all 7 Tier 1 targets.

    Args:
        dax_client: Persistent bloodglot batch client.
        target_dialect: Target SQL dialect name.
    """
    import sqlglot

    combined_resp = dax_client.evaluate(
        "CALCULATE([Sales], ALLEXCEPT('Sales', 'Sales'[Region]), DATEADD('Date'[Date], -1, YEAR), 'Date'[Year] = 2024)",
        target_dialect,
    )
    assert combined_resp["status"] == "needs_stage", (target_dialect, combined_resp)
    assert combined_resp["reason_code"] == "needs_lookup"
    assert len(combined_resp["stages"]) == 3
    assert all(stage["kind"] == "filtered_measure" for stage in combined_resp["stages"])
    assert set(combined_resp["used_columns"]) == {
        "date.date",
        "date.year",
        "sales",
        "sales.region",
    }
    assert sqlglot.parse_one(combined_resp["sql"], read=target_dialect) is not None

    scope_resp = dax_client.evaluate(
        "IF(ISINSCOPE('Dim'[Category]), [MeasureA], [MeasureB])",
        target_dialect,
    )
    assert scope_resp["status"] == "needs_stage", (target_dialect, scope_resp)
    assert scope_resp["reason_code"] == "needs_lookup"
    assert len(scope_resp["stages"]) == 1
    assert scope_resp["stages"][0]["kind"] == "filtered_measure"
    assert scope_resp["stages"][0]["relation"] == "ISINSCOPE(Dim.Category)"
    assert set(scope_resp["used_columns"]) == {
        "dim.category",
        "measurea",
        "measureb",
    }
    assert sqlglot.parse_one(scope_resp["sql"], read=target_dialect) is not None

    staged_cases = (
        "DATEADD('Date'[Date], -1, QUARTER)",
        "SAMEPERIODLASTYEAR('Date'[Date])",
        "PREVIOUSDAY('Date'[Date])",
        "PREVIOUSMONTH('Date'[Date])",
        "PREVIOUSQUARTER('Date'[Date])",
        'PREVIOUSYEAR(\'Date\'[Date], "6/30")',
        "NEXTDAY('Date'[Date])",
        "NEXTMONTH('Date'[Date])",
        "NEXTQUARTER('Date'[Date])",
        "NEXTYEAR('Date'[Date])",
        "DATESYTD('Date'[Date])",
        "DATESQTD('Date'[Date])",
        "DATESMTD('Date'[Date])",
        "DATESBETWEEN('Date'[Date], MIN('Date'[Date]), MAX('Date'[Date]))",
        "DATESINPERIOD('Date'[Date], MAX('Date'[Date]), -12, MONTH)",
        "TOTALYTD(SUM('Sales'[Amount]), 'Date'[Date])",
        "TOTALQTD(SUM('Sales'[Amount]), 'Date'[Date])",
        "TOTALMTD(SUM('Sales'[Amount]), 'Date'[Date])",
        "ALL()",
        "ALL('Date'[Year])",
        "ALLEXCEPT('Sales', 'Sales'[Region])",
        "ALLSELECTED('Calendar')",
        "ALLNOBLANKROW('Date'[Year])",
        "REMOVEFILTERS('Sales')",
        'KEEPFILTERS(\'Region\'[Code] = "US")',
        "USERELATIONSHIP('Sales'[ShipDate], 'Date'[Date])",
        "CROSSFILTER('Sales'[ProductId], 'Product'[Id], BOTH)",
        "ISFILTERED('Date')",
        "ISCROSSFILTERED('Date')",
    )
    for staged_expr in staged_cases:
        resp = dax_client.evaluate(staged_expr, target_dialect)
        assert resp["status"] == "needs_stage", (target_dialect, staged_expr, resp)
        assert resp["reason_code"] == "needs_lookup"
        assert len(resp["stages"]) >= 1
        assert sqlglot.parse_one(resp["sql"], read=target_dialect) is not None


@pytest.mark.parametrize("target_dialect", ALL_TIER1_TARGETS)
def test_dax_iterators_table_staging_and_calc_groups_across_all_seven_targets(
    dax_client: DaxBatchClient,
    target_dialect: str,
) -> None:
    """Verifies DAX table expressions, iterators, row-context scoping, IN, and calc-group staging across all 7 Tier 1 targets.

    Args:
        dax_client: Persistent bloodglot batch client.
        target_dialect: Target SQL dialect name.
    """
    import sqlglot

    row_ctx_resp = dax_client.evaluate(
        "VAR factor = 2 RETURN SUMX(FILTER('Sales', [Qty] > 0), [Qty] * [Price] * factor)",
        target_dialect,
        column_types={"Sales.Qty": "BIGINT", "Sales.Price": "DOUBLE"},
    )
    assert row_ctx_resp["status"] == "needs_stage", (target_dialect, row_ctx_resp)
    assert [stage["relation"] for stage in row_ctx_resp["stages"]] == [
        "FILTER(Sales)",
        "SUMX(FILTER(Sales))",
    ]
    assert set(row_ctx_resp["used_columns"]) == {"sales.price", "sales.qty"}
    assert sqlglot.parse_one(row_ctx_resp["sql"], read=target_dialect) is not None

    measure_resp = dax_client.evaluate(
        "RANKX(ALL('Product'[Name]), [Total Sales], , DESC, Dense)",
        target_dialect,
        column_types={"Product.Name": "VARCHAR"},
    )
    assert measure_resp["status"] == "needs_stage", (target_dialect, measure_resp)
    assert set(measure_resp["used_columns"]) == {"product.name", "total sales"}

    staged_cases = (
        "COUNTROWS('Sales')",
        "COUNTROWS(FILTER('Sales', [Qty] > 0))",
        "SUMX('Sales', 'Sales'[Qty] * 'Sales'[Price])",
        "AVERAGEX('Sales', [Amount])",
        "MINX('Sales', [Amount])",
        "MAXX('Sales', [Amount])",
        "COUNTX('Sales', [Id])",
        "COUNTAX('Sales', [Notes])",
        "MINX({ MIN('A'[Date]), MIN('B'[Date]) }, [Value])",
        'CONCATENATEX(\'Product\', [Name], ", ", [SortOrder], ASC)',
        "RANKX(ALL('Product'[Name]), [Total Sales], , DESC, Dense)",
        "VALUES('Date'[Year])",
        "DISTINCT(SELECTCOLUMNS('Sales', \"Region\", [Region]))",
        "CALCULATETABLE('Sales', 'Date'[Year] = 2024, REMOVEFILTERS('Region'))",
        'ADDCOLUMNS(\'Sales\', "Margin", [Revenue] - [Cost])',
        'SELECTCOLUMNS(\'Sales\', "Region", [Region], "Net", [Amount])',
        'SUMMARIZE(\'Sales\', \'Sales\'[Region], "Total", SUM(\'Sales\'[Amount]))',
        "TOPN(5, 'Sales', [Amount], DESC)",
        "VAR Active = FILTER('Sales', [Qty] > 0) RETURN COUNTROWS(Active) + SUMX(Active, [Amount])",
        '"Export" IN VALUES(\'Flow\'[Direction])',
        "VAR Years = VALUES('Date'[Year]) RETURN IF('Date'[Year] IN Years, 1, 0)",
        "PARALLELPERIOD('Date'[Date], -1, YEAR)",
        "FIRSTDATE('Date'[Date])",
        "LASTDATE('Date'[Date])",
        "STARTOFMONTH('Date'[Date])",
        "STARTOFQUARTER('Date'[Date])",
        'STARTOFYEAR(\'Date\'[Date], "6/30")',
        "ENDOFMONTH('Date'[Date])",
        "ENDOFQUARTER('Date'[Date])",
        'ENDOFYEAR(\'Date\'[Date], "12/31")',
        "CALCULATE(SELECTEDMEASURE(), DATESYTD('Date'[Date]))",
        "IF(ISSELECTEDMEASURE([Total Sales], [Margin]), 1, 0)",
        "USERCULTURE()",
        "USERNAME()",
        "USERPRINCIPALNAME()",
        "CUSTOMDATA()",
    )
    for staged_expr in staged_cases:
        resp = dax_client.evaluate(staged_expr, target_dialect)
        assert resp["status"] == "needs_stage", (target_dialect, staged_expr, resp)
        assert resp["reason_code"] == "needs_lookup"
        assert len(resp["stages"]) >= 1
        assert sqlglot.parse_one(resp["sql"], read=target_dialect) is not None


def test_dax_full_real_corpus_sweep_and_ratchet(
    dax_client: DaxBatchClient, instruction_meter: InstructionMeter
) -> None:
    """Sweeps all 441 .dax files and all extracted DAX records with sqlglot and budget checks.

    Args:
        dax_client: Persistent bloodglot batch client.
        instruction_meter: WebAssembly instruction meter.
    """
    import json

    import sqlglot

    dax_files = sorted(DAX_CORPUS_ROOT.rglob("*.dax"))
    assert len(dax_files) == 441

    file_compiled = 0
    file_needs_stage = 0
    for path in dax_files:
        text = path.read_text(encoding="utf-8")
        metered = instruction_meter.compile_within_budget("dax", text)
        response = dax_client.evaluate(text, "duckdb")
        assert response["status"] == metered["status"], path.name
        assert response["status"] in {"compiled", "needs_stage", "failed_closed"}
        if response["status"] == "compiled":
            file_compiled += 1
            assert sqlglot.parse_one(response["sql"], read="duckdb") is not None
        elif response["status"] == "needs_stage":
            file_needs_stage += 1
            assert len(response["stages"]) >= 1
            assert sqlglot.parse_one(response["sql"], read="duckdb") is not None
        else:
            assert response["reason_code"] != ""

    assert file_compiled >= 77, f"dax file compiled ratchet dropped to {file_compiled}"
    assert file_needs_stage >= 90, (
        f"dax file needs_stage ratchet dropped to {file_needs_stage}"
    )

    extracted_dax = [
        record
        for record in (
            json.loads(line)
            for line in EXTRACTED_PATH.read_text(encoding="utf-8").splitlines()
            if line.strip()
        )
        if record["language"] == "dax"
    ]
    assert len(extracted_dax) == 5502

    rec_compiled = 0
    rec_needs_stage = 0
    for record in extracted_dax:
        text = record["expression"]
        metered = instruction_meter.compile_within_budget("dax", text)
        response = dax_client.evaluate(text, "duckdb")
        assert response["status"] == metered["status"], record["object_name"]
        assert response["status"] in {"compiled", "needs_stage", "failed_closed"}
        if response["status"] == "compiled":
            rec_compiled += 1
        elif response["status"] == "needs_stage":
            rec_needs_stage += 1
        else:
            assert response["reason_code"] != ""
            continue

        for dialect in TARGET_DIALECTS:
            target_resp = (
                response
                if dialect == "duckdb"
                else dax_client.evaluate(text, dialect, source_lang="powerbi_dax")
            )
            assert target_resp["status"] == response["status"]
            assert sqlglot.parse_one(target_resp["sql"], read=dialect) is not None

    assert rec_compiled >= 2440, (
        f"extracted DAX compiled ratchet dropped to {rec_compiled}"
    )
    assert rec_needs_stage >= 2336, (
        f"extracted DAX needs_stage ratchet dropped to {rec_needs_stage}"
    )
