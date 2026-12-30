"""Independent SSIS expression reference judges with live DuckDB execution and real .dtsx sweeps."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict

import pytest

if TYPE_CHECKING:
    from instruction_meter import InstructionMeter

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
DTSX_ROOT = REPO_ROOT / "corpus" / "etl" / "ssis_dtsx"
EXTRACTED_PATH = REPO_ROOT / "corpus" / "extracted" / "ssis_expressions.jsonl"
TARGET_DIALECTS = ("duckdb", "databricks", "spark", "snowflake")

ROW_COLUMNS = {
    "quantity": "INTEGER",
    "code": "VARCHAR",
    "fallback": "VARCHAR",
    "started": "TIMESTAMP",
    "ended": "TIMESTAMP",
    "amount": "DECIMAL(10, 2)",
}
Row = tuple[
    int | None,
    str | None,
    str | None,
    datetime | None,
    datetime | None,
    Decimal | None,
]
ROWS: list[Row] = [
    (
        5,
        "abcdefgh",
        "x",
        datetime.fromisoformat("2020-12-31T23:59:30.900000"),
        datetime.fromisoformat("2021-01-01"),
        Decimal("3.7"),
    ),
    (
        0,
        "New York, NY, NY",
        None,
        datetime.fromisoformat("2021-01-31"),
        datetime.fromisoformat("2021-02-01T01:00:00"),
        Decimal("-3.7"),
    ),
    (
        -7,
        "",
        "fallback",
        datetime.fromisoformat("2024-02-29"),
        datetime.fromisoformat("2024-02-29T23:59:00"),
        Decimal("2.5"),
    ),
    (None, None, "NY", None, datetime.fromisoformat("2024-01-01"), Decimal("-2.5")),
    (
        3,
        "  pad  ",
        "",
        datetime.fromisoformat("2024-05-01"),
        datetime.fromisoformat("2023-03-31"),
        None,
    ),
    (None, "N", None, datetime.fromisoformat("2024-05-01"), None, Decimal("0.0")),
]


class DiagnosticItem(TypedDict):
    """Structured diagnostic entry emitted by bloodglot."""

    code: str
    span_start: int
    span_end: int
    message: str


class EvalResponse(TypedDict):
    """Subset of the batch-eval JSON response read by these judges."""

    id: str
    status: str
    sql: str
    fingerprint_sha256: str
    used_columns: list[str]
    diagnostics: list[DiagnosticItem]
    reason_code: str


class SsisBatchClient:
    """Persistent subprocess client that sends SSIS expressions to batch-eval."""

    def __init__(self, binary_path: Path) -> None:
        """Starts a persistent bloodglot batch-eval subprocess.

        Args:
            binary_path: Path to the compiled bloodglot CLI executable.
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
        self, text: str, target_dialect: str = "duckdb", **options: object
    ) -> EvalResponse:
        """Compiles one SSIS expression.

        Args:
            text: SSIS expression source.
            target_dialect: Target SQL dialect name.
            **options: Extra request fields such as column_types or secret_params.
        """
        import json

        assert self._process.stdin is not None
        assert self._process.stdout is not None

        payload: dict[str, object] = {
            "id": "ssis",
            "mode": "expr",
            "source_lang": "ssis",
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
        self, text: str, target_dialect: str = "duckdb", **options: object
    ) -> str:
        """Compiles one SSIS expression and requires a compiled status.

        Args:
            text: SSIS expression source.
            target_dialect: Target SQL dialect name.
            **options: Extra request fields such as column_types or secret_params.
        """
        response = self.evaluate(text, target_dialect, **options)
        assert response["status"] == "compiled", f"{text} -> {response}"
        return response["sql"]

    def close(self) -> None:
        """Closes stdin and waits for clean subprocess termination."""
        if self._process.stdin is not None:
            self._process.stdin.close()
        self._process.wait(timeout=5)


def eval_ssis_ternary(
    condition: bool | None, true_value: object, false_value: object
) -> object:
    """Evaluates the SSIS conditional operator, where a NULL condition yields NULL.

    Args:
        condition: Boolean condition or None.
        true_value: Result for a true condition.
        false_value: Result for a false condition.
    """
    if condition is None:
        return None
    return true_value if condition else false_value


def eval_ssis_wstr_cast(value: str | int | None, max_length: int) -> str | None:
    """Evaluates (DT_WSTR, n), which truncates to n characters.

    Args:
        value: Text or integer operand, or None.
        max_length: Character limit of the cast.
    """
    if value is None:
        return None
    return str(value)[:max_length]


def eval_ssis_findstring(
    text: str | None, search: str | None, occurrence: int
) -> int | None:
    """Evaluates FINDSTRING as the one-based position of the nth match, or 0.

    Args:
        text: Text to search, or None.
        search: Text to find, or None.
        occurrence: One-based match number.
    """
    if text is None or search is None:
        return None
    position = -1
    for _ in range(occurrence):
        position = text.find(search, position + 1)
        if position < 0:
            return 0
    return position + 1


def eval_ssis_integer_cast(value: Decimal | None) -> int | None:
    """Evaluates a cast to an integer DT type, which drops the fraction toward zero.

    Args:
        value: Numeric operand or None.
    """
    from decimal import ROUND_DOWN

    if value is None:
        return None
    return int(value.to_integral_value(rounding=ROUND_DOWN))


def eval_ssis_replacenull(value: object, replacement: object) -> object:
    """Evaluates REPLACENULL.

    Args:
        value: Value returned when it is not None.
        replacement: Value returned otherwise.
    """
    return replacement if value is None else value


def eval_ssis_month_boundaries(
    start: datetime | None, end: datetime | None
) -> int | None:
    """Evaluates DATEDIFF("mm", start, end) as calendar month boundaries crossed.

    Args:
        start: Start timestamp or None.
        end: End timestamp or None.
    """
    if start is None or end is None:
        return None
    return (end.year - start.year) * 12 + end.month - start.month


def eval_elapsed_months(start: datetime, end: datetime) -> int:
    """Evaluates the whole elapsed months that Databricks and Spark DATEDIFF count.

    Args:
        start: Start timestamp.
        end: End timestamp.
    """
    if end < start:
        return -eval_elapsed_months(end, start)
    months = (end.year - start.year) * 12 + end.month - start.month
    start_rest = (start.day, start.time())
    return months - 1 if (end.day, end.time()) < start_rest else months


def compare_greater(value: int | None, bound: int) -> bool | None:
    """Evaluates value > bound under three-valued logic.

    Args:
        value: Left operand or None.
        bound: Right operand.
    """
    return None if value is None else value > bound


def truncate_divide(value: int | None, divisor: int) -> int | None:
    """Evaluates SSIS integer division, which truncates toward zero.

    Args:
        value: Dividend or None.
        divisor: Nonzero divisor.
    """
    if value is None:
        return None
    quotient = abs(value) // abs(divisor)
    return quotient if (value < 0) == (divisor < 0) else -quotient


def run_over_rows(sql: str, dialect: str = "duckdb") -> list[object]:
    """Executes one lowered expression over ROWS in DuckDB and returns values in row order.

    Args:
        sql: Lowered SQL expression.
        dialect: Dialect of the SQL text, translated by sqlglot when it is not DuckDB.
    """
    import duckdb
    import sqlglot

    duckdb_sql = (
        sql
        if dialect == "duckdb"
        else sqlglot.transpile(sql, read=dialect, write="duckdb")[0]
    )
    columns = ", ".join(f"{name} {kind}" for name, kind in ROW_COLUMNS.items())
    connection = duckdb.connect()
    connection.execute(f"CREATE TABLE source_rows (row_id INTEGER, {columns})")
    connection.executemany(
        "INSERT INTO source_rows VALUES (?, ?, ?, ?, ?, ?, ?)",
        [(index, *row) for index, row in enumerate(ROWS)],
    )
    result = connection.execute(f"SELECT {duckdb_sql} FROM source_rows ORDER BY row_id")
    return [value for (value,) in result.fetchall()]


def extract_dtsx_expressions(path: Path) -> list[str]:
    """Reads every property, variable, constraint, and derived column expression in a package.

    Args:
        path: Path to a .dtsx package file.
    """
    from xml.etree import ElementTree as ET

    expressions: list[str] = []
    for element in ET.parse(path).getroot().iter():
        tag = element.tag.rpartition("}")[2]
        attributes = {
            name.rpartition("}")[2]: value for name, value in element.attrib.items()
        }
        if tag == "PropertyExpression" or (
            tag == "Property"
            and attributes.get("Name", "").endswith("Expression")
            and attributes.get("Name") != "EvaluateAsExpression"
        ):
            expressions.append((element.text or "").strip())
        if tag == "property" and attributes.get("name") in {
            "Expression",
            "FriendlyExpression",
        }:
            expressions.append((element.text or "").strip())
        for attr_name, attr_value in attributes.items():
            if attr_name.endswith("Expression") and attr_name != "EvaluateAsExpression":
                expressions.append(attr_value.strip())
    return [text for text in expressions if text]


@pytest.fixture(scope="module")
def ssis_client() -> Iterator[SsisBatchClient]:
    """Builds the bloodglot CLI if missing and yields a persistent client."""
    import subprocess

    if not BINARY_PATH.exists():
        subprocess.run(["just", "cli"], cwd=REPO_ROOT, check=True)

    client = SsisBatchClient(BINARY_PATH)
    yield client
    client.close()


ROW_CASES: list[tuple[str, Callable[[Row], object]]] = [
    (
        'quantity > 0 ? "in" : "out"',
        lambda row: eval_ssis_ternary(compare_greater(row[0], 0), "in", "out"),
    ),
    (
        'quantity > 0 ? "high" : quantity > -5 ? "mid" : "low"',
        lambda row: eval_ssis_ternary(
            compare_greater(row[0], 0),
            "high",
            eval_ssis_ternary(compare_greater(row[0], -5), "mid", "low"),
        ),
    ),
    (
        'ISNULL(code) ? "N/A" : TRIM(code)',
        lambda row: "N/A" if row[1] is None else row[1].strip(" "),
    ),
    ("(DT_WSTR, 4)code", lambda row: eval_ssis_wstr_cast(row[1], 4)),
    ("(DT_STR, 1, 1252)quantity", lambda row: eval_ssis_wstr_cast(row[0], 1)),
    ("(DT_WSTR, 0)code", lambda row: eval_ssis_wstr_cast(row[1], 0)),
    ('FINDSTRING(code, "NY", 1)', lambda row: eval_ssis_findstring(row[1], "NY", 1)),
    ("REPLACENULL(code, fallback)", lambda row: eval_ssis_replacenull(row[1], row[2])),
    (
        'REPLACENULL(code, "") + "|" + REPLACENULL(fallback, "-")',
        lambda row: (
            f"{eval_ssis_replacenull(row[1], '')}|{eval_ssis_replacenull(row[2], '-')}"
        ),
    ),
    (
        'code + fallback + "."',
        lambda row: None if row[1] is None or row[2] is None else f"{row[1]}{row[2]}.",
    ),
    ("quantity / 2", lambda row: truncate_divide(row[0], 2)),
    (
        'DATEDIFF("mm", started, ended)',
        lambda row: eval_ssis_month_boundaries(row[3], row[4]),
    ),
    (
        'YEAR(started) * 100 + DATEPART("Month", started)',
        lambda row: None if row[3] is None else row[3].year * 100 + row[3].month,
    ),
    (
        "ISNULL(code) == ISNULL(fallback)",
        lambda row: (row[1] is None) == (row[2] is None),
    ),
    (
        'DATEPART("ss", started)',
        lambda row: None if row[3] is None else row[3].second,
    ),
    ("(DT_I4)amount", lambda row: eval_ssis_integer_cast(row[5])),
    ("(DT_I8)(DT_R8)amount", lambda row: eval_ssis_integer_cast(row[5])),
    (
        "(DT_I2)(amount * 3)",
        lambda row: eval_ssis_integer_cast(None if row[5] is None else row[5] * 3),
    ),
]


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
@pytest.mark.parametrize(("text", "reference"), ROW_CASES)
def test_ssis_execution_matches_reference(
    ssis_client: SsisBatchClient,
    text: str,
    reference: Callable[[Row], object],
    target_dialect: str,
) -> None:
    """Compares lowered SQL row for row with the reference evaluators.

    Args:
        ssis_client: Persistent bloodglot client.
        text: SSIS expression source.
        reference: Reference evaluator over one input row.
        target_dialect: Target SQL dialect name.
    """
    sql = ssis_client.compile_sql(text, target_dialect, column_types=ROW_COLUMNS)
    assert run_over_rows(sql, target_dialect) == [reference(row) for row in ROWS]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ('FINDSTRING("New York, NY, NY", "NY", 1)', 11),
        ('SUBSTRING("elephant",4,2)', "ph"),
        ('SUBSTRING ("elephant",4,50)', "phant"),
        ('SUBSTRING ("Redmond",4,0)', ""),
        ('LEN("Ball Bearing")', 12),
        ('TRIM(" New York ")', "New York"),
        ("42 % 13", 3),
        ("25 / 5", 5),
        ("POWER(4,3)", 64.0),
        ("SQUARE(12)", 144.0),
        ("CEILING(-124.27)", -124),
        ("ROUND(137.1575,3)", 137.158),
        ("(DT_STR,1,1252)5", "5"),
        ('(DT_WSTR,3)"Cat"', "Cat"),
        ('DATEPART("Hh", (DT_DATE) "2020-09-02 19:24" )', 19),
        (
            'DATEDIFF("dd", (DT_DBTIMESTAMP)"2003-08-01", (DT_DBTIMESTAMP)"2003-08-08")',
            7,
        ),
        ('(DT_BOOL)"True"', True),
        ("NULL(DT_STR,10,1252)", None),
        ("-7 / 2", -3),
        ('"tab\\t\\"quoted\\" c:\\\\dir"', 'tab\t"quoted" c:\\dir'),
    ],
)
def test_ssis_documented_examples(
    ssis_client: SsisBatchClient, text: str, expected: object
) -> None:
    """Checks constant examples from the Microsoft SSIS expression reference in DuckDB.

    Args:
        ssis_client: Persistent bloodglot client.
        text: SSIS expression source.
        expected: Documented or derived result.
    """
    import duckdb

    row = duckdb.execute(f"SELECT {ssis_client.compile_sql(text)}").fetchone()
    assert row is not None
    if isinstance(expected, float):
        assert float(row[0]) == pytest.approx(expected)
    else:
        assert row[0] == expected


def test_ssis_targets_parse_in_sqlglot(ssis_client: SsisBatchClient) -> None:
    """Verifies that sqlglot accepts the lowered SQL on every target dialect.

    Args:
        ssis_client: Persistent bloodglot client.
    """
    import sqlglot
    from sqlglot import exp

    texts = [
        *(text for text, _ in ROW_CASES),
        '[Customer Name] == "x" && !ISNULL([Source A].[Order]) || code != "y"',
        'RIGHT("0" + (DT_STR,2,1252)MONTH(GETDATE()),2)',
        'DATEADD("hh", -1, GETDATE())',
        "(DT_NUMERIC, 18, 2)code * (DT_CY)1.5 - (DT_DECIMAL, 4)quantity",
        'REPLACE(UPPER(LTRIM(code)), "\\\\", "/")',
        "SQUARE(quantity) + POWER(quantity, 3)",
        "(DT_DBDATE)GETDATE() == (DT_DBDATE)started",
    ]
    for text in texts:
        for target_dialect in TARGET_DIALECTS:
            sql = ssis_client.compile_sql(
                text, target_dialect, column_types=ROW_COLUMNS
            )
            tree = sqlglot.parse_one(sql, read=target_dialect)
            assert not isinstance(tree, exp.Command), f"{target_dialect}: {sql}"


def test_naive_lowerings_fail_the_reference(ssis_client: SsisBatchClient) -> None:
    """Proves that the judges reject naive lowerings of SSIS semantics.

    Args:
        ssis_client: Persistent bloodglot client.
    """
    ternary = [
        eval_ssis_ternary(compare_greater(row[0], 0), "in", "out") for row in ROWS
    ]
    truncated = [eval_ssis_wstr_cast(row[1], 4) for row in ROWS]
    divided = [truncate_divide(row[0], 2) for row in ROWS]
    integers = [eval_ssis_integer_cast(row[5]) for row in ROWS]
    assert None in ternary

    assert run_over_rows("CASE WHEN quantity > 0 THEN 'in' ELSE 'out' END") != ternary
    assert run_over_rows("CAST(code AS VARCHAR)") != truncated
    assert run_over_rows("CAST(code AS VARCHAR(4))") != truncated
    assert run_over_rows("quantity / 2") != divided
    assert run_over_rows("CAST(amount AS INTEGER)") != integers
    assert run_over_rows("CAST(FLOOR(amount) AS INTEGER)") != integers

    lowered = ssis_client.compile_sql('quantity > 0 ? "in" : "out"')
    assert run_over_rows(lowered) == ternary


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
@pytest.mark.parametrize("literal", ["3.7", "-3.7", "2.5", "-2.5", "3.7E0", "-2.5E0"])
def test_integer_casts_truncate_toward_zero(
    ssis_client: SsisBatchClient, literal: str, target_dialect: str
) -> None:
    """Checks fractional literals against every integer DT type that can hold the result.

    Args:
        ssis_client: Persistent bloodglot client.
        literal: SSIS numeric literal.
        target_dialect: Target SQL dialect name.
    """
    type_names = ["DT_I1", "DT_I2", "DT_I4", "DT_I8"]
    if not literal.startswith("-"):
        type_names += ["DT_UI1", "DT_UI2", "DT_UI4"]

    expected = eval_ssis_integer_cast(Decimal(literal))
    for type_name in type_names:
        sql = ssis_client.compile_sql(f"({type_name}){literal}", target_dialect)
        assert run_over_rows(sql, target_dialect) == [expected] * len(ROWS)


@pytest.mark.parametrize("target_dialect", ["databricks", "spark"])
def test_datepart_second_is_an_integer_on_spark_engines(
    ssis_client: SsisBatchClient, target_dialect: str
) -> None:
    """Checks that seconds drop the fraction that Databricks and Spark EXTRACT returns.

    Args:
        ssis_client: Persistent bloodglot client.
        target_dialect: Target SQL dialect name.
    """
    for part in ("ss", "s", "Second"):
        sql = ssis_client.compile_sql(f'DATEPART("{part}", started)', target_dialect)
        assert sql == "CAST(FLOOR(EXTRACT(SECOND FROM started)) AS INT)"


def test_datediff_truncation_aligns_elapsed_and_boundary_counts(
    ssis_client: SsisBatchClient,
) -> None:
    """Proves that DATEDIFF needs DATE_TRUNC on targets that count whole elapsed units.

    Args:
        ssis_client: Persistent bloodglot client.
    """
    pairs = [(row[3], row[4]) for row in ROWS if row[3] and row[4]]
    expected = [eval_ssis_month_boundaries(start, end) for start, end in pairs]

    def month_start(value: datetime) -> datetime:
        """Truncates a timestamp to the first instant of its month.

        Args:
            value: Timestamp to truncate.
        """
        return value.replace(day=1, hour=0, minute=0, second=0, microsecond=0)

    aligned = [
        eval_elapsed_months(month_start(start), month_start(end))
        for start, end in pairs
    ]
    assert aligned == expected
    assert [eval_elapsed_months(start, end) for start, end in pairs] != expected

    for target_dialect in ("databricks", "spark"):
        sql = ssis_client.compile_sql('DATEDIFF("mm", started, ended)', target_dialect)
        assert sql.count("DATE_TRUNC('month', ") == 2


def test_dtsx_corpus_expressions_compile_and_execute(
    ssis_client: SsisBatchClient,
) -> None:
    """Compiles every expression in the .dtsx packages and the extracted JSON Lines file.

    Args:
        ssis_client: Persistent bloodglot client.
    """
    import json

    import duckdb
    import sqlglot

    package_paths = sorted(DTSX_ROOT.rglob("*.dtsx"))
    assert len(package_paths) == 112
    extracted_expressions = {
        json.loads(line)["expression"]
        for line in EXTRACTED_PATH.read_text(encoding="utf-8").split("\n")
        if line
    }
    assert len(extracted_expressions) == 111
    package_expressions = {
        text for path in package_paths for text in extract_dtsx_expressions(path)
    }
    assert extracted_expressions <= package_expressions
    expressions = sorted(package_expressions)

    compiled_by_target: dict[str, int] = {target: 0 for target in TARGET_DIALECTS}
    for text in expressions:
        for target_dialect in TARGET_DIALECTS:
            response = ssis_client.evaluate(text, target_dialect)
            assert response["status"] in {"compiled", "failed_closed"}
            if response["status"] == "compiled":
                compiled_by_target[target_dialect] += 1
                assert (
                    sqlglot.parse_one(response["sql"], read=target_dialect) is not None
                )
            else:
                assert response["reason_code"] != ""

    for target_dialect in TARGET_DIALECTS:
        minimum = 104 if target_dialect in {"databricks", "spark"} else 105
        assert compiled_by_target[target_dialect] >= minimum, (
            target_dialect,
            compiled_by_target[target_dialect],
        )

    path_expression = next(text for text in expressions if "CSV_FILENAME" in text)
    path_sql = ssis_client.compile_sql(path_expression).replace(":User_", "$User_")
    row = duckdb.execute(
        f"SELECT {path_sql}",
        {"User_CSV_DIRECTORY": "C:\\data", "User_CSV_FILENAME": "in.csv"},
    ).fetchone()
    assert row == ("C:\\data\\in.csv",)


def test_findstring_uses_the_native_position_function(
    ssis_client: SsisBatchClient,
) -> None:
    """Checks the position function and argument order that each target needs.

    Args:
        ssis_client: Persistent bloodglot client.
    """
    text = 'FINDSTRING([Code], "NY", 1)'
    expected = {
        "databricks": "INSTR(Code, 'NY')",
        "db2": "LOCATE('NY', Code)",
        "duckdb": "STRPOS(CAST(Code AS VARCHAR), 'NY')",
        "hive": "INSTR(Code, 'NY')",
        "mysql": "INSTR(Code, 'NY')",
        "oracle": "INSTR(Code, 'NY')",
        "postgres": "STRPOS(Code, 'NY')",
        "redshift": "STRPOS(Code, 'NY')",
        "snowflake": "CHARINDEX('NY', Code)",
        "spark": "INSTR(Code, 'NY')",
        "tsql": "CHARINDEX('NY', Code)",
    }
    for target_dialect, sql in expected.items():
        extra: dict[str, object] = (
            {"allow_unverified_target": True}
            if target_dialect not in {"databricks", "duckdb", "spark", "snowflake"}
            else {}
        )
        assert ssis_client.compile_sql(text, target_dialect, **extra) == sql


def test_secret_parameters_emit_placeholders(ssis_client: SsisBatchClient) -> None:
    """Verifies that secret parameters emit SECRET placeholders on every target.

    Args:
        ssis_client: Persistent bloodglot client.
    """
    text = '"key=" + @[$Project::ApiKey] + @[User::Suffix]'
    for target_dialect in TARGET_DIALECTS:
        sql = ssis_client.compile_sql(text, target_dialect, secret_params=["ApiKey"])
        assert sql == "'key=' || SECRET('ApiKey') || :User_Suffix"


@pytest.mark.parametrize(
    ("text", "reason_code"),
    [
        ("[A] + [B]", "operator_ambiguous"),
        ('"abc" + 1', "operator_ambiguous"),
        ("[A] / 2", "operator_ambiguous"),
        ("[A] = 1", "lex_invalid_character"),
        ("'x'", "lex_invalid_character"),
        ("[A] & 1", "unsupported_construct"),
        ("(DT_UI8)[A]", "type_unsupported"),
        ("(DT_BYTES, 4)[A]", "type_unsupported"),
        ("SUBSTRING([A], 2)", "arity_invalid"),
        ('FINDSTRING([A], "x", 2)', "function_unsupported"),
        ('DATEPART("dw", [A])', "unsupported_construct"),
        ("POWER([A], 0.5)", "function_unsupported"),
        ("POWER([A], [B])", "function_unsupported"),
        ("#42", "name_unresolved"),
    ],
)
def test_unsupported_input_fails_closed(
    ssis_client: SsisBatchClient, text: str, reason_code: str
) -> None:
    """Checks the structured reason code for unsupported input.

    Args:
        ssis_client: Persistent bloodglot client.
        text: SSIS expression source.
        reason_code: Expected reason code.
    """
    response = ssis_client.evaluate(text)
    assert response["status"] == "failed_closed"
    assert response["sql"] == ""
    assert response["reason_code"] == reason_code


def test_adversarial_inputs_fail_closed_within_budget(
    ssis_client: SsisBatchClient, instruction_meter: InstructionMeter
) -> None:
    """Checks that hostile inputs fail closed within the instruction budget.

    Args:
        ssis_client: Persistent bloodglot client.
        instruction_meter: WebAssembly instruction meter.
    """
    nested_condition = "[a] == 1"
    for _ in range(40):
        nested_condition = f"({nested_condition} ? [b] : [c])"

    cases = {
        "limit_depth": [
            "(" * 20_000 + "1" + ")" * 20_000,
            "(DT_I4)" * 9_000 + "1",
            "!" * 65_536 + "TRUE",
            "".join(f"[a] == {index} ? {index} : " for index in range(300)) + "0",
        ],
        "limit_output_nodes": [nested_condition],
        "lex_unterminated": [
            '"' + "x" * 65_536,
            "[" + "x" * 65_536,
            "@[" + "x" * 65_536,
            "/*" + "x" * 65_536,
        ],
        "lex_invalid_character": ["'" * 65_536],
    }
    ssis_client.evaluate("1")
    for reason_code, texts in cases.items():
        for text in texts:
            metered = instruction_meter.compile_within_budget("ssis", text)
            assert metered["reason_code"] == reason_code, text[:40]

            response = ssis_client.evaluate(text)
            assert response["reason_code"] == reason_code, text[:40]
            assert len(response["diagnostics"]) == 1
