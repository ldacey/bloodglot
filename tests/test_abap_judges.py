"""Independent SAP ABAP routine and conversion exit judges with live DuckDB execution and corpus sweeps."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterator, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import TypedDict

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
ABAP_ROOT = REPO_ROOT / "corpus" / "abap"
FUNCTION_GROUP_ROOT = ABAP_ROOT / "open_abap_core" / "fugr"
ALPHA_INPUT_PATH = (
    FUNCTION_GROUP_ROOT / "openabap.fugr.conversion_exit_alpha_input.abap"
)
ALPHA_OUTPUT_PATH = (
    FUNCTION_GROUP_ROOT / "openabap.fugr.conversion_exit_alpha_output.abap"
)
ALPHA_TEST_PATH = FUNCTION_GROUP_ROOT / "kernel_fugr_test.clas.testclasses.abap"
CHEAT_SHEET_PATH = (
    ABAP_ROOT / "sap_cheat_sheets" / "zcl_demo_abap_string_proc.clas.abap"
)
EXTRACTED_PATH = REPO_ROOT / "corpus" / "extracted" / "abap_opensql.jsonl"
TARGET_DIALECTS = ("duckdb", "databricks", "spark", "snowflake")

DIGITS = "0123456789"
KEY_VALUES: list[str | None] = [
    "123",
    "000123",
    "0000",
    "00A0",
    "A123",
    "AB12",
    "",
    "   ",
    "  42 ",
    None,
    "1234567890",
    "12345678901",
    "0000000000012",
    "12 34",
    "-5",
    "1.5",
    "AB12  ",
]
TEXT_VALUES: list[str | None] = [
    "  hi   there  ",
    "a-b-c",
    "abcdefgh",
    "a",
    "",
    " ",
    None,
    "it's",
    "tab\tand  gap",
    "UPPER lower",
]


class StageEntry(TypedDict):
    """Structured stage requirement summary emitted by bloodglot."""

    stage_id: int
    kind: str
    relation: str
    key_sql: str
    default_sql: str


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
    stages: list[StageEntry]
    diagnostics: list[DiagnosticItem]
    reason_code: str


class AlphaVector(TypedDict):
    """One ALPHA conversion unit test read from the open-abap-core corpus."""

    name: str
    routine: str
    value: str
    width: int
    is_input: bool
    is_date: bool
    expected: str


class AbapBatchClient:
    """Persistent subprocess client that sends ABAP sources to batch-eval."""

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
        """Compiles one ABAP expression or routine.

        Args:
            text: ABAP source text.
            target_dialect: Target SQL dialect name.
            **options: Extra request fields such as column_types or source_lang.
        """
        assert self._process.stdin is not None
        assert self._process.stdout is not None

        payload: dict[str, object] = {
            "id": "abap",
            "mode": "expr",
            "source_lang": "abap",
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
        """Compiles ABAP source and returns SQL, failing when it did not compile.

        Args:
            text: ABAP source text.
            target_dialect: Target SQL dialect name.
            **options: Extra request fields such as column_types.
        """
        response = self.evaluate(text, target_dialect, **options)
        assert response["status"] == "compiled", (text, response["diagnostics"])
        return response["sql"]

    def close(self) -> None:
        """Closes the subprocess and waits for it to exit."""
        assert self._process.stdin is not None
        self._process.stdin.close()
        self._process.wait(timeout=10)


@pytest.fixture(scope="module")
def abap_client() -> Iterator[AbapBatchClient]:
    """Provides one persistent client for the module."""
    if not BINARY_PATH.exists():
        pytest.skip("build/bloodglot is missing; run just cli")
    client = AbapBatchClient(BINARY_PATH)
    yield client
    client.close()


def eval_abap_alpha_input(value: str | None, width: int) -> str | None:
    """Evaluates CONVERSION_EXIT_ALPHA_INPUT for a character output field.

    Args:
        value: Input field content.
        width: Output field length.
    """
    if value is None:
        return None
    trimmed = value.strip(" ")
    significant = trimmed.lstrip("0")
    is_number = trimmed != "" and all(character in DIGITS for character in trimmed)
    if not is_number or len(significant) > width:
        return value.rstrip(" ")
    return "0" * (width - len(significant)) + significant


def eval_abap_alpha_output(value: str | None) -> str | None:
    """Evaluates CONVERSION_EXIT_ALPHA_OUTPUT.

    Args:
        value: Input field content.
    """
    if value is None:
        return None
    position = 0
    while position < len(value) and value[position] == "0":
        position += 1
    return value[position:]


def eval_abap_slice(
    value: str | None, offset: int, length: int | None = None
) -> str | None:
    """Evaluates the ABAP substring access field+offset(length).

    Args:
        value: Field content.
        offset: Zero-based offset.
        length: Number of characters, or None for the rest of the field.
    """
    if value is None:
        return None
    return value[offset:] if length is None else value[offset : offset + length]


def eval_abap_condense(value: str | None, no_gaps: bool = False) -> str | None:
    """Evaluates the ABAP CONDENSE statement, which treats blanks only.

    Args:
        value: Field content.
        no_gaps: Whether the NO-GAPS addition is present.
    """
    if value is None:
        return None
    words = [word for word in value.split(" ") if word]
    return ("" if no_gaps else " ").join(words)


def eval_abap_initial(value: str | None) -> bool:
    """Evaluates IS INITIAL for a character field, where a SQL NULL is initial.

    Args:
        value: Field content.
    """
    return value is None or value.rstrip(" ") == ""


def eval_abap_concatenation(parts: Sequence[str | None]) -> str:
    """Joins ABAP operands, where a SQL NULL counts as the empty initial value.

    Args:
        parts: Operands in order.
    """
    return "".join(part or "" for part in parts)


def execute_column(sql: str, values: Sequence[str | None], column: str) -> list[object]:
    """Runs one DuckDB expression over a VARCHAR column of table source_fields.

    Args:
        sql: DuckDB expression.
        values: Column values.
        column: Column name.
    """
    import duckdb

    connection = duckdb.connect()
    connection.execute(
        f"CREATE TABLE source_fields (position INTEGER, {column} VARCHAR)"
    )
    connection.executemany(
        "INSERT INTO source_fields VALUES (?, ?)", list(enumerate(values))
    )
    rows = connection.execute(
        f"SELECT {sql} FROM source_fields ORDER BY position"
    ).fetchall()
    connection.close()
    return [row[0] for row in rows]


def to_duckdb(sql: str, source_dialect: str) -> str:
    """Translates one expression to DuckDB with sqlglot for execution.

    Args:
        sql: Expression in the source dialect.
        source_dialect: Dialect that bloodglot emitted.
    """
    import sqlglot

    if source_dialect == "duckdb":
        return sql
    return sqlglot.transpile(sql, read=source_dialect, write="duckdb")[0]


def read_abap_literal(literal: str) -> str:
    """Reads a quoted or template ABAP literal and drops insignificant blanks.

    Args:
        literal: Literal including its delimiters.
    """
    return literal[1:-1].rstrip(" ")


def read_alpha_vectors() -> list[AlphaVector]:
    """Reads the ALPHA conversion unit tests of the open-abap-core corpus."""
    source = ALPHA_TEST_PATH.read_text(encoding="utf-8")
    vectors: list[AlphaVector] = []
    for name, body in re.findall(
        r"METHOD (cexit_alpha_\w+)\.\n(.*?)ENDMETHOD\.", source, re.DOTALL
    ):
        routine, assertion = body.split("cl_abap_unit_assert=>assert_equals(")
        lengths: dict[str, int] = {}
        date_variables: set[str] = set()
        for variable, type_name, length in re.findall(
            r"DATA (\w+)\s+TYPE (\w+)(?: LENGTH (\d+))?\.", routine
        ):
            lengths[variable] = {"c": int(length or 1), "d": 8}.get(type_name, 0)
            if type_name == "d":
                date_variables.add(variable)
        literals = dict(re.findall(r"^\s*(\w+) = '([^']*)'\.", routine, re.MULTILINE))
        input_name = re.search(r"\binput\s+= (\w+)", routine)
        output_name = re.search(r"\boutput\s+= (\w+)", routine)
        actual = re.search(r"act = (\w+)", assertion)
        expected = re.search(r"exp = ('[^']*'|\|[^|]*\|)", assertion)
        assert input_name is not None
        assert output_name is not None
        assert actual is not None
        assert expected is not None
        assert actual[1] == output_name[1]

        value = literals.get(input_name[1], "")
        vectors.append(
            AlphaVector(
                name=name,
                routine=f"{routine}\nRESULT = {actual[1]}.",
                value=value,
                width=lengths[output_name[1]] or lengths[input_name[1]] or len(value),
                is_input="ALPHA_INPUT" in routine,
                is_date=output_name[1] in date_variables,
                expected=read_abap_literal(expected[1]),
            )
        )
    return vectors


def test_alpha_evaluators_and_lowering_match_corpus_unit_tests(
    abap_client: AbapBatchClient,
) -> None:
    """Checks both ALPHA exits against the open-abap-core unit tests.

    Character output into a TYPE d field fails closed, because only dates are accepted.

    Args:
        abap_client: Persistent bloodglot client.
    """
    vectors = read_alpha_vectors()
    assert len(vectors) == 8
    assert sum(vector["is_input"] for vector in vectors) == 6
    assert sum(vector["is_date"] for vector in vectors) == 1

    for vector in vectors:
        reference = (
            eval_abap_alpha_input(vector["value"], vector["width"])
            if vector["is_input"]
            else eval_abap_alpha_output(vector["value"])
        )
        assert reference == vector["expected"], vector["name"]
        for target_dialect in TARGET_DIALECTS:
            if vector["is_date"]:
                response = abap_client.evaluate(vector["routine"], target_dialect)
                assert response["reason_code"] == "type_unsupported"
                continue
            sql = abap_client.compile_sql(vector["routine"], target_dialect)
            actual = execute_column(to_duckdb(sql, target_dialect), [None], "unused")
            assert actual == [vector["expected"]], (vector["name"], sql)


def test_alpha_rules_match_corpus_function_modules(
    abap_client: AbapBatchClient,
) -> None:
    """Checks the character rules that the open-abap-core function modules spell out.

    Args:
        abap_client: Persistent bloodglot client.
    """
    input_source = ALPHA_INPUT_PATH.read_text(encoding="utf-8")
    untouched = re.search(r"IF input CN \|([^|]*)\|\.\s+output = input\.", input_source)
    assert untouched is not None
    assert set(untouched[1]) == {*DIGITS, " "}
    assert "CONDENSE lv_tmp." in input_source
    assert re.search(r"IF lv_tmp IS INITIAL\.\s+CLEAR output\.", input_source)
    assert "repeat( val = '0'" in input_source

    output_source = ALPHA_OUTPUT_PATH.read_text(encoding="utf-8")
    routine = "\n".join(
        re.findall(
            r"^\s*((?:output = input|SHIFT output [^.]*)\.)$",
            output_source,
            re.MULTILINE,
        )
    )
    assert routine.count(".") == 2
    sql = abap_client.compile_sql(routine)
    assert execute_column(sql, KEY_VALUES, "input") == [
        eval_abap_alpha_output(value) for value in KEY_VALUES
    ]
    assert eval_abap_alpha_output("000123") == "123"
    assert eval_abap_alpha_output("0000") == ""
    assert eval_abap_alpha_output("00A0") == "A0"


def test_template_alpha_matches_documented_results(
    abap_client: AbapBatchClient,
) -> None:
    """Checks string template ALPHA options against the SAP cheat sheet results.

    Args:
        abap_client: Persistent bloodglot client.
    """
    source = CHEAT_SHEET_PATH.read_text(encoding="utf-8")
    examples = re.findall(r"s1 = (\|\{ '[^']*' ALPHA = [^|]*\}\|)\.\s*\"(\w+)", source)
    assert len(examples) == 5
    for text, expected in examples:
        for target_dialect in TARGET_DIALECTS:
            sql = abap_client.compile_sql(text, target_dialect)
            actual = execute_column(to_duckdb(sql, target_dialect), [None], "unused")
            assert actual == [expected], (text, sql)


ALPHA_INPUT_CALL = (
    "CALL FUNCTION 'CONVERSION_EXIT_ALPHA_INPUT' "
    "EXPORTING input = SOURCE_FIELDS-matnr IMPORTING output = {target}."
)


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
def test_key_field_lowerings_match_reference_evaluators(
    abap_client: AbapBatchClient, target_dialect: str
) -> None:
    """Compares executed key field lowerings with the reference evaluators.

    Args:
        abap_client: Persistent bloodglot client.
        target_dialect: Target SQL dialect name.
    """
    typed_result = {"column_types": {"RESULT": "CHAR(10)"}}
    padded = [eval_abap_alpha_input(value, 10) for value in KEY_VALUES]
    truncated = [eval_abap_slice(value, 0, 10) for value in padded]
    stripped = [eval_abap_alpha_output(value) for value in KEY_VALUES]
    cases: list[tuple[str, dict[str, object], Sequence[str | None]]] = [
        ("alpha_input( val = SOURCE_FIELDS-matnr width = 10 )", {}, padded),
        (ALPHA_INPUT_CALL.format(target="RESULT"), typed_result, truncated),
        (
            "DATA lv_key(10) TYPE c. "
            + ALPHA_INPUT_CALL.format(target="lv_key")
            + " RESULT = lv_key.",
            {},
            truncated,
        ),
        ("alpha_output( SOURCE_FIELDS-matnr )", {}, stripped),
        (
            "RESULT = SOURCE_FIELDS-matnr. SHIFT RESULT LEFT DELETING LEADING '0'.",
            {},
            stripped,
        ),
        (
            "SOURCE_FIELDS-matnr+2(4)",
            {},
            [eval_abap_slice(value, 2, 4) for value in KEY_VALUES],
        ),
        (
            "<SOURCE_FIELDS>-matnr(3)",
            {},
            [eval_abap_slice(value, 0, 3) for value in KEY_VALUES],
        ),
        (
            "RESULT = SOURCE_FIELDS-matnr+4(*).",
            {},
            [eval_abap_slice(value, 4) for value in KEY_VALUES],
        ),
    ]
    for text, options, expected in cases:
        sql = abap_client.compile_sql(text, target_dialect, **options)
        actual = execute_column(to_duckdb(sql, target_dialect), KEY_VALUES, "matnr")
        assert actual == list(expected), (text, sql)


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
def test_text_lowerings_match_reference_evaluators(
    abap_client: AbapBatchClient, target_dialect: str
) -> None:
    """Compares executed string statements and functions with the reference evaluators.

    Args:
        abap_client: Persistent bloodglot client.
        target_dialect: Target SQL dialect name.
    """
    condensed = [eval_abap_condense(value) for value in TEXT_VALUES]
    without_gaps = [eval_abap_condense(value, no_gaps=True) for value in TEXT_VALUES]
    cases: list[tuple[str, Sequence[object]]] = [
        ("RESULT = SOURCE_FIELDS-name. CONDENSE RESULT.", condensed),
        ("condense( val = SOURCE_FIELDS-name )", condensed),
        ("RESULT = SOURCE_FIELDS-name. CONDENSE RESULT NO-GAPS.", without_gaps),
        (
            "RESULT = SOURCE_FIELDS-name. TRANSLATE RESULT TO UPPER CASE.",
            [value and value.upper() for value in TEXT_VALUES],
        ),
        (
            "to_lower( SOURCE_FIELDS-name )",
            [value and value.lower() for value in TEXT_VALUES],
        ),
        (
            "strlen( SOURCE_FIELDS-name )",
            [None if value is None else len(value) for value in TEXT_VALUES],
        ),
        (
            "|<{ SOURCE_FIELDS-name }>|",
            [eval_abap_concatenation(["<", value, ">"]) for value in TEXT_VALUES],
        ),
        (
            "SOURCE_FIELDS-name && '-' && SOURCE_FIELDS-name",
            [eval_abap_concatenation([v, "-", v]) for v in TEXT_VALUES],
        ),
        (
            "CONCATENATE SOURCE_FIELDS-name 'x' INTO RESULT SEPARATED BY ' '.",
            [eval_abap_concatenation([value, " ", "x"]) for value in TEXT_VALUES],
        ),
        (
            (
                "RESULT = SOURCE_FIELDS-name. "
                "REPLACE ALL OCCURRENCES OF '-' IN RESULT WITH '+'."
            ),
            [value and value.replace("-", "+") for value in TEXT_VALUES],
        ),
        (
            "replace( val = SOURCE_FIELDS-name sub = '-' with = '++' )",
            [value and value.replace("-", "++", 1) for value in TEXT_VALUES],
        ),
        (
            "COND #( WHEN SOURCE_FIELDS-name IS INITIAL THEN 'I' ELSE 'F' )",
            ["I" if eval_abap_initial(value) else "F" for value in TEXT_VALUES],
        ),
        (
            "COND #( WHEN NOT SOURCE_FIELDS-name IS NOT INITIAL THEN 'I' ELSE 'F' )",
            ["I" if eval_abap_initial(value) else "F" for value in TEXT_VALUES],
        ),
    ]
    for text, expected in cases:
        sql = abap_client.compile_sql(text, target_dialect)
        actual = execute_column(to_duckdb(sql, target_dialect), TEXT_VALUES, "name")
        assert actual == list(expected), (text, sql)


FIELD_ROUTINE = """
* Company code routine
DATA: lv_code TYPE c LENGTH 4,
      lv_text TYPE string.
lv_code = SOURCE_FIELDS-code. " first four characters
IF lv_code IS INITIAL.
  RESULT = 'NONE'.
ELSEIF lv_code <> '1000' AND NOT lv_code = '2000'.
  CASE lv_code.
    WHEN 'AB12' OR 'A123'.
      lv_text = 'letters'.
    WHEN OTHERS.
      lv_text = |other { lv_code }|.
  ENDCASE.
  RESULT = lv_text.
  TRANSLATE RESULT TO UPPER CASE.
ELSE.
  RESULT = lv_code && '-OK'.
ENDIF.
"""


def eval_field_routine(value: str | None) -> str:
    """Evaluates FIELD_ROUTINE directly in Python.

    Args:
        value: Content of SOURCE_FIELDS-code.
    """
    code = (value or "")[:4]
    if eval_abap_initial(code):
        return "NONE"
    if code not in {"1000", "2000"}:
        text = "letters" if code in {"AB12", "A123"} else f"other {code}"
        return text.upper()
    return f"{code}-OK"


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
def test_field_routine_folds_branches_like_abap(
    abap_client: AbapBatchClient, target_dialect: str
) -> None:
    """Runs a branching BW field routine against a direct Python evaluation.

    Args:
        abap_client: Persistent bloodglot client.
        target_dialect: Target SQL dialect name.
    """
    values = [*KEY_VALUES, "1000", "20001", "2000"]
    response = abap_client.evaluate(FIELD_ROUTINE, target_dialect)
    assert response["status"] == "compiled"
    assert response["used_columns"] == ["source_fields.code"]
    actual = execute_column(to_duckdb(response["sql"], target_dialect), values, "code")
    assert actual == [eval_field_routine(value) for value in values]


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
def test_numeric_comparisons_and_remainders_match_abap(
    abap_client: AbapBatchClient, target_dialect: str
) -> None:
    """Checks number comparisons, MOD, and DIV with NULL counted as initial zero.

    Args:
        abap_client: Persistent bloodglot client.
        target_dialect: Target SQL dialect name.
    """
    import duckdb

    values = [-15, -7, -1, 0, 1, 6, 7, 20, None]
    operators = {
        "=": lambda left, right: left == right,
        "<>": lambda left, right: left != right,
        "<": lambda left, right: left < right,
        "LE": lambda left, right: left <= right,
        ">": lambda left, right: left > right,
        "GE": lambda left, right: left >= right,
    }
    cases: list[tuple[str, list[object]]] = [
        (
            f"COND #( WHEN SOURCE_FIELDS-amount {name} {bound} THEN 1 ELSE 0 )",
            [int(compare(value or 0, bound)) for value in values],
        )
        for name, compare in operators.items()
        for bound in (-1, 0, 6)
    ]
    cases.append(
        (
            "COND #( WHEN SOURCE_FIELDS-amount BETWEEN 0 AND 6 THEN 1 ELSE 0 )",
            [int(0 <= (value or 0) <= 6) for value in values],
        )
    )
    known = [value for value in values if value is not None]
    cases.append(("SOURCE_FIELDS-amount MOD 7", [*(v % 7 for v in known), None]))
    cases.append(("SOURCE_FIELDS-amount DIV 7", [*(v // 7 for v in known), None]))

    connection = duckdb.connect()
    connection.execute("CREATE TABLE source_fields (position INTEGER, amount INTEGER)")
    connection.executemany(
        "INSERT INTO source_fields VALUES (?, ?)", list(enumerate(values))
    )
    for text, expected in cases:
        sql = to_duckdb(abap_client.compile_sql(text, target_dialect), target_dialect)
        rows = connection.execute(
            f"SELECT {sql} FROM source_fields ORDER BY position"
        ).fetchall()
        assert [row[0] for row in rows] == expected, (text, sql)


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
@pytest.mark.parametrize("column_types", [{}, {"a": "VARCHAR(10)", "b": "VARCHAR(10)"}])
def test_column_comparisons_treat_null_as_initial(
    abap_client: AbapBatchClient, target_dialect: str, column_types: dict[str, str]
) -> None:
    """Compares two columns where NULL and the empty string are both initial.

    Args:
        abap_client: Persistent bloodglot client.
        target_dialect: Target SQL dialect name.
        column_types: Declared column types, or an empty mapping for untyped columns.
    """
    import duckdb

    values = ["A", "B", "", None]
    pairs = [(left, right) for left in values for right in values]
    connection = duckdb.connect()
    connection.execute(
        "CREATE TABLE source_fields (position INTEGER, a VARCHAR, b VARCHAR)"
    )
    connection.executemany(
        "INSERT INTO source_fields VALUES (?, ?, ?)",
        [(position, *pair) for position, pair in enumerate(pairs)],
    )
    equal = [int((left or "") == (right or "")) for left, right in pairs]
    different = [1 - flag for flag in equal]
    conditions = {
        "( SOURCE_FIELDS-a = SOURCE_FIELDS-b )": equal,
        "SOURCE_FIELDS-a <> SOURCE_FIELDS-b": different,
        "NOT SOURCE_FIELDS-a = SOURCE_FIELDS-b": different,
        "SOURCE_FIELDS-a = to_upper( SOURCE_FIELDS-b )": equal,
        "to_upper( SOURCE_FIELDS-a ) NE SOURCE_FIELDS-b": different,
    }
    for condition, expected in conditions.items():
        text = f"IF {condition}. RESULT = 1. ELSE. RESULT = 0. ENDIF."
        sql = abap_client.compile_sql(text, target_dialect, column_types=column_types)
        rows = connection.execute(
            f"SELECT {to_duckdb(sql, target_dialect)} FROM source_fields "
            "ORDER BY position"
        ).fetchall()
        assert [row[0] for row in rows] == expected, (text, sql)


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
def test_integer_assignment_rounds_half_away_from_zero(
    abap_client: AbapBatchClient, target_dialect: str
) -> None:
    """Checks commercial rounding and blank text for assignments to TYPE i.

    Args:
        abap_client: Persistent bloodglot client.
        target_dialect: Target SQL dialect name.
    """
    text = "DATA lv_count TYPE i. lv_count = SOURCE_FIELDS-amount. RESULT = lv_count."
    sql = abap_client.compile_sql(
        text, target_dialect, column_types={"amount": "VARCHAR(12)"}
    )
    values = ["2.5", "-2.5", "2.4", "0007", "  ", None]
    actual = execute_column(to_duckdb(sql, target_dialect), values, "amount")
    assert actual == [3, -3, 2, 7, None, None]


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
def test_type_d_assignments_use_calendar_arithmetic(
    abap_client: AbapBatchClient, target_dialect: str
) -> None:
    """Runs TYPE d arithmetic across month ends and rejects character values.

    Args:
        abap_client: Persistent bloodglot client.
        target_dialect: Target SQL dialect name.
    """
    import duckdb

    declaration = "DATA lv_due TYPE d. "
    for start, days in [("20240131", 1), ("20240228", 2), ("20231231", 1)]:
        expected = date.fromisoformat(start) + timedelta(days=days)
        moved = f"{declaration}lv_due = '{start}'. lv_due = lv_due + {days}. "
        results = {
            "RESULT = lv_due.": expected,
            "RESULT = |{ lv_due }|.": f"{expected:%Y%m%d}",
            "RESULT = lv_due+4(2).": f"{expected:%m}",
        }
        for ending, value in results.items():
            sql = abap_client.compile_sql(moved + ending, target_dialect)
            row = duckdb.execute(f"SELECT {to_duckdb(sql, target_dialect)}").fetchone()
            assert row == (value,), (moved + ending, sql)
        assert int(start) + days != int(f"{expected:%Y%m%d}")

    routine = declaration + "lv_due = SOURCE_FIELDS-budat. RESULT = lv_due - 1."
    sql = abap_client.compile_sql(
        routine, target_dialect, column_types={"SOURCE_FIELDS-budat": "DATE"}
    )
    rows = duckdb.execute(
        f"SELECT {to_duckdb(sql, target_dialect)} "
        "FROM (VALUES (DATE '2024-03-01'), (NULL)) AS source_fields(budat)"
    ).fetchall()
    assert rows == [(date(2024, 2, 29),), (None,)]
    for column_types in ({}, {"budat": "VARCHAR(8)"}):
        response = abap_client.evaluate(
            routine, target_dialect, column_types=column_types
        )
        assert response["reason_code"] == "type_unsupported"


def test_naive_sql_translations_fail_the_reference(
    abap_client: AbapBatchClient,
) -> None:
    """Proves that the obvious SQL rewrites disagree with ABAP on real values.

    Args:
        abap_client: Persistent bloodglot client.
    """
    values = ["AB12", "123", None]
    padded = [eval_abap_alpha_input(value, 10) for value in values]
    lowered = abap_client.compile_sql(
        "alpha_input( val = SOURCE_FIELDS-matnr width = 10 )"
    )
    assert execute_column(lowered, values, "matnr") == padded
    assert padded == ["AB12", "0000000123", None]
    naive_pad = execute_column("LPAD(matnr, 10, '0')", values, "matnr")
    assert naive_pad == ["000000AB12", "0000000123", None]

    material = ["ABCDEFGHIJ"]
    lowered = abap_client.compile_sql("SOURCE_FIELDS-matnr+2(4)")
    assert execute_column(lowered, material, "matnr") == ["CDEF"]
    assert execute_column("SUBSTRING(matnr, 2, 4)", material, "matnr") == ["BCDE"]

    parts = ["a-b-c", None]
    lowered = abap_client.compile_sql(
        "replace( val = SOURCE_FIELDS-name sub = '-' with = '' )"
    )
    assert execute_column(lowered, parts, "name") == ["ab-c", None]
    assert execute_column("REPLACE(name, '-', '')", parts, "name") == ["abc", None]

    lowered = abap_client.compile_sql(
        "COND #( WHEN SOURCE_FIELDS-name <> 'X' THEN 1 ELSE 0 )"
    )
    assert execute_column(lowered, ["X", "Y", None], "name") == [0, 1, 1]
    naive_case = "CASE WHEN name <> 'X' THEN 1 ELSE 0 END"
    assert execute_column(naive_case, ["X", "Y", None], "name") == [0, 1, 0]

    lowered = abap_client.compile_sql("|{ SOURCE_FIELDS-name }-1|")
    assert execute_column(lowered, [None], "name") == ["-1"]
    assert execute_column("name || '-1'", [None], "name") == [None]


@pytest.mark.parametrize("target_dialect", TARGET_DIALECTS)
def test_emitted_sql_parses_on_every_target(
    abap_client: AbapBatchClient, target_dialect: str
) -> None:
    """Parses emitted SQL with sqlglot for each supported construct.

    Args:
        abap_client: Persistent bloodglot client.
        target_dialect: Target SQL dialect name.
    """
    import sqlglot
    from sqlglot import exp

    texts = [
        FIELD_ROUTINE,
        "SOURCE_FIELDS-/bic/zregion",
        "SWITCH #( SOURCE_FIELDS-a WHEN 'A' OR 'B' THEN 'x' ELSE 'y' )",
        "sy-datum - 30",
        "|{ sy-datum }{ sy-mandt }|",
        "sy-datum+0(4) && sy-datum+4(2)",
        "SOURCE_FIELDS-amount * '1.5' - 3",
        "SOURCE_FIELDS-a = SOURCE_FIELDS-b OR SOURCE_FIELDS-a <> SOURCE_FIELDS-c",
        "NOT ( SOURCE_FIELDS-a = 'X' AND SOURCE_FIELDS-b BETWEEN 1 AND 5 )",
        "|{ SOURCE_FIELDS-a WIDTH = 8 ALIGN = RIGHT PAD = '0' }|",
        "DATA lv_n TYPE p LENGTH 8 DECIMALS 2. lv_n = SOURCE_FIELDS-a / 3. RESULT = lv_n.",
        "SELECT SINGLE name1 FROM kna1 INTO RESULT WHERE kunnr = SOURCE_FIELDS-kunnr.",
    ]
    for text in texts:
        response = abap_client.evaluate(text, target_dialect)
        assert response["status"] in {"compiled", "needs_stage"}, text
        parsed = sqlglot.parse_one(response["sql"], read=target_dialect)
        assert not isinstance(parsed, exp.Command)


def test_select_single_reports_a_lookup_stage(abap_client: AbapBatchClient) -> None:
    """Checks the lookup stage, its key columns, and the unmatched default.

    Args:
        abap_client: Persistent bloodglot client.
    """
    response = abap_client.evaluate(
        "RESULT = 'none'. SELECT SINGLE name1 FROM kna1 INTO @RESULT "
        "WHERE kunnr = @SOURCE_FIELDS-kunnr AND land1 = 'US'.",
        "databricks",
    )
    assert response["status"] == "needs_stage"
    assert response["reason_code"] == "needs_lookup"
    assert response["sql"] == "__stage_0(kna1.name1)"
    assert response["stages"] == [
        {
            "stage_id": 0,
            "kind": "lookup_join",
            "relation": "kna1",
            "key_sql": "kna1.kunnr = source_fields.kunnr AND kna1.land1 = 'US'",
            "default_sql": "'none'",
            "return_sql": "kna1.name1",
            "span_start": 17,
            "span_end": 111,
        }
    ]
    assert response["physical_tables"] == ["kna1"]
    assert response["used_columns"] == [
        "kna1.kunnr",
        "kna1.land1",
        "kna1.name1",
        "source_fields.kunnr",
    ]


def test_overwritten_lookups_leave_no_stage(abap_client: AbapBatchClient) -> None:
    """Checks that only lookups that reach RESULT stay in the response.

    Args:
        abap_client: Persistent bloodglot client.
    """
    lookup = (
        "SELECT SINGLE name1 FROM kna1 INTO RESULT WHERE kunnr = SOURCE_FIELDS-kunnr. "
    )
    overwritten = abap_client.evaluate(lookup + "RESULT = 'X'.")
    assert overwritten["status"] == "compiled"
    assert overwritten["reason_code"] == ""
    assert overwritten["sql"] == "'X'"
    assert overwritten["stages"] == []
    assert overwritten["used_columns"] == []

    chained = abap_client.evaluate(
        "SELECT SINGLE a FROM t1 INTO lv_a WHERE k = x. "
        "SELECT SINGLE b FROM t2 INTO lv_b WHERE k = lv_a. "
        "SELECT SINGLE c FROM t3 INTO lv_c WHERE k = y. RESULT = lv_b."
    )
    assert chained["status"] == "needs_stage"
    assert [stage["relation"] for stage in chained["stages"]] == ["t1", "t2"]
    assert chained["used_columns"] == ["t1.a", "t1.k", "t2.b", "t2.k", "x"]


@pytest.mark.parametrize(
    ("text", "reason_code"),
    [
        (ALPHA_INPUT_CALL.format(target="RESULT"), "conversion_exit_unsupported"),
        ("|{ SOURCE_FIELDS-a ALPHA = IN }|", "conversion_exit_unsupported"),
        ("LOOP AT itab INTO wa. ENDLOOP.", "unsupported_construct"),
        ("READ TABLE itab INTO wa INDEX 1.", "needs_lookup"),
        ("PERFORM convert.", "unsupported_construct"),
        ("RESULT = sy-tabix.", "needs_row_order"),
        ("RESULT = a-1.", "operator_ambiguous"),
        ("RESULT = 5 / 2.", "operator_ambiguous"),
        ("RESULT = SOURCE_FIELDS-a", "parse_incomplete"),
        ("RESULT = my_function( a ).", "function_unsupported"),
        ("RESULT = 'open", "lex_unterminated"),
        ("RESULT = |open { a }", "lex_unterminated"),
    ],
)
def test_unsupported_input_fails_closed(
    abap_client: AbapBatchClient, text: str, reason_code: str
) -> None:
    """Checks the structured reason code for unsupported input.

    Args:
        abap_client: Persistent bloodglot client.
        text: ABAP source text.
        reason_code: Expected reason code.
    """
    response = abap_client.evaluate(text)
    assert response["status"] == "failed_closed"
    assert response["sql"] == ""
    assert response["reason_code"] == reason_code


def strip_abap_result_clauses(statement: str) -> str:
    """Removes the ABAP-only INTO clause, SINGLE, and host escapes from an OpenSQL query.

    Args:
        statement: OpenSQL statement read from ABAP source.
    """
    without_into = re.sub(
        r"\b(?:INTO|APPENDING)\s+(?:CORRESPONDING\s+FIELDS\s+OF\s+)?(?:TABLE\s+)?"
        r"(?:@DATA\([^)]*\)|\([^)]*\)|@?[\w<>-]+)",
        " ",
        statement,
        flags=re.IGNORECASE,
    )
    without_single = re.sub(
        r"^SELECT\s+SINGLE\b", "SELECT", without_into, flags=re.IGNORECASE
    )
    plain_tables = re.sub(
        r"\b(FROM|JOIN)\s+@", r"\1 ", without_single, flags=re.IGNORECASE
    )
    named_fields = re.sub(r"@<?(\w+)>?-(\w+)", r"\1_\2", plain_tables)
    return named_fields.replace("@", "").strip()


def test_corpus_opensql_queries_keep_the_three_state_contract(
    abap_client: AbapBatchClient,
) -> None:
    """Compiles every harvested OpenSQL query and checks compiled SQL with sqlglot.

    No harvested query reads one plain column, so all of them fail closed as ABAP routines.

    Args:
        abap_client: Persistent bloodglot client.
    """
    import sqlglot

    records = [
        json.loads(line)
        for line in EXTRACTED_PATH.read_text(encoding="utf-8").splitlines()
    ]
    queries = [
        record["expression"]
        for record in records
        if "expression" in record and record["source_id"] != "bloodglot_cleanroom"
    ]
    assert len(queries) == 322

    statuses: Counter[str] = Counter()
    for query in queries:
        response = abap_client.evaluate(
            strip_abap_result_clauses(query), source_lang="sapopensql", mode="stmt"
        )
        statuses[response["status"]] += 1
        if response["status"] == "compiled":
            assert sqlglot.parse_one(response["sql"], read="duckdb") is not None
        else:
            assert response["reason_code"]
    assert statuses["compiled"] >= 144, statuses

    routine_statuses = Counter(
        abap_client.evaluate(f"{query}.")["status"] for query in queries
    )
    assert routine_statuses == {"failed_closed": len(queries)}


def test_corpus_conversion_exits_lower_or_fail_closed(
    abap_client: AbapBatchClient,
) -> None:
    """Compiles a call for each conversion exit named in the extracted corpus.

    Args:
        abap_client: Persistent bloodglot client.
    """
    names = [
        record["function_name"]
        for record in map(
            json.loads, EXTRACTED_PATH.read_text(encoding="utf-8").splitlines()
        )
        if record["kind"] == "conversion_exit_function"
    ]
    assert len(names) == 4
    for name in names:
        response = abap_client.evaluate(
            f"CALL FUNCTION '{name}' EXPORTING input = SOURCE_FIELDS-a "
            "IMPORTING output = RESULT.",
            column_types={"RESULT": "CHAR(10)"},
        )
        if "ALPHA" in name:
            assert response["status"] == "compiled"
        else:
            assert response["reason_code"] == "conversion_exit_unsupported"


def test_corpus_sources_never_break_the_frontend(
    abap_client: AbapBatchClient,
) -> None:
    """Compiles every corpus file and method body and parses each compiled result.

    Args:
        abap_client: Persistent bloodglot client.
    """
    from time import perf_counter

    import sqlglot

    paths = sorted(ABAP_ROOT.rglob("*.abap"))
    assert len(paths) == 1479
    slowest_ms = 0.0
    file_statuses: Counter[str] = Counter()
    method_statuses: Counter[str] = Counter()
    for path in paths:
        source = path.read_text(encoding="utf-8")
        started = perf_counter()
        response = abap_client.evaluate(source)
        slowest_ms = max(slowest_ms, (perf_counter() - started) * 1000)
        file_statuses[response["status"]] += 1
        assert response["reason_code"]

        for body in re.findall(
            r"^ *METHOD [^\n]*\.\n(.*?)^ *ENDMETHOD\.", source, re.DOTALL | re.MULTILINE
        ):
            outcome = abap_client.evaluate(body)
            method_statuses[outcome["status"]] += 1
            if outcome["status"] == "failed_closed":
                assert len(outcome["diagnostics"]) == 1
                assert outcome["reason_code"]
            else:
                assert sqlglot.parse_one(outcome["sql"], read="duckdb") is not None
    assert file_statuses == {"failed_closed": len(paths)}
    assert method_statuses["compiled"] >= 620, method_statuses
    assert method_statuses["needs_stage"] >= 9, method_statuses
    assert slowest_ms < 50


def test_adversarial_inputs_fail_closed_within_budget(
    abap_client: AbapBatchClient,
) -> None:
    """Checks that hostile inputs fail closed in under 50 ms each.

    Args:
        abap_client: Persistent bloodglot client.
    """
    from time import perf_counter

    alpha_call = (
        "CALL FUNCTION 'CONVERSION_EXIT_ALPHA_INPUT' "
        "EXPORTING input = lv_x IMPORTING output = lv_x. "
    )
    cases = {
        "limit_depth": [
            "( " * 20_000 + "1" + " )" * 20_000,
            "- " * 32_768 + "1",
            "NOT " * 16_384,
            "@" * 65_536,
            "IF a = b. " * 8_000 + "RESULT = 1. " + "ENDIF. " * 8_000,
            "COND #( WHEN a = b THEN " * 3_000,
            "IF a = b. " * 255
            + "CONCATENATE "
            + "( " * 255
            + "a"
            + " )" * 255
            + " INTO RESULT. "
            + "ENDIF. " * 255,
            "IF a = b. " * 200
            + "SHIFT RESULT LEFT DELETING LEADING "
            + "( " * 200
            + "a"
            + " )" * 200
            + ". "
            + "ENDIF. " * 200,
        ],
        "limit_output_nodes": [
            "lv_x = SOURCE_FIELDS-a. " + "lv_x = lv_x && lv_x. " * 3_000,
            "DATA lv_x(10) TYPE c. lv_x = a. " + alpha_call * 500,
            "lv_x = a. "
            + "lv_x = lv_x && lv_x. " * 13
            + "SELECT SINGLE c FROM t INTO lv_y WHERE k = lv_x. " * 200
            + "RESULT = lv_y.",
        ],
        "limit_steps": ["a " * 16_000 + ": " + ", " * 16_000 + "."],
        "lex_unterminated": [
            "'" + "x" * 65_536,
            "`" + "x" * 65_536,
            "|" + "x" * 65_536,
            "|{ " * 20_000,
        ],
        "lex_invalid_character": ["?" * 65_536],
    }
    abap_client.evaluate("1")
    for reason_code, texts in cases.items():
        for text in texts:
            started = perf_counter()
            response = abap_client.evaluate(text)
            elapsed_ms = (perf_counter() - started) * 1000

            assert response["reason_code"] == reason_code, text[:40]
            assert len(response["diagnostics"]) == 1
            assert elapsed_ms < 50, f"{reason_code} took {elapsed_ms:.1f} ms"


def test_long_routines_compile_within_budget(abap_client: AbapBatchClient) -> None:
    """Checks that long but valid routines compile in under 50 ms each.

    Args:
        abap_client: Persistent bloodglot client.
    """
    from time import perf_counter

    texts = [
        "IF a = 0. RESULT = 0. "
        + "".join(f"ELSEIF a = {i}. RESULT = {i}. " for i in range(4_000))
        + "ENDIF.",
        "DATA: " + ", ".join(f"lv_{i} TYPE i" for i in range(9_000)) + ". RESULT = 1.",
        "RESULT = " + " + ".join(["a"] * 16_000) + ".",
        "".join(f"IF a = {i}. RESULT = {i}. ENDIF. " for i in range(2_500)),
    ]
    for text in texts:
        started = perf_counter()
        response = abap_client.evaluate(text)
        elapsed_ms = (perf_counter() - started) * 1000
        assert response["status"] == "compiled", response["diagnostics"]
        assert elapsed_ms < 50, f"{text[:30]} took {elapsed_ms:.1f} ms"
