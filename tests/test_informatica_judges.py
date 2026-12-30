"""Independent Informatica PowerCenter reference judges, DuckDB parity, and XML corpus sweep."""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Iterator
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict

import pytest

if TYPE_CHECKING:
    from instruction_meter import InstructionMeter

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
TARGET_DIALECTS = ("databricks", "duckdb", "spark", "snowflake")
_UNSET = object()
_SIMPLE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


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
    """Structured JSON evaluation response from batch-eval."""

    id: str
    status: str
    sql: str
    fingerprint_sha256: str
    physical_tables: list[str]
    used_columns: list[str]
    row_columns: list[str]
    stages: list[StageEntry]
    diagnostics: list[DiagnosticItem]
    reason_code: str


class CliBatchClient:
    """Persistent subprocess client for bloodglot batch-eval --jsonl."""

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
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def evaluate(self, payload: dict[str, object]) -> EvalResponse:
        """Evaluates one request dictionary over the JSONL pipe.

        Args:
            payload: Request fields matching the batch-eval JSON schema.
        """
        import json

        assert self._process.stdin is not None
        assert self._process.stdout is not None

        self._process.stdin.write(json.dumps(payload) + "\n")
        self._process.stdin.flush()
        line = self._process.stdout.readline()
        assert line, "bloodglot batch-eval subprocess closed unexpectedly"
        return json.loads(line)

    def close(self) -> None:
        """Closes stdin and waits for clean subprocess termination."""
        if self._process.stdin is not None:
            self._process.stdin.close()
        self._process.wait(timeout=5)


def _infa_truthy(value: object) -> bool:
    """Evaluates Informatica PowerCenter condition truthiness over bool, numeric, or None.

    Args:
        value: Condition value where 0, False, and None are falsy and nonzero or True is truthy.
    """
    if value is None:
        return False

    if isinstance(value, bool):
        return value

    if isinstance(value, (int, float, Decimal)):
        return value != 0

    return bool(value)


def eval_infa_iif(
    condition: object,
    true_value: object,
    false_value: object = _UNSET,
) -> object:
    """Evaluates Informatica PowerCenter 10.5 IIF with type-dependent 2-argument defaults.

    Args:
        condition: Boolean or numeric condition expression value.
        true_value: Result returned when condition evaluates truthy.
        false_value: Explicit false branch, or omitted to apply PowerCenter type defaults.
    """
    if _infa_truthy(condition):
        return true_value

    if false_value is not _UNSET:
        return false_value

    if isinstance(true_value, str):
        return ""

    if isinstance(true_value, (int, float, Decimal)) and not isinstance(
        true_value, bool
    ):
        return 0

    if isinstance(true_value, (dt.date, dt.datetime)):
        return None

    msg = f"cannot determine 2-argument Informatica IIF default for {type(true_value).__name__}"
    raise TypeError(msg)


def eval_infa_decode(value: object, *arguments: object) -> object:
    """Evaluates Informatica PowerCenter DECODE with NULL=NULL equality and DECODE(TRUE, ...).

    Args:
        value: Target value to match against each search argument, or True for searched mode.
        *arguments: Alternating (search_i, result_i) pairs with optional trailing default value.
    """
    if len(arguments) < 2:
        msg = "Informatica DECODE requires value plus at least one search/result pair"
        raise ValueError(msg)

    has_default = len(arguments) % 2 == 1
    pair_limit = len(arguments) - 1 if has_default else len(arguments)
    default_value: object = arguments[-1] if has_default else None

    index = 0
    while index < pair_limit:
        search = arguments[index]
        candidate = arguments[index + 1]
        if value is True:
            if _infa_truthy(search):
                return candidate
        elif value == search:
            return candidate
        index += 2

    return default_value


def eval_infa_concat(*parts: str | None) -> str | None:
    """Evaluates Informatica PowerCenter || and CONCAT ignoring single NULLs unless all are NULL.

    Args:
        *parts: String operands or None values to concatenate.
    """
    if all(part is None for part in parts):
        return None

    return "".join("" if part is None else part for part in parts)


def eval_infa_substr(
    value: str | None,
    start: int | None,
    length: int | None = None,
) -> str | None:
    """Evaluates Informatica PowerCenter SUBSTR with 0-as-1, negative start, and non-positive length.

    Args:
        value: Input string or None.
        start: 1-based start offset where 0 is treated as 1, or negative from end.
        length: Optional maximum character count to return where <= 0 yields ''.
    """
    if value is None or start is None:
        return None

    if length is not None and length <= 0:
        return ""

    effective_start = 1 if start == 0 else start
    if effective_start > 0:
        zero_based = effective_start - 1
        if length is None:
            return value[zero_based:]
        return value[zero_based : zero_based + length]

    from_end = len(value) + effective_start
    if from_end < 0:
        if length is None:
            return value
        effective_length = length + from_end
        if effective_length <= 0:
            return ""
        return value[0:effective_length]

    if length is None:
        return value[from_end:]
    return value[from_end : from_end + length]


def eval_infa_to_integer(
    value: float | Decimal | str | None,
    round_flag: int | bool = 0,
) -> int | None:
    """Evaluates Informatica PowerCenter TO_INTEGER rounding or truncation.

    Args:
        value: Numeric or numeric-string input, or None.
        round_flag: 0 or False rounds half away from zero; nonzero or True truncates toward zero.
    """
    if value is None:
        return None

    decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
    truncate = bool(round_flag) if isinstance(round_flag, bool) else round_flag != 0
    rounding_rule = ROUND_DOWN if truncate else ROUND_HALF_UP
    return int(decimal_value.quantize(Decimal(1), rounding=rounding_rule))


def eval_infa_is_spaces(value: str | None) -> bool | None:
    """Evaluates Informatica PowerCenter IS_SPACES over non-empty whitespace strings with NULL propagation.

    Args:
        value: Input string or None.
    """
    if value is None:
        return None

    if len(value) == 0:
        return False

    return all(character in " \t\r\n" for character in value)


def eval_infa_trunc_numeric(
    value: float | Decimal | None,
    scale: int = 0,
) -> Decimal | None:
    """Evaluates Informatica PowerCenter numeric TRUNC toward zero at decimal scale.

    Args:
        value: Numeric input or None.
        scale: Decimal digits to keep (negative truncates left of decimal point).
    """
    if value is None:
        return None

    decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
    factor = Decimal(10) ** scale
    scaled = (decimal_value * factor).quantize(Decimal(1), rounding=ROUND_DOWN)
    return scaled / factor


@pytest.fixture(scope="module")
def cli_evaluator() -> Iterator[CliBatchClient]:
    """Builds bloodglot CLI if missing and yields a persistent JSONL client."""
    import subprocess

    if not BINARY_PATH.exists():
        subprocess.run(["just", "cli"], cwd=REPO_ROOT, check=True)

    client = CliBatchClient(BINARY_PATH)
    yield client
    client.close()


def test_informatica_e0_sqlglot_multi_dialect_parse_acceptance(
    cli_evaluator: CliBatchClient,
) -> None:
    """Verifies Informatica expressions compile and parse cleanly in sqlglot across all four targets.

    Args:
        cli_evaluator: Persistent bloodglot batch-eval client.
    """
    import sqlglot
    from sqlglot import exp

    infa_cases: list[tuple[str, str, str]] = [
        ("iif_three_arg", "informatica", "IIF(in_AMOUNT > 0, in_AMOUNT * 2, 0)"),
        ("iif_two_arg_str", "infa", "IIF(flag_port, 'ACTIVE')"),
        ("iif_two_arg_num", "infa", "IIF(flag_port, 100)"),
        ("iif_two_arg_date", "infa", "IIF(flag_port, SYSDATE)"),
        (
            "decode_true",
            "powercenter",
            "DECODE(TRUE, ISNULL(CUST_ID), 'missing', AMT >= 100, 'high', 'low')",
        ),
        (
            "decode_null_safe",
            "informatica",
            "DECODE(STATUS_CD, NULL, 'missing', 'A', 'active', 'I', 'inactive', 'other')",
        ),
        (
            "decode_no_default",
            "informatica",
            "DECODE(TIER_CD, 1, 'gold', 2, 'silver')",
        ),
        (
            "is_spaces",
            "informatica",
            "IIF(IS_SPACES(CODE) OR ISNULL(CODE), 'BLANK', CODE)",
        ),
        (
            "nvl_and_nvl2",
            "informatica",
            "NVL2(OVERRIDE_NM, NVL(OVERRIDE_NM, 'X'), BASE_NM)",
        ),
        (
            "string_trims_and_pads",
            "informatica",
            "LPAD(RPAD(LTRIM(RTRIM(RAW_CD, '0'), ' '), 6), 8, '0')",
        ),
        (
            "string_case_concat_lit",
            "informatica",
            "UPPER(FIRST_NM) || ' ' || LOWER(LAST_NM) || CONCAT(TO_CHAR(LENGTH(FIRST_NM)), '_x')",
        ),
        ("pipe_concat_nullable", "informatica", "FIRST_NM || LAST_NM"),
        ("substr_zero_lit", "informatica", "SUBSTR(CODE, 0, 3)"),
        ("substr_neg_lit", "informatica", "SUBSTR(CODE, -2, 2)"),
        ("substr_two_arg", "informatica", "SUBSTR(CODE, 2)"),
        ("substr_dynamic", "informatica", "SUBSTR(CODE, START_POS, DYN_LEN)"),
        ("instr_basic", "informatica", "INSTR(EMAIL, '@') + INSTR(EMAIL, '.', 1, 1)"),
        (
            "replacestr_one_and_true",
            "informatica",
            "REPLACESTR(1, REPLACESTR(TRUE, CODE, '\"', NULL), '-', '_')",
        ),
        ("to_integer_round", "informatica", "TO_INTEGER(RAW_VAL)"),
        ("to_integer_round_zero", "informatica", "TO_INTEGER(RAW_VAL, 0)"),
        ("to_integer_trunc", "informatica", "TO_INTEGER(RAW_VAL, 1)"),
        (
            "to_decimal_and_float",
            "informatica",
            "TO_DECIMAL(RAW_AMT, 4) + TO_FLOAT(ADJ_AMT)",
        ),
        (
            "to_char_and_date",
            "informatica",
            "CONCAT(TO_CHAR(TO_DATE(DT_STR, 'YYYY-MM-DD')), '_d')",
        ),
        (
            "numeric_ops_and_trunc",
            "informatica",
            "ABS(CEIL(FLOOR(ROUND(TRUNC(VAL, 2), 1)))) + TRUNC(TO_FLOAT(VAL)) + (QTY % 5)",
        ),
        (
            "temporal_ops_and_date_trunc",
            "informatica",
            "ADD_TO_DATE(TRUNC(SYSDATE), 'DD', GET_DATE_PART(TRUNC(START_DT, 'MM'), 'DD'))",
        ),
        (
            "params_and_neq",
            "informatica",
            "IIF(CODE ^= 'X' AND NOT flag_port, $$BATCH_ID || '_' || $PMWorkflowName, 'it''s_ok')",
        ),
    ]

    for case_name, source_lang, expr_text in infa_cases:
        for target_dialect in TARGET_DIALECTS:
            response = cli_evaluator.evaluate(
                {
                    "id": f"e0_{case_name}_{target_dialect}",
                    "mode": "expr",
                    "source_lang": source_lang,
                    "target_dialect": target_dialect,
                    "text": expr_text,
                }
            )
            assert response["status"] == "compiled", (
                f"{case_name} -> {target_dialect} failed: {response}"
            )
            assert len(response["fingerprint_sha256"]) == 64

            if case_name == "numeric_ops_and_trunc":
                assert "TRUNC(" not in response["sql"], (
                    f"numeric TRUNC leaked into {target_dialect}: {response['sql']}"
                )

            parsed_tree = sqlglot.parse_one(response["sql"], read=target_dialect)
            assert parsed_tree is not None
            assert not isinstance(parsed_tree, exp.Command), (
                f"{case_name} -> {target_dialect} emitted Command: {response['sql']}"
            )

    clean_fp = cli_evaluator.evaluate(
        {
            "id": "infa_fp_base",
            "mode": "expr",
            "source_lang": "informatica",
            "target_dialect": "duckdb",
            "text": "IIF(in_AMT > 0, in_AMT, 0)",
        }
    )
    commented_fp = cli_evaluator.evaluate(
        {
            "id": "infa_fp_commented",
            "mode": "expr",
            "source_lang": "infa",
            "target_dialect": "duckdb",
            "text": "-- leading comment\n// second comment\n/* block */ iif( (IN_AMT > 0) , IN_AMT , 0 )",
        }
    )
    assert clean_fp["status"] == "compiled"
    assert commented_fp["status"] == "compiled"
    assert clean_fp["fingerprint_sha256"] == commented_fp["fingerprint_sha256"]


def test_informatica_e2_e3_duckdb_parity_and_negative_mutations(
    cli_evaluator: CliBatchClient,
) -> None:
    """Executes lowered Informatica expressions in DuckDB and compares against pure-Python reference evaluators.

    Args:
        cli_evaluator: Persistent bloodglot batch-eval client.
    """
    import duckdb

    compiled_queries = {
        "decode_null": "DECODE(status_cd, NULL, 'missing', 'A', 'active', 'I', 'inactive', 'other')",
        "decode_true": "DECODE(TRUE, ISNULL(score), 'no_score', score >= 90, 'A', score >= 75, 'B', 'C')",
        "decode_no_default": "DECODE(status_cd, 'A', 1, 'I', 2)",
        "iif_three_num": "IIF(flag_num, 'YES', 'NO')",
        "iif_two_str": "IIF(flag_num, 'YES')",
        "iif_two_num": "IIF(flag_num, 42)",
        "iif_two_date": "IIF(flag_num, ADD_TO_DATE(dt_start, 'DD', 1))",
        "substr_zero": "SUBSTR(raw_text, 0, 3)",
        "substr_neg": "SUBSTR(raw_text, -2, 2)",
        "substr_dyn_len": "SUBSTR(raw_text, start_pos, dyn_len)",
        "to_int_round": "TO_INTEGER(num_val)",
        "to_int_round_zero": "TO_INTEGER(num_val, 0)",
        "to_int_trunc": "TO_INTEGER(num_val, 1)",
        "is_spaces": "IS_SPACES(raw_text)",
        "concat_cols": "CONCAT(left_txt, right_txt)",
        "pipe_cols": "left_txt || right_txt",
        "pipe_lit": "left_txt || '_' || right_txt",
        "replacestr_null": "REPLACESTR(TRUE, raw_text, 'a', NULL)",
        "trunc_num_scale2": "TRUNC(num_val, 2)",
        "trunc_num_neg1": "TRUNC(num_val, -1)",
        "trunc_date_day": "TRUNC(ADD_TO_DATE(dt_start, 'HH24', 14))",
        "add_to_date_days": "ADD_TO_DATE(dt_start, 'DD', 5)",
        "get_date_part_year": "GET_DATE_PART(dt_start, 'YYYY')",
        "nvl2_check": "NVL2(status_cd, 'HAS', 'NONE')",
    }

    emitted_sql: dict[str, str] = {}
    for key, expr_text in compiled_queries.items():
        resp = cli_evaluator.evaluate(
            {
                "id": f"e3_{key}",
                "mode": "expr",
                "source_lang": "informatica",
                "target_dialect": "duckdb",
                "text": expr_text,
            }
        )
        assert resp["status"] == "compiled", f"{key} failed: {resp}"
        emitted_sql[key] = resp["sql"]

    assert "CASE WHEN" not in emitted_sql["pipe_lit"]

    rows: list[
        tuple[
            int,
            str | None,
            int | None,
            int | None,
            str | None,
            int | None,
            int | None,
            float | None,
            str | None,
            str | None,
            dt.date,
        ]
    ] = [
        (
            0,
            None,
            None,
            None,
            None,
            0,
            3,
            None,
            None,
            None,
            dt.date(2024, 1, 10),
        ),
        (
            1,
            "A",
            95,
            1,
            "",
            0,
            3,
            2.5,
            "foo",
            None,
            dt.date(2024, 1, 15),
        ),
        (
            2,
            "I",
            80,
            0,
            " \t\r\n ",
            0,
            0,
            3.5,
            None,
            "bar",
            dt.date(2024, 2, 1),
        ),
        (
            3,
            "Z",
            50,
            -3,
            "abcdef",
            2,
            -1,
            -2.5,
            "ab",
            "cd",
            dt.date(2024, 3, 1),
        ),
        (
            4,
            "A",
            75,
            2,
            " a ",
            2,
            2,
            12.349,
            "",
            "z",
            dt.date(2023, 12, 28),
        ),
        (
            5,
            None,
            90,
            0,
            "banana",
            -2,
            3,
            -12.349,
            "hi",
            "!",
            dt.date(2025, 6, 15),
        ),
    ]

    connection = duckdb.connect()
    connection.execute(
        """
        CREATE TABLE infa_batch (
            row_id INT,
            status_cd VARCHAR,
            score INT,
            flag_num INT,
            raw_text VARCHAR,
            start_pos INT,
            dyn_len INT,
            num_val DOUBLE,
            left_txt VARCHAR,
            right_txt VARCHAR,
            dt_start DATE
        )
        """
    )
    connection.executemany(
        "INSERT INTO infa_batch VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )

    def fetch_col(sql_expr: str) -> list[object]:
        return [
            record[0]
            for record in connection.execute(
                f"SELECT {sql_expr} FROM infa_batch ORDER BY row_id"
            ).fetchall()
        ]

    expected_decode_null = [
        eval_infa_decode(
            row[1], None, "missing", "A", "active", "I", "inactive", "other"
        )
        for row in rows
    ]
    assert fetch_col(emitted_sql["decode_null"]) == expected_decode_null

    naive_case_null = fetch_col(
        "CASE status_cd WHEN NULL THEN 'missing' WHEN 'A' THEN 'active' WHEN 'I' THEN 'inactive' ELSE 'other' END"
    )
    assert naive_case_null != expected_decode_null

    expected_decode_true = [
        eval_infa_decode(
            True,
            row[2] is None,
            "no_score",
            (row[2] >= 90) if row[2] is not None else None,
            "A",
            (row[2] >= 75) if row[2] is not None else None,
            "B",
            "C",
        )
        for row in rows
    ]
    assert fetch_col(emitted_sql["decode_true"]) == expected_decode_true

    expected_decode_no_default = [
        eval_infa_decode(row[1], "A", 1, "I", 2) for row in rows
    ]
    assert fetch_col(emitted_sql["decode_no_default"]) == expected_decode_no_default

    expected_iif_three = [eval_infa_iif(row[3], "YES", "NO") for row in rows]
    assert fetch_col(emitted_sql["iif_three_num"]) == expected_iif_three

    expected_iif_two_str = [eval_infa_iif(row[3], "YES") for row in rows]
    assert fetch_col(emitted_sql["iif_two_str"]) == expected_iif_two_str
    naive_iif_two_null = fetch_col("CASE WHEN flag_num <> 0 THEN 'YES' ELSE NULL END")
    assert naive_iif_two_null != expected_iif_two_str

    expected_iif_two_num = [eval_infa_iif(row[3], 42) for row in rows]
    assert fetch_col(emitted_sql["iif_two_num"]) == expected_iif_two_num

    expected_iif_two_date = [
        eval_infa_iif(
            row[3],
            dt.datetime.combine(row[10] + dt.timedelta(days=1), dt.time(0, 0)),
        )
        for row in rows
    ]
    assert fetch_col(emitted_sql["iif_two_date"]) == expected_iif_two_date

    expected_substr_zero = [eval_infa_substr(row[4], 0, 3) for row in rows]
    assert fetch_col(emitted_sql["substr_zero"]) == expected_substr_zero

    naive_substr_zero = fetch_col("SUBSTRING(raw_text, 0, 3)")
    assert naive_substr_zero != expected_substr_zero

    expected_substr_neg = [eval_infa_substr(row[4], -2, 2) for row in rows]
    assert fetch_col(emitted_sql["substr_neg"]) == expected_substr_neg

    expected_substr_dyn = [eval_infa_substr(row[4], row[5], row[6]) for row in rows]
    assert fetch_col(emitted_sql["substr_dyn_len"]) == expected_substr_dyn

    naive_substr_dyn = fetch_col("SUBSTRING(raw_text, start_pos, dyn_len)")
    assert naive_substr_dyn != expected_substr_dyn

    expected_to_int_round = [eval_infa_to_integer(row[7], 0) for row in rows]
    assert fetch_col(emitted_sql["to_int_round"]) == expected_to_int_round
    assert fetch_col(emitted_sql["to_int_round_zero"]) == expected_to_int_round

    naive_double_cast = fetch_col("CAST(CAST(num_val AS DOUBLE) AS BIGINT)")
    assert naive_double_cast != expected_to_int_round

    expected_to_int_trunc = [eval_infa_to_integer(row[7], 1) for row in rows]
    assert fetch_col(emitted_sql["to_int_trunc"]) == expected_to_int_trunc
    assert naive_double_cast != expected_to_int_trunc

    expected_is_spaces = [eval_infa_is_spaces(row[4]) for row in rows]
    assert fetch_col(emitted_sql["is_spaces"]) == expected_is_spaces

    naive_trim_empty = fetch_col("TRIM(raw_text) = ''")
    assert naive_trim_empty != expected_is_spaces

    expected_concat = [eval_infa_concat(row[8], row[9]) for row in rows]
    assert fetch_col(emitted_sql["concat_cols"]) == expected_concat
    assert fetch_col(emitted_sql["pipe_cols"]) == expected_concat

    naive_ansi_pipe = fetch_col("left_txt || right_txt")
    assert naive_ansi_pipe != expected_concat

    expected_pipe_lit = [eval_infa_concat(row[8], "_", row[9]) for row in rows]
    assert fetch_col(emitted_sql["pipe_lit"]) == expected_pipe_lit

    actual_trunc_scale2 = fetch_col(emitted_sql["trunc_num_scale2"])
    expected_trunc_scale2 = [
        None if row[7] is None else float(eval_infa_trunc_numeric(row[7], 2) or 0)
        for row in rows
    ]
    assert actual_trunc_scale2 == expected_trunc_scale2

    actual_trunc_neg1 = fetch_col(emitted_sql["trunc_num_neg1"])
    expected_trunc_neg1 = [
        None if row[7] is None else float(eval_infa_trunc_numeric(row[7], -1) or 0)
        for row in rows
    ]
    assert actual_trunc_neg1 == expected_trunc_neg1

    expected_trunc_day = [dt.datetime.combine(row[10], dt.time(0, 0)) for row in rows]
    assert fetch_col(emitted_sql["trunc_date_day"]) == expected_trunc_day

    assert fetch_col(emitted_sql["replacestr_null"]) == [
        None,
        "",
        " \t\r\n ",
        "bcdef",
        "  ",
        "bnn",
    ]
    assert fetch_col(emitted_sql["get_date_part_year"]) == [
        2024,
        2024,
        2024,
        2024,
        2023,
        2025,
    ]
    assert fetch_col(emitted_sql["nvl2_check"]) == [
        "NONE",
        "HAS",
        "HAS",
        "HAS",
        "HAS",
        "NONE",
    ]

    added_dates = fetch_col(emitted_sql["add_to_date_days"])
    expected_added = [
        dt.datetime.combine(row[10] + dt.timedelta(days=5), dt.time(0, 0))
        for row in rows
    ]
    assert added_dates == expected_added


def test_informatica_secrets_collisions_lookup_stages_and_adversarial_bounds(
    cli_evaluator: CliBatchClient, instruction_meter: InstructionMeter
) -> None:
    """Verifies secret redaction, port/param collision isolation, :LKP staging, and bounded work.

    Args:
        cli_evaluator: Persistent bloodglot batch-eval client.
        instruction_meter: WebAssembly instruction meter.
    """
    for secret_decl in ("API_TOKEN", "$API_TOKEN", "$$API_TOKEN"):
        secret_resp = cli_evaluator.evaluate(
            {
                "id": "infa_secret",
                "mode": "expr",
                "source_lang": "informatica",
                "target_dialect": "duckdb",
                "text": "NVL(OVERRIDE_TOKEN, $$API_TOKEN)",
                "secret_params": [secret_decl],
            }
        )
        assert secret_resp["status"] == "compiled"
        assert "SECRET('API_TOKEN')" in secret_resp["sql"]
        assert "$$API_TOKEN" not in secret_resp["sql"]

    region_collision = cli_evaluator.evaluate(
        {
            "id": "infa_port_param_collision",
            "mode": "expr",
            "source_lang": "informatica",
            "target_dialect": "duckdb",
            "text": "IIF(ISNULL(REGION), $$REGION, REGION)",
            "params": ["$$REGION"],
        }
    )
    assert region_collision["status"] == "compiled"
    assert (
        region_collision["sql"]
        == "CASE WHEN REGION IS NULL THEN :REGION ELSE REGION END"
    )
    assert "region" in region_collision["used_columns"]

    secret_collision = cli_evaluator.evaluate(
        {
            "id": "infa_port_secret_collision",
            "mode": "expr",
            "source_lang": "informatica",
            "target_dialect": "duckdb",
            "text": "IIF(ISNULL(PASSWORD), $$PASSWORD, PASSWORD)",
            "secret_params": ["$$PASSWORD"],
        }
    )
    assert secret_collision["status"] == "compiled"
    assert (
        secret_collision["sql"]
        == "CASE WHEN PASSWORD IS NULL THEN SECRET('PASSWORD') ELSE PASSWORD END"
    )
    assert "password" in secret_collision["used_columns"]

    lkp_resp = cli_evaluator.evaluate(
        {
            "id": "infa_unconnected_lkp",
            "mode": "expr",
            "source_lang": "informatica",
            "target_dialect": "databricks",
            "text": "NVL(:LKP.LKP_EXCHANGE_RATE(CURR_CD, TXN_DT), 1.0)",
        }
    )
    assert lkp_resp["status"] == "needs_stage"
    assert lkp_resp["reason_code"] == "needs_lookup"
    assert len(lkp_resp["stages"]) == 1
    assert lkp_resp["stages"][0]["kind"] == "lookup_join"
    assert lkp_resp["stages"][0]["relation"] == "LKP_EXCHANGE_RATE"
    assert "curr_cd" in lkp_resp["used_columns"]
    assert "txn_dt" in lkp_resp["used_columns"]

    fail_closed_cases = [
        ("isnull_two_args", "ISNULL(a, b)", "arity_invalid"),
        ("decode_short", "DECODE(a, 1)", "arity_invalid"),
        ("iif_two_untyped", "IIF(flag_port, untyped_port)", "operator_ambiguous"),
        ("trunc_one_untyped", "TRUNC(untyped_port)", "operator_ambiguous"),
        ("trunc_dyn_scale", "TRUNC(x, dyn_scale)", "function_unsupported"),
        ("trunc_bad_fmt", "TRUNC(x, 'WW')", "function_unsupported"),
        ("date_diff_dd", "DATE_DIFF(d1, d2, 'DD')", "function_unsupported"),
        ("date_diff_mm", "DATE_DIFF(d1, d2, 'MM')", "function_unsupported"),
        ("date_diff_ms", "DATE_DIFF(d1, d2, 'MS')", "function_unsupported"),
        ("replacestr_ci", "REPLACESTR(0, s, 'a', 'b')", "function_unsupported"),
        ("replacestr_5args", "REPLACESTR(1, s, 'a', 'b', 'c')", "function_unsupported"),
        ("instr_neg_start", "INSTR(s, 'a', -1)", "function_unsupported"),
        ("instr_occ_two", "INSTR(s, 'a', 1, 2)", "function_unsupported"),
        ("to_char_fmt", "TO_CHAR(dt, 'YYYYMMDD')", "function_unsupported"),
        ("to_date_custom", "TO_DATE(s, 'MM/DD/YYYY')", "function_unsupported"),
        ("to_decimal_bad_scale", "TO_DECIMAL(x, 40)", "type_unsupported"),
        ("reverse_unsupported", "REVERSE(s)", "function_unsupported"),
        ("unknown_udf", "MY_CUSTOM_UDF(x)", "function_unsupported"),
        ("lkp_empty", ":LKP.LKP_RATE()", "arity_invalid"),
    ]
    for case_name, expr_text, expected_reason in fail_closed_cases:
        resp = cli_evaluator.evaluate(
            {
                "id": f"fc_{case_name}",
                "mode": "expr",
                "source_lang": "informatica",
                "target_dialect": "duckdb",
                "text": expr_text,
            }
        )
        assert resp["status"] == "failed_closed", f"{case_name}: {resp}"
        assert resp["reason_code"] == expected_reason, f"{case_name}: {resp}"

    nested_substr = "START_POS"
    for _ in range(22):
        nested_substr = f"LENGTH(SUBSTR(RAW_TXT, {nested_substr}, 2))"

    adversarial_cases = [
        ("unterm_str_64k", "'" + ("a" * 65536), "lex_unterminated"),
        ("unterm_blk_64k", "/* " + ("b" * 65536), "lex_unterminated"),
        ("deep_parens_300", ("(" * 300) + "1" + (")" * 300), "limit_depth"),
        ("nested_substr_budget", nested_substr, "limit_output_nodes"),
    ]
    for case_name, payload_text, expected_reason in adversarial_cases:
        metered = instruction_meter.compile_within_budget("informatica", payload_text)
        assert metered["reason_code"] == expected_reason, case_name

        resp = cli_evaluator.evaluate(
            {
                "id": f"adv_{case_name}",
                "mode": "expr",
                "source_lang": "informatica",
                "target_dialect": "duckdb",
                "text": payload_text,
            }
        )
        assert resp["status"] == "failed_closed", f"{case_name}: {resp}"
        assert resp["reason_code"] == expected_reason, f"{case_name}: {resp}"


def test_informatica_real_xml_corpus_sweep(cli_evaluator: CliBatchClient) -> None:
    """Sweeps every Informatica XML and extracted corpus expression across all targets.

    Args:
        cli_evaluator: Persistent bloodglot batch-eval client.
    """
    import json
    import xml.etree.ElementTree as ET

    import sqlglot
    from sqlglot import exp

    corpus_directory = REPO_ROOT / "corpus" / "etl" / "informatica_xml"
    extracted: list[tuple[str, str, str]] = []
    for xml_path in sorted(corpus_directory.rglob("*")):
        if not xml_path.is_file() or xml_path.suffix.lower() != ".xml":
            continue
        try:
            tree = ET.parse(xml_path)
        except ET.ParseError:
            continue
        for field in tree.iter("TRANSFORMFIELD"):
            expression = field.attrib.get("EXPRESSION")
            if expression and expression.strip():
                extracted.append(
                    (xml_path.name, field.attrib.get("NAME", ""), expression.strip())
                )
    assert len(extracted) >= 400

    harvested_path = (
        REPO_ROOT / "corpus" / "extracted" / "informatica_expressions.jsonl"
    )
    harvested = [
        json.loads(line)
        for line in harvested_path.read_text(encoding="utf-8").split("\n")
        if line
    ]
    assert len(harvested) == 745
    known_expressions = {expression for _, _, expression in extracted}
    extracted.extend(
        (record["corpus_path"], record["transformation_name"], record["expression"])
        for record in harvested
        if record["expression"].strip() not in known_expressions
    )

    valid_statuses = {"compiled", "needs_stage", "failed_closed"}
    total_runs = 0
    compiled_runs = 0
    complex_runs = 0
    complex_compiled = 0

    for idx, (filename, port_name, expression) in enumerate(extracted):
        is_complex = _SIMPLE_IDENT_RE.match(expression) is None
        for target_dialect in TARGET_DIALECTS:
            total_runs += 1
            if is_complex:
                complex_runs += 1
            resp = cli_evaluator.evaluate(
                {
                    "id": f"corpus_{idx}_{port_name}_{target_dialect}",
                    "mode": "expr",
                    "source_lang": "informatica",
                    "target_dialect": target_dialect,
                    "text": expression,
                }
            )
            assert resp["status"] in valid_statuses, (
                f"{filename}:{port_name} -> {target_dialect}: {resp}"
            )
            if resp["status"] == "compiled":
                compiled_runs += 1
                if is_complex:
                    complex_compiled += 1
                parsed = sqlglot.parse_one(resp["sql"], read=target_dialect)
                assert parsed is not None
                assert not isinstance(parsed, exp.Command)

    coverage = compiled_runs / total_runs
    assert coverage >= 0.90, f"expected >= 90% compilation coverage, got {coverage:.2%}"

    assert complex_runs >= 12, (
        f"expected >= 12 non-identifier complex expression runs across 4 targets, got {complex_runs}"
    )
    complex_coverage = complex_compiled / complex_runs
    assert complex_coverage >= 0.90, (
        f"expected >= 90% compilation coverage on complex expressions, got {complex_coverage:.2%}"
    )
