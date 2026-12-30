"""Independent SAP Data Services ATL reference judges and C-ABI JSON FFI verification."""

from __future__ import annotations

from collections.abc import Iterator
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import TypedDict

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
SHARED_LIB_PATH = REPO_ROOT / "build" / "libbloodglot.so"
TARGET_DIALECTS = ("databricks", "duckdb", "spark", "snowflake")
SQL_DIALECTS = (
    "tsql",
    "databricks",
    "spark",
    "duckdb",
    "snowflake",
    "oracle",
    "teradata",
    "sapopensql",
    "postgres",
    "trino",
    "bigquery",
    "redshift",
    "db2",
    "mysql",
    "hive",
    "clickhouse",
    "sqlite",
    "netezza",
)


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
    """Structured JSON evaluation response shared by batch-eval and C-ABI FFI."""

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


class CabiJsonClient:
    """Direct ctypes wrapper around libbloodglot.so and bloodglot_eval_json_into."""

    def __init__(self, shared_lib_path: Path) -> None:
        """Loads libbloodglot.so and binds C-ABI symbols and thread hooks.

        Args:
            shared_lib_path: Path to compiled libbloodglot.so shared library.
        """
        import ctypes

        self._ctypes = ctypes
        self._library = ctypes.CDLL(str(shared_lib_path))

        self._library.blood_thread_enter.argtypes = []
        self._library.blood_thread_enter.restype = ctypes.c_int32

        self._library.blood_thread_leave.argtypes = []
        self._library.blood_thread_leave.restype = None

        self._library.blood_last_trap_code.argtypes = []
        self._library.blood_last_trap_code.restype = ctypes.c_int32

        self._library.bloodglot_abi_version.argtypes = []
        self._library.bloodglot_abi_version.restype = ctypes.c_uint32

        self._library.bloodglot_eval_json_into.argtypes = [
            ctypes.POINTER(ctypes.c_uint8),
            ctypes.c_size_t,
            ctypes.POINTER(ctypes.c_uint8),
            ctypes.c_size_t,
        ]
        self._library.bloodglot_eval_json_into.restype = ctypes.c_int64

        enter_code = self._library.blood_thread_enter()
        assert enter_code == 0

    def abi_version(self) -> int:
        """Reads bloodglot_abi_version from the C-ABI shared library."""
        version = int(self._library.bloodglot_abi_version())
        assert int(self._library.blood_last_trap_code()) == 0
        return version

    def call_raw(self, request_bytes: bytes, output_capacity: int) -> tuple[int, bytes]:
        """Invokes bloodglot_eval_json_into once with a disjoint output buffer.

        Args:
            request_bytes: Raw input byte slice passed as request_json.
            output_capacity: Output buffer byte capacity, or 0 for a null-slice probe.
        """
        ctypes = self._ctypes
        input_length = len(request_bytes)
        if input_length > 0:
            input_array = (ctypes.c_uint8 * input_length).from_buffer_copy(
                request_bytes
            )
            input_pointer = ctypes.cast(input_array, ctypes.POINTER(ctypes.c_uint8))
        else:
            input_array = None
            input_pointer = ctypes.POINTER(ctypes.c_uint8)()

        if output_capacity > 0:
            output_array = (ctypes.c_uint8 * output_capacity)()
            output_pointer = ctypes.cast(output_array, ctypes.POINTER(ctypes.c_uint8))
        else:
            output_array = None
            output_pointer = ctypes.POINTER(ctypes.c_uint8)()

        result_code = int(
            self._library.bloodglot_eval_json_into(
                input_pointer,
                input_length,
                output_pointer,
                output_capacity,
            )
        )
        assert int(self._library.blood_last_trap_code()) == 0

        if result_code > 0 and output_array is not None:
            return result_code, bytes(output_array[:result_code])
        return result_code, b""

    def evaluate(
        self, payload: dict[str, object], initial_capacity: int = 8
    ) -> EvalResponse:
        """Evaluates a JSON payload via FFI, exercising resize when needed.

        Args:
            payload: Request dictionary serialized as UTF-8 JSON.
            initial_capacity: Initial buffer size to test -(needed + 1000) resizing.
        """
        import json

        encoded = json.dumps(payload).encode("utf-8")
        first_code, first_bytes = self.call_raw(encoded, initial_capacity)
        if first_code >= 0:
            return json.loads(first_bytes.decode("utf-8"))

        assert first_code < -1000, f"unexpected negative FFI return code: {first_code}"
        needed_bytes = -first_code - 1000
        assert needed_bytes > initial_capacity

        second_code, second_bytes = self.call_raw(encoded, needed_bytes)
        assert second_code == needed_bytes
        return json.loads(second_bytes.decode("utf-8"))

    def close(self) -> None:
        """Leaves the Blood foreign thread runtime cleanly."""
        self._library.blood_thread_leave()


def eval_bods_ifthenelse(
    condition: bool | int | None,
    true_value: object,
    false_value: object,
) -> object:
    """Evaluates SAP Data Services ifthenelse under three-valued boolean semantics.

    Args:
        condition: Boolean condition, integer flag, or None.
        true_value: Result returned when condition is truthy.
        false_value: Result returned when condition is False, 0, or None.
    """
    if condition is None:
        return false_value

    if isinstance(condition, bool):
        return true_value if condition else false_value

    return true_value if condition != 0 else false_value


def eval_bods_decode(*arguments: object) -> object:
    """Evaluates SAP Data Services decode over ordered boolean condition pairs and default.

    Args:
        *arguments: Alternating (condition_i, value_i) pairs followed by default_value.
    """
    if len(arguments) < 3 or len(arguments) % 2 == 0:
        msg = "SAP Data Services decode requires an odd argument count >= 3"
        raise ValueError(msg)

    pair_limit = len(arguments) - 1
    index = 0
    while index < pair_limit:
        condition = arguments[index]
        candidate = arguments[index + 1]
        if condition is True or (
            isinstance(condition, int)
            and not isinstance(condition, bool)
            and condition != 0
        ):
            return candidate
        index += 2

    return arguments[-1]


def eval_bods_substr(
    value: str | None,
    start: int | None,
    length: int | None,
) -> str | None:
    """Evaluates SAP Data Services 1-based substr with zero-start normalization.

    Args:
        value: Input string or None.
        start: 1-based start offset where 0 is normalized to 1, or negative from end.
        length: Maximum character count to extract.
    """
    if value is None or start is None or length is None:
        return None

    if length <= 0:
        return ""

    effective_start = 1 if start == 0 else start
    if effective_start > 0:
        zero_based = effective_start - 1
        return value[zero_based : zero_based + length]

    from_end = len(value) + effective_start
    if from_end < 0:
        effective_length = length + from_end
        if effective_length <= 0:
            return ""
        return value[0:effective_length]

    return value[from_end : from_end + length]


def eval_bods_trim_blanks(value: str | None, side: str = "left") -> str | None:
    """Evaluates SAP Data Services ltrim_blanks and rtrim_blanks over spaces and tabs.

    Args:
        value: Input text or None.
        side: Either 'left' for leading trim or 'right' for trailing trim.
    """
    if value is None:
        return None

    if side == "left":
        return value.lstrip(" \t")

    if side == "right":
        return value.rstrip(" \t")

    msg = f"unsupported trim side: {side}"
    raise ValueError(msg)


@pytest.fixture(scope="module")
def cli_evaluator() -> Iterator[CliBatchClient]:
    """Builds bloodglot CLI if missing and yields a persistent JSONL client."""
    import subprocess

    if not BINARY_PATH.exists():
        subprocess.run(["just", "cli"], cwd=REPO_ROOT, check=True)

    client = CliBatchClient(BINARY_PATH)
    yield client
    client.close()


@pytest.fixture(scope="module")
def cabi_evaluator() -> Iterator[CabiJsonClient]:
    """Builds libbloodglot.so if missing and yields a ctypes C-ABI client."""
    import subprocess

    if not SHARED_LIB_PATH.exists():
        subprocess.run(["just", "cabi"], cwd=REPO_ROOT, check=True)

    client = CabiJsonClient(SHARED_LIB_PATH)
    yield client
    client.close()


def test_atl_e0_sqlglot_multi_dialect_parse_acceptance(
    cli_evaluator: CliBatchClient,
) -> None:
    """Verifies ATL expressions compile and parse cleanly in sqlglot across all four target dialects.

    Args:
        cli_evaluator: Persistent bloodglot batch-eval client.
    """
    import sqlglot
    from sqlglot import exp

    atl_cases: list[tuple[str, str, dict[str, str]]] = [
        ("two_part_col", "Query.AMOUNT + 10 * 2", {}),
        ("merge_transform_col", "Merge.AMOUNT", {}),
        ("merge_slash_col", 'Merge."/BIC/MAT_CODE"', {}),
        ("three_part_col", "Mapping1.ORDERS.GROSS_AMT - Mapping1.ORDERS.TAX_AMT", {}),
        ("quoted_path", 'cast("Source View"."Net Value", \'double\') / 2.5', {}),
        ("global_var", "$G_START_DATE", {}),
        ("string_escapes", "'it''s' || ' ' || 'it\\'s'", {}),
        (
            "predicates",
            "Query.A != 0 AND Query.B <> 'X' AND NOT Query.C IS NULL AND Query.D IN ('A', 'B') AND Query.E NOT BETWEEN 1 AND 5 AND Query.F LIKE 'AB%'",
            {},
        ),
        ("ifthenelse", "ifthenelse(Query.QTY > 0, Query.PRICE * Query.QTY, 0)", {}),
        (
            "decode_multi",
            "decode(Query.TIER = 'GOLD', 100, Query.TIER = 'SILVER', 50, 10)",
            {},
        ),
        ("nvl_call", "nvl(Query.NICKNAME, Query.FIRST_NAME)", {}),
        ("trim_blanks_l", "ltrim_blanks(Query.RAW_CODE)", {}),
        ("trim_blanks_l_ext", "ltrim_blanks_ext(Query.RAW_CODE)", {}),
        ("trim_blanks_r", "rtrim_blanks(Query.RAW_CODE)", {}),
        ("trim_blanks_r_ext", "rtrim_blanks_ext(Query.RAW_CODE)", {}),
        ("ltrim_rtrim", "ltrim(rtrim(Query.CODE, '0'), ' ')", {}),
        (
            "scalar_math_str",
            "upper(lower(Query.NAME)) || cast(abs(ceil(floor(round(trunc(Query.VAL, 2), 1)))), 'varchar(30)')",
            {},
        ),
        ("substr_zero_lit", "substr(Query.CODE, 0, 3)", {}),
        ("substr_dynamic", "substr(Query.CODE, Query.START_POS, 4)", {}),
        (
            "replace_word_index",
            "replace_substr(word_ext(Query.PATH, 2, '/'), '-', '_')",
            {},
        ),
        ("index_pos_one", "index(Query.EMAIL, '@', 1)", {}),
        ("pad_calls", "lpad(rpad(Query.CODE, 6), 8, '0')", {}),
        ("cast_decimal", "cast(Query.RAW_AMT, 'decimal(18, 4)')", {}),
        (
            "cast_int_typed",
            "cast(Query.RAW_COUNT, 'integer')",
            {"query.raw_count": "VARCHAR"},
        ),
        (
            "cast_bigint_typed",
            "cast(Query.RAW_ID, 'bigint')",
            {"query.raw_id": "DECIMAL(18, 2)"},
        ),
        (
            "cast_temporal",
            "ifthenelse(cast(Query.DT, 'date') <= cast(Query.TS, 'datetime'), sysdate(), cast(Query.TS2, 'timestamp'))",
            {},
        ),
    ]

    for case_name, atl_text, column_types in atl_cases:
        for target_dialect in TARGET_DIALECTS:
            request: dict[str, object] = {
                "id": f"e0_{case_name}_{target_dialect}",
                "mode": "expr",
                "source_lang": "atl",
                "target_dialect": target_dialect,
                "text": atl_text,
            }
            if column_types:
                request["column_types"] = column_types

            response = cli_evaluator.evaluate(request)
            assert response["status"] == "compiled", (
                f"{case_name} -> {target_dialect} failed: {response}"
            )
            assert len(response["fingerprint_sha256"]) == 64

            parsed_tree = sqlglot.parse_one(response["sql"], read=target_dialect)
            assert parsed_tree is not None
            assert not isinstance(parsed_tree, exp.Command), (
                f"{case_name} -> {target_dialect} emitted Command: {response['sql']}"
            )

    clean_fp = cli_evaluator.evaluate(
        {
            "id": "fp_base",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "ifthenelse(Query.AMT > 0, Query.AMT, 0)",
        }
    )
    commented_fp = cli_evaluator.evaluate(
        {
            "id": "fp_formatted",
            "mode": "expr",
            "source_lang": "bods",
            "target_dialect": "duckdb",
            "text": "# leading comment\n// line comment\n/* block */ IFTHENELSE( (query.amt > 0) , QUERY.AMT , 0 )",
        }
    )
    assert clean_fp["status"] == "compiled"
    assert commented_fp["status"] == "compiled"
    assert clean_fp["fingerprint_sha256"] == commented_fp["fingerprint_sha256"]


def test_atl_e2_e3_duckdb_execution_matches_bods_reference_and_rejects_mutations(
    cli_evaluator: CliBatchClient,
) -> None:
    """Executes lowered ATL expressions in live DuckDB and compares row-for-row with BODS reference evaluators.

    Args:
        cli_evaluator: Persistent bloodglot batch-eval client.
    """
    import duckdb

    substr_zero_resp = cli_evaluator.evaluate(
        {
            "id": "e3_substr_zero",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "substr(raw_text, 0, 3)",
        }
    )
    substr_dyn_resp = cli_evaluator.evaluate(
        {
            "id": "e3_substr_dyn",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "substr(raw_text, start_pos, 3)",
        }
    )
    decode_resp = cli_evaluator.evaluate(
        {
            "id": "e3_decode",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "decode(score >= 90, 'A', score >= 75, 'B', score >= 60, 'C', 'F')",
        }
    )
    ifthenelse_resp = cli_evaluator.evaluate(
        {
            "id": "e3_ifthenelse",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "ifthenelse(active_flag = 1, 'ACTIVE', 'INACTIVE')",
        }
    )
    ltrim_resp = cli_evaluator.evaluate(
        {
            "id": "e3_ltrim_blanks",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "ltrim_blanks(raw_text)",
        }
    )
    ltrim_ext_resp = cli_evaluator.evaluate(
        {
            "id": "e3_ltrim_blanks_ext",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "ltrim_blanks_ext(raw_text)",
        }
    )
    rtrim_base_resp = cli_evaluator.evaluate(
        {
            "id": "e3_rtrim_blanks",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "rtrim_blanks(raw_text)",
        }
    )
    rtrim_resp = cli_evaluator.evaluate(
        {
            "id": "e3_rtrim_blanks_ext",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "rtrim_blanks_ext(raw_text)",
        }
    )
    decimal_cast_resp = cli_evaluator.evaluate(
        {
            "id": "e3_cast_dec",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "cast(dec_text, 'decimal(18,4)')",
        }
    )
    string_ops_resp = cli_evaluator.evaluate(
        {
            "id": "e3_string_ops",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "lpad(word_ext(replace_substr(nvl(path_text, 'a-b/c-d'), '-', '_'), 2, '/'), 5, '0')",
        }
    )
    index_escape_resp = cli_evaluator.evaluate(
        {
            "id": "e3_index_escape",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "ifthenelse('it''s' = 'it\\'s', index(raw_text, 'ab', 1), -1)",
        }
    )

    for compiled in (
        substr_zero_resp,
        substr_dyn_resp,
        decode_resp,
        ifthenelse_resp,
        ltrim_resp,
        ltrim_ext_resp,
        rtrim_base_resp,
        rtrim_resp,
        decimal_cast_resp,
        string_ops_resp,
        index_escape_resp,
    ):
        assert compiled["status"] == "compiled", f"unexpected failure: {compiled}"

    rows: list[
        tuple[
            int, str | None, int | None, int | None, int | None, str | None, str | None
        ]
    ] = [
        (0, None, 0, None, None, None, None),
        (1, "", 0, 95, 1, "0.0000", "x-1/y-2/z-3"),
        (2, "abcdef", 0, 90, 1, "123.45678", "p-q/r-s"),
        (3, "ab", 2, 75, 0, "-42.12504", None),
        (4, " \t\tabcdef \t ", 1, 60, 0, "999999.99991", "m/n"),
        (5, "\t  hello\tworld\t  ", 12, 40, 2, "0.00009", "u/vwx"),
    ]

    connection = duckdb.connect()
    connection.execute(
        """
        CREATE TABLE bods_batch (
            row_id INT,
            raw_text VARCHAR,
            start_pos INT,
            score INT,
            active_flag INT,
            dec_text VARCHAR,
            path_text VARCHAR
        )
        """
    )
    connection.executemany(
        "INSERT INTO bods_batch VALUES (?, ?, ?, ?, ?, ?, ?)",
        rows,
    )

    actual_substr_zero = [
        record[0]
        for record in connection.execute(
            f"SELECT {substr_zero_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    expected_substr_zero = [eval_bods_substr(row[1], 0, 3) for row in rows]
    assert actual_substr_zero == expected_substr_zero

    naive_substr_zero = [
        record[0]
        for record in connection.execute(
            "SELECT SUBSTRING(raw_text, 0, 3) FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    assert naive_substr_zero != expected_substr_zero

    actual_substr_dyn = [
        record[0]
        for record in connection.execute(
            f"SELECT {substr_dyn_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    expected_substr_dyn = [eval_bods_substr(row[1], row[2], 3) for row in rows]
    assert actual_substr_dyn == expected_substr_dyn

    actual_decode = [
        record[0]
        for record in connection.execute(
            f"SELECT {decode_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    expected_decode = [
        eval_bods_decode(
            (row[3] >= 90) if row[3] is not None else None,
            "A",
            (row[3] >= 75) if row[3] is not None else None,
            "B",
            (row[3] >= 60) if row[3] is not None else None,
            "C",
            "F",
        )
        for row in rows
    ]
    assert actual_decode == expected_decode

    actual_ifthenelse = [
        record[0]
        for record in connection.execute(
            f"SELECT {ifthenelse_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    expected_ifthenelse = [
        eval_bods_ifthenelse(
            (row[4] == 1) if row[4] is not None else None,
            "ACTIVE",
            "INACTIVE",
        )
        for row in rows
    ]
    assert actual_ifthenelse == expected_ifthenelse

    actual_ltrim = [
        record[0]
        for record in connection.execute(
            f"SELECT {ltrim_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    expected_ltrim = [eval_bods_trim_blanks(row[1], side="left") for row in rows]
    assert actual_ltrim == expected_ltrim

    naive_ltrim = [
        record[0]
        for record in connection.execute(
            "SELECT LTRIM(raw_text) FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    assert naive_ltrim != expected_ltrim

    actual_ltrim_ext = [
        record[0]
        for record in connection.execute(
            f"SELECT {ltrim_ext_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    assert actual_ltrim_ext == expected_ltrim

    actual_rtrim_base = [
        record[0]
        for record in connection.execute(
            f"SELECT {rtrim_base_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    actual_rtrim = [
        record[0]
        for record in connection.execute(
            f"SELECT {rtrim_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    expected_rtrim = [eval_bods_trim_blanks(row[1], side="right") for row in rows]
    assert actual_rtrim_base == expected_rtrim
    assert actual_rtrim == expected_rtrim

    actual_decimals = [
        record[0]
        for record in connection.execute(
            f"SELECT {decimal_cast_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    expected_decimals = [
        None
        if row[5] is None
        else Decimal(row[5]).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
        for row in rows
    ]
    assert actual_decimals == expected_decimals

    actual_string_ops = [
        record[0]
        for record in connection.execute(
            f"SELECT {string_ops_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    assert actual_string_ops == [
        "00c_d",
        "00y_2",
        "00r_s",
        "00c_d",
        "0000n",
        "00vwx",
    ]

    actual_index_vals = [
        record[0]
        for record in connection.execute(
            f"SELECT {index_escape_resp['sql']} FROM bods_batch ORDER BY row_id"
        ).fetchall()
    ]
    assert actual_index_vals == [None, 0, 1, 1, 4, 0]


def test_atl_secrets_lookup_ext_staging_and_fail_closed_contracts(
    cli_evaluator: CliBatchClient,
) -> None:
    """Verifies secret redaction, lookup_ext stage descriptors, and fail-closed reason codes.

    Args:
        cli_evaluator: Persistent bloodglot batch-eval client.
    """
    for secret_declaration in ("G_SECRET_TOKEN", "$G_SECRET_TOKEN"):
        secret_resp = cli_evaluator.evaluate(
            {
                "id": "atl_secret",
                "mode": "expr",
                "source_lang": "atl",
                "target_dialect": "duckdb",
                "text": "nvl(Query.TOKEN_OVERRIDE, $G_SECRET_TOKEN)",
                "secret_params": [secret_declaration],
            }
        )
        assert secret_resp["status"] == "compiled"
        assert "SECRET('G_SECRET_TOKEN')" in secret_resp["sql"]
        assert "$G_SECRET_TOKEN" not in secret_resp["sql"]

    bracket_lookup_resp = cli_evaluator.evaluate(
        {
            "id": "atl_lookup_bracket",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": "lookup_ext([DS_WAREHOUSE.DIM_CUSTOMER, 'PRE_LOAD_CACHE', 'MAX'], [CUSTOMER_TIER], ['STANDARD'], [CUSTOMER_ID, '=', Query.CUSTOMER_ID])",
        }
    )
    assert bracket_lookup_resp["status"] == "needs_stage"
    assert bracket_lookup_resp["reason_code"] == "needs_lookup"
    assert len(bracket_lookup_resp["stages"]) == 1
    assert bracket_lookup_resp["stages"][0]["kind"] == "bods_lookup_ext"
    assert bracket_lookup_resp["stages"][0]["relation"] == "DS_WAREHOUSE.DIM_CUSTOMER"
    assert bracket_lookup_resp["stages"][0]["default_sql"] == "'STANDARD'"
    assert "query.customer_id" in bracket_lookup_resp["used_columns"]

    fail_closed_cases = [
        ("decode_short", "decode(Query.A = 1, 'one')", "arity_invalid"),
        (
            "decode_even",
            "decode(Query.A = 1, 'one', Query.A = 2, 'two')",
            "arity_invalid",
        ),
        ("index_offset_two", "index(Query.S, 'abc', 2)", "function_unsupported"),
        (
            "index_offset_dyn",
            "index(Query.S, 'abc', Query.POS)",
            "function_unsupported",
        ),
        ("cast_non_literal", "cast(Query.X, Query.TYPE_NAME)", "type_unsupported"),
        ("cast_unknown_type", "cast(Query.X, 'xml_document')", "type_unsupported"),
        ("cast_bad_precision", "cast(Query.X, 'decimal(45, 2)')", "type_unsupported"),
        ("unmapped_sql_fn", "sql('DS_MAIN', 'SELECT 1')", "function_unsupported"),
        (
            "unmapped_to_date",
            "to_date(Query.RAW_DT, 'YYYYMMDD')",
            "function_unsupported",
        ),
        ("malformed_lookup", "lookup_ext()", "arity_invalid"),
    ]

    for case_id, atl_expr, expected_reason in fail_closed_cases:
        failed = cli_evaluator.evaluate(
            {
                "id": case_id,
                "mode": "expr",
                "source_lang": "atl",
                "target_dialect": "duckdb",
                "text": atl_expr,
            }
        )
        assert failed["status"] == "failed_closed", (
            f"{case_id} did not fail closed: {failed}"
        )
        assert failed["reason_code"] == expected_reason
        assert failed["sql"] == ""
        assert len(failed["diagnostics"]) >= 1


def test_cabi_eval_json_into_ffi_across_all_frontends_and_buffer_resize(
    cabi_evaluator: CabiJsonClient,
    cli_evaluator: CliBatchClient,
) -> None:
    """Tests bloodglot_eval_json_into via ctypes across SQL and every frontend including buffer resize.

    Args:
        cabi_evaluator: Direct ctypes client for libbloodglot.so.
        cli_evaluator: Subprocess batch-eval client for parity verification.
    """
    import json

    assert cabi_evaluator.abi_version() == 1

    ffi_requests: list[dict[str, object]] = [
        {
            "id": "ffi_sql",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "duckdb",
            "text": "WITH base AS (SELECT id, amt FROM sales.invoices WHERE status = 'OPEN') SELECT TOP (5) ISNULL(id, 0) AS invoice_id, CAST(amt AS MONEY) AS total_amt FROM base",
        },
        {
            "id": "ffi_datastage",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": "duckdb",
            "text": "Trim(InLink.RAW_NAME) : ':' : #SECRET_KEY#",
            "secret_params": ["SECRET_KEY"],
        },
        {
            "id": "ffi_m_query",
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": "duckdb",
            "text": "let rounded = Number.Round([unit_price], 0) in if [unit_price] = null then 0 else rounded",
        },
        {
            "id": "ffi_atl_compiled",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "snowflake",
            "text": "decode(Query.QTY > 0, substr(ltrim_blanks(Query.SKU), 0, 4), $G_FALLBACK_SECRET)",
            "secret_params": ["G_FALLBACK_SECRET"],
        },
        {
            "id": "ffi_atl_stage",
            "mode": "expr",
            "source_lang": "bods",
            "target_dialect": "databricks",
            "text": "lookup_ext(dim_product, Query.PRODUCT_CODE, 'UNASSIGNED')",
        },
        {
            "id": "ffi_informatica",
            "mode": "expr",
            "source_lang": "informatica",
            "target_dialect": "databricks",
            "text": "IIF(ISNULL(CODE), $$DEFAULT_CODE, TO_CHAR(INSTR(CODE, '-')))",
            "secret_params": ["$$DEFAULT_CODE"],
        },
        {
            "id": "ffi_ssis",
            "mode": "expr",
            "source_lang": "ssis",
            "target_dialect": "snowflake",
            "text": 'FINDSTRING([Code], "-", 1) > 0 ? (DT_WSTR, 3)[Code] : @[User::Fallback]',
        },
        {
            "id": "ffi_bigquery",
            "mode": "stmt",
            "source_lang": "bigquery",
            "target_dialect": "redshift",
            "text": "SELECT STRPOS(code, '-') AS pos, CAST(id AS STRING) AS id_text FROM `proj.sales.orders` LIMIT 5",
        },
        {
            "id": "ffi_dax",
            "mode": "expr",
            "source_lang": "dax",
            "target_dialect": "snowflake",
            "text": 'IF([Qty] = 0, [ApiSecret], TRIM([Name]) & "-")',
            "column_types": {"Qty": "INTEGER"},
            "secret_params": ["ApiSecret"],
        },
        {
            "id": "ffi_dax_stage",
            "mode": "expr",
            "source_lang": "powerbi_dax",
            "target_dialect": "databricks",
            "text": "CALCULATE([Total Sales], 'Date'[Year] = 2024)",
        },
        {
            "id": "ffi_abap",
            "mode": "expr",
            "source_lang": "abap",
            "target_dialect": "databricks",
            "text": "IF SOURCE_FIELDS-loekz <> 'X'. RESULT = |C-{ SOURCE_FIELDS-kunnr }|. ELSE. RESULT = SOURCE_FIELDS-matnr+2(4). ENDIF.",
        },
        {
            "id": "ffi_abap_conversion_exit",
            "mode": "expr",
            "source_lang": "bw_abap",
            "target_dialect": "duckdb",
            "text": "CALL FUNCTION 'CONVERSION_EXIT_ALPHA_INPUT' EXPORTING input = SOURCE_FIELDS-matnr IMPORTING output = RESULT.",
            "column_types": {"RESULT": "CHAR(18)"},
        },
        {
            "id": "ffi_clickhouse",
            "mode": "stmt",
            "source_lang": "clickhouse",
            "target_dialect": "sqlite",
            "text": "SELECT ifNull(note, 'x') AS note, multiIf(qty > 5, 'big', 'small') AS size FROM events ORDER BY qty DESC",
        },
        {
            "id": "ffi_sqlite",
            "mode": "stmt",
            "source_lang": "sqlite",
            "target_dialect": "netezza",
            "text": "SELECT IFNULL([label], 'none') AS label, INSTR(code, '-') AS pos FROM items ORDER BY id LIMIT 3",
        },
        {
            "id": "ffi_netezza",
            "mode": "stmt",
            "source_lang": "netezza",
            "target_dialect": "clickhouse",
            "text": "SELECT NVL2(code, 'set', 'unset') AS state, qty::BIGINT AS qty FROM admin.sales ORDER BY qty",
            "column_types": {"qty": "INTEGER"},
        },
    ]
    ffi_requests.extend(
        {
            "id": f"ffi_{source_dialect}_to_{target_dialect}",
            "mode": "stmt",
            "source_lang": source_dialect,
            "target_dialect": target_dialect,
            "text": "SELECT COALESCE(code, 'x') AS code FROM orders WHERE id > 1",
        }
        for source_dialect, target_dialect in zip(
            SQL_DIALECTS, SQL_DIALECTS[1:] + SQL_DIALECTS[:1], strict=True
        )
    )
    expected_sql_parts = {
        "ffi_informatica": ("INSTR(CODE, '-')", "SECRET('DEFAULT_CODE')"),
        "ffi_ssis": ("CHARINDEX('-', Code)", ":User_Fallback"),
        "ffi_bigquery": ("STRPOS(code, '-')", "FROM proj.sales.orders"),
        "ffi_dax": ("COALESCE(Qty, 0) = 0", "SECRET('ApiSecret')"),
        "ffi_abap": ("source_fields.loekz IS NULL OR", "source_fields.matnr"),
        "ffi_abap_conversion_exit": ("LPAD(", "CAST(18 AS INT)"),
        "ffi_clickhouse": ("COALESCE(note, 'x')", "CASE WHEN qty > 5"),
        "ffi_sqlite": ("COALESCE(\"label\", 'none')", "INSTR(code, '-')"),
        "ffi_netezza": ("CASE WHEN code IS NOT NULL", "Nullable(Int64)"),
        **{
            f"ffi_{source_dialect}_to_{target_dialect}": ("COALESCE(code, 'x')",)
            for source_dialect, target_dialect in zip(
                SQL_DIALECTS, SQL_DIALECTS[1:] + SQL_DIALECTS[:1], strict=True
            )
        },
    }
    expected_stage_kinds = {
        "ffi_atl_stage": "bods_lookup_ext",
        "ffi_dax_stage": "filtered_measure",
    }

    for request_payload in ffi_requests:
        if str(request_payload.get("target_dialect", "")) not in {
            "databricks",
            "duckdb",
            "spark",
            "snowflake",
        }:
            request_payload["allow_unverified_target"] = True
        raw_request = json.dumps(request_payload).encode("utf-8")
        probe_code, _ = cabi_evaluator.call_raw(raw_request, 0)
        assert probe_code < -1000
        exact_needed = -probe_code - 1000

        written_count, raw_output = cabi_evaluator.call_raw(raw_request, exact_needed)
        assert written_count == exact_needed

        ffi_response: EvalResponse = json.loads(raw_output.decode("utf-8"))
        cli_response = cli_evaluator.evaluate(request_payload)
        assert ffi_response == cli_response
        for sql_part in expected_sql_parts.get(ffi_response["id"], ()):
            assert ffi_response["status"] == "compiled", ffi_response
            assert sql_part in ffi_response["sql"]
        if ffi_response["id"] in expected_stage_kinds:
            assert ffi_response["status"] == "needs_stage", ffi_response
            assert [stage["kind"] for stage in ffi_response["stages"]] == [
                expected_stage_kinds[ffi_response["id"]]
            ]

    utf8_code, _ = cabi_evaluator.call_raw(b"\xff\xfe{invalid_utf8", 256)
    assert utf8_code == -1

    malformed_code, malformed_bytes = cabi_evaluator.call_raw(b"{not valid json", 512)
    assert malformed_code > 0
    malformed_payload: EvalResponse = json.loads(malformed_bytes.decode("utf-8"))
    assert malformed_payload["status"] == "failed_closed"
    assert malformed_payload["reason_code"] == "invalid_request"

    unverified_req = json.dumps(
        {
            "id": "ffi_unverified_default",
            "mode": "stmt",
            "source_lang": "tsql",
            "target_dialect": "oracle",
            "text": "SELECT TOP 5 a FROM dbo.orders",
        }
    ).encode("utf-8")
    unverified_code, unverified_bytes = cabi_evaluator.call_raw(unverified_req, 2048)
    assert unverified_code > 0
    unverified_payload: EvalResponse = json.loads(unverified_bytes.decode("utf-8"))
    assert unverified_payload["status"] == "failed_closed"
    assert unverified_payload["reason_code"] == "unsupported_dialect"
    assert unverified_payload["sql"] == ""
    assert unverified_payload["physical_tables"] == ["dbo.orders"]
    assert len(unverified_payload["fingerprint_sha256"]) == 64


def test_atl_adversarial_budgets_fail_closed_under_50ms(
    cli_evaluator: CliBatchClient,
    cabi_evaluator: CabiJsonClient,
) -> None:
    """Verifies adversarial ATL depth, unterminated tokens, and output node budgets fail closed in under 50 ms.

    Args:
        cli_evaluator: Persistent bloodglot batch-eval client.
        cabi_evaluator: Direct ctypes client for libbloodglot.so.
    """
    import time

    deep_parens = "(" * 400 + "1" + ")" * 400
    unterminated_single = "'" + ("a" * 65536)
    unterminated_double = '"' + ("b" * 65536)
    unterminated_comment = "/*" + ("c" * 65536)

    nested_substr = "Query.OFFSET_VAL"
    for _ in range(22):
        nested_substr = f"length(substr(Query.PAYLOAD, {nested_substr}, 2))"

    adversarial_cases = [
        ("atl_adv_depth", deep_parens, "limit_depth"),
        ("atl_adv_single_quote", unterminated_single, "lex_unterminated"),
        ("atl_adv_double_quote", unterminated_double, "lex_unterminated"),
        ("atl_adv_block_comment", unterminated_comment, "lex_unterminated"),
        ("atl_adv_output_nodes", nested_substr, "limit_output_nodes"),
    ]

    for case_id, payload_text, expected_reason in adversarial_cases:
        request: dict[str, object] = {
            "id": case_id,
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": payload_text,
        }

        cli_started = time.perf_counter()
        cli_resp = cli_evaluator.evaluate(request)
        cli_elapsed_ms = (time.perf_counter() - cli_started) * 1000.0
        assert cli_resp["status"] == "failed_closed"
        assert cli_resp["reason_code"] == expected_reason
        assert cli_resp["sql"] == ""
        assert cli_elapsed_ms < 50.0, f"CLI {case_id} took {cli_elapsed_ms:.2f} ms"

        ffi_started = time.perf_counter()
        ffi_resp = cabi_evaluator.evaluate(request, initial_capacity=1024)
        ffi_elapsed_ms = (time.perf_counter() - ffi_started) * 1000.0
        assert ffi_resp["status"] == "failed_closed"
        assert ffi_resp["reason_code"] == expected_reason
        assert ffi_resp["sql"] == ""
        assert ffi_elapsed_ms < 50.0, f"FFI {case_id} took {ffi_elapsed_ms:.2f} ms"


def test_caller_depth_limits_never_exceed_256(
    cli_evaluator: CliBatchClient,
    cabi_evaluator: CabiJsonClient,
) -> None:
    """Checks that no caller can raise the nesting limit through the CLI or the C ABI.

    Args:
        cli_evaluator: Persistent bloodglot batch-eval client.
        cabi_evaluator: Direct ctypes client for libbloodglot.so.
    """
    nested_text = "(" * 5_000 + "1" + ")" * 5_000
    for source_lang in (
        "duckdb",
        "datastage",
        "m_query",
        "atl",
        "informatica",
        "ssis",
        "dax",
        "abap",
        "clickhouse",
        "sqlite",
        "netezza",
    ):
        request: dict[str, object] = {
            "id": source_lang,
            "mode": "expr",
            "source_lang": source_lang,
            "target_dialect": "duckdb",
            "text": nested_text,
            "max_depth": 100_000,
        }
        cli_response = cli_evaluator.evaluate(request)
        assert cli_response["reason_code"] == "limit_depth", source_lang
        assert cabi_evaluator.evaluate(request) == cli_response
