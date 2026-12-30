"""Closed compiler-surface coverage audit over every IR operator, builtin, and data type."""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path
from typing import NamedTuple

import pytest
from conftest import compile_request, compile_sql
from test_corpus_truth_vectors import (
    BINARY_PATH,
    REPO_ROOT,
    VECTORS,
    _evaluate_batch,
    _request_payload,
)
from test_external_judges import BatchEvaluatorClient

META_PATH = REPO_ROOT / "pkg" / "ir" / "src" / "meta.blood"
NODES_PATH = REPO_ROOT / "pkg" / "ir" / "src" / "nodes.blood"
TYPES_PATH = REPO_ROOT / "pkg" / "ir" / "src" / "types.blood"
DATABRICKS_SNAPSHOT_PATH = Path(__file__).parent / "e4_databricks_2026_49.json"
SNOWFLAKE_SNAPSHOT_PATH = Path(__file__).parent / "snowflake_10_44.json"

VECTORS_BY_ID = {vector["id"]: vector for vector in VECTORS}
DATABRICKS_SNAPSHOT = json.loads(DATABRICKS_SNAPSHOT_PATH.read_text(encoding="utf-8"))
SNOWFLAKE_SNAPSHOT = json.loads(SNOWFLAKE_SNAPSHOT_PATH.read_text(encoding="utf-8"))

MAXIMUM_EXCLUDED_VARIANTS = 6


class CorpusWitness(NamedTuple):
    """Reference to an existing truth vector or live-recorded engine probe."""

    source: str
    key: str
    target_dialect: str


class CompiledWitness(NamedTuple):
    """Direct compiler probe for a supported IR variant."""

    source_lang: str
    target_dialect: str
    mode: str
    text: str
    expected_token: str


EXCLUDED_VARIANTS: dict[str, str] = {
    "DataType.Null": "Internal IR type sentinel for untyped NULL literals.",
    "DataType.Unknown": "Internal IR sentinel for unresolved expression types.",
    "VendorOp.ConversionExit": "Unmapped ABAP conversion exits fail closed by contract.",
    "VendorOp.StageHole": "Internal placeholder emitted for NeedsStage lookup joins.",
}

CORPUS_WITNESSES: dict[str, CorpusWitness] = {
    "BinaryOp.Add": CorpusWitness("vector", "datastage_null_to_zero", "duckdb"),
    "BinaryOp.Concat": CorpusWitness("vector", "postgres_pipe_propagates_null", "duckdb"),
    "BinaryOp.Div": CorpusWitness("vector", "tsql_integer_division", "duckdb"),
    "BinaryOp.Eq": CorpusWitness("snowflake_scalar", "binary_equality", "duckdb"),
    "BinaryOp.Gt": CorpusWitness("vector", "atl_ifthenelse_null_condition", "duckdb"),
    "BinaryOp.Gte": CorpusWitness("vector", "informatica_decode_true_first_match", "duckdb"),
    "BinaryOp.InList": CorpusWitness("vector", "postgres_not_in_with_null_is_empty", "duckdb"),
    "BinaryOp.IntDiv": CorpusWitness("databricks_scalar", "integer_div", "duckdb"),
    "BinaryOp.Like": CorpusWitness("vector", "postgres_like_backslash_escape", "duckdb"),
    "BinaryOp.Lt": CorpusWitness("vector", "tsql_recursive_cte_without_keyword", "duckdb"),
    "BinaryOp.Mod": CorpusWitness("vector", "sqlite_remainder_keeps_dividend_sign", "duckdb"),
    "BinaryOp.Mul": CorpusWitness("vector", "m_query_scalar_let_binding", "duckdb"),
    "BinaryOp.Neq": CorpusWitness("vector", "abap_inequality_reads_null_as_initial", "duckdb"),
    "BinaryOp.Or": CorpusWitness("vector", "snowflake_average_of_integers", "duckdb"),
    "BinaryOp.RegexMatch": CorpusWitness("snowflake_scalar", "rlike_is_anchored", "duckdb"),
    "BinaryOp.SafeDiv": CorpusWitness("vector", "databricks_try_divide_by_zero", "duckdb"),
    "BuiltinFunc.AddMonths": CorpusWitness("databricks_scalar", "add_months_clamps", "duckdb"),
    "BuiltinFunc.ArrayCompact": CorpusWitness("databricks_scalar", "array_compact_nulls", "duckdb"),
    "BuiltinFunc.Avg": CorpusWitness("vector", "tsql_average_of_integers", "duckdb"),
    "BuiltinFunc.Bround": CorpusWitness("vector", "databricks_bround_half_to_even", "duckdb"),
    "BuiltinFunc.Concat": CorpusWitness("vector", "snowflake_concat_propagates_null", "duckdb"),
    "BuiltinFunc.ConcatWs": CorpusWitness("vector", "snowflake_concat_ws_propagates_null", "duckdb"),
    "BuiltinFunc.Contains": CorpusWitness("databricks_scalar", "contains_match", "duckdb"),
    "BuiltinFunc.Count": CorpusWitness("databricks_query", "cube", "duckdb"),
    "BuiltinFunc.DateAdd": CorpusWitness("snowflake_scalar", "dateadd_from_month_end", "duckdb"),
    "BuiltinFunc.DateAddDays": CorpusWitness("databricks_scalar", "date_add_date", "duckdb"),
    "BuiltinFunc.DateDiff": CorpusWitness("vector", "ssis_datediff_month_boundaries", "duckdb"),
    "BuiltinFunc.DateFormat": CorpusWitness("databricks_scalar", "date_format_pattern", "duckdb"),
    "BuiltinFunc.DateSubDays": CorpusWitness("databricks_scalar", "date_sub_date", "duckdb"),
    "BuiltinFunc.DayOfWeek": CorpusWitness("databricks_scalar", "dayofweek_sunday", "duckdb"),
    "BuiltinFunc.EndsWith": CorpusWitness("databricks_scalar", "endswith_match", "duckdb"),
    "BuiltinFunc.Extract": CorpusWitness("databricks_scalar", "extract_fractional_second", "duckdb"),
    "BuiltinFunc.GetJsonObject": CorpusWitness("databricks_scalar", "json_nested", "duckdb"),
    "BuiltinFunc.Greatest": CorpusWitness("vector", "snowflake_greatest_propagates_null", "duckdb"),
    "BuiltinFunc.Grouping": CorpusWitness("snowflake_query", "rollup", "duckdb"),
    "BuiltinFunc.LastDay": CorpusWitness("vector", "netezza_last_day_of_month", "duckdb"),
    "BuiltinFunc.Least": CorpusWitness("vector", "snowflake_least_propagates_null", "duckdb"),
    "BuiltinFunc.Left": CorpusWitness("vector", "duckdb_left_negative_count", "duckdb"),
    "BuiltinFunc.Length": CorpusWitness("snowflake_scalar", "char_cast_length", "duckdb"),
    "BuiltinFunc.Max": CorpusWitness("vector", "sqlite_scalar_max_propagates_null", "duckdb"),
    "BuiltinFunc.RegexpExtract": CorpusWitness("databricks_scalar", "regexp_extract_group", "duckdb"),
    "BuiltinFunc.RegexpExtractAll": CorpusWitness("databricks_scalar", "regexp_extract_all_group", "duckdb"),
    "BuiltinFunc.RegexpReplace": CorpusWitness("vector", "snowflake_regexp_replace_is_global", "duckdb"),
    "BuiltinFunc.Round": CorpusWitness("vector", "m_query_round_away_from_zero", "duckdb"),
    "BuiltinFunc.RoundEven": CorpusWitness("vector", "m_query_round_half_to_even", "duckdb"),
    "BuiltinFunc.RowNumber": CorpusWitness("vector", "snowflake_qualify_keeps_latest_row", "duckdb"),
    "BuiltinFunc.SplitPart": CorpusWitness("vector", "snowflake_split_part_zero_is_one", "duckdb"),
    "BuiltinFunc.StartsWith": CorpusWitness("databricks_scalar", "startswith_match", "duckdb"),
    "BuiltinFunc.StddevSamp": CorpusWitness("snowflake_query", "sample_deviation", "duckdb"),
    "BuiltinFunc.StrPosition": CorpusWitness("vector", "netezza_instr_takes_text_first", "duckdb"),
    "BuiltinFunc.SubstringIndex": CorpusWitness("databricks_scalar", "substring_index_front", "duckdb"),
    "BuiltinFunc.Sum": CorpusWitness("vector", "teradata_ordered_sum_covers_the_partition", "duckdb"),
    "BuiltinFunc.ToDate": CorpusWitness("databricks_scalar", "to_date_default", "duckdb"),
    "BuiltinFunc.ToTimestamp": CorpusWitness("databricks_scalar", "to_timestamp_default", "duckdb"),
    "BuiltinFunc.Trunc": CorpusWitness("snowflake_scalar", "truncated_division", "duckdb"),
    "BuiltinFunc.WeekOfYear": CorpusWitness("databricks_scalar", "weekofyear_monday", "duckdb"),
    "DataType.Char": CorpusWitness("snowflake_scalar", "char_cast", "duckdb"),
    "DataType.Date": CorpusWitness("snowflake_scalar", "dateadd_from_month_end", "duckdb"),
    "DataType.Decimal": CorpusWitness("snowflake_scalar", "decimal_division", "duckdb"),
    "DataType.Float64": CorpusWitness("snowflake_query", "sample_deviation", "duckdb"),
    "DataType.Int32": CorpusWitness("snowflake_scalar", "decimal_tie_to_int", "duckdb"),
    "DataType.Money": CorpusWitness("vector", "tsql_money_to_int_rounds", "duckdb"),
    "DataType.Timestamp": CorpusWitness("snowflake_scalar", "extract_fractional_second", "duckdb"),
    "DataType.TimestampTz": CorpusWitness("snowflake_scalar", "offset_timestamp", "duckdb"),
    "DataType.Varchar": CorpusWitness("snowflake_query", "listagg_ordered", "duckdb"),
    "UnaryOp.Neg": CorpusWitness("snowflake_scalar", "negative_float_tie_to_int", "duckdb"),
    "UnaryOp.Not": CorpusWitness("vector", "m_query_not_binds_tighter_than_equals", "duckdb"),
    "VendorOp.DsField": CorpusWitness("vector", "datastage_field_missing_occurrence_is_empty", "duckdb"),
    "VendorOp.DsSubstring": CorpusWitness("vector", "datastage_substring_start_below_one", "duckdb"),
    "VendorOp.DsTrim": CorpusWitness("vector", "datastage_trim_collapses_spaces_and_tabs", "duckdb"),
    "VendorOp.DsTrimB": CorpusWitness("vector", "datastage_trimb_strips_trailing_blanks", "duckdb"),
    "VendorOp.DsTrimChar": CorpusWitness("vector", "datastage_trim_character_collapses_runs", "duckdb"),
    "VendorOp.MEq": CorpusWitness("vector", "m_query_equality_is_null_safe", "duckdb"),
    "VendorOp.MNeq": CorpusWitness("vector", "m_query_inequality_is_null_safe", "duckdb"),
    "VendorOp.MRoundEven": CorpusWitness("vector", "m_query_round_half_to_even", "duckdb"),
    "VendorOp.MTrim": CorpusWitness("vector", "m_query_text_trim_control_whitespace", "duckdb"),
    "VendorOp.TSqlLen": CorpusWitness("vector", "tsql_len_ignores_trailing_spaces", "duckdb"),
}

COMPILED_WITNESSES: dict[str, CompiledWitness] = {
    "BinaryOp.And": CompiledWitness("duckdb", "snowflake", "expr", "a = 1 AND b = 2", "AND"),
    "BinaryOp.ILike": CompiledWitness("duckdb", "snowflake", "expr", "a ILIKE 'x%'", "ILIKE"),
    "BinaryOp.JsonGet": CompiledWitness("duckdb", "duckdb", "expr", "j -> 'a'", "->"),
    "BinaryOp.JsonGetText": CompiledWitness("duckdb", "duckdb", "expr", "j ->> 'a'", "->>"),
    "BinaryOp.Lte": CompiledWitness("duckdb", "snowflake", "expr", "a <= b", "<="),
    "BinaryOp.NotILike": CompiledWitness("duckdb", "snowflake", "expr", "a NOT ILIKE 'x%'", "NOT ILIKE"),
    "BinaryOp.NotLike": CompiledWitness("duckdb", "snowflake", "expr", "a NOT LIKE 'x%'", "NOT LIKE"),
    "BinaryOp.NotRegexMatch": CompiledWitness("databricks", "duckdb", "expr", "a NOT RLIKE '[0-9]+'", "REGEXP_MATCHES"),
    "BinaryOp.Sub": CompiledWitness("duckdb", "snowflake", "expr", "5 - 2", "5 - 2"),
    "BuiltinFunc.Abs": CompiledWitness("duckdb", "snowflake", "expr", "ABS(-5)", "ABS"),
    "BuiltinFunc.Ceil": CompiledWitness("duckdb", "snowflake", "expr", "CEIL(1.2)", "CEIL"),
    "BuiltinFunc.Chr": CompiledWitness("duckdb", "snowflake", "expr", "CHR(65)", "CHR"),
    "BuiltinFunc.CurrentDate": CompiledWitness("duckdb", "snowflake", "expr", "CURRENT_DATE", "CURRENT_DATE"),
    "BuiltinFunc.CurrentTimestamp": CompiledWitness("tsql", "duckdb", "expr", "GETDATE()", "CURRENT_TIMESTAMP"),
    "BuiltinFunc.DateDiffElapsed": CompiledWitness(
        "databricks",
        "duckdb",
        "expr",
        "DATEDIFF(HOUR, TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-02 00:00:00')",
        "DATE_SUB",
    ),
    "BuiltinFunc.DateTrunc": CompiledWitness(
        "snowflake", "duckdb", "expr", "DATE_TRUNC('month', DATE '2024-05-15')", "DATE_TRUNC"
    ),
    "BuiltinFunc.Day": CompiledWitness("tsql", "duckdb", "expr", "DAY(DATE '2024-05-15')", "DAY"),
    "BuiltinFunc.DenseRank": CompiledWitness(
        "duckdb", "snowflake", "stmt", "SELECT DENSE_RANK() OVER (ORDER BY v) FROM t", "DENSE_RANK()"
    ),
    "BuiltinFunc.Floor": CompiledWitness("duckdb", "snowflake", "expr", "FLOOR(1.8)", "FLOOR"),
    "BuiltinFunc.Lower": CompiledWitness("duckdb", "snowflake", "expr", "LOWER('ABC')", "LOWER"),
    "BuiltinFunc.Min": CompiledWitness("duckdb", "snowflake", "stmt", "SELECT MIN(v) FROM t", "MIN("),
    "BuiltinFunc.Month": CompiledWitness("tsql", "duckdb", "expr", "MONTH(DATE '2024-05-15')", "MONTH"),
    "BuiltinFunc.Rank": CompiledWitness(
        "duckdb", "snowflake", "stmt", "SELECT RANK() OVER (ORDER BY v) FROM t", "RANK()"
    ),
    "BuiltinFunc.Repeat": CompiledWitness("tsql", "duckdb", "expr", "REPLICATE('ab', 3)", "REPEAT"),
    "BuiltinFunc.Replace": CompiledWitness("duckdb", "snowflake", "expr", "REPLACE('aba', 'a', 'x')", "REPLACE"),
    "BuiltinFunc.Right": CompiledWitness("duckdb", "snowflake", "expr", "RIGHT('abcdef', 2)", "RIGHT"),
    "BuiltinFunc.Translate": CompiledWitness(
        "duckdb", "snowflake", "expr", "TRANSLATE('hello', 'lo', '12')", "TRANSLATE"
    ),
    "BuiltinFunc.Upper": CompiledWitness("duckdb", "snowflake", "expr", "UPPER('abc')", "UPPER"),
    "BuiltinFunc.Year": CompiledWitness("tsql", "duckdb", "expr", "YEAR(DATE '2024-05-15')", "YEAR"),
    "DataType.Bool": CompiledWitness("duckdb", "snowflake", "expr", "CAST(1 AS BOOLEAN)", "BOOLEAN"),
    "DataType.DateTime": CompiledWitness("tsql", "tsql", "expr", "CAST(x AS DATETIME)", "DATETIME"),
    "DataType.DecimalBare": CompiledWitness("snowflake", "duckdb", "expr", "CAST(1 AS NUMBER)", "DECIMAL(38, 0)"),
    "DataType.FixedList": CompiledWitness("duckdb", "duckdb", "expr", "CAST(x AS INT[3])", "INT[3]"),
    "DataType.Float32": CompiledWitness("duckdb", "snowflake", "expr", "CAST(1.5 AS FLOAT)", "REAL"),
    "DataType.Int16": CompiledWitness("duckdb", "snowflake", "expr", "CAST(1 AS SMALLINT)", "SMALLINT"),
    "DataType.Int64": CompiledWitness("duckdb", "snowflake", "expr", "CAST(1 AS BIGINT)", "BIGINT"),
    "DataType.Int8": CompiledWitness("duckdb", "snowflake", "expr", "CAST(1 AS TINYINT)", "TINYINT"),
    "DataType.List": CompiledWitness("duckdb", "duckdb", "expr", "CAST(x AS INT[])", "INT[]"),
    "DataType.Map": CompiledWitness("duckdb", "duckdb", "expr", "CAST(x AS MAP(VARCHAR, INT))", "MAP(VARCHAR, INT)"),
    "DataType.NationalChar": CompiledWitness("tsql", "tsql", "expr", "CAST(s AS NCHAR(4))", "NCHAR(4)"),
    "DataType.NationalVarchar": CompiledWitness("tsql", "tsql", "expr", "CAST(s AS NVARCHAR(5))", "NVARCHAR(5)"),
    "DataType.Native": CompiledWitness("snowflake", "snowflake", "expr", "CAST(x AS VARIANT)", "VARIANT"),
    "DataType.SmallDateTime": CompiledWitness("tsql", "tsql", "expr", "CAST(x AS SMALLDATETIME)", "SMALLDATETIME"),
    "DataType.SmallMoney": CompiledWitness("tsql", "duckdb", "expr", "CAST(1.5 AS SMALLMONEY)", "DECIMAL(10, 4)"),
    "DataType.Struct": CompiledWitness(
        "duckdb", "duckdb", "expr", "CAST(x AS STRUCT(a INT, b VARCHAR))", "STRUCT(a INT, b VARCHAR)"
    ),
    "DataType.Time": CompiledWitness("duckdb", "snowflake", "expr", "CAST('09:30:00' AS TIME)", "TIME"),
    "DataType.TimeDigits": CompiledWitness("snowflake", "snowflake", "expr", "CAST('09:30:00' AS TIME(3))", "TIME(3)"),
    "DataType.TimestampDigits": CompiledWitness("tsql", "tsql", "expr", "CAST(x AS DATETIME2(6))", "DATETIME2(6)"),
    "DataType.TimestampNs": CompiledWitness("duckdb", "duckdb", "expr", "CAST(x AS TIMESTAMP_NS)", "TIMESTAMP_NS"),
    "DataType.TimestampTzDigits": CompiledWitness(
        "snowflake", "snowflake", "expr", "CAST(x AS TIMESTAMP_TZ(6))", "TIMESTAMP_TZ(6)"
    ),
    "DataType.TinyIntUnsigned": CompiledWitness("tsql", "duckdb", "expr", "CAST(1 AS TINYINT)", "SMALLINT"),
    "DataType.Uuid": CompiledWitness("duckdb", "snowflake", "expr", "CAST(x AS UUID)", "UUID"),
    "DataType.Varbinary": CompiledWitness("duckdb", "snowflake", "expr", "CAST(x AS VARBINARY)", "VARBINARY"),
    "UnaryOp.Pos": CompiledWitness("duckdb", "duckdb", "expr", "+5", "+5"),
    "VendorOp.AtlNormalizeDate": CompiledWitness(
        "atl", "snowflake", "expr", "cast('2024.01.01', 'datetime')", "2024-01-01"
    ),
    "VendorOp.DsTrimF": CompiledWitness("datastage", "duckdb", "expr", "TrimF(a)", "LTRIM"),
}


def _parse_enum_variants(path: Path, enum_name: str) -> list[str]:
    """Extracts every declared variant name from a closed Blood pub enum.

    Args:
        path: Path to the Blood source file.
        enum_name: Declared enum identifier.
    """
    text = path.read_text(encoding="utf-8")
    match = re.search(rf"pub enum {re.escape(enum_name)}\s*\{{(.*?)\n\}}", text, re.DOTALL)
    assert match is not None, f"enum {enum_name} not found in {path}"
    variants: list[str] = []
    for raw_line in match.group(1).splitlines():
        line = raw_line.strip()
        if not line or line.startswith("//"):
            continue
        variant = line.split()[0].split("{")[0]
        variants.append(f"{enum_name}.{variant}")
    return variants


def _all_declared_surface_variants() -> set[str]:
    """Collects all closed enum variants across nodes.blood and types.blood."""
    declared: set[str] = set()
    for enum_name in ("UnaryOp", "BinaryOp", "BuiltinFunc", "VendorOp"):
        declared.update(_parse_enum_variants(NODES_PATH, enum_name))
    declared.update(_parse_enum_variants(TYPES_PATH, "DataType"))
    return declared


def _corpus_request(variant: str, witness: CorpusWitness) -> dict[str, object]:
    """Builds a batch-eval request for one corpus or live-snapshot witness.

    Args:
        variant: Qualified enum variant name.
        witness: Corpus or snapshot witness specification.
    """
    if witness.source == "vector":
        vector = VECTORS_BY_ID[witness.key]
        return {**_request_payload(vector), "id": variant, "target_dialect": witness.target_dialect}
    if witness.source == "databricks_scalar":
        record = DATABRICKS_SNAPSHOT["scalar_probes"][witness.key]
        return {
            "id": variant,
            "mode": "expr",
            "source_lang": "databricks",
            "target_dialect": witness.target_dialect,
            "text": record["sql"],
        }
    if witness.source == "databricks_query":
        record = DATABRICKS_SNAPSHOT["query_probes"][witness.key]
        return {
            "id": variant,
            "mode": "stmt",
            "source_lang": "databricks",
            "target_dialect": witness.target_dialect,
            "text": record["sql"],
        }
    if witness.source == "snowflake_scalar":
        record = SNOWFLAKE_SNAPSHOT["scalar_probes"][witness.key]
        return {
            "id": variant,
            "mode": "expr",
            "source_lang": "snowflake",
            "target_dialect": witness.target_dialect,
            "text": record["sql"],
        }
    if witness.source == "snowflake_query":
        record = SNOWFLAKE_SNAPSHOT["query_probes"][witness.key]
        return {
            "id": variant,
            "mode": "stmt",
            "source_lang": "snowflake",
            "target_dialect": witness.target_dialect,
            "text": record["sql"],
        }
    raise AssertionError(f"unknown witness source {witness.source!r} for {variant}")


def test_every_declared_ir_variant_is_explicitly_accounted_for() -> None:
    """Fails if any IR enum variant is added or removed without updating coverage witnesses."""
    declared = _all_declared_surface_variants()
    corpus_keys = set(CORPUS_WITNESSES)
    compiled_keys = set(COMPILED_WITNESSES)
    excluded_keys = set(EXCLUDED_VARIANTS)

    assert not (corpus_keys & compiled_keys)
    assert not (corpus_keys & excluded_keys)
    assert not (compiled_keys & excluded_keys)
    assert len(excluded_keys) <= MAXIMUM_EXCLUDED_VARIANTS

    accounted = corpus_keys | compiled_keys | excluded_keys
    missing = sorted(declared - accounted)
    stale = sorted(accounted - declared)
    assert not missing, f"IR variants missing coverage witnesses: {missing}"
    assert not stale, f"Stale coverage witnesses no longer in IR: {stale}"


def test_every_corpus_and_compiled_witness_compiles_cleanly() -> None:
    """Compiles every corpus witness and direct smoke witness through bloodglot."""
    payloads: list[dict[str, object]] = [
        _corpus_request(variant, witness)
        for variant, witness in sorted(CORPUS_WITNESSES.items())
    ]
    payloads.extend(
        {
            "id": variant,
            "mode": witness.mode,
            "source_lang": witness.source_lang,
            "target_dialect": witness.target_dialect,
            "text": witness.text,
            **(
                {"allow_unverified_target": True}
                if witness.target_dialect
                not in {"databricks", "duckdb", "spark", "snowflake"}
                else {}
            ),
        }
        for variant, witness in sorted(COMPILED_WITNESSES.items())
    )

    responses = _evaluate_batch(payloads)
    for variant in sorted(CORPUS_WITNESSES):
        response = responses[variant]
        assert response["status"] == "compiled", (variant, response)

    for variant, witness in sorted(COMPILED_WITNESSES.items()):
        response = responses[variant]
        assert response["status"] == "compiled", (variant, response)
        assert witness.expected_token in response["sql"], (variant, response["sql"])


@pytest.mark.parametrize("variant", sorted(EXCLUDED_VARIANTS))
def test_excluded_variants_have_non_empty_rationales(variant: str) -> None:
    """Checks that every excluded IR sentinel carries an explicit rationale sentence.

    Args:
        variant: Qualified enum variant name.
    """
    rationale = EXCLUDED_VARIANTS[variant]
    assert rationale.endswith(".")
    assert len(rationale) >= 20


def test_reason_code_limit_input_is_enforced_across_sql_frontends_and_cli(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies ReasonCode.LimitInput is declared and enforced across lowered and 1 MiB ceilings.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    reason_variants = _parse_enum_variants(META_PATH, "ReasonCode")
    assert "ReasonCode.LimitInput" in reason_variants

    sample_expr = "1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1"
    assert len(sample_expr.encode("utf-8")) > 64

    sql_resp = compile_sql(
        evaluator,
        "duckdb",
        "duckdb",
        f"SELECT {sample_expr}",
        max_input_bytes=64,
    )
    assert sql_resp["status"] == "failed_closed"
    assert sql_resp["reason_code"] == "limit_input"

    for frontend in ("datastage", "m_query", "atl", "informatica", "ssis", "dax", "abap"):
        resp = compile_request(
            evaluator,
            frontend,
            "duckdb",
            sample_expr,
            mode="expr",
            max_input_bytes=64,
        )
        assert resp["status"] == "failed_closed", (frontend, resp)
        assert resp["reason_code"] == "limit_input", (frontend, resp)

    oversized_sql = "SELECT '" + ("a" * 1_048_576) + "'"
    assert len(oversized_sql.encode("utf-8")) > 1_048_576
    ceiling_resp = compile_sql(
        evaluator,
        "duckdb",
        "duckdb",
        oversized_sql,
        max_input_bytes=2_000_000,
    )
    assert ceiling_resp["status"] == "failed_closed"
    assert ceiling_resp["reason_code"] == "limit_input"

    cli_result = subprocess.run(
        [
            str(BINARY_PATH),
            "transpile",
            "--from",
            "duckdb",
            "--to",
            "duckdb",
            "--max-input-bytes",
            "64",
            f"SELECT {sample_expr}",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli_result.returncode == 1
    assert "error: limit_input" in cli_result.stdout
