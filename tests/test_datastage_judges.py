"""Differential judges for IBM DataStage Convert lowering and corpus coverage."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import duckdb
import pytest
import sqlglot
from reference_evaluators import eval_datastage_convert
from sqlglot import exp

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
DATASTAGE_CORPUS_PATH = (
    REPO_ROOT / "corpus" / "extracted" / "datastage_expressions.jsonl"
)
TIER_ONE_TARGETS = (
    "duckdb",
    "databricks",
    "spark",
    "snowflake",
    "postgres",
    "trino",
    "bigquery",
)
NON_BIGQUERY_TARGETS = (
    "duckdb",
    "databricks",
    "spark",
    "snowflake",
    "postgres",
    "trino",
)
MIN_DATASTAGE_COMPILED_NON_BIGQUERY = 166
MIN_DATASTAGE_COMPILED_BIGQUERY = 152


class EvalResponse(TypedDict):
    """Subset of the batch-eval JSON response inspected by DataStage judges."""

    id: str
    status: str
    sql: str
    reason_code: str
    diagnostics: list[dict[str, object]]


class DataStageClient:
    """Persistent subprocess client compiling DataStage expressions via batch-eval."""

    def __init__(self, binary_path: Path) -> None:
        """Starts a persistent batch-eval subprocess.

        Args:
            binary_path: Path to the compiled bloodglot CLI binary.
        """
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
    ) -> EvalResponse:
        """Compiles one DataStage expression and returns the JSON response.

        Args:
            text: DataStage Transformer expression text.
            target_dialect: Target SQL dialect name.
        """
        assert self._process.stdin is not None
        assert self._process.stdout is not None

        payload = {
            "id": "datastage",
            "mode": "expr",
            "source_lang": "datastage",
            "target_dialect": target_dialect,
            "text": text,
        }
        self._process.stdin.write(json.dumps(payload) + "\n")
        self._process.stdin.flush()
        line = self._process.stdout.readline()
        assert line, "bloodglot batch-eval subprocess closed unexpectedly"
        return json.loads(line)

    def close(self) -> None:
        """Terminates the persistent batch-eval subprocess."""
        if self._process.stdin is not None:
            self._process.stdin.close()
        self._process.wait(timeout=10)


@pytest.fixture(scope="module")
def datastage_client() -> Iterator[DataStageClient]:
    """Provides one shared batch-eval subprocess for DataStage judges."""
    client = DataStageClient(BINARY_PATH)
    try:
        yield client
    finally:
        client.close()


def test_datastage_convert_matches_reference_in_duckdb(
    datastage_client: DataStageClient,
) -> None:
    """Verifies DataStage Convert argument order, deletion, duplicates, and null propagation in DuckDB.

    Args:
        datastage_client: Shared batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute(
        "CREATE TABLE convert_rows ("
        "row_id INT, from_chars VARCHAR, to_chars VARCHAR, raw_text VARCHAR)"
    )
    rows: list[tuple[int, str | None, str | None, str | None]] = [
        (1, "abc", "XYZ", "cab"),
        (2, "abc", "X", "a-b-c"),
        (3, "-", "", "2026-12-30"),
        (4, "aa", "XY", "aba"),
        (5, "abc", "XYZ", None),
        (6, None, "XYZ", "cab"),
        (7, "abc", None, "cab"),
    ]
    connection.executemany("INSERT INTO convert_rows VALUES (?, ?, ?, ?)", rows)

    dynamic_response = datastage_client.evaluate(
        "Convert(from_chars, to_chars, raw_text)",
        target_dialect="duckdb",
    )
    assert dynamic_response["status"] == "compiled", dynamic_response
    actual_dynamic = [
        row[0]
        for row in connection.execute(
            f"SELECT {dynamic_response['sql']} FROM convert_rows ORDER BY row_id"
        ).fetchall()
    ]
    expected_dynamic = [
        eval_datastage_convert(from_chars, to_chars, raw_text)
        for _, from_chars, to_chars, raw_text in rows
    ]
    assert actual_dynamic == expected_dynamic
    assert actual_dynamic == ["ZXY", "X--", "20261230", "XbX", None, None, None]

    literal_cases = [
        ('Convert("abc", "XYZ", "cab")', "ZXY"),
        ('Convert("abc", "X", "a-b-c")', "X--"),
        ('Convert("-", "", "2026-12-30")', "20261230"),
        ('Convert("aa", "XY", "aba")', "XbX"),
        ('convert("abc", "123", "cbaz")', "321z"),
        ('Convert("-", "", @NULL)', None),
    ]
    for expression, expected_value in literal_cases:
        response = datastage_client.evaluate(expression, target_dialect="duckdb")
        assert response["status"] == "compiled", (expression, response)
        actual_value = connection.execute(f"SELECT {response['sql']}").fetchone()
        assert actual_value is not None and actual_value[0] == expected_value, expression


@pytest.mark.parametrize("target_dialect", TIER_ONE_TARGETS)
def test_datastage_convert_lowers_across_seven_tier_one_targets(
    datastage_client: DataStageClient,
    target_dialect: str,
) -> None:
    """Verifies DataStage Convert emits valid TRANSLATE SQL across all 7 targets including BigQuery deduplication.

    Args:
        datastage_client: Shared batch-eval client.
        target_dialect: Verified Tier 1 target dialect.
    """
    cases = [
        ('Convert("abc", "XYZ", src.raw_text)', ("'abc'", "'XYZ'")),
        ('Convert("-", "", src.order_date)', ("'-'", "''")),
        (
            'Convert("aa", "XY", src.raw_text)',
            ("'a'", "'X'") if target_dialect == "bigquery" else ("'aa'", "'XY'"),
        ),
    ]
    for expression, expected_literals in cases:
        response = datastage_client.evaluate(expression, target_dialect=target_dialect)
        assert response["status"] == "compiled", (target_dialect, expression, response)
        parsed = sqlglot.parse_one(
            f"SELECT {response['sql']}", read=target_dialect
        )
        assert not isinstance(parsed, exp.Command), response["sql"]
        assert "TRANSLATE(" in response["sql"].upper(), response["sql"]
        for expected_literal in expected_literals:
            assert expected_literal in response["sql"], (
                target_dialect,
                expression,
                response["sql"],
            )

    bad_arity = datastage_client.evaluate(
        'Convert("-", src.order_date)', target_dialect=target_dialect
    )
    assert bad_arity["status"] == "failed_closed"
    assert bad_arity["reason_code"] == "arity_invalid"


def test_datastage_corpus_ratchet_reaches_convert_target(
    datastage_client: DataStageClient,
) -> None:
    """Verifies DataStage corpus compilation reaches 166/171 on six targets and 152/171 on BigQuery.

    Args:
        datastage_client: Shared batch-eval client.
    """
    records = [
        json.loads(line)
        for line in DATASTAGE_CORPUS_PATH.read_text(encoding="utf-8").splitlines()
        if line
    ]
    assert len(records) == 171

    for target_dialect in NON_BIGQUERY_TARGETS:
        compiled_count = sum(
            1
            for record in records
            if datastage_client.evaluate(
                record["expression"], target_dialect=target_dialect
            )["status"]
            == "compiled"
        )
        assert compiled_count >= MIN_DATASTAGE_COMPILED_NON_BIGQUERY, (
            target_dialect,
            compiled_count,
        )

    bigquery_compiled = sum(
        1
        for record in records
        if datastage_client.evaluate(record["expression"], target_dialect="bigquery")[
            "status"
        ]
        == "compiled"
    )
    assert bigquery_compiled >= MIN_DATASTAGE_COMPILED_BIGQUERY, bigquery_compiled
