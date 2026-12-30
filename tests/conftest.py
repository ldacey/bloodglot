"""Shared pytest fixtures and compilation helpers for Bloodglot differential tests."""

from __future__ import annotations

from collections.abc import Iterator
from typing import TYPE_CHECKING

import pytest
from test_external_judges import BINARY_PATH, BatchEvaluatorClient, BatchResponse

if TYPE_CHECKING:
    from instruction_meter import InstructionMeter


@pytest.fixture(scope="session")
def evaluator() -> Iterator[BatchEvaluatorClient]:
    """Provides one session-scoped bloodglot batch-eval client for differential tests."""
    assert BINARY_PATH.is_file(), f"missing compiled CLI binary: {BINARY_PATH}"
    client = BatchEvaluatorClient(BINARY_PATH)
    try:
        yield client
    finally:
        client.close()


@pytest.fixture(scope="session")
def instruction_meter() -> InstructionMeter:
    """Provides one instruction meter over the WebAssembly build."""
    from instruction_meter import InstructionMeter

    return InstructionMeter()


def pytest_terminal_summary(terminalreporter: pytest.TerminalReporter) -> None:
    """Prints the stale cloud records of the ledger after every run.

    Args:
        terminalreporter: Reporter that writes the pytest summary.
    """
    from recorded_evidence import describe_ledger

    lines = describe_ledger()
    if lines:
        terminalreporter.section("stale cloud records")
        for line in lines:
            terminalreporter.write_line(line)


VERIFIED_SQL_TARGETS = frozenset({"databricks", "duckdb", "spark", "snowflake"})


def compile_request(
    evaluator: BatchEvaluatorClient,
    source_lang: str,
    target_dialect: str,
    text: str,
    mode: str = "stmt",
    column_types: dict[str, str] | None = None,
    schemas: dict[str, list[str]] | None = None,
    *,
    max_input_bytes: int | None = None,
    request_id: str | None = None,
    allow_unverified_target: bool = True,
) -> BatchResponse:
    """Compiles one SQL or expression request through bloodglot batch.

    Args:
        evaluator: Persistent bloodglot batch client.
        source_lang: Source SQL dialect or expression language name.
        target_dialect: Target SQL dialect name.
        text: Source SQL or expression text.
        mode: Compilation mode such as stmt or expr.
        column_types: Optional map of column names to SQL type declarations.
        schemas: Optional map of table names to ordered column lists.
        max_input_bytes: Optional input byte budget override.
        request_id: Optional caller identifier echoed in the response.
        allow_unverified_target: Permit unverified source-only SQL targets when True.
    """
    payload: dict[str, object] = {
        "mode": mode,
        "source_lang": source_lang,
        "target_dialect": target_dialect,
        "text": text,
    }
    if allow_unverified_target and target_dialect.lower() not in VERIFIED_SQL_TARGETS:
        payload["allow_unverified_target"] = True
    if request_id is not None:
        payload["id"] = request_id
    if column_types is not None:
        payload["column_types"] = column_types
    if schemas is not None:
        payload["schemas"] = schemas
    if max_input_bytes is not None:
        payload["max_input_bytes"] = max_input_bytes
    return evaluator.evaluate(payload)


def compile_sql(
    evaluator: BatchEvaluatorClient,
    source_dialect: str,
    target_dialect: str,
    sql: str,
    column_types: dict[str, str] | None = None,
    schemas: dict[str, list[str]] | None = None,
    *,
    max_input_bytes: int | None = None,
    request_id: str | None = None,
    allow_unverified_target: bool = True,
) -> BatchResponse:
    """Compiles one SQL statement through bloodglot batch.

    Args:
        evaluator: Persistent bloodglot batch client.
        source_dialect: Source SQL dialect name.
        target_dialect: Target SQL dialect name.
        sql: Source SQL statement text.
        column_types: Optional map of column names to SQL type declarations.
        schemas: Optional map of table names to ordered column lists.
        max_input_bytes: Optional input byte budget override.
        request_id: Optional caller identifier echoed in the response.
        allow_unverified_target: Permit unverified source-only SQL targets when True.
    """
    return compile_request(
        evaluator,
        source_dialect,
        target_dialect,
        sql,
        mode="stmt",
        column_types=column_types,
        schemas=schemas,
        max_input_bytes=max_input_bytes,
        request_id=request_id,
        allow_unverified_target=allow_unverified_target,
    )
