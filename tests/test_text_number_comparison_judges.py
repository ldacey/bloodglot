"""Judges for text compared with a number in the seven expression languages."""

from __future__ import annotations

import duckdb
import pytest
import sqlglot
from reference_evaluators import eval_m_equals
from test_external_judges import BatchEvaluatorClient

TARGETS = ("duckdb", "databricks", "spark", "snowflake", "postgres", "trino", "bigquery")
COLUMN_TYPES = {"code": "VARCHAR", "qty": "INTEGER", "amount": "DECIMAL(10,2)"}
OPERAND_ROWS = [("5", 5), ("abc", 5), ("", 0), (None, 5), ("5", None), (None, None)]


@pytest.mark.parametrize("target_dialect", TARGETS)
@pytest.mark.parametrize(
    ("source_lang", "text"),
    [
        ("informatica", "IIF(code = 5, 1, 0)"),
        ("informatica", "'abc' = 5"),
        ("informatica", "amount > '123'"),
        ("informatica", "DECODE(code, 1, 'a', 'b')"),
        ("datastage", "If code = 5 Then 1 Else 0"),
        ("datastage", "Trim(code) > 5"),
        ("ssis", "[code] == 5"),
        ("atl", "ifthenelse(code = 5, 1, 0)"),
        ("atl", "code IN (1, 2)"),
        ("atl", "code BETWEEN 1 AND 2"),
        ("dax", "[code] = 5"),
        ("dax", "[code] == 5"),
        ("dax", "[code] > 5"),
        ("dax", "[code] IN {1, 2}"),
        ("dax", 'SWITCH([code], 1, "a", "b")'),
        ("m_query", "[code] < 5"),
        ("m_query", "List.Contains({1, 2}, [code])"),
        ("abap", "IF code = 5.\n  RESULT = 'x'.\nELSE.\n  RESULT = 'y'.\nENDIF."),
    ],
)
def test_text_compared_with_a_number_fails_closed_on_every_target(
    evaluator: BatchEvaluatorClient, source_lang: str, text: str, target_dialect: str
) -> None:
    """Checks that no target receives a comparison whose meaning depends on its own coercion.

    Args:
        evaluator: Shared batch-eval client.
        source_lang: Expression language name.
        text: Expression that compares text with a number.
        target_dialect: Target SQL dialect name.
    """
    response = evaluator.evaluate(
        {
            "mode": "expr",
            "source_lang": source_lang,
            "target_dialect": target_dialect,
            "text": text,
            "column_types": COLUMN_TYPES,
        }
    )
    assert response["status"] == "failed_closed", response["sql"]
    assert response["reason_code"] == "operator_ambiguous"


@pytest.mark.parametrize("target_dialect", TARGETS)
@pytest.mark.parametrize("operator", ["=", "<>"])
@pytest.mark.parametrize("right", ["[qty]", "5"])
def test_m_equality_of_text_and_number_matches_reference(
    evaluator: BatchEvaluatorClient, right: str, operator: str, target_dialect: str
) -> None:
    """Runs M equality of two kinds on DuckDB after a sqlglot transpile and compares the reference.

    Args:
        evaluator: Shared batch-eval client.
        right: Right operand, either a number column or a number literal.
        operator: M equality operator.
        target_dialect: Target SQL dialect name.
    """
    response = evaluator.evaluate(
        {
            "mode": "expr",
            "source_lang": "m_query",
            "target_dialect": target_dialect,
            "text": f"[code] {operator} {right}",
            "column_types": COLUMN_TYPES,
        }
    )
    assert response["status"] == "compiled", response
    assert "code" in response["used_columns"]

    executable = sqlglot.transpile(response["sql"], read=target_dialect, write="duckdb")[0]
    with duckdb.connect() as connection:
        connection.execute("CREATE TABLE operands (position INTEGER, code VARCHAR, qty INTEGER)")
        connection.executemany(
            "INSERT INTO operands VALUES (?, ?, ?)",
            [(position, *row) for position, row in enumerate(OPERAND_ROWS)],
        )
        rows = connection.execute(f"SELECT {executable} FROM operands ORDER BY position").fetchall()

    expected = [eval_m_equals(code, qty if right == "[qty]" else 5) for code, qty in OPERAND_ROWS]
    assert [row[0] for row in rows] == [value == (operator == "=") for value in expected]


@pytest.mark.parametrize(
    ("source_lang", "text"),
    [
        ("informatica", "TO_INTEGER(code) = 5"),
        ("informatica", "code = '5'"),
        ("dax", '[code] = "5"'),
        ("m_query", "Number.From([code]) = 5"),
        ("ssis", "(DT_I4)[code] == 5"),
        ("abap", "IF qty = '5'.\n  RESULT = 'x'.\nELSE.\n  RESULT = 'y'.\nENDIF."),
    ],
)
def test_explicitly_converted_operands_still_compile(
    evaluator: BatchEvaluatorClient, source_lang: str, text: str
) -> None:
    """Checks that the conversion named by the diagnostic gives a comparison that compiles.

    Args:
        evaluator: Shared batch-eval client.
        source_lang: Expression language name.
        text: Expression that compares operands of one kind.
    """
    response = evaluator.evaluate(
        {
            "mode": "expr",
            "source_lang": source_lang,
            "target_dialect": "duckdb",
            "text": text,
            "column_types": COLUMN_TYPES,
        }
    )
    assert response["status"] == "compiled", response
