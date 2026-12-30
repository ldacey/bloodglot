"""Checks by instruction count that compiler work grows in proportion to the input."""

from __future__ import annotations

from collections.abc import Callable

import pytest
from instruction_meter import InstructionMeter

MAXIMUM_DOUBLING_RATIO = 2.5


def _repeat(template: str, count: int, separator: str = "") -> str:
    """Joins numbered copies of a template.

    Args:
        template: Text with an optional {index} field.
        count: Number of copies.
        separator: Text between two copies.
    """
    return separator.join(template.format(index=index) for index in range(count))


SCALING_INPUTS: dict[str, tuple[str, str, int, Callable[[int], str]]] = {
    "abap_elseif_chain": (
        "abap",
        "expr",
        2_000,
        lambda count: (
            "IF a = 0. RESULT = 0. "
            + _repeat("ELSEIF a = {index}. RESULT = {index}. ", count)
            + "ENDIF."
        ),
    ),
    "abap_declarations": (
        "abap",
        "expr",
        4_500,
        lambda count: f"DATA: {_repeat('lv_{index} TYPE i', count, ', ')}. RESULT = 1.",
    ),
    "abap_long_sum": (
        "abap",
        "expr",
        8_000,
        lambda count: f"RESULT = {_repeat('a', count, ' + ')}.",
    ),
    "abap_if_statements": (
        "abap",
        "expr",
        1_250,
        lambda count: _repeat("IF a = {index}. RESULT = {index}. ENDIF. ", count),
    ),
    "duckdb_table_functions": (
        "duckdb",
        "stmt",
        1_000,
        lambda count: (
            f"SELECT u0.x FROM t{_repeat(', UNNEST(t.a) AS u{index}(x)', count)}"
        ),
    ),
    "duckdb_unterminated_string": (
        "duckdb",
        "expr",
        32_768,
        lambda count: f"'{_repeat('a', count)}",
    ),
    "duckdb_nested_parentheses": (
        "duckdb",
        "expr",
        10_000,
        lambda count: f"{_repeat('(', count)}1{_repeat(')', count)}",
    ),
    "tsql_and_chain": (
        "tsql",
        "expr",
        2_000,
        lambda count: _repeat("a{index} = 'x'", count, " AND "),
    ),
    "dax_var_chain": (
        "dax",
        "expr",
        2_000,
        lambda count: (
            f"{_repeat('VAR a{index} = {index}', count, ' ')} RETURN a{count - 1}"
        ),
    ),
    "m_let_chain": (
        "m_query",
        "expr",
        2_000,
        lambda count: (
            f"let {_repeat('a{index} = [x] + {index}', count, ', ')} in a{count - 1}"
        ),
    ),
}


@pytest.mark.parametrize("name", SCALING_INPUTS)
def test_double_input_needs_at_most_double_work(
    name: str, instruction_meter: InstructionMeter
) -> None:
    """Compares the instruction counts of an input and of the same input at double length.

    Args:
        name: Key of SCALING_INPUTS.
        instruction_meter: WebAssembly instruction meter.
    """
    language, mode, count, build = SCALING_INPUTS[name]
    single = instruction_meter.measure(language, build(count), mode)
    double = instruction_meter.measure(language, build(2 * count), mode)
    assert single.response["status"] == double.response["status"]
    assert single.response["reason_code"] == double.response["reason_code"]

    ratio = double.instructions / single.instructions
    assert ratio <= MAXIMUM_DOUBLING_RATIO, f"{name} needs {ratio:.2f} times the work"


def test_instruction_count_is_repeatable(instruction_meter: InstructionMeter) -> None:
    """Checks that two runs of one input execute the same number of instructions.

    Args:
        instruction_meter: WebAssembly instruction meter.
    """
    counts = {
        instruction_meter.measure("duckdb", "a + b * 2").instructions for _ in range(3)
    }
    assert len(counts) == 1


def test_meter_stops_work_above_the_limit(instruction_meter: InstructionMeter) -> None:
    """Checks that the meter reports a run that needs more instructions than allowed.

    Args:
        instruction_meter: WebAssembly instruction meter.
    """
    with pytest.raises(AssertionError, match="exceeds 1,000 instructions"):
        instruction_meter.measure("duckdb", "a + b * 2", limit=1_000)
