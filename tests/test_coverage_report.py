"""Tests for the rendering of the corpus coverage page."""

from collections import Counter

import pytest
from coverage_report import (
    count_cells,
    format_rate,
    format_reason_breakdown,
    normalize_version_banner,
    render_defects,
    render_table,
    summarize_file_responses,
    summarize_pair_responses,
)
from test_external_judges import SweepCounts


@pytest.mark.parametrize(
    ("compiled", "total", "expected"),
    [
        (0, 5, "0.0%"),
        (2, 3, "66.6%"),
        (9999, 10000, "99.9%"),
        (7, 7, "100.0%"),
        (0, 0, "n/a"),
    ],
)
def test_rates_round_down(compiled: int, total: int, expected: str) -> None:
    """Checks that a rate never overstates the compiled share.

    Args:
        compiled: Number of successful inputs.
        total: Number of inputs.
        expected: Formatted rate.
    """
    assert format_rate(compiled, total) == expected


def test_tables_show_missing_sources_as_zero() -> None:
    """Checks that a source without compiled inputs keeps its denominator."""
    counts = SweepCounts(Counter(), Counter(oracle=4))
    table = render_table(
        ["Dialect", "Compiled", "Total", "Rate"],
        [["oracle", *count_cells(counts, "oracle")]],
    )
    assert table.split("\n") == [
        "| Dialect | Compiled | Total | Rate |",
        "|---|---:|---:|---:|",
        "| oracle | 0 | 4 | 0.0% |",
    ]


def test_empty_defect_list_says_so() -> None:
    """Checks that an empty list is not shown as an empty table."""
    assert render_defects({}) == "None."


def test_defects_escape_table_separators() -> None:
    """Checks that source text cannot split a defect row."""
    rendered = render_defects({("oracle", "a || b"): "Reason."})
    assert rendered.split("\n")[-1] == "| oracle | `a \\|\\| b` | Reason. |"


def test_summarize_file_responses_splits_queries_and_ddl() -> None:
    """Checks per-statement counting and DDL separation in multi-statement files."""
    cases = [("sqlfluff/tsql", "tsql", "SET NOCOUNT ON; SELECT 1; SELECT a + b FROM t")]
    responses = [
        {
            "status": "failed_closed",
            "reason_code": "unsupported_statement",
            "statements": [
                {
                    "kind": "unsupported",
                    "status": "failed_closed",
                    "reason_code": "unsupported_statement",
                },
                {"kind": "query", "status": "compiled", "reason_code": ""},
                {
                    "kind": "query",
                    "status": "failed_closed",
                    "reason_code": "operator_ambiguous",
                },
            ],
        }
    ]
    stats = summarize_file_responses(cases, responses)
    assert stats.compiled["sqlfluff/tsql"] == 1
    assert stats.modeled_total["sqlfluff/tsql"] == 2
    assert stats.ddl_admin["sqlfluff/tsql"] == 1
    assert stats.total["sqlfluff/tsql"] == 3
    assert stats.stmt_reasons == Counter(
        {"unsupported_statement": 1, "operator_ambiguous": 1}
    )


def test_summarize_pair_responses_and_reason_breakdown() -> None:
    """Checks query-vs-DDL splitting and compact reason formatting."""
    split = summarize_pair_responses(
        [
            {"status": "compiled", "reason_code": ""},
            {"status": "failed_closed", "reason_code": "unsupported_statement"},
            {"status": "failed_closed", "reason_code": "function_unsupported"},
        ]
    )
    assert split.compiled == 1
    assert split.modeled_total == 2
    assert split.ddl_admin == 1
    assert split.total == 3
    formatted = format_reason_breakdown(
        Counter({"a": 10, "b": 5, "c": 2}),
        limit=2,
    )
    assert formatted == "`a` (10), `b` (5), other (2)"


def test_normalize_version_banner_ignores_tool_versions_only() -> None:
    """Checks that freshness comparisons ignore sqlglot/DuckDB version stamps but detect count drift."""
    baseline = (
        "# Corpus Coverage\n\n"
        "`just coverage` writes this page. Do not edit it by hand. "
        "Measured with `sqlglot` 30.41.0 and DuckDB 2.0.1.\n\n"
        "| Input | Compiled | Total | Rate |\n|---|---:|---:|---:|\n| TPC | 483 | 484 | 99.7% |\n"
    )
    upgraded_tools = baseline.replace("30.41.0", "30.42.0").replace("2.0.1", "2.1.0")
    changed_counts = baseline.replace("483", "484").replace("99.7%", "100.0%")

    assert normalize_version_banner(baseline) == normalize_version_banner(upgraded_tools)
    assert normalize_version_banner(baseline) != normalize_version_banner(changed_counts)
