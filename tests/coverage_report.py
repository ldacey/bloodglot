"""Measures corpus coverage and writes the rates to one tracked Markdown page."""

from __future__ import annotations

import argparse
import logging
import re
import sys
from collections import Counter
from typing import NamedTuple

import duckdb
import sqlglot
from test_external_judges import (
    CORPUS_DIR,
    EXTRACTED_ETL_TARGETS,
    EXTRACTED_LANGUAGE_FILES,
    KNOWN_ROUND_TRIP_DEFECTS,
    KNOWN_VALUE_MISMATCHES,
    REPO_ROOT,
    SQLGLOT_TO_BLOODGLOT_DIALECT,
    TPC_QUERY_COUNTS,
    SweepCounts,
    _evaluate_batch,
    _expression_payload,
    _extracted_payload,
    _pair_payload,
    _read_extracted_m_partitions,
    _read_extracted_records,
    _read_sqlglot_pairs,
    _read_tpc_queries,
    _sql_file_dialect,
    _statement_payload,
    _sweep_extracted_expressions,
    _sweep_powerquery,
    _sweep_sql_files,
    _sweep_sqlglot_cross,
    _sweep_sqlglot_self,
    _sweep_tpc_queries,
)

COVERAGE_PATH = REPO_ROOT / "docs" / "coverage.md"


class FileStatementStats(NamedTuple):
    """Per-statement and query-vs-DDL counts across the SQL fixture files."""

    compiled: Counter[str]
    modeled_total: Counter[str]
    ddl_admin: Counter[str]
    total: Counter[str]
    file_reasons: Counter[str]
    stmt_reasons: Counter[str]


class PairSplitStats(NamedTuple):
    """Modeled-vs-DDL counts and fail-closed reason codes for a pair sweep."""

    compiled: int
    modeled_total: int
    ddl_admin: int
    total: int
    reasons: Counter[str]


def format_rate(compiled: int, total: int) -> str:
    """Formats a share as a percentage that never rounds up to 100.

    Args:
        compiled: Number of successful inputs.
        total: Number of inputs.
    """
    if total == 0:
        return "n/a"
    tenths = compiled * 1000 // total
    return f"{tenths // 10}.{tenths % 10}%"


def render_table(headers: list[str], rows: list[list[object]]) -> str:
    """Renders a Markdown table with the first column left aligned.

    Args:
        headers: Column names.
        rows: Cell values.
    """
    lines = [
        f"| {' | '.join(headers)} |",
        f"|---|{'---:|' * (len(headers) - 1)}",
        *(f"| {' | '.join(str(cell) for cell in row)} |" for row in rows),
    ]
    return "\n".join(lines)


def count_cells(counts: SweepCounts, name: str) -> list[object]:
    """Returns the compiled count, the total and the rate of one source.

    Args:
        counts: Counts of one sweep.
        name: Source name.
    """
    compiled, total = counts.compiled[name], counts.total[name]
    return [compiled, total, format_rate(compiled, total)]


def summary_row(label: str, counts: SweepCounts) -> list[object]:
    """Returns the summary row of one sweep.

    Args:
        label: Description of the sweep.
        counts: Counts of the sweep.
    """
    compiled, total = counts.compiled.total(), counts.total.total()
    return [label, compiled, total, format_rate(compiled, total)]


def render_defects(defects: dict[tuple[str, str], str]) -> str:
    """Renders known defects as a Markdown table.

    Args:
        defects: Reasons keyed by dialect and source text.
    """
    if not defects:
        return "None."
    rows = [
        [dialect, f"`{source_sql.replace('|', chr(92) + '|')}`", reason]
        for (dialect, source_sql), reason in sorted(defects.items())
    ]
    lines = ["| Dialect | Source | Reason |", "|---|---|---|"]
    lines.extend(f"| {' | '.join(row)} |" for row in rows)
    return "\n".join(lines)


def format_reason_breakdown(reasons: Counter[str], limit: int = 6) -> str:
    """Formats the most frequent fail-closed reason codes as a compact summary.

    Args:
        reasons: Counter mapping snake_case reason codes to counts.
        limit: Maximum number of distinct codes to show before grouping the rest.
    """
    if not reasons:
        return "none"
    ranked = reasons.most_common()
    parts = [f"`{code}` ({count})" for code, count in ranked[:limit]]
    remainder = sum(count for _, count in ranked[limit:])
    if remainder > 0:
        parts.append(f"other ({remainder})")
    return ", ".join(parts)


def collect_sql_file_statement_stats() -> tuple[FileStatementStats, FileStatementStats]:
    """Collects per-statement, query-vs-DDL, and reason-code stats across SQL fixture files."""
    cases: list[tuple[str, str, str]] = []
    for sql_path in sorted((CORPUS_DIR / "sql").rglob("*.sql")):
        source_name, dialect = _sql_file_dialect(sql_path)
        text = sql_path.read_text(encoding="utf-8", errors="replace")
        cases.append((source_name, dialect, text))

    own_responses = _evaluate_batch(
        [_statement_payload(text, dialect, dialect) for _, dialect, text in cases]
    )
    duckdb_responses = _evaluate_batch(
        [_statement_payload(text, dialect, "duckdb") for _, dialect, text in cases]
    )
    return (
        summarize_file_responses(cases, own_responses),
        summarize_file_responses(cases, duckdb_responses),
    )


def summarize_file_responses(
    cases: list[tuple[str, str, str]],
    responses: list[dict[str, object]],
) -> FileStatementStats:
    """Aggregates per-statement compilation, DDL split, and reason counts from file responses.

    Args:
        cases: Sequence of (source_name, dialect, text) tuples.
        responses: Matching batch-eval responses for each SQL file.
    """
    compiled: Counter[str] = Counter()
    modeled_total: Counter[str] = Counter()
    ddl_admin: Counter[str] = Counter()
    total: Counter[str] = Counter()
    file_reasons: Counter[str] = Counter()
    stmt_reasons: Counter[str] = Counter()

    for (source_name, _, _), response in zip(cases, responses, strict=True):
        if response["status"] == "failed_closed":
            reason = str(response.get("reason_code") or "parse_unexpected_token")
            file_reasons[reason] += 1
        statements = response.get("statements") or []
        if not isinstance(statements, list):
            continue
        if not statements:
            if response["status"] == "failed_closed":
                reason = str(response.get("reason_code") or "parse_unexpected_token")
                total[source_name] += 1
                if reason == "unsupported_statement":
                    ddl_admin[source_name] += 1
                else:
                    modeled_total[source_name] += 1
                stmt_reasons[reason] += 1
            continue
        for statement in statements:
            total[source_name] += 1
            status = str(statement.get("status", "failed_closed"))
            reason = str(statement.get("reason_code", ""))
            kind = str(statement.get("kind", "unsupported"))
            if status in {"compiled", "needs_stage"}:
                compiled[source_name] += 1
                modeled_total[source_name] += 1
            elif kind == "unsupported" and reason == "unsupported_statement":
                ddl_admin[source_name] += 1
                stmt_reasons[reason] += 1
            else:
                modeled_total[source_name] += 1
                stmt_reasons[reason or "parse_unexpected_token"] += 1

    return FileStatementStats(
        compiled=compiled,
        modeled_total=modeled_total,
        ddl_admin=ddl_admin,
        total=total,
        file_reasons=file_reasons,
        stmt_reasons=stmt_reasons,
    )


def summarize_pair_responses(responses: list[dict[str, object]]) -> PairSplitStats:
    """Separates analytic and modeled statements from out-of-scope DDL in a response batch.

    Args:
        responses: Batch-eval responses for one sweep.
    """
    compiled = 0
    modeled_total = 0
    ddl_admin = 0
    reasons: Counter[str] = Counter()
    for response in responses:
        status = str(response["status"])
        if status in {"compiled", "needs_stage"}:
            compiled += 1
            modeled_total += 1
            continue
        reason = str(response.get("reason_code") or "parse_unexpected_token")
        reasons[reason] += 1
        if reason == "unsupported_statement":
            ddl_admin += 1
        else:
            modeled_total += 1
    return PairSplitStats(
        compiled=compiled,
        modeled_total=modeled_total,
        ddl_admin=ddl_admin,
        total=len(responses),
        reasons=reasons,
    )


def collect_pair_and_other_reasons(
    pairs: list[dict[str, str]],
) -> tuple[
    PairSplitStats,
    PairSplitStats,
    Counter[str],
    Counter[str],
    Counter[str],
    Counter[str],
]:
    """Collects query-vs-DDL splits and fail-closed reason codes across non-file sweeps.

    Args:
        pairs: Harvested sqlglot pairs.
    """
    self_keys: list[tuple[str, str]] = []
    seen_self: set[tuple[str, str]] = set()
    cross_keys: list[tuple[str, str, str]] = []
    seen_cross: set[tuple[str, str, str]] = set()
    for pair in pairs:
        src = pair["source_dialect"]
        dst = pair["target_dialect"]
        sql = pair["source_sql"]
        if src in SQLGLOT_TO_BLOODGLOT_DIALECT:
            skey = (src, sql)
            if skey not in seen_self:
                seen_self.add(skey)
                self_keys.append(skey)
            if dst in SQLGLOT_TO_BLOODGLOT_DIALECT:
                src_bg = SQLGLOT_TO_BLOODGLOT_DIALECT[src]
                dst_bg = SQLGLOT_TO_BLOODGLOT_DIALECT[dst]
                if src_bg != dst_bg:
                    ckey = (src, dst, sql)
                    if ckey not in seen_cross:
                        seen_cross.add(ckey)
                        cross_keys.append(ckey)

    self_stats = summarize_pair_responses(
        _evaluate_batch([_pair_payload(sql, src, src) for src, sql in self_keys])
    )
    cross_stats = summarize_pair_responses(
        _evaluate_batch(
            [_pair_payload(sql, src, dst) for src, dst, sql in cross_keys]
        )
    )

    tpc_reasons: Counter[str] = Counter()
    for benchmark in TPC_QUERY_COUNTS:
        queries = _read_tpc_queries(benchmark)
        for target in EXTRACTED_ETL_TARGETS:
            resps = _evaluate_batch(
                [_statement_payload(q, "duckdb", target) for q in queries]
            )
            for resp in resps:
                if resp["status"] == "failed_closed":
                    tpc_reasons[str(resp.get("reason_code") or "unknown")] += 1

    extracted_reasons: Counter[str] = Counter()
    for language in EXTRACTED_LANGUAGE_FILES:
        records = _read_extracted_records(language)
        for target in EXTRACTED_ETL_TARGETS:
            resps = _evaluate_batch(
                [_extracted_payload(rec, language, target) for rec in records]
            )
            for resp in resps:
                if resp["status"] == "failed_closed":
                    extracted_reasons[str(resp.get("reason_code") or "unknown")] += 1

    pq_paths = sorted((CORPUS_DIR / "powerbi" / "powerquery_m").rglob("*.pq"))
    pq_texts = [p.read_text(encoding="utf-8", errors="replace") for p in pq_paths]
    pq_reasons: Counter[str] = Counter()
    for resp in _evaluate_batch(
        [_expression_payload(text, "m_query", "duckdb") for text in pq_texts]
    ):
        if resp["status"] == "failed_closed":
            pq_reasons[str(resp.get("reason_code") or "unknown")] += 1

    pq_stmt_inputs = [*pq_texts, *_read_extracted_m_partitions()]
    pq_stmt_reasons: Counter[str] = Counter()
    for resp in _evaluate_batch(
        [_statement_payload(text, "m_query", "duckdb") for text in pq_stmt_inputs]
    ):
        if resp["status"] == "failed_closed":
            pq_stmt_reasons[str(resp.get("reason_code") or "unknown")] += 1

    return (
        self_stats,
        cross_stats,
        tpc_reasons,
        extracted_reasons,
        pq_reasons,
        pq_stmt_reasons,
    )


def build_report() -> str:
    """Runs every corpus sweep and renders the coverage page."""
    own_files, duckdb_files = _sweep_sql_files()
    own_stmts, duckdb_stmts = collect_sql_file_statement_stats()
    pairs = _read_sqlglot_pairs()
    self_counts = _sweep_sqlglot_self(pairs)
    cross_counts, value_counts = _sweep_sqlglot_cross(pairs)
    (
        self_split,
        cross_split,
        tpc_reasons,
        extracted_reasons,
        pq_reasons,
        pq_stmt_reasons,
    ) = collect_pair_and_other_reasons(pairs)
    tpc_counts = _sweep_tpc_queries()
    extracted, staged = _sweep_extracted_expressions()
    powerquery, powerquery_staged = _sweep_powerquery()
    unread = Counter(
        dialect
        for dialect, _ in {
            (pair["source_dialect"], pair["source_sql"]) for pair in pairs
        }
        if dialect not in SQLGLOT_TO_BLOODGLOT_DIALECT
    )

    summary = render_table(
        ["Input", "Compiled", "Total", "Rate"],
        [
            summary_row("SQL files to their own dialect (whole file)", own_files),
            [
                "SQL statements to their own dialect (per statement)",
                own_stmts.compiled.total(),
                own_stmts.total.total(),
                format_rate(own_stmts.compiled.total(), own_stmts.total.total()),
            ],
            summary_row("SQL files to DuckDB (whole file)", duckdb_files),
            [
                "SQL statements to DuckDB (per statement)",
                duckdb_stmts.compiled.total(),
                duckdb_stmts.total.total(),
                format_rate(duckdb_stmts.compiled.total(), duckdb_stmts.total.total()),
            ],
            summary_row("`sqlglot` sources to their own dialect", self_counts),
            summary_row("`sqlglot` pairs to another dialect", cross_counts),
            summary_row("TPC queries from DuckDB to seven targets", tpc_counts),
            summary_row("Extracted expressions to seven targets", extracted),
            summary_row(
                "Power Query files, partitions, and row expressions", powerquery
            ),
        ],
    )
    query_vs_ddl = render_table(
        [
            "Sweep",
            "Compiled",
            "Analytic & Modeled",
            "Modeled Rate",
            "Out-of-Scope DDL & Admin",
            "Total",
        ],
        [
            [
                "SQL fixture statements (own dialect)",
                own_stmts.compiled.total(),
                own_stmts.modeled_total.total(),
                format_rate(
                    own_stmts.compiled.total(), own_stmts.modeled_total.total()
                ),
                own_stmts.ddl_admin.total(),
                own_stmts.total.total(),
            ],
            [
                "SQL fixture statements (to DuckDB)",
                duckdb_stmts.compiled.total(),
                duckdb_stmts.modeled_total.total(),
                format_rate(
                    duckdb_stmts.compiled.total(), duckdb_stmts.modeled_total.total()
                ),
                duckdb_stmts.ddl_admin.total(),
                duckdb_stmts.total.total(),
            ],
            [
                "`sqlglot` sources (own dialect)",
                self_split.compiled,
                self_split.modeled_total,
                format_rate(self_split.compiled, self_split.modeled_total),
                self_split.ddl_admin,
                self_split.total,
            ],
            [
                "`sqlglot` pairs (cross dialect)",
                cross_split.compiled,
                cross_split.modeled_total,
                format_rate(cross_split.compiled, cross_split.modeled_total),
                cross_split.ddl_admin,
                cross_split.total,
            ],
        ],
    )
    reason_table = render_table(
        ["Sweep", "Failed Closed", "Top Reason Codes"],
        [
            [
                "SQL fixture files (own dialect, whole file)",
                own_stmts.file_reasons.total(),
                format_reason_breakdown(own_stmts.file_reasons),
            ],
            [
                "SQL fixture statements (own dialect, per statement)",
                own_stmts.stmt_reasons.total(),
                format_reason_breakdown(own_stmts.stmt_reasons),
            ],
            [
                "SQL fixture statements (to DuckDB, per statement)",
                duckdb_stmts.stmt_reasons.total(),
                format_reason_breakdown(duckdb_stmts.stmt_reasons),
            ],
            [
                "`sqlglot` sources (own dialect)",
                self_split.reasons.total(),
                format_reason_breakdown(self_split.reasons),
            ],
            [
                "`sqlglot` pairs (cross dialect)",
                cross_split.reasons.total(),
                format_reason_breakdown(cross_split.reasons),
            ],
            [
                "TPC queries (to seven targets)",
                tpc_reasons.total(),
                format_reason_breakdown(tpc_reasons),
            ],
            [
                "Extracted expressions (to seven targets)",
                extracted_reasons.total(),
                format_reason_breakdown(extracted_reasons),
            ],
            [
                "Power Query files (expr, to DuckDB)",
                pq_reasons.total(),
                format_reason_breakdown(pq_reasons),
            ],
            [
                "Power Query files and partitions (stmt, to DuckDB)",
                pq_stmt_reasons.total(),
                format_reason_breakdown(pq_stmt_reasons),
            ],
        ],
    )
    dialects = render_table(
        [
            "Dialect",
            "Own dialect",
            "Sources",
            "Rate",
            "As target",
            "Pairs",
            "Rate",
            "Equal rows",
            "Compared",
        ],
        [
            [
                dialect,
                *count_cells(self_counts, dialect),
                *count_cells(cross_counts, dialect),
                *count_cells(value_counts, dialect)[:2],
            ]
            for dialect in sorted(self_counts.total)
        ],
    )
    files = render_table(
        [
            "Source",
            "Own files",
            "DuckDB files",
            "Files",
            "Own file rate",
            "Own stmts",
            "DuckDB stmts",
            "Modeled stmts",
            "DDL/Admin",
            "Total stmts",
            "Own modeled rate",
        ],
        [
            [
                name,
                own_files.compiled[name],
                duckdb_files.compiled[name],
                total,
                format_rate(own_files.compiled[name], total),
                own_stmts.compiled[name],
                duckdb_stmts.compiled[name],
                own_stmts.modeled_total[name],
                own_stmts.ddl_admin[name],
                own_stmts.total[name],
                format_rate(own_stmts.compiled[name], own_stmts.modeled_total[name]),
            ]
            for name, total in sorted(own_files.total.items())
        ],
    )
    tpc = render_table(
        ["Queries and target", "Compiled", "Total", "Rate"],
        [[name, *count_cells(tpc_counts, name)] for name in sorted(tpc_counts.total)],
    )
    expressions = render_table(
        ["Language and target", "Compiled", "Total", "Rate", "Needs a stage"],
        [
            [name, *count_cells(extracted, name), staged[name]]
            for name in sorted(extracted.total)
        ],
    )
    power_query = render_table(
        ["Power Query input", "Compiled", "Total", "Rate", "Needs a stage"],
        [
            [name, *count_cells(powerquery, name), powerquery_staged[name]]
            for name in sorted(powerquery.total)
        ],
    )
    unread_text = ", ".join(
        f"`{dialect}` ({count})" for dialect, count in sorted(unread.items())
    )

    return f"""# Corpus Coverage

`just coverage` writes this page. Do not edit it by hand. Measured with `sqlglot` {sqlglot.__version__} and DuckDB {duckdb.__version__}.

A compiled input is one that bloodglot translated. Every other input failed closed with a reason code or needs a stage. Whole-file counts require every statement in a SQL file to compile, while per-statement counts reflect individual statements returned in `statements[]`. Rates are rounded down.

## Summary

{summary}

## Analytic Queries and Modeled Statements vs Out-of-Scope DDL

Out-of-scope administrative, index, and procedural commands (`CREATE INDEX`, `GRANT`, `REVOKE`, `SHOW`, `SET`, `EXEC`, `MERGE`, `DECLARE`, `CREATE PROCEDURE`, and unmodeled `ALTER` or `DROP` forms) fail closed with `unsupported_statement` by design. Separating those statements shows coverage over analytic queries and modeled DDL, DML, or function statements.

{query_vs_ddl}

## Fail-Closed Reason Code Breakdown

{reason_table}

## `sqlglot` Sources by Dialect

`Own dialect` counts unique source texts that compile back to their dialect. `As target` counts unique pairs that compile to the dialect from a different one. `Equal rows` counts pairs from the dialect to DuckDB that return the same rows as the `sqlglot` output. Only pairs that read no table and return stable rows are compared.

{dialects}

These counts leave out unique sources in languages that the SQL parser does not read: {unread_text}.

## SQL Files by Source (Whole-File and Per-Statement)

{files}

## TPC Queries

{tpc}

## Extracted Expressions

{expressions}

{power_query}

## Known Round Trip Defects

These sources compile to their own dialect with another meaning. The test suite fails once an entry is fixed, so that the entry is removed.

{render_defects(KNOWN_ROUND_TRIP_DEFECTS)}

## Known DuckDB Row Mismatches

These pairs compile to DuckDB, but the output fails there or returns other rows than the `sqlglot` output.

{render_defects(KNOWN_VALUE_MISMATCHES)}
"""


def normalize_version_banner(report_markdown: str) -> str:
    """Replaces tool version numbers in the generated header banner for freshness checks.

    Args:
        report_markdown: Rendered Markdown text of docs/coverage.md.
    """
    return re.sub(
        r"Measured with `sqlglot` [^\s]+ and DuckDB [^\s]+\.",
        "Measured with `sqlglot` <version> and DuckDB <version>.",
        report_markdown,
        count=1,
    )


def main(argv: list[str] | None = None) -> int:
    """Writes docs/coverage.md or checks that the tracked file matches live corpus counts.

    Args:
        argv: Optional CLI argument list overriding sys.argv.
    """
    parser = argparse.ArgumentParser(
        description="Generate or verify docs/coverage.md from corpus sweeps."
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify docs/coverage.md matches live corpus rates without modifying the file.",
    )
    arguments = parser.parse_args(argv)

    logging.getLogger("sqlglot").setLevel(logging.ERROR)
    report = build_report()

    if arguments.check:
        if not COVERAGE_PATH.is_file():
            sys.stderr.write("error: docs/coverage.md is missing, run 'just coverage'\n")
            return 1
        existing = COVERAGE_PATH.read_text(encoding="utf-8")
        if normalize_version_banner(existing) != normalize_version_banner(report):
            sys.stderr.write(
                "error: docs/coverage.md is out of date, run 'just coverage' to refresh it\n"
            )
            return 1
        sys.stdout.write("verified docs/coverage.md matches live corpus coverage\n")
        return 0

    COVERAGE_PATH.write_text(report, encoding="utf-8")
    sys.stdout.write(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
