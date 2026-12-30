"""CLI introspection differential checks for languages, help, and target dialect errors."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import TypedDict

import pytest
from test_corpus_truth_vectors import SOURCE_LANGUAGES

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"

EXPECTED_VERIFIED_TARGETS = [
    "databricks",
    "duckdb",
    "spark",
    "snowflake",
    "postgres",
    "trino",
    "bigquery",
]
EXPECTED_SOURCE_SQL = [
    "tsql",
    "oracle",
    "teradata",
    "sapopensql",
    "redshift",
    "db2",
    "mysql",
    "hive",
    "clickhouse",
    "sqlite",
    "netezza",
]
EXPECTED_EXPRESSION_FRONTENDS = [
    "datastage",
    "m_query",
    "atl",
    "informatica",
    "ssis",
    "dax",
    "abap",
]


class LanguageEntry(TypedDict):
    """One language record emitted by bloodglot languages --json."""

    name: str
    tier: str
    direction: str
    modes: list[str]
    aliases: list[str]
    verification: str


class TierEntry(TypedDict):
    """One tier summary record emitted by bloodglot languages --json."""

    id: str
    title: str
    direction: str
    modes: list[str]
    languages: list[str]


class LanguageCatalogPayload(TypedDict):
    """Top-level payload emitted by bloodglot languages --json."""

    languages: list[LanguageEntry]
    tiers: list[TierEntry]


def _run_cli(args: list[str], stdin_text: str = "") -> subprocess.CompletedProcess[str]:
    """Runs the compiled bloodglot CLI binary with the given arguments.

    Args:
        args: Command-line arguments passed after the binary path.
        stdin_text: Optional standard input passed to the process.
    """
    return subprocess.run(
        [str(BINARY_PATH), *args],
        input=stdin_text,
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )


def test_languages_json_matches_source_languages_and_three_tiers() -> None:
    """Checks that bloodglot languages --json exposes all 25 languages across three tiers."""
    completed = _run_cli(["languages", "--json"])
    assert completed.returncode == 0, completed.stderr

    payload: LanguageCatalogPayload = json.loads(completed.stdout)
    entries = payload["languages"]
    tiers = payload["tiers"]

    names = [entry["name"] for entry in entries]
    assert len(names) == 25
    assert len(set(names)) == 25
    assert frozenset(names) == SOURCE_LANGUAGES

    tier_by_id = {tier["id"]: tier for tier in tiers}
    assert list(tier_by_id.keys()) == [
        "verified_sql_target",
        "source_only_sql",
        "source_only_expression",
    ]
    assert tier_by_id["verified_sql_target"]["languages"] == EXPECTED_VERIFIED_TARGETS
    assert tier_by_id["verified_sql_target"]["direction"] == "source_and_target"
    assert tier_by_id["verified_sql_target"]["modes"] == ["stmt", "expr"]

    assert tier_by_id["source_only_sql"]["languages"] == EXPECTED_SOURCE_SQL
    assert tier_by_id["source_only_sql"]["direction"] == "source_only"
    assert tier_by_id["source_only_sql"]["modes"] == ["stmt", "expr"]

    assert tier_by_id["source_only_expression"]["languages"] == EXPECTED_EXPRESSION_FRONTENDS
    assert tier_by_id["source_only_expression"]["direction"] == "source_only"
    assert tier_by_id["source_only_expression"]["modes"] == ["expr"]

    for entry in entries:
        assert entry["aliases"]
        assert entry["aliases"][0] == entry["name"]
        assert entry["verification"]
        expected_tier = tier_by_id[entry["tier"]]
        assert entry["direction"] == expected_tier["direction"]
        expected_modes = (
            ["expr", "stmt"]
            if entry["name"] in {"m_query", "abap"}
            else expected_tier["modes"]
        )
        assert entry["modes"] == expected_modes

    entry_by_name = {entry["name"]: entry for entry in entries}
    assert entry_by_name["snowflake"]["verification"] == "recorded Snowflake 10.44 + sqlglot"
    assert entry_by_name["postgres"]["verification"] == "recorded PostgreSQL 17 + sqlglot"
    assert entry_by_name["trino"]["verification"] == "recorded Trino + sqlglot"
    assert entry_by_name["bigquery"]["verification"] == "recorded ZetaSQL BigQuery + sqlglot"


def test_languages_plain_text_lists_all_tiers_and_languages() -> None:
    """Checks that plain-text bloodglot languages prints every tier and canonical name."""
    completed = _run_cli(["languages"])
    assert completed.returncode == 0
    assert "Tier 1: Verified SQL Targets and Sources" in completed.stdout
    assert "Tier 2: Source-Only SQL Dialects" in completed.stdout
    assert "Tier 3: Source-Only Legacy Expression Frontends" in completed.stdout
    for name in SOURCE_LANGUAGES:
        assert name in completed.stdout


@pytest.mark.parametrize("help_arg", ["--help", "-h", "help"])
def test_cli_help_exits_zero_with_commands_and_flags(help_arg: str) -> None:
    """Checks that help invocations exit zero and document all commands and flags.

    Args:
        help_arg: Help command or flag passed to the CLI.
    """
    completed = _run_cli([help_arg])
    assert completed.returncode == 0
    for token in [
        "transpile",
        "lineage",
        "fingerprint",
        "batch",
        "batch-eval",
        "languages [--json]",
        "--from",
        "--to",
        "--allow-unverified-target",
        "--expr",
        "--rtrim",
        "--strict-collation",
        "--column-types",
        "--schemas",
        "--ipc",
        "--out",
        "--version",
    ]:
        assert token in completed.stdout


@pytest.mark.parametrize("version_arg", ["--version", "-V", "version"])
def test_cli_version_exits_zero_with_release_version(version_arg: str) -> None:
    """Checks that version invocations exit zero and print bloodglot 0.1.0.

    Args:
        version_arg: Version command or flag passed to the CLI.
    """
    completed = _run_cli([version_arg])
    assert completed.returncode == 0
    assert completed.stdout.strip() == "bloodglot 0.1.0"


@pytest.mark.parametrize("command", ["transpile", "lineage", "fingerprint"])
@pytest.mark.parametrize("frontend_name", ["datastage", "ds", "m_query", "powerquery", "dax", "abap"])
def test_cli_rejects_expression_frontend_as_target_dialect(command: str, frontend_name: str) -> None:
    """Checks that passing a source-only expression frontend to --to reports an explicit error.

    Args:
        command: CLI subcommand under test.
        frontend_name: Source-only expression frontend name or alias passed to --to.
    """
    completed = _run_cli([command, "--to", frontend_name, "SELECT 1"])
    assert completed.returncode == 1
    expected = f"error: source-only expression frontend cannot be a target dialect: {frontend_name}"
    assert completed.stdout.strip() == expected


def test_cli_rejects_unknown_target_dialect_and_keeps_batch_json_contract() -> None:
    """Checks unknown target messages and unchanged batch-eval unsupported_dialect contract."""
    unknown = _run_cli(["transpile", "--to", "unknown_dialect", "SELECT 1"])
    assert unknown.returncode == 1
    assert unknown.stdout.strip() == "error: unsupported target dialect: unknown_dialect"

    batch_request = json.dumps(
        {
            "id": "expr_target",
            "mode": "stmt",
            "source_lang": "duckdb",
            "target_dialect": "datastage",
            "text": "SELECT 1",
        }
    )
    batch = _run_cli(["batch-eval", "--jsonl"], stdin_text=f"{batch_request}\n")
    assert batch.returncode == 0
    response = json.loads(batch.stdout.strip())
    assert response["status"] == "failed_closed"
    assert response["reason_code"] == "unsupported_dialect"


@pytest.mark.parametrize("target", ["postgres", "trino", "bigquery"])
def test_promoted_targets_compile_without_unverified_opt_in(target: str) -> None:
    """Checks that postgres, trino, and bigquery transpile directly as Tier 1 targets.

    Args:
        target: Promoted Tier 1 target dialect name.
    """
    query = "SELECT TOP 5 a FROM dbo.orders WHERE region = 'EMEA'"
    completed = _run_cli(["transpile", "--from", "tsql", "--to", target, query])
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert completed.stdout.strip() == "SELECT a FROM dbo.orders WHERE region = 'EMEA' LIMIT 5"

    lineage = _run_cli(["lineage", "--from", "tsql", "--to", target, query])
    assert lineage.returncode == 0, lineage.stdout + lineage.stderr
    payload = json.loads(lineage.stdout)
    assert payload["status"] == "compiled"
    assert payload["sql"] == "SELECT a FROM dbo.orders WHERE region = 'EMEA' LIMIT 5"


def test_unverified_target_cap_enforced_by_default_with_explicit_opt_in(
    tmp_path: Path,
) -> None:
    """Verifies transpile, lineage, and batch reject source-only targets by default and succeed with opt-in.

    Args:
        tmp_path: Temporary directory for verifying batch --out file output.
    """
    query = "SELECT TOP 5 a FROM dbo.orders WHERE region = 'EMEA'"

    denied = _run_cli(["transpile", "--from", "tsql", "--to", "oracle", query])
    assert denied.returncode == 1
    assert "unsupported_dialect" in denied.stdout
    assert "--allow-unverified-target" in denied.stdout

    allowed = _run_cli(
        [
            "transpile",
            "--from",
            "tsql",
            "--to",
            "oracle",
            "--allow-unverified-target",
            query,
        ]
    )
    assert allowed.returncode == 0, allowed.stdout + allowed.stderr
    assert (
        allowed.stdout.strip()
        == "SELECT a FROM dbo.orders WHERE region = 'EMEA' FETCH FIRST 5 ROWS ONLY"
    )

    lineage_denied = _run_cli(["lineage", "--from", "tsql", "--to", "oracle", query])
    assert lineage_denied.returncode == 1
    lineage_payload = json.loads(lineage_denied.stdout)
    assert lineage_payload["status"] == "failed_closed"
    assert lineage_payload["reason_code"] == "unsupported_dialect"
    assert lineage_payload["sql"] == ""
    assert lineage_payload["physical_tables"] == ["dbo.orders"]
    assert lineage_payload["row_columns"] == ["region"]
    assert lineage_payload["row_tables"] == ["dbo.orders"]
    assert len(lineage_payload["fingerprint_sha256"]) == 64
    assert len(lineage_payload["fingerprint_blake3"]) == 64

    lineage_allowed = _run_cli(
        [
            "lineage",
            "--from",
            "tsql",
            "--to",
            "oracle",
            "--allow-unverified-target",
            query,
        ]
    )
    assert lineage_allowed.returncode == 0
    allowed_payload = json.loads(lineage_allowed.stdout)
    assert allowed_payload["status"] == "compiled"
    assert (
        allowed_payload["sql"]
        == "SELECT a FROM dbo.orders WHERE region = 'EMEA' FETCH FIRST 5 ROWS ONLY"
    )

    batch_to_denied = _run_cli(["batch", "--to", "oracle"], stdin_text="")
    assert batch_to_denied.returncode == 1
    assert "unsupported_dialect" in batch_to_denied.stderr
    assert "--allow-unverified-target" in batch_to_denied.stderr

    batch_lines = "\n".join(
        [
            json.dumps(
                {
                    "id": "b1",
                    "source_lang": "tsql",
                    "target_dialect": "oracle",
                    "text": query,
                }
            ),
            json.dumps(
                {
                    "id": "b2",
                    "source_lang": "tsql",
                    "target_dialect": "oracle",
                    "allow_unverified_target": True,
                    "text": query,
                }
            ),
        ]
    )
    batch_default = _run_cli(["batch"], stdin_text=f"{batch_lines}\n")
    assert batch_default.returncode == 0, batch_default.stderr
    responses = [json.loads(line) for line in batch_default.stdout.splitlines() if line]
    assert len(responses) == 2
    assert responses[0]["id"] == "b1"
    assert responses[0]["status"] == "failed_closed"
    assert responses[0]["reason_code"] == "unsupported_dialect"
    assert responses[0]["sql"] == ""
    assert responses[0]["physical_tables"] == ["dbo.orders"]
    assert len(responses[0]["fingerprint_sha256"]) == 64
    assert responses[1]["id"] == "b2"
    assert responses[1]["status"] == "compiled"
    assert (
        responses[1]["sql"]
        == "SELECT a FROM dbo.orders WHERE region = 'EMEA' FETCH FIRST 5 ROWS ONLY"
    )

    out_file = tmp_path / "batch_out.jsonl"
    batch_file = _run_cli(
        ["batch", "--out", str(out_file)],
        stdin_text=f"{batch_lines}\n",
    )
    assert batch_file.returncode == 0
    assert batch_file.stdout == ""
    file_responses = [
        json.loads(line)
        for line in out_file.read_text(encoding="utf-8").splitlines()
        if line
    ]
    assert file_responses == responses
