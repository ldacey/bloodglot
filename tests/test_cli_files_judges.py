"""External judge tests for native CLI single-file flags, extension inference, and recursive batch scanning."""

from __future__ import annotations

import io
import json
import os
import subprocess
from pathlib import Path

import duckdb
import polars as pl
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"


def _run_cli_text(
    args: list[str],
    stdin_text: str = "",
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    """Runs the compiled bloodglot CLI binary in UTF-8 text mode.

    Args:
        args: Command-line arguments passed after the binary path.
        stdin_text: Standard input text sent to the subprocess.
        cwd: Optional working directory for relative path tests.
    """
    return subprocess.run(
        [str(BINARY_PATH), *args],
        input=stdin_text,
        capture_output=True,
        text=True,
        check=False,
        cwd=cwd,
        timeout=20,
    )


def _run_cli_bytes(
    args: list[str],
    stdin_bytes: bytes = b"",
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[bytes]:
    """Runs the compiled bloodglot CLI binary in raw bytes mode.

    Args:
        args: Command-line arguments passed after the binary path.
        stdin_bytes: Raw standard input bytes sent to the subprocess.
        cwd: Optional working directory for relative path tests.
    """
    return subprocess.run(
        [str(BINARY_PATH), *args],
        input=stdin_bytes,
        capture_output=True,
        check=False,
        cwd=cwd,
        timeout=20,
    )


def test_single_file_flag_short_long_and_stdin_across_commands(tmp_path: Path) -> None:
    """Verifies -f, --file, --file -, and bare stdin fallback on transpile, lineage, and fingerprint.

    Args:
        tmp_path: Temporary directory fixture for test files.
    """
    sql_file = tmp_path / "orders.sql"
    sql_text = "SELECT customer_id, amount + 10 AS adjusted FROM orders WHERE amount > 5"
    sql_file.write_text(sql_text, encoding="utf-8")

    short_transpile = _run_cli_text(["transpile", "-f", str(sql_file), "--to", "duckdb"])
    long_transpile = _run_cli_text(["transpile", "--file", str(sql_file), "--to", "duckdb"])
    dash_transpile = _run_cli_text(["transpile", "--file", "-", "--to", "duckdb"], stdin_text=sql_text)
    bare_stdin_transpile = _run_cli_text(["transpile", "--to", "duckdb"], stdin_text=sql_text)

    assert short_transpile.returncode == 0, short_transpile.stdout + short_transpile.stderr
    assert long_transpile.returncode == 0
    assert dash_transpile.returncode == 0
    assert bare_stdin_transpile.returncode == 0
    assert short_transpile.stdout.strip() == long_transpile.stdout.strip()
    assert short_transpile.stdout.strip() == dash_transpile.stdout.strip()
    assert short_transpile.stdout.strip() == bare_stdin_transpile.stdout.strip()

    connection = duckdb.connect()
    try:
        connection.execute("CREATE TABLE orders (customer_id INT, amount INT)")
        connection.execute("INSERT INTO orders VALUES (1, 3), (2, 15)")
        rows = connection.execute(short_transpile.stdout.strip()).fetchall()
    finally:
        connection.close()
    assert rows == [(2, 25)]

    lineage_run = _run_cli_text(["lineage", "-f", str(sql_file)])
    assert lineage_run.returncode == 0, lineage_run.stdout
    lineage_payload = json.loads(lineage_run.stdout)
    assert lineage_payload["status"] == "compiled"
    assert lineage_payload["physical_tables"] == ["orders"]
    assert [entry["name"] for entry in lineage_payload["outputs"]] == ["customer_id", "adjusted"]

    fp_file = _run_cli_text(["fingerprint", "--file", str(sql_file)])
    fp_inline = _run_cli_text(["fingerprint", sql_text])
    assert fp_file.returncode == 0
    assert fp_inline.returncode == 0
    assert len(fp_file.stdout.strip()) == 64
    assert fp_file.stdout.strip() == fp_inline.stdout.strip()


def test_single_file_extension_inference_case_insensitive(tmp_path: Path) -> None:
    """Verifies automatic case-insensitive language and mode inference for .sql, .pq, .m, .dax, .abap, and unknown extensions.

    Args:
        tmp_path: Temporary directory fixture for test files.
    """
    sql_path = tmp_path / "QUERY.SQL"
    sql_path.write_text("SELECT 40 + 2 AS answer", encoding="utf-8")
    sql_out = _run_cli_text(["transpile", "-f", str(sql_path)])
    assert sql_out.returncode == 0, sql_out.stdout
    assert "40 + 2 AS answer" in sql_out.stdout

    pq_path = tmp_path / "Transform.PQ"
    pq_path.write_text(
        'let\n'
        '    Source = Sql.Database("srv", "warehouse"),\n'
        '    Orders = Source{[Schema="raw", Item="orders"]}[Data],\n'
        '    Filtered = Table.SelectRows(Orders, each [amount] > 100)\n'
        'in\n'
        '    Filtered',
        encoding="utf-8",
    )
    pq_lineage = _run_cli_text(["lineage", "-f", str(pq_path), "--to", "duckdb"])
    assert pq_lineage.returncode == 0, pq_lineage.stdout
    pq_payload = json.loads(pq_lineage.stdout)
    assert pq_payload["status"] == "compiled"
    assert pq_payload["physical_tables"] == ["warehouse.raw.orders"]
    assert "WHERE amount > 100" in pq_payload["sql"]

    m_path = tmp_path / "step.M"
    m_path.write_text(
        'let\n'
        '    Source = Sql.Database("srv", "warehouse"),\n'
        '    Items = Source{[Schema="raw", Item="items"]}[Data],\n'
        '    Picked = Table.SelectColumns(Items, {"sku", "price"})\n'
        'in\n'
        '    Picked',
        encoding="utf-8",
    )
    m_transpile = _run_cli_text(["transpile", "--file", str(m_path), "--to", "duckdb"])
    assert m_transpile.returncode == 0, m_transpile.stdout
    assert m_transpile.stdout.strip() == "SELECT sku, price FROM warehouse.raw.items"

    dax_path = tmp_path / "Margin.DAX"
    dax_path.write_text("IF([Revenue] > 100, [Revenue] - [Cost], 0)", encoding="utf-8")
    dax_transpile = _run_cli_text(["transpile", "-f", str(dax_path), "--to", "duckdb"])
    assert dax_transpile.returncode == 0, dax_transpile.stdout
    assert "CASE WHEN" in dax_transpile.stdout

    abap_path = tmp_path / "Z_SALES_EXTRACT.ABAP"
    abap_path.write_text(
        "SELECT mandt, vbeln, netwr FROM vbak INTO TABLE @DATA(lt_vbak) WHERE vkorg = '1000'.\n",
        encoding="utf-8",
    )
    abap_lineage = _run_cli_text(["lineage", "-f", str(abap_path), "--to", "duckdb"])
    assert abap_lineage.returncode == 0, abap_lineage.stdout
    abap_payload = json.loads(abap_lineage.stdout)
    assert abap_payload["status"] == "compiled"
    assert abap_payload["physical_tables"] == ["VBAK"]
    assert abap_payload["sql"] == "SELECT mandt, vbeln, netwr FROM vbak WHERE vkorg = '1000'"

    mixed_abap_path = tmp_path / "z_mixed_unit.abap"
    mixed_abap_path.write_text(
        "DATA lv_org TYPE vkorg.\n"
        "SELECT mandt, vbeln FROM vbak INTO TABLE @DATA(lt_vbak) WHERE vkorg = '1000'.\n",
        encoding="utf-8",
    )
    mixed_abap_lineage = _run_cli_text(["lineage", "-f", str(mixed_abap_path)])
    mixed_abap_payload = json.loads(mixed_abap_lineage.stdout)
    assert mixed_abap_payload["physical_tables"] == ["VBAK"]
    assert len(mixed_abap_payload["statements"]) == 2
    assert mixed_abap_payload["statements"][0]["kind"] == "Data"
    assert mixed_abap_payload["statements"][1]["status"] == "compiled"

    unknown_ext = tmp_path / "custom.snippet"
    unknown_ext.write_text("SELECT 7 AS lucky", encoding="utf-8")
    unknown_out = _run_cli_text(["transpile", "-f", str(unknown_ext)])
    assert unknown_out.returncode == 0, unknown_out.stdout
    assert unknown_out.stdout.strip() == "SELECT 7 AS lucky"


def test_single_file_explicit_from_and_expr_overrides_and_flag_validation(
    tmp_path: Path,
) -> None:
    """Verifies explicit --from, --lang, and --expr overrides plus mutual-exclusion CLI errors.

    Args:
        tmp_path: Temporary directory fixture for test files.
    """
    tsql_file = tmp_path / "top_orders.sql"
    tsql_file.write_text("SELECT TOP 3 ISNULL(discount, 0) AS d FROM dbo.sales", encoding="utf-8")
    tsql_out = _run_cli_text(["transpile", "-f", str(tsql_file), "--from", "tsql", "--to", "databricks"])
    assert tsql_out.returncode == 0, tsql_out.stdout
    assert tsql_out.stdout.strip() == "SELECT COALESCE(discount, 0) AS d FROM dbo.sales LIMIT 3"

    m_expr_file = tmp_path / "round.pq"
    m_expr_file.write_text("Number.Round([Price], 2)", encoding="utf-8")
    m_expr_out = _run_cli_text(["transpile", "-f", str(m_expr_file), "--expr", "--to", "databricks"])
    assert m_expr_out.returncode == 0, m_expr_out.stdout
    assert m_expr_out.stdout.strip() == "BROUND(Price, 2)"

    abap_expr_file = tmp_path / "concat_expr.abap"
    abap_expr_file.write_text("condense( lv_name )", encoding="utf-8")
    abap_expr_out = _run_cli_text(["transpile", "-f", str(abap_expr_file), "--expr", "--to", "duckdb"])
    assert abap_expr_out.returncode == 0, abap_expr_out.stdout
    assert "TRIM" in abap_expr_out.stdout

    sql_in_dax = tmp_path / "misnamed.dax"
    sql_in_dax.write_text("SELECT 99 AS n FROM items", encoding="utf-8")
    overridden = _run_cli_text(["transpile", "-f", str(sql_in_dax), "--lang", "duckdb", "--to", "snowflake"])
    assert overridden.returncode == 0, overridden.stdout
    assert overridden.stdout.strip() == "SELECT 99 AS n FROM items"

    both_after = _run_cli_text(["transpile", "-f", str(tsql_file), "SELECT 1"])
    assert both_after.returncode == 1
    assert "mutually exclusive" in both_after.stdout

    both_before = _run_cli_text(["transpile", "SELECT 1", "--file", str(tsql_file)])
    assert both_before.returncode == 1
    assert "mutually exclusive" in both_before.stdout

    duplicate_file = _run_cli_text(["transpile", "-f", str(tsql_file), "--file", str(tsql_file)])
    assert duplicate_file.returncode == 1
    assert "only be specified once" in duplicate_file.stdout

    missing_arg = _run_cli_text(["transpile", "-f"])
    assert missing_arg.returncode == 1
    assert "missing path argument" in missing_arg.stdout


@pytest.mark.parametrize("subcommand", ["transpile", "lineage", "fingerprint"])
def test_single_file_missing_directory_non_utf8_and_oversized_errors(
    tmp_path: Path,
    subcommand: str,
) -> None:
    """Verifies non-zero exit codes and clear diagnostics for missing, directory, unreadable, non-UTF8, and oversized files.

    Args:
        tmp_path: Temporary directory fixture for test files.
        subcommand: Single-input CLI subcommand under test.
    """
    missing_path = tmp_path / "does_not_exist.sql"
    missing_res = _run_cli_text([subcommand, "-f", str(missing_path)])
    assert missing_res.returncode == 1
    assert "not found" in missing_res.stdout

    dir_res = _run_cli_text([subcommand, "--file", str(tmp_path)])
    assert dir_res.returncode == 1
    assert "directory" in dir_res.stdout

    bad_utf8_path = tmp_path / "invalid_utf8.sql"
    bad_utf8_path.write_bytes(b"\xff\xfeSELECT 1")
    utf8_res = _run_cli_text([subcommand, "-f", str(bad_utf8_path)])
    assert utf8_res.returncode == 1
    assert "UTF-8" in utf8_res.stdout

    stdin_utf8_res = _run_cli_bytes([subcommand, "--file", "-"], stdin_bytes=b"\xff\xfeSELECT 1")
    assert stdin_utf8_res.returncode == 1
    assert b"UTF-8" in stdin_utf8_res.stdout

    small_budget_path = tmp_path / "over_small_budget.sql"
    small_budget_path.write_text("SELECT 1234567890, 1234567890 FROM numbers", encoding="utf-8")
    small_res = _run_cli_text([subcommand, "-f", str(small_budget_path), "--max-input-bytes", "16"])
    assert small_res.returncode == 1
    assert "limit_input" in small_res.stdout

    ceiling_path = tmp_path / "over_1mib.sql"
    ceiling_path.write_bytes(b"SELECT " + (b" " * 1_048_576) + b"1")
    ceiling_res = _run_cli_text([subcommand, "-f", str(ceiling_path)])
    assert ceiling_res.returncode == 1
    assert "limit_input" in ceiling_res.stdout

    if os.name == "posix" and hasattr(os, "geteuid") and os.geteuid() != 0:
        unreadable_path = tmp_path / "unreadable.sql"
        unreadable_path.write_text("SELECT 1", encoding="utf-8")
        unreadable_path.chmod(0)
        try:
            denied_res = _run_cli_text([subcommand, "-f", str(unreadable_path)])
            assert denied_res.returncode == 1
            assert "permission denied" in denied_res.stdout
        finally:
            unreadable_path.chmod(0o600)


def test_batch_recursive_directory_deterministic_sorting_and_skipping(
    tmp_path: Path,
) -> None:
    """Verifies recursive batch scanning sorts paths lexicographically and skips hidden directories and container exports.

    Args:
        tmp_path: Temporary directory fixture for constructing the test project tree.
    """
    project = tmp_path / "estate"
    (project / "a").mkdir(parents=True)
    (project / "b").mkdir(parents=True)
    for skipped_dir in [
        ".git",
        ".venv",
        ".blood",
        ".custom_hidden",
        "node_modules",
        "__pycache__",
        "build",
        "target",
    ]:
        skipped_path = project / skipped_dir
        skipped_path.mkdir(parents=True)
        (skipped_path / "must_skip.sql").write_text("SELECT 999", encoding="utf-8")

    (project / "a_1.m").write_text(
        'let\n    Source = Sql.Database("s", "d"),\n    T = Source{[Schema="raw", Item="items"]}[Data]\nin\n    T',
        encoding="utf-8",
    )
    (project / "a" / "02.pq").write_text(
        'let\n    Source = Sql.Database("s", "d"),\n    T = Source{[Schema="raw", Item="customers"]}[Data]\nin\n    T',
        encoding="utf-8",
    )
    (project / "a" / "01.SQL").write_text("SELECT id FROM orders", encoding="utf-8")
    (project / "a-1.sql").write_text("SELECT 1 AS first_item", encoding="utf-8")
    (project / "b" / "measure.dax").write_text("COALESCE([Amount], 0)", encoding="utf-8")
    (project / "b" / "extract.abap").write_text(
        "SELECT mandt, bukrs FROM t001 INTO TABLE @DATA(lt_t001).\n",
        encoding="utf-8",
    )
    (project / ".apple_double.sql").write_text("SELECT 0", encoding="utf-8")

    for container_name in [
        "job.atl",
        "export.dsx",
        "package.dtsx",
        "workflow.xml",
        "dashboard.pbix",
        "archive.zip",
        "README.md",
    ]:
        (project / container_name).write_text("CONTAINER PAYLOAD", encoding="utf-8")

    rel_run = _run_cli_text(["batch", "estate"], cwd=tmp_path)
    assert rel_run.returncode == 0, rel_run.stdout + rel_run.stderr
    records = [json.loads(line) for line in rel_run.stdout.splitlines() if line]
    observed_ids = [record["id"] for record in records]
    expected_ids = [
        "estate/a-1.sql",
        "estate/a/01.SQL",
        "estate/a/02.pq",
        "estate/a_1.m",
        "estate/b/extract.abap",
        "estate/b/measure.dax",
    ]
    assert observed_ids == expected_ids
    assert all(record["status"] == "compiled" for record in records), records

    dot_run = _run_cli_text(["batch", "--dir", "."], cwd=project)
    assert dot_run.returncode == 0, dot_run.stdout + dot_run.stderr
    dot_records = [json.loads(line) for line in dot_run.stdout.splitlines() if line]
    assert [record["id"] for record in dot_records] == [
        "a-1.sql",
        "a/01.SQL",
        "a/02.pq",
        "a_1.m",
        "b/extract.abap",
        "b/measure.dax",
    ]


def test_batch_from_override_repeatable_flags_and_per_file_error_rows(
    tmp_path: Path,
) -> None:
    """Verifies --from overrides .sql defaults across mixed folders while keeping .pq/.dax/.abap mappings and isolating bad files.

    Args:
        tmp_path: Temporary directory fixture for test files.
    """
    mixed = tmp_path / "mixed"
    mixed.mkdir()
    (mixed / "01_tsql.sql").write_text(
        "SELECT TOP 2 ISNULL(total, 0) AS total FROM dbo.invoices",
        encoding="utf-8",
    )
    (mixed / "02_query.pq").write_text(
        'let\n    Source = Sql.Database("s", "d"),\n    T = Source{[Schema="stg", Item="ledger"]}[Data],\n    F = Table.SelectRows(T, each [active] = true)\nin\n    F',
        encoding="utf-8",
    )
    (mixed / "03_calc.dax").write_text("IF([Qty] > 0, [Revenue] / [Qty], 0)", encoding="utf-8")
    (mixed / "04_sap.abap").write_text(
        "SELECT mandt, matnr FROM mara INTO TABLE @DATA(lt_mara) UP TO 5 ROWS.\n",
        encoding="utf-8",
    )
    (mixed / "05_oversized.sql").write_text("SELECT 1234567890, 1234567890, 1234567890", encoding="utf-8")
    (mixed / "06_bad_utf8.sql").write_bytes(b"\xff\xfeSELECT 1")

    out_jsonl = tmp_path / "mixed_out.jsonl"
    batch_run = _run_cli_text(
        [
            "batch",
            "--from",
            "tsql",
            "--to",
            "databricks",
            "--max-input-bytes",
            "300",
            "--dir",
            "mixed",
            "--out",
            str(out_jsonl),
        ],
        cwd=tmp_path,
    )
    assert batch_run.returncode == 0, batch_run.stdout + batch_run.stderr

    all_ok_records = {
        record["id"]: record
        for line in out_jsonl.read_text(encoding="utf-8").splitlines()
        if line
        for record in [json.loads(line)]
    }
    assert all_ok_records["mixed/01_tsql.sql"]["status"] == "compiled"
    assert (
        all_ok_records["mixed/01_tsql.sql"]["sql"]
        == "SELECT COALESCE(total, 0) AS total FROM dbo.invoices LIMIT 2"
    )
    assert all_ok_records["mixed/02_query.pq"]["status"] == "compiled"
    assert all_ok_records["mixed/02_query.pq"]["physical_tables"] == ["d.stg.ledger"]
    assert all_ok_records["mixed/03_calc.dax"]["status"] == "compiled"
    assert all_ok_records["mixed/04_sap.abap"]["status"] == "compiled"
    assert all_ok_records["mixed/04_sap.abap"]["physical_tables"] == ["MARA"]
    assert "LIMIT 5" in all_ok_records["mixed/04_sap.abap"]["sql"]
    assert all_ok_records["mixed/06_bad_utf8.sql"]["status"] == "failed_closed"
    assert all_ok_records["mixed/06_bad_utf8.sql"]["reason_code"] == "invalid_request"

    tight_run = _run_cli_text(
        [
            "batch",
            "--max-input-bytes",
            "20",
            "--file",
            str(mixed / "05_oversized.sql"),
            "--file",
            str(mixed / "06_bad_utf8.sql"),
        ]
    )
    assert tight_run.returncode == 0, tight_run.stdout + tight_run.stderr
    tight_records = [json.loads(line) for line in tight_run.stdout.splitlines() if line]
    assert len(tight_records) == 2
    assert tight_records[0]["id"] == str(mixed / "05_oversized.sql")
    assert tight_records[0]["status"] == "failed_closed"
    assert tight_records[0]["reason_code"] == "limit_input"
    assert tight_records[1]["id"] == str(mixed / "06_bad_utf8.sql")
    assert tight_records[1]["status"] == "failed_closed"
    assert tight_records[1]["reason_code"] == "invalid_request"

    missing_batch_dir = _run_cli_text(["batch", "--dir", str(tmp_path / "no_such_dir")])
    assert missing_batch_dir.returncode == 1
    assert "not found" in missing_batch_dir.stderr

    missing_batch_file = _run_cli_text(["batch", "--file", str(tmp_path / "no_such_file.sql")])
    assert missing_batch_file.returncode == 1
    assert "not found" in missing_batch_file.stderr


def _write_estate_with_unreadable_paths(tmp_path: Path) -> tuple[Path, list[Path]]:
    """Creates a source tree with one unreadable file and one unreadable directory between readable files.

    Args:
        tmp_path: Temporary directory for the source tree.
    """
    if os.name != "posix" or os.geteuid() == 0:
        pytest.skip("File modes do not restrict this user.")

    estate = tmp_path / "estate"
    (estate / "c_locked").mkdir(parents=True)
    for name in ["a.sql", "b_denied.sql", "c_locked/hidden.sql", "d.sql"]:
        (estate / name).write_text("SELECT 1 AS one", encoding="utf-8")

    denied_paths = [estate / "b_denied.sql", estate / "c_locked"]
    for denied_path in denied_paths:
        denied_path.chmod(0)
    return estate, denied_paths


@pytest.mark.parametrize("writes_file", [False, True])
def test_batch_jsonl_reports_unreadable_paths_as_rows_and_continues(
    tmp_path: Path, writes_file: bool
) -> None:
    """Checks that unreadable paths become error rows and every other file is still evaluated.

    Args:
        tmp_path: Temporary directory fixture for the source tree.
        writes_file: Whether the batch writes to a file instead of stdout.
    """
    estate, denied_paths = _write_estate_with_unreadable_paths(tmp_path)
    out_path = tmp_path / "rows.jsonl"
    out_args = ["--out", str(out_path)] if writes_file else []
    try:
        run = _run_cli_text(["batch", "--dir", "estate", *out_args], cwd=tmp_path)
    finally:
        for denied_path in denied_paths:
            denied_path.chmod(0o700)

    assert run.returncode == 0, run.stdout + run.stderr
    output_text = out_path.read_text(encoding="utf-8") if writes_file else run.stdout
    records = [json.loads(line) for line in output_text.splitlines()]
    assert [(record["id"], record["reason_code"]) for record in records] == [
        ("estate/a.sql", ""),
        ("estate/b_denied.sql", "invalid_request"),
        ("estate/c_locked", "invalid_request"),
        ("estate/d.sql", ""),
    ]
    for record in records[1:3]:
        assert record["status"] == "failed_closed"
        assert "permission denied" in record["diagnostics"][0]["message"]


def test_batch_reports_broken_symlinks_and_evaluates_each_path_once(
    tmp_path: Path,
) -> None:
    """Checks that a dangling source link gets an error row and a repeated path gets one row.

    Args:
        tmp_path: Temporary directory fixture for the source tree.
    """
    estate = tmp_path / "estate"
    estate.mkdir()
    (estate / "a.sql").write_text("SELECT 1 AS one", encoding="utf-8")
    (estate / "b_dangling.sql").symlink_to(estate / "gone.sql")
    (estate / "c_link.sql").symlink_to(estate / "a.sql")

    run = _run_cli_text(
        ["batch", "estate", "--file", "estate/a.sql", "--dir", "estate/"], cwd=tmp_path
    )
    assert run.returncode == 0, run.stdout + run.stderr
    records = [json.loads(line) for line in run.stdout.splitlines()]
    assert [(record["id"], record["status"]) for record in records] == [
        ("estate/a.sql", "compiled"),
        ("estate/b_dangling.sql", "failed_closed"),
        ("estate/c_link.sql", "compiled"),
    ]
    assert "not found" in records[1]["diagnostics"][0]["message"]


@pytest.mark.parametrize(
    "arguments",
    [
        ["--dir", "missing_dir"],
        ["--file", "missing.sql"],
        ["--bogus"],
        ["--to", "datastage"],
        ["--ipc", "--table", "bogus_table", "."],
    ],
)
def test_batch_errors_that_have_no_row_go_to_stderr(
    tmp_path: Path, arguments: list[str]
) -> None:
    """Checks that a rejected batch command leaves stdout empty.

    Args:
        tmp_path: Temporary directory fixture used as working directory.
        arguments: Batch arguments that the CLI rejects.
    """
    run = _run_cli_text(["batch", *arguments], cwd=tmp_path)
    assert run.returncode == 1
    assert run.stdout == ""
    assert run.stderr.startswith("error: ")
    assert "error: error:" not in run.stderr


def test_batch_ipc_all_five_tables_from_scanned_directory(tmp_path: Path) -> None:
    """Verifies Arrow IPC batch evaluation from disk across outcomes, outputs, statements, stages, and diagnostics.

    Args:
        tmp_path: Temporary directory fixture for scanned source files and IPC outputs.
    """
    suite = tmp_path / "ipc_suite"
    suite.mkdir()
    (suite / "01_script.sql").write_text(
        "SET NOCOUNT ON;\n"
        "SELECT TOP 4 customer_id, region FROM dbo.customers WHERE active = 1",
        encoding="utf-8",
    )
    (suite / "02_lookup.dax").write_text("RELATED(DimProduct[Category])", encoding="utf-8")
    (suite / "03_fold.pq").write_text(
        'let\n'
        '    Source = Sql.Database("srv", "dw"),\n'
        '    Sales = Source{[Schema="gold", Item="sales"]}[Data],\n'
        '    Projected = Table.SelectColumns(Sales, {"order_id", "revenue"})\n'
        'in\n'
        '    Projected',
        encoding="utf-8",
    )
    (suite / "04_open.abap").write_text(
        "SELECT mandt, lifnr FROM lfa1 INTO TABLE @DATA(lt_lfa1).\n",
        encoding="utf-8",
    )

    outcomes_ipc_path = tmp_path / "outcomes.arrow"
    outcomes_run = _run_cli_bytes(
        [
            "batch",
            "--ipc",
            "--from",
            "tsql",
            "--to",
            "databricks",
            "--table",
            "outcomes",
            "--out",
            str(outcomes_ipc_path),
            "ipc_suite",
        ],
        cwd=tmp_path,
    )
    assert outcomes_run.returncode == 0, outcomes_run.stdout + outcomes_run.stderr
    outcomes_dataframe = pl.read_ipc_stream(outcomes_ipc_path.read_bytes())
    assert outcomes_dataframe["id"].to_list() == [
        "ipc_suite/01_script.sql",
        "ipc_suite/02_lookup.dax",
        "ipc_suite/03_fold.pq",
        "ipc_suite/04_open.abap",
    ]
    assert outcomes_dataframe["status"].to_list() == [
        "failed_closed",
        "needs_stage",
        "compiled",
        "compiled",
    ]

    outputs_run = _run_cli_bytes(
        ["batch", "--ipc", "--from", "tsql", "--to", "databricks", "--table", "outputs", "ipc_suite"],
        cwd=tmp_path,
    )
    assert outputs_run.returncode == 0, outputs_run.stderr
    outputs_dataframe = pl.read_ipc_stream(outputs_run.stdout)
    fold_outputs = outputs_dataframe.filter(pl.col("id") == "ipc_suite/03_fold.pq")
    assert fold_outputs["name"].to_list() == ["order_id", "revenue"]

    statements_run = _run_cli_bytes(
        ["batch", "--ipc", "--from", "tsql", "--to", "databricks", "--table", "statements", "ipc_suite"],
        cwd=tmp_path,
    )
    assert statements_run.returncode == 0, statements_run.stderr
    statements_dataframe = pl.read_ipc_stream(statements_run.stdout)
    script_statements = (
        statements_dataframe.filter(pl.col("id") == "ipc_suite/01_script.sql")
        .sort("statement_index")
        .select("statement_index", "status", "sql")
        .rows()
    )
    assert script_statements == [
        (0, "failed_closed", ""),
        (1, "compiled", "SELECT customer_id, region FROM dbo.customers WHERE active = 1 LIMIT 4"),
    ]

    stages_run = _run_cli_bytes(
        ["batch", "--ipc", "--from", "tsql", "--to", "databricks", "--table", "stages", "ipc_suite"],
        cwd=tmp_path,
    )
    assert stages_run.returncode == 0, stages_run.stderr
    stages_dataframe = pl.read_ipc_stream(stages_run.stdout)
    assert stages_dataframe["id"].to_list() == ["ipc_suite/02_lookup.dax"]
    assert stages_dataframe["relation"].to_list() == ["DimProduct"]
    assert stages_dataframe["return_sql"].to_list() == ["DimProduct.Category"]

    diagnostics_run = _run_cli_bytes(
        ["batch", "--ipc", "--from", "tsql", "--to", "databricks", "--table", "diagnostics", "ipc_suite"],
        cwd=tmp_path,
    )
    assert diagnostics_run.returncode == 0, diagnostics_run.stderr
    diagnostics_dataframe = pl.read_ipc_stream(diagnostics_run.stdout)
    assert "ipc_suite/01_script.sql" in diagnostics_dataframe["id"].to_list()
    assert "unsupported_statement" in diagnostics_dataframe["code"].to_list()

    bad_table_run = _run_cli_text(["batch", "--ipc", "--table", "bogus_table", str(suite)])
    assert bad_table_run.returncode == 1
    assert "unknown Arrow IPC output table" in bad_table_run.stderr


def _run_outcomes_in_both_framings(
    arguments: list[str], cwd: Path
) -> tuple[list[dict[str, object]], pl.DataFrame]:
    """Runs one file batch as JSON Lines and as Arrow IPC and returns both outcome sets.

    Args:
        arguments: Batch arguments without a framing flag.
        cwd: Working directory for the scanned paths.
    """
    jsonl_run = _run_cli_text(["batch", *arguments], cwd=cwd)
    ipc_run = _run_cli_bytes(["batch", "--ipc", *arguments], cwd=cwd)
    assert jsonl_run.returncode == 0, jsonl_run.stderr
    assert ipc_run.returncode == 0, ipc_run.stderr
    records = [json.loads(line) for line in jsonl_run.stdout.splitlines()]
    return records, pl.read_ipc_stream(ipc_run.stdout)


@pytest.mark.parametrize("flag", ["--rtrim", "--strict-collation"])
def test_batch_ipc_files_apply_the_same_flags_as_jsonl(
    tmp_path: Path, flag: str
) -> None:
    """Checks that comparison flags change Arrow IPC file outcomes exactly as JSON Lines outcomes.

    Args:
        tmp_path: Temporary directory fixture for the source file.
        flag: Comparison flag under test.
    """
    (tmp_path / "compare.sql").write_text(
        "SELECT a FROM t WHERE CAST(b AS VARCHAR(5)) = c", encoding="utf-8"
    )
    arguments = ["--from", "tsql", "--to", "databricks", "compare.sql"]
    plain_records, _ = _run_outcomes_in_both_framings(arguments, tmp_path)
    records, dataframe = _run_outcomes_in_both_framings([flag, *arguments], tmp_path)

    assert (records[0]["status"], records[0]["sql"]) != (
        plain_records[0]["status"],
        plain_records[0]["sql"],
    )
    assert dataframe["status"].to_list() == [records[0]["status"]]
    assert dataframe["sql"].to_list() == [records[0]["sql"]]

    request_stream = io.BytesIO()
    pl.DataFrame(
        {
            "text": [(tmp_path / "compare.sql").read_text(encoding="utf-8")],
            "source_lang": ["tsql"],
        }
    ).write_ipc_stream(request_stream, compat_level=pl.CompatLevel.oldest())
    stdin_run = _run_cli_bytes(
        ["batch", "--ipc", flag, "--to", "databricks"], request_stream.getvalue()
    )
    assert stdin_run.returncode == 0, stdin_run.stderr
    assert pl.read_ipc_stream(stdin_run.stdout)["sql"].to_list() == [records[0]["sql"]]


def test_batch_ipc_diagnostics_name_the_real_file_problem(tmp_path: Path) -> None:
    """Checks that Arrow IPC file diagnostics equal the JSON Lines diagnostics for files that cannot be compiled.

    Args:
        tmp_path: Temporary directory fixture for the source tree.
    """
    estate, denied_paths = _write_estate_with_unreadable_paths(tmp_path)
    (estate / "e_encoding.sql").write_bytes(b"\xff\xfeSELECT 1")
    (estate / "f_large.sql").write_text(f"SELECT {'1' * 100}", encoding="utf-8")
    arguments = ["--max-input-bytes", "60", "--dir", "estate"]
    try:
        records, dataframe = _run_outcomes_in_both_framings(
            [*arguments, "--table", "diagnostics"], tmp_path
        )
    finally:
        for denied_path in denied_paths:
            denied_path.chmod(0o700)

    expected_rows = [
        (record["id"], diagnostic["code"], diagnostic["message"])
        for record in records
        for diagnostic in record["diagnostics"]
    ]
    assert dataframe.select("id", "code", "message").rows() == expected_rows
    messages = {row[0]: row[2] for row in expected_rows}
    assert "permission denied" in messages["estate/b_denied.sql"]
    assert "UTF-8" in messages["estate/e_encoding.sql"]
    assert "107 bytes" in messages["estate/f_large.sql"]
    assert "60 bytes" in messages["estate/f_large.sql"]


def test_batch_eval_positional_files_snowflake_folder_and_ipc_error_isolation(
    tmp_path: Path,
) -> None:
    """Verifies batch-eval positional files, uniform --from snowflake folders, and IPC oversized/non-UTF8 isolation.

    Args:
        tmp_path: Temporary directory fixture for test files.
    """
    snow_dir = tmp_path / "snow_sql"
    snow_dir.mkdir()
    f1 = snow_dir / "01_first.sql"
    f2 = snow_dir / "02_second.sql"
    f1.write_text("SELECT NVL(amount, 0) AS amount FROM raw.ledger", encoding="utf-8")
    f2.write_text("SELECT NVL2(flag, 'Y', 'N') AS yn FROM raw.flags", encoding="utf-8")

    snow_run = _run_cli_text(["batch", "--from", "snowflake", "--to", "duckdb", str(snow_dir)])
    assert snow_run.returncode == 0, snow_run.stdout
    snow_rows = [json.loads(line) for line in snow_run.stdout.splitlines() if line]
    assert [row["id"] for row in snow_rows] == [str(f1), str(f2)]
    assert all(row["status"] == "compiled" for row in snow_rows)
    assert snow_rows[0]["physical_tables"] == ["RAW.LEDGER"]
    assert snow_rows[1]["physical_tables"] == ["RAW.FLAGS"]
    assert "COALESCE" in snow_rows[0]["sql"]
    assert "CASE WHEN flag IS NOT NULL" in snow_rows[1]["sql"]

    bad_utf8 = tmp_path / "bad.sql"
    bad_utf8.write_bytes(b"\xff\xfeSELECT 1")
    too_big = tmp_path / "big.sql"
    too_big.write_text(
        "SELECT 1234567890, 1234567890, 1234567890, 1234567890, 1234567890 FROM raw.huge_table",
        encoding="utf-8",
    )

    ipc_err_run = _run_cli_bytes(
        [
            "batch-eval",
            "--ipc",
            "--from",
            "snowflake",
            "--to",
            "duckdb",
            "--max-input-bytes",
            "60",
            "--table",
            "outcomes",
            str(f2),
            str(too_big),
            str(bad_utf8),
        ]
    )
    assert ipc_err_run.returncode == 0, ipc_err_run.stderr
    ipc_outcomes_dataframe = pl.read_ipc_stream(ipc_err_run.stdout)
    assert ipc_outcomes_dataframe["id"].to_list() == [
        str(f2),
        str(too_big),
        str(bad_utf8),
    ]
    assert ipc_outcomes_dataframe["status"].to_list() == [
        "compiled",
        "failed_closed",
        "failed_closed",
    ]
    assert ipc_outcomes_dataframe["reason_code"].to_list() == [
        "",
        "limit_input",
        "invalid_request",
    ]


def test_batch_file_dash_stdin_and_batch_stream_flag_defaults(tmp_path: Path) -> None:
    """Verifies batch -f - stdin evaluation and CLI fallback flags across JSONL and Arrow IPC streams.

    Args:
        tmp_path: Temporary directory fixture for companion disk files.
    """
    disk_sql = tmp_path / "companion.sql"
    disk_sql.write_text("SELECT TOP 2 id FROM dbo.items", encoding="utf-8")
    stdin_sql = "SELECT TOP 3 ISNULL(amount, 0) AS amount FROM dbo.orders"

    dash_jsonl = _run_cli_text(
        [
            "batch",
            "--from",
            "tsql",
            "--to",
            "databricks",
            "-f",
            "-",
            "-",
            "-f",
            str(disk_sql),
        ],
        stdin_text=stdin_sql,
    )
    assert dash_jsonl.returncode == 0, dash_jsonl.stdout + dash_jsonl.stderr
    dash_rows = [json.loads(line) for line in dash_jsonl.stdout.splitlines() if line]
    assert [row["id"] for row in dash_rows] == ["-", str(disk_sql)]
    assert dash_rows[0]["status"] == "compiled"
    assert dash_rows[0]["sql"] == "SELECT COALESCE(amount, 0) AS amount FROM dbo.orders LIMIT 3"
    assert dash_rows[1]["status"] == "compiled"
    assert dash_rows[1]["sql"] == "SELECT id FROM dbo.items LIMIT 2"

    dash_ipc = _run_cli_bytes(
        ["batch", "--ipc", "--from", "dax", "--to", "duckdb", "-f", "-"],
        stdin_bytes=b"IF([Qty] > 0, [Qty] + 1, 0)",
    )
    assert dash_ipc.returncode == 0, dash_ipc.stderr
    dash_ipc_dataframe = pl.read_ipc_stream(dash_ipc.stdout)
    assert dash_ipc_dataframe["id"].to_list() == ["-"]
    assert dash_ipc_dataframe["status"].to_list() == ["compiled"]

    jsonl_payload = "\n".join(
        [
            json.dumps({"id": "j1", "text": "SELECT TOP 2 a FROM dbo.t WHERE CAST(b AS VARCHAR(4)) = c"}),
            json.dumps({"id": "j2", "text": "SELECT 1234567890, 1234567890, 1234567890, 1234567890 FROM dbo.huge"}),
        ]
    )
    jsonl_defaults_run = _run_cli_text(
        [
            "batch",
            "--from",
            "tsql",
            "--to",
            "databricks",
            "--rtrim",
            "--max-input-bytes",
            "64",
        ],
        stdin_text=jsonl_payload,
    )
    assert jsonl_defaults_run.returncode == 0, jsonl_defaults_run.stderr
    jsonl_records = [json.loads(line) for line in jsonl_defaults_run.stdout.splitlines() if line]
    assert jsonl_records[0]["status"] == "compiled"
    assert "RTRIM(" in jsonl_records[0]["sql"]
    assert "LIMIT 2" in jsonl_records[0]["sql"]
    assert jsonl_records[1]["status"] == "failed_closed"
    assert jsonl_records[1]["reason_code"] == "limit_input"

    strict_jsonl_run = _run_cli_text(
        ["batch", "--from", "tsql", "--to", "databricks", "--strict-collation"],
        stdin_text=json.dumps({"id": "j3", "text": "SELECT a FROM dbo.t WHERE CAST(b AS VARCHAR(4)) = c"}),
    )
    assert strict_jsonl_run.returncode == 0, strict_jsonl_run.stderr
    strict_record = json.loads(strict_jsonl_run.stdout.strip())
    assert strict_record["status"] == "failed_closed"
    assert strict_record["reason_code"] == "unsupported_construct"

    ipc_stream_buffer = io.BytesIO()
    pl.DataFrame(
        {
            "id": ["i1", "i2"],
            "expression": [
                "Number.Round([Price], 2)",
                "Number.Round([VeryLongColumnIdentifierExceedingBudget], 2)",
            ],
        }
    ).write_ipc_stream(ipc_stream_buffer, compat_level=pl.CompatLevel.oldest())
    ipc_defaults_run = _run_cli_bytes(
        [
            "batch",
            "--ipc",
            "--from",
            "m_query",
            "--expr",
            "--to",
            "databricks",
            "--max-input-bytes",
            "32",
        ],
        stdin_bytes=ipc_stream_buffer.getvalue(),
    )
    assert ipc_defaults_run.returncode == 0, ipc_defaults_run.stderr
    ipc_defaults_dataframe = pl.read_ipc_stream(ipc_defaults_run.stdout)
    assert ipc_defaults_dataframe["status"].to_list() == ["compiled", "failed_closed"]
    assert ipc_defaults_dataframe["sql"].to_list() == ["BROUND(Price, 2)", ""]
    assert ipc_defaults_dataframe["reason_code"].to_list() == ["", "limit_input"]


