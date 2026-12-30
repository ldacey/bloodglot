"""Upstream abaplint oracle judges and ABAP unit analysis invariants."""

from __future__ import annotations

import io
import json
import os
import re
import shutil
import subprocess
from collections import Counter
from pathlib import Path

import polars
import pytest
import sqlglot
from sqlglot import exp

REPO_ROOT = Path(__file__).resolve().parents[1]
ABAP_CORPUS_ROOT = REPO_ROOT / "corpus" / "abap"
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
ORACLE_CORE_PATH = (
    REPO_ROOT / ".cache" / "abaplint" / "node_modules" / "@abaplint" / "core"
)
VERIFIED_TARGETS = (
    "duckdb",
    "databricks",
    "spark",
    "snowflake",
    "postgres",
    "trino",
    "bigquery",
)
MODELLED_CLASSES = frozenset(
    {
        "Select",
        "SelectLoop",
        "EndSelect",
        "OpenCursor",
        "With",
        "WithLoop",
        "EndWith",
        "InsertDatabase",
        "InsertInternal",
        "InsertReport",
        "InsertTextpool",
        "UpdateDatabase",
        "ModifyDatabase",
        "ModifyInternal",
        "ModifyEntities",
        "ModifyScreen",
        "DeleteDatabase",
        "DeleteInternal",
        "DeleteReport",
        "DeleteTextpool",
        "Move",
        "Data",
        "DataBegin",
        "DataEnd",
        "Type",
        "TypeBegin",
        "TypeEnd",
        "Constant",
        "ConstantBegin",
        "ConstantEnd",
        "Static",
        "FieldSymbol",
        "Tables",
        "Parameter",
        "SelectOption",
        "ClassDefinition",
        "ClassImplementation",
        "EndClass",
        "Interface",
        "InterfaceDef",
        "EndInterface",
        "MethodImplementation",
        "EndMethod",
        "MethodDef",
        "Form",
        "EndForm",
        "FunctionModule",
        "EndFunction",
        "Report",
        "Program",
        "Include",
        "Define",
        "EndOfDefinition",
        "Public",
        "Protected",
        "Private",
        "If",
        "ElseIf",
        "Else",
        "EndIf",
        "Case",
        "When",
        "EndCase",
        "Loop",
        "EndLoop",
        "Do",
        "EndDo",
        "While",
        "EndWhile",
        "Try",
        "Catch",
        "Cleanup",
        "EndTry",
        "Return",
        "Check",
        "Exit",
        "Continue",
        "Clear",
        "Free",
        "Refresh",
        "Append",
        "ReadTable",
        "Sort",
        "Collect",
        "Assign",
        "Unassign",
        "Condense",
        "Shift",
        "Translate",
        "Replace",
        "Concatenate",
        "Split",
        "Find",
        "CreateObject",
        "CreateData",
        "Call",
        "CallFunction",
        "Perform",
        "Raise",
        "Message",
        "Assert",
        "Write",
        "Commit",
        "CommitEntities",
        "Rollback",
        "ExecSQL",
        "NativeSQL",
        "EndExec",
    }
)
COARSER_CLASSES = {
    "CaseType": "Case",
    "ClassData": "Data",
    "ClassDataBegin": "DataBegin",
    "ClassDataEnd": "DataEnd",
    "ClassDeferred": "ClassDefinition",
    "ClassLocalFriends": "ClassDefinition",
    "Compute": "Move",
    "InterfaceDeferred": "Interface",
    "LoopAtScreen": "Loop",
    "MoveCorresponding": "Move",
    "RaiseEntityEvent": "Raise",
    "RaiseEvent": "Raise",
    "TypeEnum": "Type",
    "TypeEnumBegin": "TypeBegin",
    "TypeEnumEnd": "TypeEnd",
    "WhenOthers": "When",
    "WhenType": "When",
}
ORACLE_KINDS_SCRIPT = """
const fs = require("fs");
const abaplint = require(process.argv[1]);
const sources = JSON.parse(fs.readFileSync(0, "utf8"));
const out = {};
for (const [name, text] of Object.entries(sources)) {
  const reg = new abaplint.Registry();
  reg.addFile(new abaplint.MemoryFile(name, text));
  reg.parse();
  const kinds = [];
  for (const obj of reg.getObjects()) {
    for (const af of obj.getABAPFiles()) {
      for (const stmt of af.getStatements()) {
        const kind = stmt.get().constructor.name;
        if (kind !== "Comment" && kind !== "Empty") kinds.push(kind);
      }
    }
  }
  out[name] = kinds;
}
process.stdout.write(JSON.stringify(out));
"""


def require_abaplint_core() -> Path:
    """Returns the @abaplint/core path, failing when the pinned version is required and absent."""
    pinned_version = os.environ.get("ABAPLINT_ORACLE_REQUIRED")
    manifest_path = ORACLE_CORE_PATH / "package.json"
    if shutil.which("node") is None or not manifest_path.is_file():
        if pinned_version:
            pytest.fail(
                f"node and @abaplint/core {pinned_version} are required; run just abaplint-oracle"
            )
        pytest.skip("@abaplint/core or node is not installed")

    installed_version = json.loads(manifest_path.read_text(encoding="utf-8"))["version"]
    if pinned_version:
        assert installed_version == pinned_version
    return ORACLE_CORE_PATH


def parse_target_sql(sql: str, target_dialect: str) -> exp.Expr:
    """Parses emitted target SQL with sqlglot and asserts no exp.Command fallback.

    Args:
        sql: Emitted target SQL text.
        target_dialect: Verified target SQL dialect name.
    """
    check_sql = (
        re.sub(r"(?<![:\w\[\])]):([A-Za-z_]\w*)", r"$\1", sql)
        if target_dialect == "duckdb"
        else sql
    )
    parsed = sqlglot.parse_one(check_sql, read=target_dialect)
    assert parsed is not None
    assert not isinstance(parsed, exp.Command), (target_dialect, sql)
    return parsed


def run_abap_stmt_texts(
    sources: dict[str, str],
    target_dialect: str = "duckdb",
) -> list[dict[str, object]]:
    """Evaluates named ABAP sources through build/bloodglot batch in stmt mode.

    Args:
        sources: ABAP source text by request id.
        target_dialect: Target SQL dialect name.
    """
    requests = [
        {
            "id": name,
            "mode": "stmt",
            "source_lang": "abap",
            "target_dialect": target_dialect,
            "text": text,
        }
        for name, text in sources.items()
    ]
    completed = subprocess.run(
        [str(BINARY_PATH), "batch"],
        input="\n".join(json.dumps(req) for req in requests) + "\n",
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    return [json.loads(line) for line in completed.stdout.splitlines() if line]


def run_abap_stmt_batch(
    paths: list[Path],
    target_dialect: str = "duckdb",
) -> list[dict[str, object]]:
    """Evaluates ABAP files through build/bloodglot batch in stmt mode.

    Args:
        paths: ABAP source file paths under ABAP_CORPUS_ROOT.
        target_dialect: Target SQL dialect name.
    """
    return run_abap_stmt_texts(read_corpus_sources(paths), target_dialect)


def read_corpus_sources(paths: list[Path]) -> dict[str, str]:
    """Reads ABAP corpus files into source text by corpus-relative path.

    Args:
        paths: ABAP source file paths under ABAP_CORPUS_ROOT.
    """
    return {
        str(path.relative_to(ABAP_CORPUS_ROOT)): path.read_text(encoding="utf-8")
        for path in paths
    }


def run_abaplint_kinds(sources: dict[str, str]) -> dict[str, list[str]]:
    """Returns the abaplint statement class names for each named ABAP source.

    Args:
        sources: ABAP source text by file name.
    """
    completed = subprocess.run(
        ["node", "-e", ORACLE_KINDS_SCRIPT, str(require_abaplint_core())],
        input=json.dumps(sources),
        check=True,
        capture_output=True,
        text=True,
        timeout=120,
    )
    return json.loads(completed.stdout)


def merge_native_sql_runs(kinds: list[str]) -> list[str]:
    """Merges each run of abaplint NativeSQL statements into the one block that bloodglot reports.

    Args:
        kinds: abaplint statement class names in source order.
    """
    return [
        kind
        for index, kind in enumerate(kinds)
        if kind != "NativeSQL" or index == 0 or kinds[index - 1] != "NativeSQL"
    ]


def expected_kind(abaplint_kind: str) -> str:
    """Returns the StmtClass name that models an abaplint class, or Unknown when none does.

    Args:
        abaplint_kind: abaplint statement class name.
    """
    kind = COARSER_CLASSES.get(abaplint_kind, abaplint_kind)
    return kind if kind in MODELLED_CLASSES else "Unknown"


def test_corpus_abap_inventory_and_opensql_presence() -> None:
    """Checks the committed ABAP corpus file counts and key unit patterns."""
    paths = sorted(ABAP_CORPUS_ROOT.rglob("*.abap"))
    assert len(paths) == 1479

    subdirs = {path.relative_to(ABAP_CORPUS_ROOT).parts[0] for path in paths}
    assert {"abapgit", "abaplint", "open_abap_core", "sap_cheat_sheets"} <= subdirs

    amdp_path = ABAP_CORPUS_ROOT / "sap_cheat_sheets" / "zcl_demo_abap_amdp.clas.abap"
    amdp_text = amdp_path.read_text(encoding="utf-8")
    assert "BY DATABASE FUNCTION" in amdp_text
    assert "LANGUAGE SQLSCRIPT" in amdp_text

    sql_path = ABAP_CORPUS_ROOT / "sap_cheat_sheets" / "zcl_demo_abap_sql.clas.abap"
    sql_text = sql_path.read_text(encoding="utf-8")
    assert "+connections AS" in sql_text
    assert "ENDSELECT." in sql_text
    assert "ENDWITH." in sql_text


def test_abap_statement_vectors_match_abaplint_oracle() -> None:
    """Compares bloodglot and abaplint classes on OpenSQL, DML, Native SQL, and keyword statements."""
    if not BINARY_PATH.exists():
        pytest.skip("build/bloodglot is missing; run just cli")

    program = "\n".join(
        [
            "DATA: lv_a TYPE i, lv_b TYPE string.",
            "SELECT SINGLE name1 FROM kna1 INTO @lv_b WHERE kunnr = '1'.",
            "SELECT * FROM mara INTO TABLE @lt_m.",
            "SELECT COUNT( * ) FROM reposrc WHERE progname = 'Z'.",
            "SELECT carrid FROM sflight INTO @lv_b.",
            "ENDSELECT.",
            "SELECT * FROM sflight INTO TABLE @lt_m PACKAGE SIZE 10.",
            "ENDSELECT.",
            "OPEN CURSOR WITH HOLD lv_c FOR SELECT carrid FROM sflight.",
            "WITH +c AS ( SELECT carrid FROM scarr ) SELECT * FROM +c INTO TABLE @lt_m.",
            "WITH +c AS ( SELECT carrid FROM scarr ) SELECT * FROM +c INTO @lv_b.",
            "ENDWITH.",
            "INSERT INTO ztab VALUES @ls_wa.",
            "INSERT ztab FROM TABLE @lt_rows.",
            "INSERT ls_wa INTO TABLE lt_rows.",
            "INSERT INITIAL LINE INTO lt_rows ASSIGNING <ls>.",
            "INSERT LINES OF lt_a INTO TABLE lt_b.",
            "INSERT REPORT lv_prog FROM lt_src.",
            "INSERT TEXTPOOL lv_prog FROM lt_tp LANGUAGE 'E'.",
            "UPDATE ztab SET col1 = 'X' WHERE key1 = '1'.",
            "UPDATE ztab FROM TABLE @lt_rows.",
            "MODIFY ztab FROM TABLE @lt_rows.",
            "MODIFY TABLE lt_rows FROM ls_wa.",
            "MODIFY lt_rows FROM ls_wa INDEX 1.",
            "MODIFY lt_rows FROM ls_wa TRANSPORTING col1 WHERE col2 = 'A'.",
            "MODIFY SCREEN.",
            "DELETE FROM ztab WHERE key1 = '1'.",
            "DELETE ztab FROM TABLE @lt_rows.",
            "DELETE TABLE lt_rows FROM ls_wa.",
            "DELETE lt_rows INDEX 1.",
            "DELETE lt_rows WHERE col1 = 'X'.",
            "DELETE lt_rows FROM 2 TO 5.",
            "DELETE ADJACENT DUPLICATES FROM lt_rows.",
            "DELETE REPORT lv_prog.",
            "DELETE TEXTPOOL lv_prog LANGUAGE 'E'.",
            "DELETE lt_rows.",
            "update( ).",
            "delete( iv_package = 'Z' ).",
            "EXEC SQL.",
            "  SELECT col INTO :lv_a FROM raw_tbl;",
            "ENDEXEC.",
            "EXEC SQL.",
            "  /* don't lock */ UPDATE raw_tbl SET col = 1;",
            "ENDEXEC.",
            "SUBMIT zrep WITH p_bukrs = '1000' AND RETURN.",
            "SUBMIT (sy-cprog).",
            "EXPORT lt = lt TO MEMORY ID 'Z'.",
            "IMPORT lt = lt FROM MEMORY ID 'Z'.",
            "WAIT UNTIL gv_done = abap_true.",
            "FORMAT COLOR = 5.",
            "RECEIVE RESULTS FROM FUNCTION 'F' IMPORTING a = b.",
            "GET TIME STAMP FIELD DATA(ts).",
            "COMPUTE a = b + 1.",
            "INCLUDE TYPE ty_x.",
            "a-b+1(2) = d.",
            "a[ 1 ][ x = 2 ]-b = d.",
            "FIELD-SYMBOL(<fs>) = d.",
            "NEW cl( )->a = d.",
            "CAST cl( x )->run( ).",
            "submit = 1.",
            "wait( ).",
            ".",
        ]
    )

    oracle_kinds = run_abaplint_kinds({"z_vectors.prog.abap": program})[
        "z_vectors.prog.abap"
    ]
    assert "Unknown" not in oracle_kinds
    assert {"ExecSQL", "EndExec", "Submit", "Export", "Wait"} <= set(oracle_kinds)

    response = run_abap_stmt_texts({"z_vectors.prog.abap": program})[0]
    bloodglot_kinds = [str(stmt["kind"]) for stmt in response["statements"]]
    assert bloodglot_kinds == [
        expected_kind(kind) for kind in merge_native_sql_runs(oracle_kinds)
    ]


def test_abap_expr_mode_backward_compatibility() -> None:
    """Checks that existing expr mode ABAP lowering and adversarial guards stay intact."""
    if not BINARY_PATH.exists():
        pytest.skip("build/bloodglot is missing; run just cli")

    requests = [
        {
            "id": "adv_question",
            "mode": "expr",
            "source_lang": "abap",
            "target_dialect": "duckdb",
            "text": "?" * 65_536,
        },
        {
            "id": "ambiguous_minus",
            "mode": "expr",
            "source_lang": "abap",
            "target_dialect": "duckdb",
            "text": "RESULT = a-1.",
        },
        {
            "id": "alpha_out",
            "mode": "expr",
            "source_lang": "abap",
            "target_dialect": "duckdb",
            "text": (
                "CALL FUNCTION 'CONVERSION_EXIT_ALPHA_OUTPUT' "
                "EXPORTING input = SOURCE_FIELDS-matnr IMPORTING output = RESULT."
            ),
        },
    ]
    completed = subprocess.run(
        [str(BINARY_PATH), "batch-eval", "--jsonl"],
        input="\n".join(json.dumps(item) for item in requests) + "\n",
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    responses = [json.loads(line) for line in completed.stdout.splitlines() if line]
    assert len(responses) == 3
    assert responses[0]["status"] == "failed_closed"
    assert responses[0]["reason_code"] == "lex_invalid_character"
    assert responses[1]["status"] == "failed_closed"
    assert responses[1]["reason_code"] == "operator_ambiguous"
    assert responses[2]["status"] == "compiled"
    assert "LTRIM" in responses[2]["sql"].upper()


def test_abap_stmt_mode_pure_and_colon_chained_opensql() -> None:
    """Verifies pure and colon-chained OpenSQL compile cleanly under abap stmt mode."""
    if not BINARY_PATH.exists():
        pytest.skip("build/bloodglot is missing; run just cli")

    chained = (
        "SELECT SINGLE carrid FROM scarr : "
        "WHERE carrid = 'LH' INTO @DATA(a), "
        "WHERE carrid = 'AA' INTO @DATA(b)."
    )
    requests = [
        {
            "id": f"chain_{target}",
            "mode": "stmt",
            "source_lang": "abap",
            "target_dialect": target,
            "text": chained,
        }
        for target in VERIFIED_TARGETS
    ]
    completed = subprocess.run(
        [str(BINARY_PATH), "batch"],
        input="\n".join(json.dumps(item) for item in requests) + "\n",
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    responses = [json.loads(line) for line in completed.stdout.splitlines() if line]
    assert len(responses) == len(VERIFIED_TARGETS)
    for target, response in zip(VERIFIED_TARGETS, responses, strict=True):
        assert response["status"] == "compiled", (target, response)
        assert response["physical_tables"] == ["SCARR"]
        assert len(response["fingerprint_sha256"]) == 64
        statements = response["statements"]
        assert len(statements) == 2
        for stmt in statements:
            assert stmt["kind"] == "Select"
            assert stmt["target"] == "scarr"
            assert stmt["status"] == "compiled"
            assert len(stmt["fingerprint_sha256"]) == 64
            parse_target_sql(str(stmt["sql"]), target)


def test_abap_stmt_mode_batch_across_entire_corpus_and_verified_targets() -> None:
    """Sweeps all 1,479 ABAP corpus files in stmt mode, checking spans, sqlglot, lineage, and IPC."""
    if not BINARY_PATH.exists():
        pytest.skip("build/bloodglot is missing; run just cli")

    paths = sorted(ABAP_CORPUS_ROOT.rglob("*.abap"))
    assert len(paths) == 1479

    duckdb_responses = run_abap_stmt_batch(paths, target_dialect="duckdb")
    assert len(duckdb_responses) == 1479

    total_stmts = 0
    compiled_duckdb = 0
    opensql_paths: list[Path] = []
    kind_counts: Counter[str] = Counter()

    for path, response in zip(paths, duckdb_responses, strict=True):
        statements = response["statements"]
        assert isinstance(statements, list)
        assert statements, f"expected non-empty statements for {response['id']}"

        prev_loc = (0, 0)
        has_opensql = False
        for stmt in statements:
            total_stmts += 1
            kind = str(stmt["kind"])
            kind_counts[kind] += 1
            line = int(stmt["line"])
            col = int(stmt["col"])
            assert line >= 1 and col >= 1
            assert int(stmt["span_start"]) <= int(stmt["span_end"])
            assert (line, col) >= prev_loc, (response["id"], prev_loc, (line, col))
            prev_loc = (line, col)

            if stmt["status"] == "compiled":
                has_opensql = True
                compiled_duckdb += 1
                assert len(str(stmt["fingerprint_sha256"])) == 64
                parse_target_sql(str(stmt["sql"]), "duckdb")
            elif kind in {
                "Select",
                "SelectLoop",
                "OpenCursor",
                "With",
                "WithLoop",
                "InsertDatabase",
                "UpdateDatabase",
                "ModifyDatabase",
                "DeleteDatabase",
            }:
                has_opensql = True
                assert stmt["reason_code"]
                target_name = str(stmt["target"])
                if target_name and not target_name.startswith("+"):
                    if not stmt["fingerprint_sha256"]:
                        assert target_name.upper() in stmt["physical_tables"]
                        assert target_name.upper() in response["physical_tables"]
                    elif kind != "InsertDatabase":
                        table_fn_names = {
                            str(tf["name"]).upper()
                            for tf in response["table_functions"]
                        }
                        assert (
                            target_name.upper() in stmt["physical_tables"]
                            or target_name.upper() in table_fn_names
                        )

        if has_opensql:
            opensql_paths.append(path)

    assert total_stmts == 166529
    assert compiled_duckdb >= 414
    assert kind_counts["Select"] >= 735
    assert kind_counts["InsertDatabase"] == 73
    assert kind_counts["UpdateDatabase"] == 49
    assert kind_counts["ModifyDatabase"] == 102
    assert kind_counts["DeleteDatabase"] == 151

    for target in VERIFIED_TARGETS:
        if target == "duckdb":
            continue
        responses = run_abap_stmt_batch(opensql_paths, target_dialect=target)
        compiled_count = 0
        for response in responses:
            for stmt in response["statements"]:
                if stmt["status"] == "compiled":
                    compiled_count += 1
                    parse_target_sql(str(stmt["sql"]), target)
        assert compiled_count >= 414, (target, compiled_count)

    sql_demo_path = (
        ABAP_CORPUS_ROOT / "sap_cheat_sheets" / "zcl_demo_abap_sql.clas.abap"
    )
    ipc_frame = polars.DataFrame(
        {
            "id": ["zcl_demo_abap_sql"],
            "source_lang": ["abap"],
            "mode": ["stmt"],
            "text": [sql_demo_path.read_text(encoding="utf-8")],
        }
    )
    buffer = io.BytesIO()
    ipc_frame.write_ipc_stream(buffer, compat_level=polars.CompatLevel.oldest())
    ipc_run = subprocess.run(
        [
            str(BINARY_PATH),
            "batch",
            "--ipc",
            "--to",
            "databricks",
            "--table",
            "statements",
        ],
        input=buffer.getvalue(),
        check=True,
        capture_output=True,
        timeout=30,
    )
    stmts_df = polars.read_ipc_stream(ipc_run.stdout)
    assert stmts_df.height > 100
    compiled_rows = stmts_df.filter(polars.col("status") == "compiled")
    assert compiled_rows.height >= 40
    assert set(compiled_rows["kind"].to_list()) <= {
        "Select",
        "SelectLoop",
        "OpenCursor",
        "With",
        "WithLoop",
        "InsertDatabase",
    }


def test_abap_stmt_mode_matches_abaplint_oracle_on_every_statement_class() -> None:
    """Compares the class of every corpus statement with @abaplint/core across all 1,479 files."""
    if not BINARY_PATH.exists():
        pytest.skip("build/bloodglot is missing; run just cli")

    sources = read_corpus_sources(sorted(ABAP_CORPUS_ROOT.rglob("*.abap")))
    oracle_by_file = run_abaplint_kinds(sources)
    assert set(oracle_by_file) == set(sources)

    oracle_counts = Counter(kind for kinds in oracle_by_file.values() for kind in kinds)
    expected_counts = {
        "Select": 735,
        "SelectLoop": 13,
        "EndSelect": 13,
        "With": 2,
        "WithLoop": 1,
        "EndWith": 1,
        "InsertDatabase": 73,
        "InsertInternal": 788,
        "InsertReport": 4,
        "InsertTextpool": 3,
        "UpdateDatabase": 49,
        "ModifyDatabase": 102,
        "ModifyInternal": 26,
        "ModifyEntities": 29,
        "ModifyScreen": 3,
        "DeleteDatabase": 151,
        "DeleteInternal": 393,
        "DeleteReport": 1,
        "DeleteTextpool": 2,
        "NativeSQL": 68,
    }
    assert {name: oracle_counts[name] for name in expected_counts} == expected_counts

    compared = 0
    without_verdict = 0
    mismatches: list[tuple[str, int, str, str]] = []
    for response in run_abap_stmt_texts(sources):
        name = str(response["id"])
        oracle_kinds = merge_native_sql_runs(oracle_by_file[name])
        bloodglot_kinds = [str(stmt["kind"]) for stmt in response["statements"]]
        assert len(bloodglot_kinds) == len(oracle_kinds), name

        for index, (bloodglot_kind, oracle_kind) in enumerate(
            zip(bloodglot_kinds, oracle_kinds, strict=True)
        ):
            if oracle_kind == "Unknown":
                without_verdict += 1
                continue
            compared += 1
            if bloodglot_kind != expected_kind(oracle_kind):
                mismatches.append((name, index, bloodglot_kind, oracle_kind))

    assert not mismatches, mismatches[:10]
    assert (compared, without_verdict) == (166473, 56)
