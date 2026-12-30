"""Corpus integrity checks and container expression extractor tests."""

from __future__ import annotations

import importlib.util
import json
import shutil
import time
from pathlib import Path
from types import ModuleType

import duckdb
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
CORPUS_ROOT = REPO_ROOT / "corpus"
MANIFEST_PATH = CORPUS_ROOT / "corpus_manifest.json"
SOURCES_PATH = CORPUS_ROOT / "corpus_sources.json"
FIRST_PARTY_DIRECTORIES = {"cleanroom", "vectors"}
PAYLOAD_DIRECTORIES = FIRST_PARTY_DIRECTORIES | {
    "abap",
    "etl",
    "extracted",
    "licenses",
    "powerbi",
    "sql",
}
PREVIEW_FILES = {
    "sap_bex": "cleanroom/unported_previews/sap_bex_formulas.jsonl",
    "sas": "cleanroom/unported_previews/sas_expressions.jsonl",
    "tableau": "cleanroom/unported_previews/tableau_calculations.jsonl",
}
PREVIEW_FIELDS = {
    "column_types",
    "edge_case",
    "expected_sql",
    "expression",
    "id",
    "reference",
    "semantics",
    "source_system",
}
BW_RULE_FIELDS = {
    "expression",
    "line",
    "object_name",
    "rule_name",
    "source_name",
    "transformation_name",
}

EXTRACTED_FILES = {
    "extracted/abap_opensql.jsonl": {
        "conversion_exit_call": BW_RULE_FIELDS | {"function_name"},
        "conversion_exit_function": {"function_name", "line"},
        "field_routine": BW_RULE_FIELDS,
        "infoobject_mapping": BW_RULE_FIELDS,
        "opensql_select": {"expression", "line"},
        "opensql_with": {"expression", "line"},
    },
    "extracted/atl_expressions.jsonl": {
        "column_mapping": {
            "container_name",
            "data_type",
            "expression",
            "line",
            "object_name",
            "transform_name",
        },
        "filter": {"container_name", "expression", "line", "transform_name"},
        "join_condition": {"container_name", "expression", "line", "transform_name"},
        "script_assignment": {"container_name", "expression", "line", "object_name"},
    },
    "extracted/datastage_expressions.jsonl": {
        "constraint": {"expression", "job_name", "line", "record_name"},
        "derivation": {"expression", "job_name", "line", "object_name"},
        "parsed_expression": {"expression", "job_name", "line", "object_name"},
        "stage_variable": {"expression", "job_name", "line", "object_name"},
    },
    "extracted/informatica_expressions.jsonl": {
        "router_group": {
            "expression",
            "group_name",
            "transformation_name",
            "transformation_type",
        },
        "table_attribute": {
            "attribute_name",
            "expression",
            "transformation_name",
            "transformation_type",
        },
        "transform_field": {
            "datatype",
            "expression",
            "port_name",
            "port_type",
            "precision",
            "scale",
            "transformation_name",
            "transformation_type",
        },
    },
    "extracted/powerbi_expressions.jsonl": {
        "calculated_column": {"expression", "language", "object_name", "table_name"},
        "calculated_partition": {"expression", "language", "object_name"},
        "calculation_item": {"expression", "language", "object_name"},
        "m_partition": {"expression", "language", "object_name", "table_name"},
        "measure": {"expression", "language", "object_name", "table_name"},
        "rls_filter": {"expression", "language", "role_name", "table_name"},
        "shared_expression": {"expression", "language", "object_name"},
        "standalone_dax": {"expression", "language", "object_name"},
    },
    "extracted/ssis_expressions.jsonl": {
        "expression": {"component_class_id", "component_name", "expression"},
        "friendly_expression": {"component_class_id", "component_name", "expression"},
        "object_expression": {"component_name", "expression", "property_name"},
        "property_expression": {"component_name", "expression", "property_name"},
        "variable_expression": {"component_name", "expression", "property_name"},
    },
}


def _read_json_lines(relative_path: str) -> list[dict]:
    """Reads one JSON Lines file from the committed corpus.

    Args:
        relative_path: Path below the corpus directory.
    """
    text = (CORPUS_ROOT / relative_path).read_text(encoding="utf-8")
    return [json.loads(line) for line in text.split("\n") if line]


@pytest.fixture(scope="module")
def fetch_corpus() -> ModuleType:
    """Loads corpus/fetch_corpus.py as a module."""
    spec = importlib.util.spec_from_file_location(
        "fetch_corpus", CORPUS_ROOT / "fetch_corpus.py"
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def manifest() -> dict:
    """Loads the committed corpus manifest."""
    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


def test_manifest_matches_committed_files(
    fetch_corpus: ModuleType, manifest: dict
) -> None:
    """Verifies every committed file against its recorded size and SHA-256.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
        manifest: Committed corpus manifest.
    """
    assert fetch_corpus.verify_corpus_manifest(CORPUS_ROOT, MANIFEST_PATH) == (
        manifest["file_count"],
        manifest["total_bytes"],
    )
    assert fetch_corpus.main(["--verify"]) == 0


def test_layout_is_flat_and_untiered(manifest: dict) -> None:
    """Checks that the corpus has one layout with no tier directories or limits.

    Args:
        manifest: Committed corpus manifest.
    """
    directories = {
        item.name
        for item in CORPUS_ROOT.iterdir()
        if item.is_dir() and item.name != "__pycache__"
    }
    assert directories == PAYLOAD_DIRECTORIES
    assert {entry["path"].split("/")[0] for entry in manifest["files"]} == directories

    pending: list[object] = [json.loads(SOURCES_PATH.read_text(encoding="utf-8"))]
    configuration_keys: set[str] = set()
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            configuration_keys.update(value)
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)
    assert not {key for key in configuration_keys if key.startswith("tier")}


def test_manifest_domains_match_top_level_directories(manifest: dict) -> None:
    """Checks that domain totals equal the files under each payload directory.

    Args:
        manifest: Committed corpus manifest.
    """
    totals_by_directory: dict[str, dict[str, int]] = {}
    for directory_name in PAYLOAD_DIRECTORIES:
        sizes = [
            item.stat().st_size
            for item in (CORPUS_ROOT / directory_name).rglob("*")
            if item.is_file()
        ]
        totals_by_directory[directory_name] = {
            "files": len(sizes),
            "bytes": sum(sizes),
        }

    assert manifest["domains"] == totals_by_directory


def test_large_upstream_files_are_not_capped(manifest: dict) -> None:
    """Checks that files above 512 KiB are kept and only the stress dump is omitted.

    Args:
        manifest: Committed corpus manifest.
    """
    bytes_by_upstream_path = {
        entry["upstream_path"]: entry["bytes"] for entry in manifest["files"]
    }
    assert bytes_by_upstream_path["test/routines.dsx"] == 1_075_022
    assert bytes_by_upstream_path["test/test.dsx"] == 1_436_424
    assert bytes_by_upstream_path["XML Files/Workflow/wf_Capstone.XML"] == 565_838
    assert "test/HugeSingleLine.dsx" not in bytes_by_upstream_path


def test_every_configured_dialect_has_files_and_pairs(manifest: dict) -> None:
    """Checks that each configured sqlfluff and sqlglot dialect produced payload.

    Args:
        manifest: Committed corpus manifest.
    """
    sources = {
        source["id"]: source
        for source in json.loads(SOURCES_PATH.read_text(encoding="utf-8"))["sources"]
    }
    sqlfluff_dialects = {
        entry["path"].split("/")[2]
        for entry in manifest["files"]
        if entry["path"].startswith("sql/sqlfluff/")
    }
    assert sqlfluff_dialects == set(sources["sqlfluff"]["dialects"])

    pairs = _read_json_lines("sql/sqlglot/sql_pairs.jsonl")
    pair_files = {pair["upstream_file"].rsplit("/", 1)[1] for pair in pairs}
    assert pair_files == set(sources["sqlglot"]["dialect_test_files"])


@pytest.mark.parametrize("relative_path", sorted(EXTRACTED_FILES))
def test_extracted_records_are_structured(relative_path: str, manifest: dict) -> None:
    """Checks the kinds, required fields and provenance of each extracted file.

    Args:
        relative_path: Extracted file path below the corpus directory.
        manifest: Committed corpus manifest.
    """
    entries_by_path = {entry["path"]: entry for entry in manifest["files"]}
    entry = entries_by_path[relative_path]
    records = _read_json_lines(relative_path)
    fields_by_kind = EXTRACTED_FILES[relative_path]

    assert entry["derived"] is True
    assert entry["source_id"] == "multi_source_extracted"
    assert entry["records"] == len(records) > 0
    assert {record["kind"] for record in records} == set(fields_by_kind)
    assert {source["id"] for source in entry["contributing_sources"]} == {
        record["source_id"] for record in records
    }

    for record in records:
        origin = entries_by_path[record["corpus_path"]]
        assert origin["upstream_path"] == record["upstream_path"]
        assert origin["source_id"] == record["source_id"]
        assert fields_by_kind[record["kind"]] <= record.keys()
        assert record.get("expression", record.get("function_name", "")).strip()


def test_extraction_is_reproducible(
    fetch_corpus: ModuleType, manifest: dict, tmp_path: Path
) -> None:
    """Rebuilds the extracted files from committed containers and compares digests.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
        manifest: Committed corpus manifest.
        tmp_path: Temporary directory.
    """
    for directory_name in ("abap", "cleanroom", "etl", "powerbi"):
        shutil.copytree(CORPUS_ROOT / directory_name, tmp_path / directory_name)

    container_entries = [
        entry for entry in manifest["files"] if entry["domain"] != "extracted"
    ]
    rebuilt_entries = list(container_entries)
    fetch_corpus.materialize_extracted_expressions(tmp_path, rebuilt_entries)

    committed = {
        entry["path"]: entry
        for entry in manifest["files"]
        if entry["domain"] == "extracted"
    }
    rebuilt = {
        entry["path"]: entry for entry in rebuilt_entries[len(container_entries) :]
    }
    assert rebuilt == committed


def test_first_party_files_are_indexed_and_licensed(manifest: dict) -> None:
    """Checks that every clean-room and vector file has a first-party manifest entry.

    Args:
        manifest: Committed corpus manifest.
    """
    committed_paths = {
        item.relative_to(CORPUS_ROOT).as_posix()
        for directory_name in FIRST_PARTY_DIRECTORIES
        for item in (CORPUS_ROOT / directory_name).rglob("*")
        if item.is_file()
    }
    entries = [
        entry
        for entry in manifest["files"]
        if entry["source_id"] == "bloodglot_cleanroom"
    ]

    assert {entry["path"] for entry in entries} == committed_paths
    assert {entry["spdx_license"] for entry in entries} == {"MIT"}
    assert manifest["first_party"]["files"] == len(entries)
    assert manifest["first_party"]["bytes"] == sum(entry["bytes"] for entry in entries)
    for entry in entries:
        if entry["path"].endswith(".jsonl"):
            assert entry["records"] == len(_read_json_lines(entry["path"]))


def test_rebuild_keeps_first_party_directories(
    fetch_corpus: ModuleType, tmp_path: Path
) -> None:
    """Checks that clearing a build keeps first-party files and that copies match.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
        tmp_path: Temporary directory.
    """
    entries: list[dict] = []
    fetch_corpus.index_first_party_files(CORPUS_ROOT, tmp_path, entries)
    harvested_file = tmp_path / "sql" / "harvested.sql"
    harvested_file.parent.mkdir()
    harvested_file.write_text("SELECT 1\n", encoding="utf-8")
    manifest_path = tmp_path / "corpus_manifest.json"
    manifest_path.write_text(
        json.dumps({"file_count": len(entries), "files": entries}), encoding="utf-8"
    )

    fetch_corpus.clear_payload_directories(tmp_path)
    assert not harvested_file.exists()
    assert fetch_corpus.verify_corpus_manifest(tmp_path, manifest_path) == (
        len(entries),
        sum(entry["bytes"] for entry in entries),
    )

    vectors_path = tmp_path / "vectors" / "e3_truth_vectors.jsonl"
    vectors_path.write_bytes(vectors_path.read_bytes().replace(b"null", b"true", 1))
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        fetch_corpus.verify_corpus_manifest(tmp_path, manifest_path)

    with pytest.raises(FileNotFoundError, match="Missing first-party directory"):
        fetch_corpus.index_first_party_files(tmp_path / "sql", tmp_path, [])


@pytest.mark.parametrize("source_system", sorted(PREVIEW_FILES))
def test_unported_previews_have_executable_expectations(source_system: str) -> None:
    """Checks preview fields and binds each expected SQL expression in DuckDB.

    Args:
        source_system: System whose expressions have no frontend yet.
    """
    records = _read_json_lines(PREVIEW_FILES[source_system])
    assert 15 <= len(records) <= 20
    assert len({record["id"] for record in records}) == len(records)

    for record in records:
        assert record.keys() - {"group_by"} == PREVIEW_FIELDS
        assert record["source_system"] == source_system
        assert record["id"].startswith(f"{source_system}_")
        assert all(record[field] for field in PREVIEW_FIELDS)

        columns = ", ".join(
            f"{name} {type_sql}" for name, type_sql in record["column_types"].items()
        )
        query = f"SELECT {record['expected_sql']} FROM source_rows"
        if "group_by" in record:
            query = f"{query} GROUP BY {', '.join(record['group_by'])}"
        with duckdb.connect() as connection:
            connection.execute(f"CREATE TABLE source_rows ({columns})")
            connection.execute("INSERT INTO source_rows DEFAULT VALUES")
            assert len(connection.execute(query).fetchall()) == 1, record["id"]


def test_verify_rejects_changed_and_unexpected_files(
    fetch_corpus: ModuleType, tmp_path: Path
) -> None:
    """Checks that verification fails on edited bytes and on untracked files.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
        tmp_path: Temporary directory.
    """
    tracked_file = tmp_path / "sql" / "tracked.sql"
    tracked_file.parent.mkdir()
    tracked_file.write_text("SELECT 1\n", encoding="utf-8")
    manifest_path = tmp_path / "corpus_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "file_count": 1,
                "files": [
                    {
                        "path": "sql/tracked.sql",
                        "bytes": 9,
                        "sha256": fetch_corpus.compute_sha256(tracked_file),
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    assert fetch_corpus.verify_corpus_manifest(tmp_path, manifest_path) == (1, 9)

    tracked_file.write_text("SELECT 2\n", encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        fetch_corpus.verify_corpus_manifest(tmp_path, manifest_path)

    tracked_file.write_text("SELECT 1\n", encoding="utf-8")
    (tmp_path / "previous_layout").mkdir()
    (tmp_path / "previous_layout" / "stale.sql").write_text(
        "SELECT 3\n", encoding="utf-8"
    )
    with pytest.raises(ValueError, match="Unexpected files"):
        fetch_corpus.verify_corpus_manifest(tmp_path, manifest_path)


def test_build_refuses_to_replace_unknown_directories(
    fetch_corpus: ModuleType, tmp_path: Path
) -> None:
    """Checks that a build never deletes payload directories it did not create.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
        tmp_path: Temporary directory.
    """
    foreign_file = tmp_path / "sql" / "keep.sql"
    foreign_file.parent.mkdir()
    foreign_file.write_text("SELECT 1\n", encoding="utf-8")

    with pytest.raises(ValueError, match="Refusing to replace"):
        fetch_corpus.clear_payload_directories(tmp_path)
    assert foreign_file.is_file()

    (tmp_path / "corpus_manifest.json").write_text("{}", encoding="utf-8")
    fetch_corpus.clear_payload_directories(tmp_path)
    assert not foreign_file.exists()


def test_sqlglot_pairs_read_every_validator_form(
    fetch_corpus: ModuleType, tmp_path: Path
) -> None:
    """Checks identity, keyword target and transpile validator calls.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
        tmp_path: Temporary directory.
    """
    dialects_directory = tmp_path / "tests" / "dialects"
    dialects_directory.mkdir(parents=True)
    (dialects_directory / "test_dax.py").write_text(
        "self.validate_identity('A')\n"
        "self.validate_identity('B', write_sql='C')\n"
        "self.validate_transpile('D', 'E')\n"
        "self.validate_transpile('F', 'G', write_dialect='duckdb')\n"
        "self.validate_transpile('H', 'I', 'spark')\n",
        encoding="utf-8",
    )

    pairs = fetch_corpus.extract_sqlglot_pairs(tmp_path, ["test_dax.py"])["dax"]
    assert [
        (pair["kind"], pair["source_sql"], pair["target_dialect"], pair["target_sql"])
        for pair in pairs
    ] == [
        ("identity", "A", "dax", "A"),
        ("identity", "B", "dax", "C"),
        ("transpile", "D", "generic", "E"),
        ("transpile", "F", "duckdb", "G"),
        ("transpile", "H", "spark", "I"),
    ]


def test_datastage_extractor_reads_quoted_and_multiline_values(
    fetch_corpus: ModuleType,
) -> None:
    """Checks escapes, heredoc values, code pages and transformer scoping.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    source_text = r"""BEGIN HEADER
   CharacterSet "CP1252"
END HEADER
BEGIN DSJOB
   Identifier "JobA"
   BEGIN DSRECORD
      Identifier "V0S1"
      OLEType "CTransformerStage"
      Name "Transform"
      BEGIN DSSUBRECORD
         Name "StageVariable"
         Expression "If In.A = \"é\" Then 1 Else 0"
         ParsedExpression "If In.A = \"é\" Then 1 Else 0"
      END DSSUBRECORD
   END DSRECORD
   BEGIN DSRECORD
      Identifier "V0S1P2"
      OLEType "CTrxOutput"
      Name "Out"
      Constraint "In.A > 0"
      BEGIN DSSUBRECORD
         Name "ColumnB"
         Derivation =+=+=+=
If In.B = 1
Then 'END DSRECORD'
Else ''
=+=+=+=
      END DSSUBRECORD
      BEGIN DSSUBRECORD
         Name "ColumnC"
         Derivation ""
      END DSSUBRECORD
   END DSRECORD
   BEGIN DSRECORD
      Identifier "V0S2P1"
      OLEType "CCustomOutput"
      BEGIN DSSUBRECORD
         Name "ColumnD"
         Derivation "In.D"
      END DSSUBRECORD
   END DSRECORD
END DSJOB
"""
    records = fetch_corpus.extract_datastage_records(
        "etl/sample.dsx", source_text.encode("cp1252")
    )
    assert [
        (
            record["kind"],
            record["line"],
            record.get("object_name"),
            record["expression"],
        )
        for record in records
    ] == [
        ("stage_variable", 12, "StageVariable", 'If In.A = "é" Then 1 Else 0'),
        ("parsed_expression", 13, "StageVariable", 'If In.A = "é" Then 1 Else 0'),
        ("constraint", 20, None, "In.A > 0"),
        ("derivation", 23, "ColumnB", "If In.B = 1\nThen 'END DSRECORD'\nElse ''"),
    ]
    assert {record["job_name"] for record in records} == {"JobA"}


def test_datastage_extractor_reads_dsexport_xml(fetch_corpus: ModuleType) -> None:
    """Checks both transformer record styles, stage scoping, entities and line numbers.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    payload = b"""<?xml version="1.0" encoding="UTF-8"?>
<DSExport><Header CharacterSet="CP1252"/>
<Job Identifier="JobX">
<Record Identifier="V0S1" Type="CustomStage">
<Property Name="Name">Transform</Property>
<Property Name="StageType">CTransformerStage</Property>
<Property Name="OutputPins">V0S1P2|V0S1P3</Property>
<Collection Name="StageVars" Type="StageVar"><SubRecord>
<Property Name="Name">StageVariable</Property>
<Property Name="Expression">If In.A &lt; 1 Then "x" Else "y"</Property>
<Property Name="ParsedExpression">If In.A &lt; 1 Then "x" Else "y"</Property>
</SubRecord></Collection></Record>
<Record Identifier="V0S1P2" Type="CustomOutput">
<Property Name="Name">Out</Property>
<Property Name="Constraint">In.A # 0</Property>
<Collection Name="Columns" Type="OutputColumn"><SubRecord>
<Property Name="Name">ColumnB</Property>
<Property Name="Derivation" PreFormatted="1">If In.B = 1
Then 2
Else 3</Property>
</SubRecord><SubRecord>
<Property Name="Name">ColumnC</Property><Property Name="Derivation"/>
</SubRecord></Collection></Record>
<Record Identifier="V0S2" Type="CustomStage">
<Property Name="StageType">PxJoin</Property>
<Property Name="OutputPins">V0S2P1</Property></Record>
<Record Identifier="V0S2P1" Type="CustomOutput">
<Collection Name="Columns" Type="OutputColumn"><SubRecord>
<Property Name="Name">ColumnD</Property><Property Name="Derivation">In.D</Property>
</SubRecord></Collection></Record>
</Job>
<Job Identifier="JobY">
<Record Identifier="V0S1P2" Type="TrxOutput">
<Property Name="Name">Native</Property>
<Collection Name="Columns" Type="OutputColumn"><SubRecord>
<Property Name="Name">ColumnE</Property><Property Name="Derivation">In.E</Property>
</SubRecord></Collection></Record>
</Job></DSExport>"""
    records = fetch_corpus.extract_datastage_records("etl/sample.XML", payload)

    assert [
        (
            record["kind"],
            record["line"],
            record["job_name"],
            record.get("object_name"),
            record["expression"],
        )
        for record in records
    ] == [
        (
            "stage_variable",
            10,
            "JobX",
            "StageVariable",
            'If In.A < 1 Then "x" Else "y"',
        ),
        (
            "parsed_expression",
            11,
            "JobX",
            "StageVariable",
            'If In.A < 1 Then "x" Else "y"',
        ),
        ("constraint", 15, "JobX", None, "In.A # 0"),
        ("derivation", 18, "JobX", "ColumnB", "If In.B = 1\nThen 2\nElse 3"),
        ("derivation", 36, "JobY", "ColumnE", "In.E"),
    ]
    assert {record["record_type"] for record in records} == {
        "CTransformerStage",
        "CTrxOutput",
    }
    assert fetch_corpus.extract_datastage_records("etl/a.xml", b"<DSExport>") == []
    assert fetch_corpus.extract_datastage_records("etl/b.xml", b"<POWERMART/>") == []


def test_atl_extractor_reads_views_scripts_and_nested_calls(
    fetch_corpus: ModuleType,
) -> None:
    """Checks mappings, joins, filters, comments, quotes and lookup options.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    source_text = r"""#__AW_ATL_Locale 'eng_us.utf-8';
CREATE PLAN Job_A::'guid'(  )
BEGIN
 $G_X = nvl($G_X, 'a;b'); /* note's */
END
CREATE DATAFLOW "DF A"::'guid'(  )
BEGIN
 CREATE VIEW Query ( A VARCHAR(10) , "B C" DECIMAL(10, 2) , D INT ) AS
 SELECT DISTINCT 'it''s FROM ' || S.A, // comment, with comma
  lookup_ext([DS.O.T, 'NO_CACHE', 'MAX'], [N], ['?'], [K, '=', S.K]) SET ("o" = 'no'),
  decode(S.D = 1, 2, 3)
 FROM S INNER JOIN R ON (S.K = R.K) LEFT OUTER JOIN Q ON S.J = Q.J
 WHERE S.A <> '' GROUP BY S.A
 SET ("distinct" = 'yes');
END
"""
    records = fetch_corpus.extract_atl_records("etl/sample.atl", source_text.encode())

    assert [
        (
            record["kind"],
            record["line"],
            record["container_name"],
            record.get("object_name"),
            record.get("data_type"),
            record["expression"],
        )
        for record in records
    ] == [
        ("script_assignment", 4, "Job_A", "$G_X", None, "nvl($G_X, 'a;b')"),
        (
            "column_mapping",
            9,
            "DF A",
            "A",
            "VARCHAR(10)",
            "'it''s FROM ' || S.A",
        ),
        (
            "column_mapping",
            10,
            "DF A",
            "B C",
            "DECIMAL(10, 2)",
            (
                "lookup_ext([DS.O.T, 'NO_CACHE', 'MAX'], [N], ['?'], [K, '=', S.K])"
                " SET (\"o\" = 'no')"
            ),
        ),
        ("column_mapping", 11, "DF A", "D", "INT", "decode(S.D = 1, 2, 3)"),
        ("join_condition", 12, "DF A", None, None, "(S.K = R.K)"),
        ("join_condition", 12, "DF A", None, None, "S.J = Q.J"),
        ("filter", 13, "DF A", None, None, "S.A <> ''"),
    ]


@pytest.mark.parametrize(
    "source_text",
    [
        "CREATE VIEW Q ( A INT ) AS SELECT 'open FROM S;",
        "CREATE VIEW Q ( A INT ) AS SELECT S.A FROM S",
        "CREATE VIEW Q ( A INT , B INT ) AS SELECT S.A FROM S;",
        "CREATE VIEW Q ( A INT ) AS SELECT S.A;",
        "CREATE VIEW Q",
        "/* open comment",
        "/*/ CREATE VIEW Q ( A INT ) AS SELECT S.A FROM S;",
    ],
)
def test_atl_extractor_rejects_malformed_exports(
    source_text: str, fetch_corpus: ModuleType
) -> None:
    """Checks that a broken export yields no partial records.

    Args:
        source_text: Malformed .atl source.
        fetch_corpus: Loaded corpus fetcher module.
    """
    valid_text = "CREATE VIEW P ( A INT ) AS SELECT S.A FROM S;\n"
    assert len(fetch_corpus.extract_atl_records("a.atl", valid_text.encode())) == 1
    assert (
        fetch_corpus.extract_atl_records("a.atl", (valid_text + source_text).encode())
        == []
    )


def test_malformed_atl_fixture_contributes_nothing(fetch_corpus: ModuleType) -> None:
    """Checks that the broken clean-room export fails closed.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    relative_path = "cleanroom/sap_atl/malformed_unterminated.atl"
    payload = (CORPUS_ROOT / relative_path).read_bytes()
    assert fetch_corpus.extract_atl_records(relative_path, payload) == []
    assert relative_path not in {
        record["corpus_path"]
        for record in _read_json_lines("extracted/atl_expressions.jsonl")
    }


def test_bw_extractor_reads_mappings_and_abap_routines(
    fetch_corpus: ModuleType,
) -> None:
    """Checks direct rules, routine bodies, conversion exits and lookups.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    payload = b"""<XMI xmlns:C="org.omg.CWM1.1" xmlns:T="org.omg.CWM1.1/Transformation">
<C:Attribute xmi.id="S1" name="matnr"/><C:Attribute xmi.id="T1" name="0MATERIAL"/>
<T:TransformationMap name="TRFN">
<T:FeatureMap name="R1"><T:FeatureMap.source><C:Attribute xmi.idref="S1"/>
</T:FeatureMap.source><T:FeatureMap.target><C:Attribute xmi.idref="T1"/>
</T:FeatureMap.target></T:FeatureMap>
<T:FeatureMap name="R2"><T:FeatureMap.source><C:Attribute xmi.idref="S1"/>
</T:FeatureMap.source><T:FeatureMap.target><C:Attribute xmi.idref="T1"/>
</T:FeatureMap.target><T:FeatureMap.function><C:ProcedureExpression language="ABAP">
<C:Expression.body><![CDATA[
* comment.
  CALL FUNCTION 'CONVERSION_EXIT_ALPHA_INPUT' EXPORTING input = SOURCE_FIELDS-matnr.
  SELECT SINGLE a FROM b INTO RESULT WHERE c = '1.5'.
  RESULT = SOURCE_FIELDS-matnr+2(4). "slice
]]></C:Expression.body></C:ProcedureExpression></T:FeatureMap.function></T:FeatureMap>
</T:TransformationMap></XMI>"""
    records = fetch_corpus.extract_abap_records("cleanroom/sample.xml", payload)

    call = (
        "CALL FUNCTION 'CONVERSION_EXIT_ALPHA_INPUT'"
        " EXPORTING input = SOURCE_FIELDS-matnr"
    )
    select = "SELECT SINGLE a FROM b INTO RESULT WHERE c = '1.5'"
    assert [
        (record["kind"], record["line"], record["rule_name"], record["expression"])
        for record in records
    ] == [
        ("infoobject_mapping", 4, "R1", "SOURCE_FIELDS-matnr"),
        (
            "field_routine",
            12,
            "R2",
            f"{call}.\n{select}.\nRESULT = SOURCE_FIELDS-matnr+2(4).",
        ),
        ("conversion_exit_call", 12, "R2", call),
        ("opensql_select", 13, "R2", select),
    ]
    assert records[2]["function_name"] == "CONVERSION_EXIT_ALPHA_INPUT"
    assert {record["object_name"] for record in records} == {"0MATERIAL"}
    assert fetch_corpus.extract_abap_records("a.xml", b"<XMI>") == []
    assert fetch_corpus.extract_abap_records("b.xml", b"<OTHER/>") == []


def test_datastage_extractor_handles_generated_single_line_dump(
    fetch_corpus: ModuleType,
) -> None:
    """Checks a generated 16 MB export whose size sits on one line.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    expression = "In.A + " * 2_300_000 + "1"
    payload = (
        'BEGIN DSJOB\nIdentifier "Huge"\nBEGIN DSRECORD\nOLEType "CTrxOutput"\n'
        f'BEGIN DSSUBRECORD\nName "A"\nDerivation "{expression}"\n'
        "END DSSUBRECORD\nEND DSRECORD\nEND DSJOB\n"
    ).encode()
    assert len(payload) > 16_000_000

    started = time.perf_counter()
    records = fetch_corpus.extract_datastage_records("etl/huge.dsx", payload)
    assert time.perf_counter() - started < 10.0
    assert [record["expression"] == expression for record in records] == [True]


def test_informatica_extractor_reads_sql_attributes_and_skips_malformed_xml(
    fetch_corpus: ModuleType,
) -> None:
    """Checks attribute filtering, empty values and malformed XML.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    payload = b"""<POWERMART><REPOSITORY><FOLDER><MAPPING>
<TRANSFORMATION NAME="SQ" TYPE="Source Qualifier">
<TRANSFORMFIELD NAME="A" EXPRESSION="" PORTTYPE="OUTPUT"/>
<TRANSFORMFIELD NAME="B" EXPRESSION="IIF(A &gt; 1, 2, 3)" PORTTYPE="OUTPUT"
 DATATYPE="decimal" PRECISION="10" SCALE="2"/>
<TABLEATTRIBUTE NAME="Sql Query" VALUE="SELECT 1"/>
<TABLEATTRIBUTE NAME="Source Filter" VALUE=""/>
<TABLEATTRIBUTE NAME="Tracing Level" VALUE="Normal"/>
</TRANSFORMATION>
<TRANSFORMATION NAME="RTR" TYPE="Router">
<GROUP NAME="Input" TYPE="INPUT"/>
<GROUP NAME="Large" TYPE="OUTPUT" EXPRESSION="A &gt; 100"/>
<GROUP NAME="Default" TYPE="OUTPUT/DEFAULT" EXPRESSION=""/>
</TRANSFORMATION>
<TRANSFORMATION NAME="UPD" TYPE="Update Strategy">
<TABLEATTRIBUTE NAME="Update Strategy Expression" VALUE="DD_UPDATE"/>
</TRANSFORMATION></MAPPING></FOLDER></REPOSITORY></POWERMART>"""
    records = fetch_corpus.extract_informatica_records("etl/sample.xml", payload)

    assert records == [
        {
            "kind": "transform_field",
            "transformation_name": "SQ",
            "transformation_type": "Source Qualifier",
            "port_name": "B",
            "port_type": "OUTPUT",
            "datatype": "decimal",
            "precision": "10",
            "scale": "2",
            "expression": "IIF(A > 1, 2, 3)",
        },
        {
            "kind": "table_attribute",
            "transformation_name": "SQ",
            "transformation_type": "Source Qualifier",
            "attribute_name": "Sql Query",
            "expression": "SELECT 1",
        },
        {
            "kind": "router_group",
            "transformation_name": "RTR",
            "transformation_type": "Router",
            "group_name": "Large",
            "expression": "A > 100",
        },
        {
            "kind": "table_attribute",
            "transformation_name": "UPD",
            "transformation_type": "Update Strategy",
            "attribute_name": "Update Strategy Expression",
            "expression": "DD_UPDATE",
        },
    ]
    assert fetch_corpus.extract_informatica_records("etl/a.xml", b"<POWERMART") == []
    assert fetch_corpus.extract_informatica_records("etl/b.xml", b"<OTHER/>") == []


def test_ssis_extractor_reads_data_flow_and_property_expressions(
    fetch_corpus: ModuleType,
) -> None:
    """Checks derived columns, conditional splits, constraints and legacy properties.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    payload = b"""<DTS:Executable xmlns:DTS="www.microsoft.com/SqlServer/Dts"
 DTS:ObjectName="Package">
<DTS:PrecedenceConstraint DTS:ObjectName="Constraint" DTS:Expression="@[User::A] == 1"/>
<DTS:Variable><DTS:Property DTS:Name="Expression">@[User::B]</DTS:Property>
<DTS:Property DTS:Name="EvaluateAsExpression">-1</DTS:Property>
<DTS:Property DTS:Name="ObjectName">Legacy</DTS:Property></DTS:Variable>
<pipeline><components>
<component name="Derive" componentClassID="Microsoft.DerivedColumn"><outputs>
<output name="Derived Output"><outputColumns><outputColumn name="Total" dataType="i4">
<properties><property name="Expression">#{Lineage} + 1</property>
<property name="FriendlyExpression">Quantity + 1</property></properties>
</outputColumn></outputColumns></output></outputs>
<inputs><input><inputColumns><inputColumn cachedName="Code" cachedDataType="wstr">
<properties><property name="FriendlyExpression">TRIM(Code)</property></properties>
</inputColumn></inputColumns></input></inputs></component>
<component name="Split" componentClassID="Microsoft.ConditionalSplit"><outputs>
<output name="Large"><properties>
<property name="FriendlyExpression">Quantity &gt; 100</property>
<property name="EvaluationOrder">0</property></properties></output></outputs>
</component></components></pipeline></DTS:Executable>"""
    records = fetch_corpus.extract_ssis_records("etl/sample.dtsx", payload)

    assert [
        (record["kind"], record["component_name"], record["expression"])
        for record in records
    ] == [
        ("object_expression", "Constraint", "@[User::A] == 1"),
        ("property_expression", "Legacy", "@[User::B]"),
        ("expression", "Derive", "#{Lineage} + 1"),
        ("friendly_expression", "Derive", "Quantity + 1"),
        ("friendly_expression", "Derive", "TRIM(Code)"),
        ("friendly_expression", "Split", "Quantity > 100"),
    ]
    assert records[3]["column_name"] == "Total"
    assert records[3]["data_type"] == "i4"
    assert records[4]["column_name"] == "Code"
    assert records[4]["cached_data_type"] == "wstr"
    assert records[5]["output_name"] == "Large"
    assert fetch_corpus.extract_ssis_records("etl/bad.dtsx", b"<DTS:Executable") == []


def test_powerbi_extractor_reads_tmdl_and_tabular_json(
    fetch_corpus: ModuleType,
) -> None:
    """Checks fenced, multi-line and shallow TMDL bodies and .bim expressions.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    fence = "`" * 3
    tmdl_text = (
        "table 'Fact Sales'\n"
        "\tmeasure Inline = SUM(Sales[A])\n"
        "\t\tformatString: 0\n"
        f"\tmeasure 'It''s Fenced' = {fence}\n"
        "\t\t\tVAR x = 1\n\n\t\t\tRETURN x\n"
        f"\t\t\t{fence}\n"
        "\t\tlineageTag: abc\n"
        "\tmeasure Shallow =\n"
        "\t\tDIVIDE(\n\t\t\t1,\n\t\t\t2\n\t\t)\n"
        "\t\tformatString: 0\n"
        "\tcolumn Plain\n\t\tdataType: string\n"
        "\tcolumn Calculated = [A] & [B]\n"
        "\tpartition Sales = m\n\t\tmode: import\n\t\tsource =\n"
        "\t\t\t\tlet\n\t\t\t\t    Source = 1\n\t\t\t\tin\n\t\t\t\t    Source\n"
        "\tpartition Other = entity\n\t\tsource\n\t\t\tentityName: x\n"
        "role Reader\n"
        "\ttablePermission Store = [Code] = 1\n"
        "\ttablePermission Customer =\n"
        '\t\tfilterExpression: [Country] = "US"\n'
    )
    records = fetch_corpus.extract_powerbi_records("a.tmdl", tmdl_text.encode())
    assert [
        (record["kind"], record["object_name"], record["expression"])
        for record in records
    ] == [
        ("measure", "Inline", "SUM(Sales[A])"),
        ("measure", "It's Fenced", "VAR x = 1\n\nRETURN x"),
        ("measure", "Shallow", "DIVIDE(\n\t1,\n\t2\n)"),
        ("calculated_column", "Calculated", "[A] & [B]"),
        ("m_partition", "Sales", "let\n    Source = 1\nin\n    Source"),
        ("rls_filter", "Store", "[Code] = 1"),
        ("rls_filter", "Customer", '[Country] = "US"'),
    ]

    model = {
        "tables": [
            {
                "name": "Sales",
                "columns": [{"name": "Plain"}, {"name": "Margin", "expression": "1"}],
                "measures": [{"name": "Total", "expression": ["SUM(", "[A])"]}],
                "partitions": [
                    {"name": "P", "source": {"type": "m", "expression": "let"}},
                    {"name": "Q", "source": {"type": "query", "query": "SELECT 1"}},
                ],
            }
        ],
        "roles": [
            {
                "name": "Reader",
                "tablePermissions": [
                    {"name": "Sales", "filterExpression": "[A] = 1"},
                    {"name": "Open"},
                ],
            }
        ],
    }
    bim_records = fetch_corpus.extract_powerbi_records(
        "a.bim", json.dumps({"model": model}).encode()
    )
    assert [
        (record["kind"], record["json_path"], record["expression"])
        for record in bim_records
    ] == [
        ("calculated_column", "model.tables[0].columns[1].expression", "1"),
        ("measure", "model.tables[0].measures[0].expression", "SUM(\n[A])"),
        ("m_partition", "model.tables[0].partitions[0].source.expression", "let"),
        (
            "rls_filter",
            "model.roles[0].tablePermissions[0].filterExpression",
            "[A] = 1",
        ),
    ]
    assert fetch_corpus.extract_powerbi_records("a.bim", b"{") == []

    unnamed_model = {
        "tables": [
            {
                "measures": [{"expression": "1"}],
                "partitions": [{"source": {"type": "m", "expression": "let"}}],
            }
        ],
        "roles": [{"tablePermissions": [{"filterExpression": "TRUE()"}]}],
    }
    unnamed_records = fetch_corpus.extract_powerbi_records(
        "a.bim", json.dumps({"model": unnamed_model}).encode()
    )
    assert [(record["kind"], record["object_name"]) for record in unnamed_records] == [
        ("measure", ""),
        ("m_partition", ""),
        ("rls_filter", ""),
    ]


def test_abap_extractor_ignores_comments_literals_and_native_sql(
    fetch_corpus: ModuleType,
) -> None:
    """Checks statement boundaries, comments, templates and AMDP method bodies.

    Args:
        fetch_corpus: Loaded corpus fetcher module.
    """
    source_text = (
        "* SELECT commented FROM nowhere.\n"
        "out->write( |SELECT. { `a|b.` }| ).\n"
        'SELECT carrid "inline. comment\n'
        "  FROM flights\n"
        "  WHERE name = 'It''s 1.5' INTO TABLE @DATA(rows).\n"
        "METHOD native BY DATABASE PROCEDURE FOR HDB LANGUAGE SQLSCRIPT.\n"
        "  SELECT 1.5 FROM dummy;\n"
        "ENDMETHOD.\n"
        "SELECT-OPTIONS s_date FOR sy-datum.\n"
        "WITH +cte AS ( SELECT a FROM b ) SELECT a FROM +cte INTO TABLE @c.\n"
    )
    records = fetch_corpus.extract_abap_records(
        "abap/sap_cheat_sheets/sample.abap", source_text.encode()
    )
    assert records == [
        {
            "kind": "opensql_select",
            "line": 3,
            "expression": "SELECT carrid\n  FROM flights\n"
            "  WHERE name = 'It''s 1.5' INTO TABLE @DATA(rows)",
        },
        {
            "kind": "opensql_with",
            "line": 10,
            "expression": "WITH +cte AS ( SELECT a FROM b ) SELECT a FROM +cte INTO TABLE @c",
        },
    ]

    function_text = b"FUNCTION conversion_exit_alpha_input.\nENDFUNCTION.\n"
    assert fetch_corpus.extract_abap_records(
        "abap/open_abap_core/fugr/a.fugr.b.abap", function_text
    ) == [
        {
            "kind": "conversion_exit_function",
            "line": 1,
            "function_name": "CONVERSION_EXIT_ALPHA_INPUT",
        }
    ]
    assert (
        fetch_corpus.extract_abap_records(
            "abap/open_abap_core/fugr/a.clas.abap", function_text
        )
        == []
    )
