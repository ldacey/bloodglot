"""Deterministic open-source corpus builder and SHA-256 verifier."""

import argparse
import ast
import codecs
import hashlib
import json
import pathlib
import re
import shutil
import subprocess
import sys
from collections.abc import Callable, Iterator
from typing import NamedTuple
from xml.etree import ElementTree as ET
from xml.parsers import expat

ALLOWED_SPDX_LICENSES = frozenset(
    {
        "MIT",
        "Apache-2.0",
        "BSD-2-Clause",
        "BSD-3-Clause",
        "ISC",
        "CC0-1.0",
        "Unlicense",
    }
)

FORBIDDEN_LICENSE_MARKERS = (
    "gnu general public license",
    "gnu lesser general public license",
    "gnu affero general public license",
    "server side public license",
    "business source license",
    "mozilla public license",
    "databricks license",
    "master cloud services agreement",
)

POSITIVE_LICENSE_MARKERS = {
    "MIT": ("permission is hereby granted, free of charge",),
    "Apache-2.0": ("apache license", "version 2.0"),
    "BSD-2-Clause": ("redistribution and use in source and binary forms",),
    "BSD-3-Clause": ("redistribution and use in source and binary forms",),
    "ISC": ("permission to use, copy, modify",),
    "CC0-1.0": ("creative commons", "cc0"),
    "Unlicense": ("public domain", "unlicense"),
}

EXTENSION_FORMAT_MAP = {
    ".abap": "abap",
    ".atl": "sap_ds_atl",
    ".bim": "tmsl_bim",
    ".dax": "dax",
    ".dsx": "datastage_dsx",
    ".dtsx": "ssis_dtsx",
    ".pq": "power_query_m",
    ".sql": "sql",
    ".tmdl": "tmdl",
    ".xml": "informatica_xml",
}

PAYLOAD_DIRECTORIES = ("abap", "etl", "extracted", "licenses", "powerbi", "sql")
FIRST_PARTY_DIRECTORIES = ("cleanroom", "vectors")
CORPUS_METADATA_FILES = frozenset(
    {
        "ATTRIBUTION.md",
        "corpus_manifest.json",
        "corpus_sources.json",
        "fetch_corpus.py",
        "rejected_sources.json",
    }
)

EXTRACT_SOURCE_ID = "multi_source_extracted"
FIRST_PARTY_SOURCE = {
    "id": "bloodglot_cleanroom",
    "repo": "bloodglot",
    "commit_sha": None,
    "spdx_license": "MIT",
}
FIRST_PARTY_FORMATS = (
    ("cleanroom/datastage_xml/", "datastage_xml"),
    ("cleanroom/sap_atl/", "sap_ds_atl"),
    ("cleanroom/sap_bw_xmi/", "sap_bw_cwm_xmi"),
    ("cleanroom/unported_previews/", "unported_expression_records"),
    ("vectors/", "truth_vectors"),
)

INFORMATICA_EXPRESSION_ATTRIBUTES = frozenset(
    {
        "filter condition",
        "lookup condition",
        "lookup sql override",
        "source filter",
        "sql query",
        "update strategy expression",
    }
)

DSX_HEREDOC_MARKER = "=+=+=+="
DSX_CHARACTER_SET_PATTERN = re.compile(rb'CharacterSet\s+"([^"]+)"')
DSX_ESCAPE_PATTERN = re.compile(r"\\(?:\(([0-9A-Fa-f]+)\)|(.))")
DSX_FIELD_PATTERN = re.compile(r'^\s*(\w+)\s+(?:"(.*)"|=\+=\+=\+=(.*))\s*$')

ATL_TOKEN_PATTERN = re.compile(
    r"""\s+|\#[^\n]*|//[^\n]*|/\*.*?\*/|/\*"""
    r"""|'(?:[^'\\]|\\.|'')*'|"(?:[^"\\]|\\.)*\""""
    r"""|[$@A-Za-z_][\w$]*|\d+(?:\.\d+)?|.""",
    re.DOTALL,
)
ATL_CONTAINER_KEYWORDS = frozenset({"DATAFLOW", "PLAN", "SESSION", "WORKFLOW"})
ATL_FROM_TERMINATORS = frozenset({"WHERE", "GROUP", "ORDER", "SET"})
ATL_JOIN_TERMINATORS = frozenset({",", "INNER", "LEFT", "RIGHT", "FULL", "JOIN"})

DTS_NAMESPACE = "{www.microsoft.com/SqlServer/Dts}"

TMDL_HEADER_PATTERN = re.compile(
    r"^(table|role|measure|column|calculationItem|tablePermission|expression|partition)"
    r"\s+('(?:[^']|'')*'|[^\s=]+)\s*(?:=\s*(.*))?$"
)
TMDL_PROPERTY_PATTERN = re.compile(
    r"^(?:[A-Za-z]\w*\s*:(?!=)|(?:annotation|changedProperty|extendedProperty|"
    r"formatStringDefinition|detailRowsDefinition|kpi)\b)"
)
TMDL_EXPRESSION_KINDS = {
    "measure": ("measure", "dax"),
    "column": ("calculated_column", "dax"),
    "calculationItem": ("calculation_item", "dax"),
    "expression": ("shared_expression", "m"),
}
PARTITION_EXPRESSION_KINDS = {
    "m": ("m_partition", "m"),
    "calculated": ("calculated_partition", "dax"),
}
DAX_HEADER_PATTERN = re.compile(r"^--\s*(Measure|Table):\s*(.+?)\s*$", re.MULTILINE)

ABAP_NATIVE_START_PATTERN = re.compile(
    r"^METHOD\s.*\bBY\s+DATABASE\s+(?:PROCEDURE|FUNCTION|GRAPH)\b|^EXEC\s+SQL\b",
    re.IGNORECASE | re.DOTALL,
)
ABAP_NATIVE_END_PATTERN = re.compile(r"\b(?:ENDMETHOD|ENDEXEC)\s*$", re.IGNORECASE)
ABAP_SELECT_PATTERN = re.compile(r"^SELECT\s+(?!=)", re.IGNORECASE)
ABAP_WITH_PATTERN = re.compile(r"^WITH\s+\+", re.IGNORECASE)
ABAP_CONVERSION_EXIT_PATTERN = re.compile(
    r"^FUNCTION\s+(conversion_exit_\w+)$", re.IGNORECASE
)
ABAP_CONVERSION_CALL_PATTERN = re.compile(
    r"^CALL\s+FUNCTION\s+'(conversion_exit_\w+)'", re.IGNORECASE
)


def resolve_format_tag(file_path: pathlib.Path, fallback: str) -> str:
    """Resolve a canonical manifest format tag from a file extension.

    Args:
        file_path: File path being materialized.
        fallback: Default format tag when extension is unmapped.
    """
    return EXTENSION_FORMAT_MAP.get(file_path.suffix.lower(), fallback)


def compute_sha256(file_path: pathlib.Path) -> str:
    """Compute the lowercase hexadecimal SHA-256 digest of a file.

    Args:
        file_path: Path to the file to hash.
    """
    digest = hashlib.sha256()

    with file_path.open("rb") as handle:
        while chunk := handle.read(65536):
            digest.update(chunk)

    return digest.hexdigest()


def verify_license_file(repository_directory: pathlib.Path, source_spec: dict) -> dict:
    """Verify the root license file of a checked-out repository against allowed SPDX rules.

    Args:
        repository_directory: Local directory of the sparse repository checkout.
        source_spec: Source definition dictionary from corpus_sources.json.
    """
    spdx_license = source_spec.get("spdx_license")
    if spdx_license not in ALLOWED_SPDX_LICENSES:
        raise ValueError(
            f"Disallowed SPDX license {spdx_license!r} for {source_spec['repo']}"
        )

    license_file_name = source_spec.get("license_file")
    if not license_file_name:
        raise ValueError(f"Missing license_file declaration for {source_spec['repo']}")

    license_path = repository_directory / license_file_name
    if not license_path.is_file():
        raise FileNotFoundError(
            f"Missing root license file {license_path} for {source_spec['repo']}"
        )

    raw_text = license_path.read_text(encoding="utf-8", errors="replace")
    normalized_text = " ".join(raw_text.lower().split())

    for marker in FORBIDDEN_LICENSE_MARKERS:
        if marker in normalized_text:
            raise ValueError(
                f"Forbidden license marker {marker!r} detected in {source_spec['repo']}"
            )

    required_markers = POSITIVE_LICENSE_MARKERS[spdx_license]
    for marker in required_markers:
        if marker not in normalized_text:
            raise ValueError(
                f"Expected {spdx_license} marker {marker!r} not found in {source_spec['repo']}"
            )

    return {
        "license_file": license_file_name,
        "license_sha256": compute_sha256(license_path),
        "spdx_license": spdx_license,
        "verified": True,
    }


def ensure_pinned_checkout(
    cache_directory: pathlib.Path, source_spec: dict
) -> pathlib.Path:
    """Ensure a shallow sparse checkout pinned to the exact 40-char commit SHA exists.

    Args:
        cache_directory: Directory storing cached upstream git repositories.
        source_spec: Source definition dictionary from corpus_sources.json.
    """
    repository_directory = cache_directory / source_spec["id"]
    commit_sha = source_spec["commit_sha"]
    sparse_paths = list(source_spec["sparse_paths"])

    if repository_directory.exists():
        completed = subprocess.run(
            ["git", "-C", str(repository_directory), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=False,
        )
        if completed.returncode == 0 and completed.stdout.strip() == commit_sha:
            missing_paths = [
                path
                for path in sparse_paths
                if not (repository_directory / path).exists()
            ]
            if not missing_paths:
                return repository_directory

            subprocess.run(
                [
                    "git",
                    "-C",
                    str(repository_directory),
                    "sparse-checkout",
                    "set",
                    "--no-cone",
                    *sparse_paths,
                ],
                check=True,
            )
            return repository_directory

        shutil.rmtree(repository_directory)

    repository_directory.mkdir(parents=True, exist_ok=True)
    clone_url = f"{source_spec['url']}.git"

    subprocess.run(["git", "-C", str(repository_directory), "init", "-q"], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(repository_directory),
            "remote",
            "add",
            "origin",
            clone_url,
        ],
        check=True,
    )
    subprocess.run(
        [
            "git",
            "-C",
            str(repository_directory),
            "config",
            "core.sparseCheckout",
            "true",
        ],
        check=True,
    )
    subprocess.run(
        [
            "git",
            "-C",
            str(repository_directory),
            "sparse-checkout",
            "set",
            "--no-cone",
            *sparse_paths,
        ],
        check=True,
    )
    subprocess.run(
        [
            "git",
            "-C",
            str(repository_directory),
            "fetch",
            "--depth",
            "1",
            "--filter=blob:none",
            "origin",
            commit_sha,
        ],
        check=True,
    )
    subprocess.run(
        ["git", "-C", str(repository_directory), "checkout", "-q", commit_sha],
        check=True,
    )

    verified_head = subprocess.run(
        ["git", "-C", str(repository_directory), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    if verified_head != commit_sha:
        raise RuntimeError(
            f"Checkout SHA mismatch for {source_spec['repo']}: "
            f"expected {commit_sha}, got {verified_head}"
        )

    return repository_directory


def evaluate_ast_string(node: ast.AST) -> str | None:
    """Evaluate a literal or concatenated string expression from a Python AST node.

    Args:
        node: Python AST node to inspect.
    """
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value

    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left_value = evaluate_ast_string(node.left)
        right_value = evaluate_ast_string(node.right)
        if left_value is not None and right_value is not None:
            return left_value + right_value

    return None


def find_keyword_argument(call: ast.Call, argument_name: str) -> ast.expr | None:
    """Find the value node of a named keyword argument in a Python call.

    Args:
        call: Python call node to inspect.
        argument_name: Keyword argument name to look up.
    """
    for keyword in call.keywords:
        if keyword.arg == argument_name:
            return keyword.value

    return None


def extract_sqlglot_pairs(
    repository_directory: pathlib.Path,
    dialect_test_files: list[str],
) -> dict[str, list[dict]]:
    """Extract deterministic identity and cross-dialect SQL pairs from sqlglot dialect tests.

    Args:
        repository_directory: Local checkout directory for tobymao/sqlglot.
        dialect_test_files: List of dialect test Python filenames under tests/dialects.
    """
    dialects_directory = repository_directory / "tests" / "dialects"
    pairs_by_dialect: dict[str, list[dict]] = {}

    for filename in sorted(dialect_test_files):
        file_path = dialects_directory / filename
        if not file_path.is_file():
            continue

        dialect_name = filename.removeprefix("test_").removesuffix(".py")
        relative_source = f"tests/dialects/{filename}"
        syntax_tree = ast.parse(file_path.read_text(encoding="utf-8"))
        seen_keys: set[tuple[str, str, str, str, str]] = set()
        dialect_pairs: list[dict] = []

        for node in ast.walk(syntax_tree):
            if not (
                isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            ):
                continue

            method_name = node.func.attr
            if method_name == "validate_identity" and node.args:
                source_sql = evaluate_ast_string(node.args[0])
                target_node = (
                    node.args[1]
                    if len(node.args) > 1
                    else find_keyword_argument(node, "write_sql")
                )
                target_sql = (
                    evaluate_ast_string(target_node) if target_node else source_sql
                )
                if source_sql is not None and target_sql is not None:
                    dedupe_key = (
                        "identity",
                        dialect_name,
                        source_sql,
                        dialect_name,
                        target_sql,
                    )
                    if dedupe_key not in seen_keys:
                        seen_keys.add(dedupe_key)
                        dialect_pairs.append(
                            {
                                "kind": "identity",
                                "source_dialect": dialect_name,
                                "source_sql": source_sql,
                                "target_dialect": dialect_name,
                                "target_sql": target_sql,
                                "upstream_file": relative_source,
                                "upstream_line": getattr(node, "lineno", 0),
                            }
                        )

            elif method_name == "validate_transpile" and len(node.args) > 1:
                source_sql = evaluate_ast_string(node.args[0])
                target_sql = evaluate_ast_string(node.args[1])
                dialect_node = (
                    node.args[2]
                    if len(node.args) > 2
                    else find_keyword_argument(node, "write_dialect")
                )
                target_dialect = (
                    evaluate_ast_string(dialect_node) if dialect_node else "generic"
                )
                if source_sql is None or target_sql is None or target_dialect is None:
                    continue

                dedupe_key = (
                    "transpile",
                    dialect_name,
                    source_sql,
                    target_dialect,
                    target_sql,
                )
                if dedupe_key not in seen_keys:
                    seen_keys.add(dedupe_key)
                    dialect_pairs.append(
                        {
                            "kind": "transpile",
                            "source_dialect": dialect_name,
                            "source_sql": source_sql,
                            "target_dialect": target_dialect,
                            "target_sql": target_sql,
                            "upstream_file": relative_source,
                            "upstream_line": getattr(node, "lineno", 0),
                        }
                    )

            elif method_name == "validate_all" and node.args:
                base_sql = evaluate_ast_string(node.args[0])
                if base_sql is None:
                    continue

                for keyword in node.keywords:
                    if keyword.arg not in ("read", "write"):
                        continue
                    if not isinstance(keyword.value, ast.Dict):
                        continue

                    for key_node, value_node in zip(
                        keyword.value.keys, keyword.value.values, strict=True
                    ):
                        if key_node is None:
                            continue
                        other_dialect = evaluate_ast_string(key_node)
                        other_sql = evaluate_ast_string(value_node)
                        if other_dialect is None or other_sql is None:
                            continue

                        if keyword.arg == "read":
                            source_dialect = other_dialect or "generic"
                            target_dialect = dialect_name
                            source_sql = other_sql
                            target_sql = base_sql
                        else:
                            source_dialect = dialect_name
                            target_dialect = other_dialect or "generic"
                            source_sql = base_sql
                            target_sql = other_sql

                        dedupe_key = (
                            "transpile",
                            source_dialect,
                            source_sql,
                            target_dialect,
                            target_sql,
                        )
                        if dedupe_key not in seen_keys:
                            seen_keys.add(dedupe_key)
                            dialect_pairs.append(
                                {
                                    "kind": "transpile",
                                    "source_dialect": source_dialect,
                                    "source_sql": source_sql,
                                    "target_dialect": target_dialect,
                                    "target_sql": target_sql,
                                    "upstream_file": relative_source,
                                    "upstream_line": getattr(node, "lineno", 0),
                                }
                            )

        dialect_pairs.sort(
            key=lambda item: (
                item["upstream_line"],
                item["kind"],
                item["source_dialect"],
                item["target_dialect"],
                item["source_sql"],
            )
        )
        pairs_by_dialect[dialect_name] = dialect_pairs

    return pairs_by_dialect


def copy_and_record(
    source_path: pathlib.Path,
    destination_root: pathlib.Path,
    relative_destination: str,
    source_spec: dict,
    upstream_relative_path: str,
    format_tag: str,
    entries: list[dict],
) -> None:
    """Copy a file verbatim into the corpus and record its manifest metadata.

    Args:
        source_path: Source file path in the upstream cache.
        destination_root: Target corpus root directory.
        relative_destination: Relative destination path inside the corpus.
        source_spec: Upstream source specification dictionary.
        upstream_relative_path: Path relative to the upstream repository root.
        format_tag: Logical format or dialect tag for indexing.
        entries: Accumulator list for manifest entries.
    """
    destination_path = destination_root / relative_destination
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source_path, destination_path)

    entries.append(
        {
            "path": pathlib.PurePosixPath(relative_destination).as_posix(),
            "source_id": source_spec["id"],
            "repo": source_spec["repo"],
            "commit_sha": source_spec["commit_sha"],
            "spdx_license": source_spec["spdx_license"],
            "upstream_path": pathlib.PurePosixPath(upstream_relative_path).as_posix(),
            "domain": pathlib.PurePosixPath(relative_destination).parts[0],
            "format": format_tag,
            "bytes": destination_path.stat().st_size,
            "sha256": compute_sha256(destination_path),
            "derived": False,
        }
    )


def write_text_and_record(
    content: str,
    destination_root: pathlib.Path,
    relative_destination: str,
    source_spec: dict,
    upstream_relative_path: str,
    format_tag: str,
    entries: list[dict],
    extra_metadata: dict | None = None,
) -> None:
    """Write derived UTF-8 text into the corpus and record its manifest metadata.

    Args:
        content: UTF-8 string payload to write.
        destination_root: Target corpus root directory.
        relative_destination: Relative destination path inside the corpus.
        source_spec: Upstream source specification dictionary.
        upstream_relative_path: Upstream provenance directory or file description.
        format_tag: Logical format tag for indexing.
        entries: Accumulator list for manifest entries.
        extra_metadata: Optional additional manifest fields.
    """
    destination_path = destination_root / relative_destination
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    destination_path.write_text(content, encoding="utf-8", newline="\n")

    entries.append(
        {
            "path": pathlib.PurePosixPath(relative_destination).as_posix(),
            "source_id": source_spec["id"],
            "repo": source_spec["repo"],
            "commit_sha": source_spec["commit_sha"],
            "spdx_license": source_spec["spdx_license"],
            "upstream_path": upstream_relative_path,
            "domain": pathlib.PurePosixPath(relative_destination).parts[0],
            "format": format_tag,
            "bytes": destination_path.stat().st_size,
            "sha256": compute_sha256(destination_path),
            "derived": True,
            **(extra_metadata or {}),
        }
    )


def collect_files_by_extension(
    directory: pathlib.Path,
    extensions: list[str],
) -> list[pathlib.Path]:
    """Recursively collect files matching allowed lowercase extensions in sorted order.

    Args:
        directory: Directory to walk.
        extensions: List of lowercase file extensions including leading dot.
    """
    allowed = {extension.lower() for extension in extensions}
    matched = [
        candidate
        for candidate in directory.rglob("*")
        if candidate.is_file() and candidate.suffix.lower() in allowed
    ]
    matched.sort(key=lambda item: item.as_posix())
    return matched


def copy_license_and_record(
    license_path: pathlib.Path,
    destination_root: pathlib.Path,
    source_spec: dict,
    entries: list[dict],
) -> None:
    """Copy a verified upstream root license file into the corpus licenses directory.

    Args:
        license_path: Verified upstream license file path in the checkout cache.
        destination_root: Target corpus root directory.
        source_spec: Upstream source specification dictionary.
        entries: Accumulator list for manifest entries.
    """
    relative_destination = f"licenses/{source_spec['id']}.LICENSE"
    destination_path = destination_root / relative_destination
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(license_path, destination_path)

    entries.append(
        {
            "path": relative_destination,
            "source_id": source_spec["id"],
            "repo": source_spec["repo"],
            "commit_sha": source_spec["commit_sha"],
            "spdx_license": source_spec["spdx_license"],
            "upstream_path": pathlib.PurePosixPath(
                source_spec["license_file"]
            ).as_posix(),
            "domain": "licenses",
            "format": "license",
            "bytes": destination_path.stat().st_size,
            "sha256": compute_sha256(destination_path),
            "derived": False,
        }
    )


def copy_group_and_record(
    file_paths: list[pathlib.Path],
    base_directory: pathlib.Path,
    destination_prefix: str,
    repository_directory: pathlib.Path,
    destination_root: pathlib.Path,
    source_spec: dict,
    format_tag: str | None,
    entries: list[dict],
) -> None:
    """Copy files that share a base directory and record each one.

    Args:
        file_paths: Upstream files to copy.
        base_directory: Directory that destination subpaths are relative to.
        destination_prefix: Destination directory inside the corpus.
        repository_directory: Checked-out upstream repository directory.
        destination_root: Target corpus root directory.
        source_spec: Source specification dictionary.
        format_tag: Format tag, or None to resolve it from each file extension.
        entries: Manifest entry accumulator list.
    """
    for file_path in file_paths:
        relative_subpath = file_path.relative_to(base_directory).as_posix()
        copy_and_record(
            file_path,
            destination_root,
            f"{destination_prefix}/{relative_subpath}",
            source_spec,
            file_path.relative_to(repository_directory).as_posix(),
            format_tag or resolve_format_tag(file_path, source_spec["formats"][0]),
            entries,
        )


def render_json_lines(records: list[dict]) -> str:
    """Render records as sorted-key JSON Lines text.

    Args:
        records: Ordered records to serialize.
    """
    return "".join(
        f"{json.dumps(record, ensure_ascii=False, sort_keys=True)}\n"
        for record in records
    )


def materialize_source(
    repository_directory: pathlib.Path,
    source_spec: dict,
    destination_root: pathlib.Path,
    entries: list[dict],
) -> None:
    """Materialize files from one verified repository into the corpus.

    Args:
        repository_directory: Checked-out upstream repository directory.
        source_spec: Source specification dictionary.
        destination_root: Target corpus root directory.
        entries: Manifest entry accumulator list.
    """
    strategy = source_spec["strategy"]

    if strategy == "sqlfluff_dialects":
        dialects_root = repository_directory / "test" / "fixtures" / "dialects"
        for dialect in source_spec["dialects"]:
            dialect_directory = dialects_root / dialect
            if not dialect_directory.is_dir():
                raise FileNotFoundError(
                    f"Expected dialect directory missing: {dialect_directory}"
                )

            copy_group_and_record(
                collect_files_by_extension(dialect_directory, [".sql"]),
                dialect_directory,
                f"sql/sqlfluff/{dialect}",
                repository_directory,
                destination_root,
                source_spec,
                f"sql_{dialect}",
                entries,
            )

    elif strategy == "sqlglot_pairs_and_fixtures":
        fixtures_root = repository_directory / "tests" / "fixtures"
        copy_group_and_record(
            collect_files_by_extension(fixtures_root, [".sql"]),
            fixtures_root,
            "sql/sqlglot/fixtures",
            repository_directory,
            destination_root,
            source_spec,
            "sql_optimizer",
            entries,
        )

        pairs_by_dialect = extract_sqlglot_pairs(
            repository_directory,
            source_spec["dialect_test_files"],
        )
        all_pairs = [
            pair
            for dialect in sorted(pairs_by_dialect)
            for pair in pairs_by_dialect[dialect]
        ]
        write_text_and_record(
            render_json_lines(all_pairs),
            destination_root,
            "sql/sqlglot/sql_pairs.jsonl",
            source_spec,
            "tests/dialects/test_*.py",
            "sql_transpile_pairs",
            entries,
            {"records": len(all_pairs)},
        )

    elif strategy == "files_and_directories":
        format_tag = source_spec.get("format_tag")

        for mapping in source_spec.get("files", []):
            file_path = repository_directory / mapping["src"]
            if not file_path.is_file():
                raise FileNotFoundError(f"Expected upstream file missing: {file_path}")

            copy_and_record(
                file_path,
                destination_root,
                mapping["dst"],
                source_spec,
                mapping["src"],
                format_tag or resolve_format_tag(file_path, source_spec["formats"][0]),
                entries,
            )

        for directory_rule in source_spec.get("directories", []):
            source_directory = repository_directory / directory_rule["src_dir"]
            if not source_directory.is_dir():
                raise FileNotFoundError(
                    f"Expected upstream directory missing: {source_directory}"
                )

            copy_group_and_record(
                collect_files_by_extension(
                    source_directory, directory_rule["extensions"]
                ),
                source_directory,
                directory_rule["dst_dir"],
                repository_directory,
                destination_root,
                source_spec,
                format_tag,
                entries,
            )

    else:
        raise ValueError(f"Unknown materialization strategy: {strategy}")


def decode_text(payload: bytes, encoding: str = "utf-8-sig") -> str:
    """Decode text bytes and normalize line endings to newlines.

    Args:
        payload: Raw file bytes.
        encoding: Preferred encoding, with cp1252 as the fallback.
    """
    try:
        text = payload.decode(encoding)
    except UnicodeDecodeError:
        text = payload.decode("cp1252", errors="replace")

    return text.replace("\r\n", "\n")


def drop_missing_values(record: dict) -> dict:
    """Remove keys whose value is None.

    Args:
        record: Record to clean.
    """
    return {key: value for key, value in record.items() if value is not None}


def resolve_datastage_encoding(payload: bytes) -> str:
    """Resolve the Python codec named by a DataStage export header.

    Args:
        payload: Raw .dsx file bytes.
    """
    character_set_match = DSX_CHARACTER_SET_PATTERN.search(payload[:4096])
    if character_set_match is None:
        return "utf-8-sig"

    character_set = character_set_match.group(1).decode("ascii", errors="replace")
    try:
        return codecs.lookup(character_set).name
    except LookupError:
        return "utf-8-sig"


def unescape_datastage_value(value: str) -> str:
    """Decode backslash escapes in a quoted DataStage value.

    Args:
        value: Raw text between the outer quotes.
    """
    return DSX_ESCAPE_PATTERN.sub(
        lambda match: (
            chr(int(match.group(1), 16)) if match.group(1) else match.group(2)
        ),
        value,
    )


def classify_datastage_field(
    field_name: str, record_type: str, inside_subrecord: bool
) -> str | None:
    """Map a DataStage field to an expression kind.

    Args:
        field_name: Property name in the export.
        record_type: OLEType of the enclosing record.
        inside_subrecord: Whether the field belongs to a DSSUBRECORD.
    """
    if field_name == "ParsedExpression":
        return "parsed_expression"

    if record_type == "CTrxOutput" and field_name == "Derivation":
        return "derivation"

    if record_type == "CTrxOutput" and field_name == "Constraint":
        return "constraint"

    if (
        record_type == "CTransformerStage"
        and field_name == "Expression"
        and inside_subrecord
    ):
        return "stage_variable"

    return None


def parse_xml_with_lines(
    payload: bytes,
) -> tuple[ET.Element, dict[ET.Element, int]] | None:
    """Parse XML with the start line of every element, or return None when malformed.

    Args:
        payload: Raw XML bytes.
    """
    builder = ET.TreeBuilder()
    parser = expat.ParserCreate(namespace_separator="}")
    element_lines: dict[ET.Element, int] = {}

    def handle_start(tag: str, attributes: dict[str, str]) -> None:
        """Open an element and record its line.

        Args:
            tag: Element tag.
            attributes: Element attributes.
        """
        element_lines[builder.start(tag, attributes)] = parser.CurrentLineNumber

    parser.buffer_text = True
    parser.StartElementHandler = handle_start
    parser.EndElementHandler = builder.end
    parser.CharacterDataHandler = builder.data

    try:
        parser.Parse(payload, True)
    except expat.ExpatError:
        return None

    return builder.close(), element_lines


def read_datastage_properties(element: ET.Element) -> dict[str, str]:
    """Read the direct Property children of a DataStage XML element.

    Args:
        element: Record or SubRecord element.
    """
    return {
        item.get("Name", ""): item.text or "" for item in element.findall("Property")
    }


def resolve_datastage_xml_types(job: ET.Element) -> dict[str, str]:
    """Map the record identifiers of one XML job to .dsx record types.

    Args:
        job: Job element of a DSExport document.
    """
    record_types: dict[str, str] = {}
    output_identifiers: set[str] = set()

    for record in job.findall("Record"):
        identifier = record.get("Identifier", "")
        properties = read_datastage_properties(record)
        record_types[identifier] = f"C{record.get('Type', '')}"
        if (
            record_types[identifier] == "CTransformerStage"
            or properties.get("StageType") == "CTransformerStage"
        ):
            record_types[identifier] = "CTransformerStage"
            output_identifiers.update(properties.get("OutputPins", "").split("|"))

    for identifier in output_identifiers & record_types.keys():
        record_types[identifier] = "CTrxOutput"

    return record_types


def extract_datastage_xml_records(payload: bytes) -> list[dict]:
    """Extract transformer expressions from a DataStage DSExport XML document.

    Args:
        payload: Raw XML bytes.
    """
    parsed = parse_xml_with_lines(payload)
    if parsed is None or parsed[0].tag != "DSExport":
        return []

    root, element_lines = parsed
    records: list[dict] = []

    for job in root.findall("Job"):
        record_types = resolve_datastage_xml_types(job)

        for record in job.findall("Record"):
            identifier = record.get("Identifier", "")
            record_type = record_types[identifier]
            record_name = read_datastage_properties(record).get("Name")
            owners = [record, *record.findall("Collection/SubRecord")]

            for owner in owners:
                inside_subrecord = owner is not record
                object_name = read_datastage_properties(owner).get("Name")

                for item in owner.findall("Property"):
                    expression = (item.text or "").strip()
                    expression_kind = classify_datastage_field(
                        item.get("Name", ""), record_type, inside_subrecord
                    )
                    if expression_kind is None or not expression:
                        continue

                    records.append(
                        drop_missing_values(
                            {
                                "kind": expression_kind,
                                "line": element_lines[item],
                                "job_name": job.get("Identifier"),
                                "record_identifier": identifier,
                                "record_name": record_name,
                                "record_type": record_type,
                                "object_name": object_name
                                if inside_subrecord
                                else None,
                                "expression": expression,
                            }
                        )
                    )

    return records


def extract_datastage_records(corpus_path: str, payload: bytes) -> list[dict]:
    """Extract transformer expressions from a DataStage .dsx or DSExport XML export.

    Args:
        corpus_path: Path of the file inside the corpus.
        payload: Raw file bytes.
    """
    if corpus_path.lower().endswith(".xml"):
        return extract_datastage_xml_records(payload)

    lines = decode_text(payload, resolve_datastage_encoding(payload)).split("\n")
    job: dict[str, str] = {}
    record: dict[str, str] | None = None
    subrecord: dict[str, str] | None = None
    records: list[dict] = []
    index = 0

    while index < len(lines):
        line_number = index + 1
        stripped = lines[index].strip()
        index += 1

        if stripped in ("BEGIN DSJOB", "END DSJOB"):
            job, record, subrecord = {}, None, None
            continue
        if stripped == "BEGIN DSRECORD":
            record, subrecord = {}, None
            continue
        if stripped == "BEGIN DSSUBRECORD":
            subrecord = {}
            continue
        if stripped == "END DSSUBRECORD":
            subrecord = None
            continue
        if stripped == "END DSRECORD":
            record = None
            continue

        field_match = DSX_FIELD_PATTERN.match(lines[line_number - 1])
        if field_match is None:
            continue

        field_name, quoted_value, heredoc_start = field_match.groups()
        if quoted_value is not None:
            value = unescape_datastage_value(quoted_value)
        else:
            body = [heredoc_start] if heredoc_start else []
            while index < len(lines):
                body_line = lines[index]
                index += 1
                if body_line.rstrip().endswith(DSX_HEREDOC_MARKER):
                    remainder = body_line.rstrip().removesuffix(DSX_HEREDOC_MARKER)
                    if remainder.strip():
                        body.append(remainder)
                    break
                body.append(body_line)
            value = "\n".join(body)

        if record is None:
            job.setdefault(field_name, value)
            continue

        properties = record if subrecord is None else subrecord
        properties.setdefault(field_name, value)

        expression_kind = classify_datastage_field(
            field_name, record.get("OLEType", ""), subrecord is not None
        )
        if expression_kind is None or not value.strip():
            continue

        records.append(
            drop_missing_values(
                {
                    "kind": expression_kind,
                    "line": line_number,
                    "job_name": job.get("Identifier"),
                    "record_identifier": record.get("Identifier"),
                    "record_name": record.get("Name"),
                    "record_type": record.get("OLEType"),
                    "object_name": (subrecord or {}).get("Name"),
                    "expression": value.strip(),
                }
            )
        )

    return records


class AtlToken(NamedTuple):
    """Token of an .atl export with its source offsets."""

    text: str
    start: int
    end: int


def tokenize_atl(source_text: str) -> list[AtlToken]:
    """Split .atl source into tokens without blanks and comments.

    Args:
        source_text: Decoded .atl source.
    """
    tokens: list[AtlToken] = []
    for match in ATL_TOKEN_PATTERN.finditer(source_text):
        text = match.group()
        if text in {"'", '"', "/*"}:
            raise ValueError(f"Unterminated {text} at offset {match.start()}")
        if text.isspace() or text.startswith(("#", "//", "/*")):
            continue

        tokens.append(AtlToken(text, match.start(), match.end()))

    return tokens


def find_atl_token(
    tokens: list[AtlToken], start: int, end: int, targets: frozenset[str]
) -> int | None:
    """Find the first unnested token that matches one of the target words.

    Args:
        tokens: Tokens of the export.
        start: First index to inspect.
        end: Index after the last one to inspect.
        targets: Uppercase words or symbols to find.
    """
    depth = 0
    for index in range(start, end):
        text = tokens[index].text.upper()
        if depth == 0 and text in targets:
            return index
        if text in {"(", "["}:
            depth += 1
        elif text in {")", "]"}:
            depth -= 1

    return None


def split_atl_arguments(
    tokens: list[AtlToken], start: int, end: int
) -> list[tuple[int, int]]:
    """Split a token range at its unnested commas.

    Args:
        tokens: Tokens of the export.
        start: First index of the range.
        end: Index after the last one in the range.
    """
    ranges: list[tuple[int, int]] = []
    position = start
    while position < end:
        comma = find_atl_token(tokens, position, end, frozenset({","}))
        boundary = end if comma is None else comma
        if boundary == position:
            raise ValueError(f"Empty list item at offset {tokens[position].start}")
        ranges.append((position, boundary))
        position = boundary + 1

    return ranges


def extract_atl_view(
    source_text: str, tokens: list[AtlToken], start: int, end: int
) -> list[tuple[str, dict, int, int]]:
    """Extract mappings, join conditions and filters from one Query transform.

    Args:
        source_text: Decoded .atl source.
        tokens: Tokens of the export.
        start: Index of the opening parenthesis of the output schema.
        end: Index of the closing semicolon.
    """
    schema_end = find_atl_token(tokens, start + 1, end, frozenset({")"}))
    select_index = find_atl_token(tokens, start, end, frozenset({"SELECT"}))
    from_index = find_atl_token(tokens, start, end, frozenset({"FROM"}))
    if schema_end is None or select_index is None or from_index is None:
        raise ValueError(f"Incomplete Query transform at offset {tokens[start].start}")

    first_item = select_index + 1
    if tokens[first_item].text.upper() == "DISTINCT":
        first_item += 1

    columns = split_atl_arguments(tokens, start + 1, schema_end)
    mappings = split_atl_arguments(tokens, first_item, from_index)
    if len(columns) != len(mappings):
        raise ValueError(f"Schema and SELECT differ at offset {tokens[start].start}")

    results: list[tuple[str, dict, int, int]] = []
    for (column_start, column_end), (item_start, item_end) in zip(
        columns, mappings, strict=True
    ):
        type_start = tokens[column_start].end
        results.append(
            (
                "column_mapping",
                {
                    "object_name": tokens[column_start].text.strip('"'),
                    "data_type": source_text[
                        type_start : tokens[column_end - 1].end
                    ].strip(),
                },
                item_start,
                item_end,
            )
        )

    from_end = find_atl_token(tokens, from_index, end, ATL_FROM_TERMINATORS) or end
    position = from_index
    while (
        on_index := find_atl_token(tokens, position, from_end, frozenset({"ON"}))
    ) is not None:
        position = (
            find_atl_token(tokens, on_index + 1, from_end, ATL_JOIN_TERMINATORS)
            or from_end
        )
        results.append(("join_condition", {}, on_index + 1, position))

    where_index = find_atl_token(tokens, from_index, end, frozenset({"WHERE"}))
    if where_index is not None:
        where_end = find_atl_token(tokens, where_index + 1, end, ATL_FROM_TERMINATORS)
        results.append(("filter", {}, where_index + 1, where_end or end))

    return results


def extract_atl_statements(source_text: str) -> list[dict]:
    """Extract Query transform and script expressions from .atl source.

    Args:
        source_text: Decoded .atl source.
    """
    tokens = tokenize_atl(source_text)
    end = len(tokens)
    container: str | None = None
    records: list[dict] = []
    index = 0

    while index < end:
        words = [token.text.upper() for token in tokens[index : index + 2]]
        is_view = words == ["CREATE", "VIEW"]
        is_assignment = (
            words[0].startswith("$")
            and words[1:] == ["="]
            and tokens[index - 1].text.upper() in {"BEGIN", "ELSE", ";", "{"}
        )
        if words[0] == "CREATE" and words[-1] in ATL_CONTAINER_KEYWORDS:
            container = tokens[index + 2].text.strip('"')
            index += 3
            continue
        if not is_view and not is_assignment:
            index += 1
            continue

        statement_end = find_atl_token(tokens, index, end, frozenset({";"}))
        if statement_end is None:
            raise ValueError(f"Unterminated statement at offset {tokens[index].start}")

        transform_name = tokens[index + 2].text.strip('"') if is_view else None
        found = (
            extract_atl_view(source_text, tokens, index + 3, statement_end)
            if is_view
            else [
                (
                    "script_assignment",
                    {"object_name": tokens[index].text},
                    index + 2,
                    statement_end,
                )
            ]
        )
        for kind, details, first, last in found:
            offset = tokens[first].start
            records.append(
                drop_missing_values(
                    {
                        "kind": kind,
                        "line": source_text.count("\n", 0, offset) + 1,
                        "container_name": container,
                        "transform_name": transform_name,
                        **details,
                        "expression": source_text[offset : tokens[last - 1].end],
                    }
                )
            )
        index = statement_end + 1

    return records


def extract_atl_records(corpus_path: str, payload: bytes) -> list[dict]:
    """Extract expressions from an SAP Data Services export, or none when malformed.

    Args:
        corpus_path: Path of the file inside the corpus.
        payload: Raw file bytes.
    """
    if not corpus_path.lower().endswith(".atl"):
        return []

    try:
        return extract_atl_statements(decode_text(payload))
    except (IndexError, ValueError):
        return []


def parse_container_xml(payload: bytes) -> ET.Element | None:
    """Parse an XML container, or return None when it is malformed.

    Args:
        payload: Raw XML bytes.
    """
    try:
        return ET.fromstring(payload)
    except ET.ParseError:
        return None


def extract_informatica_records(corpus_path: str, payload: bytes) -> list[dict]:
    """Extract port, router group and attribute expressions from a PowerCenter export.

    Args:
        corpus_path: Path of the file inside the corpus.
        payload: Raw file bytes.
    """
    root = parse_container_xml(payload)
    if root is None or root.tag != "POWERMART":
        return []

    records: list[dict] = []
    for transformation in root.iter("TRANSFORMATION"):
        owner = {
            "transformation_name": transformation.get("NAME", ""),
            "transformation_type": transformation.get("TYPE", ""),
        }

        for child in transformation:
            if child.tag == "TRANSFORMFIELD":
                expression = child.get("EXPRESSION", "").strip()
                if expression:
                    records.append(
                        {
                            "kind": "transform_field",
                            **owner,
                            "port_name": child.get("NAME", ""),
                            "port_type": child.get("PORTTYPE", ""),
                            "datatype": child.get("DATATYPE", ""),
                            "precision": child.get("PRECISION", ""),
                            "scale": child.get("SCALE", ""),
                            "expression": expression,
                        }
                    )

            elif child.tag == "GROUP" and transformation.get("TYPE") == "Router":
                expression = child.get("EXPRESSION", "").strip()
                if expression:
                    records.append(
                        {
                            "kind": "router_group",
                            **owner,
                            "group_name": child.get("NAME", ""),
                            "expression": expression,
                        }
                    )

            elif child.tag == "TABLEATTRIBUTE":
                attribute_name = child.get("NAME", "")
                expression = child.get("VALUE", "").strip()
                if (
                    expression
                    and attribute_name.lower() in INFORMATICA_EXPRESSION_ATTRIBUTES
                ):
                    records.append(
                        {
                            "kind": "table_attribute",
                            **owner,
                            "attribute_name": attribute_name,
                            "expression": expression,
                        }
                    )

    return records


def find_ancestor(
    element: ET.Element,
    parents: dict[ET.Element, ET.Element],
    tags: tuple[str, ...],
) -> ET.Element | None:
    """Find the closest ancestor with one of the given tags.

    Args:
        element: Starting element.
        parents: Map from each element to its parent.
        tags: Accepted ancestor tags.
    """
    current = parents.get(element)
    while current is not None and current.tag not in tags:
        current = parents.get(current)

    return current


def resolve_ssis_object_name(
    element: ET.Element,
    parents: dict[ET.Element, ET.Element],
) -> str | None:
    """Resolve the name of the SSIS object that owns an element.

    Args:
        element: Starting element, which may itself carry the name.
        parents: Map from each element to its parent.
    """
    current: ET.Element | None = element
    while current is not None:
        object_name = current.get(f"{DTS_NAMESPACE}ObjectName")
        if object_name:
            return object_name

        for child in current.findall(f"{DTS_NAMESPACE}Property"):
            if child.get(f"{DTS_NAMESPACE}Name") == "ObjectName" and child.text:
                return child.text.strip()

        current = parents.get(current)

    return None


def extract_ssis_records(corpus_path: str, payload: bytes) -> list[dict]:
    """Extract data flow, property and variable expressions from an SSIS package.

    Args:
        corpus_path: Path of the file inside the corpus.
        payload: Raw file bytes.
    """
    root = parse_container_xml(payload)
    if root is None or root.tag != f"{DTS_NAMESPACE}Executable":
        return []

    parents = {child: parent for parent in root.iter() for child in parent}
    records: list[dict] = []

    for element in root.iter():
        text = (element.text or "").strip()
        property_name = element.get(f"{DTS_NAMESPACE}Name", "")

        for attribute_name, attribute_value in element.attrib.items():
            local_attribute = attribute_name.removeprefix(DTS_NAMESPACE)
            if (
                local_attribute == attribute_name
                or not local_attribute.endswith("Expression")
                or local_attribute == "EvaluateAsExpression"
                or not attribute_value.strip()
            ):
                continue

            is_variable = element.tag == f"{DTS_NAMESPACE}Variable"
            records.append(
                drop_missing_values(
                    {
                        "kind": "variable_expression"
                        if is_variable
                        else "object_expression",
                        "component_name": resolve_ssis_object_name(element, parents),
                        "property_name": local_attribute,
                        "expression": attribute_value.strip(),
                    }
                )
            )

        is_property_expression = element.tag == f"{DTS_NAMESPACE}PropertyExpression"
        is_legacy_expression = (
            element.tag == f"{DTS_NAMESPACE}Property"
            and property_name.endswith("Expression")
            and property_name != "EvaluateAsExpression"
        )
        if text and (is_property_expression or is_legacy_expression):
            records.append(
                drop_missing_values(
                    {
                        "kind": "property_expression",
                        "component_name": resolve_ssis_object_name(element, parents),
                        "property_name": property_name,
                        "expression": text,
                    }
                )
            )

        if (
            text
            and element.tag == "property"
            and element.get("name") in ("Expression", "FriendlyExpression")
        ):
            component = find_ancestor(element, parents, ("component",))
            output = find_ancestor(element, parents, ("output",))
            column = find_ancestor(element, parents, ("outputColumn", "inputColumn"))
            records.append(
                drop_missing_values(
                    {
                        "kind": "friendly_expression"
                        if element.get("name") == "FriendlyExpression"
                        else "expression",
                        "component_name": None
                        if component is None
                        else component.get("name"),
                        "component_class_id": None
                        if component is None
                        else component.get("componentClassID"),
                        "output_name": None if output is None else output.get("name"),
                        "column_name": None
                        if column is None
                        else column.get("name") or column.get("cachedName"),
                        "data_type": None if column is None else column.get("dataType"),
                        "cached_data_type": None
                        if column is None
                        else column.get("cachedDataType"),
                        "expression": text,
                    }
                )
            )

    return records


def count_leading_tabs(line: str) -> int:
    """Count the tab characters that indent a line.

    Args:
        line: Source line.
    """
    return len(line) - len(line.lstrip("\t"))


def read_tmdl_expression(
    lines: list[str], header_index: int, header_depth: int, inline_value: str
) -> tuple[str, int]:
    """Read a TMDL expression and return it with the next unread line index.

    Args:
        lines: All lines of the TMDL file.
        header_index: Index of the line that holds the equals sign.
        header_depth: Tab depth of the header line.
        inline_value: Text after the equals sign.
    """
    cursor = header_index + 1
    body: list[str] = []
    body_depth: int | None = None

    if inline_value.startswith("```"):
        remainder = inline_value.removeprefix("```")
        if remainder.rstrip().endswith("```"):
            return remainder.rstrip().removesuffix("```").strip(), cursor

        body_depth = header_depth + 2
        body.append(remainder)
        while cursor < len(lines):
            candidate = lines[cursor].rstrip()
            cursor += 1
            if candidate.endswith("```"):
                body.append(candidate.removesuffix("```"))
                break
            body.append(candidate)

    elif inline_value.strip():
        return inline_value.strip(), cursor

    else:
        while cursor < len(lines):
            candidate = lines[cursor].rstrip()
            if candidate:
                candidate_depth = count_leading_tabs(candidate)
                if body_depth is None:
                    body_depth = min(candidate_depth, header_depth + 2)
                if candidate_depth <= header_depth or candidate_depth < body_depth:
                    break
                if body_depth == header_depth + 1 and TMDL_PROPERTY_PATTERN.match(
                    candidate.strip()
                ):
                    break
            body.append(candidate)
            cursor += 1

    indentation_limit = body_depth or 0
    dedented = [
        line[min(count_leading_tabs(line), indentation_limit) :] for line in body
    ]
    return "\n".join(dedented).strip(), cursor


def unquote_tmdl_name(name: str) -> str:
    """Remove TMDL single quotes from an object name.

    Args:
        name: Object name as written in the file.
    """
    if name.startswith("'") and name.endswith("'"):
        return name[1:-1].replace("''", "'")

    return name


def extract_tmdl_records(source_text: str) -> list[dict]:
    """Extract DAX and M expressions from a TMDL document.

    Args:
        source_text: Decoded TMDL text.
    """
    lines = source_text.split("\n")
    records: list[dict] = []
    table_name: str | None = None
    role_name: str | None = None
    partition: tuple[str, str] | None = None
    index = 0

    while index < len(lines):
        stripped = lines[index].strip()
        depth = count_leading_tabs(lines[index])
        line_number = index + 1
        header_match = TMDL_HEADER_PATTERN.match(stripped)
        source_match = re.match(r"^source\s*=\s*(.*)$", stripped)
        filter_match = re.match(r"^filterExpression\s*:\s*(.*)$", stripped)
        index += 1

        if header_match is not None:
            keyword, raw_name, inline_value = header_match.groups()
            object_name = unquote_tmdl_name(raw_name)

            if keyword == "table":
                table_name, role_name, partition = object_name, None, None
                continue
            if keyword == "role":
                table_name, role_name, partition = None, object_name, None
                continue
            if keyword == "partition":
                partition = (object_name, (inline_value or "").strip())
                continue
            if keyword == "tablePermission":
                table_name = object_name
            if inline_value is None:
                continue

            expression, index = read_tmdl_expression(
                lines, line_number - 1, depth, inline_value
            )
            kind, language = TMDL_EXPRESSION_KINDS.get(keyword, ("rls_filter", "dax"))

        elif source_match is not None and partition is not None:
            object_name, partition_type = partition
            partition = None
            if partition_type not in PARTITION_EXPRESSION_KINDS:
                continue

            expression, index = read_tmdl_expression(
                lines, line_number - 1, depth, source_match.group(1)
            )
            kind, language = PARTITION_EXPRESSION_KINDS[partition_type]

        elif filter_match is not None and role_name is not None:
            object_name = table_name or ""
            expression = filter_match.group(1).strip()
            kind, language = "rls_filter", "dax"

        else:
            continue

        if expression:
            records.append(
                drop_missing_values(
                    {
                        "kind": kind,
                        "language": language,
                        "line": line_number,
                        "table_name": table_name,
                        "role_name": role_name,
                        "object_name": object_name,
                        "expression": expression,
                    }
                )
            )

    return records


def extract_tabular_json_records(source_text: str) -> list[dict]:
    """Extract DAX and M expressions from a TMSL model document.

    Args:
        source_text: Decoded .bim JSON text.
    """
    try:
        document = json.loads(source_text)
    except json.JSONDecodeError:
        return []

    model = document.get("model") if isinstance(document, dict) else None
    if not isinstance(model, dict):
        return []

    candidates: list[tuple[str, str, str, str, str | None, str, str | list | None]] = []
    for table_index, table in enumerate(model.get("tables", [])):
        table_name = table.get("name", "")
        table_path = f"model.tables[{table_index}]"

        for collection, kind in (
            ("columns", "calculated_column"),
            ("measures", "measure"),
        ):
            for item_index, item in enumerate(table.get(collection, [])):
                candidates.append(
                    (
                        kind,
                        "dax",
                        f"{table_path}.{collection}[{item_index}].expression",
                        table_name,
                        None,
                        item.get("name", ""),
                        item.get("expression"),
                    )
                )

        for partition_index, partition in enumerate(table.get("partitions", [])):
            partition_source = partition.get("source", {})
            partition_kind = PARTITION_EXPRESSION_KINDS.get(
                partition_source.get("type", "")
            )
            if partition_kind is not None:
                candidates.append(
                    (
                        *partition_kind,
                        f"{table_path}.partitions[{partition_index}].source.expression",
                        table_name,
                        None,
                        partition.get("name", ""),
                        partition_source.get("expression"),
                    )
                )

    for role_index, role in enumerate(model.get("roles", [])):
        for permission_index, permission in enumerate(role.get("tablePermissions", [])):
            candidates.append(
                (
                    "rls_filter",
                    "dax",
                    (
                        f"model.roles[{role_index}]"
                        f".tablePermissions[{permission_index}].filterExpression"
                    ),
                    permission.get("name", ""),
                    role.get("name", ""),
                    permission.get("name", ""),
                    permission.get("filterExpression"),
                )
            )

    records: list[dict] = []
    for (
        kind,
        language,
        json_path,
        table_name,
        role_name,
        object_name,
        value,
    ) in candidates:
        expression = "\n".join(value) if isinstance(value, list) else value or ""
        if expression.strip():
            records.append(
                drop_missing_values(
                    {
                        "kind": kind,
                        "language": language,
                        "json_path": json_path,
                        "table_name": table_name,
                        "role_name": role_name,
                        "object_name": object_name,
                        "expression": expression.strip(),
                    }
                )
            )

    return records


def extract_powerbi_records(corpus_path: str, payload: bytes) -> list[dict]:
    """Extract DAX and M expressions from .dax, .tmdl and .bim files.

    Args:
        corpus_path: Path of the file inside the corpus.
        payload: Raw file bytes.
    """
    source_text = decode_text(payload)
    suffix = pathlib.PurePosixPath(corpus_path).suffix.lower()

    if suffix == ".tmdl":
        return extract_tmdl_records(source_text)

    if suffix == ".bim":
        return extract_tabular_json_records(source_text)

    expression = source_text.strip()
    if not expression:
        return []

    header_values = dict(DAX_HEADER_PATTERN.findall(expression))
    return [
        drop_missing_values(
            {
                "kind": "standalone_dax",
                "language": "dax",
                "line": 1,
                "table_name": header_values.get("Table"),
                "object_name": header_values.get(
                    "Measure", pathlib.PurePosixPath(corpus_path).stem
                ),
                "expression": expression,
            }
        )
    ]


def split_abap_statements(source_text: str) -> list[tuple[int, str]]:
    """Split ABAP source into comment-free statements with starting line numbers.

    Args:
        source_text: Decoded ABAP source.
    """
    statements: list[tuple[int, str]] = []
    characters: list[str] = []
    statement_line = 0
    line_number = 1
    mode_stack = ["code"]
    position = 0

    while position < len(source_text):
        character = source_text[position]
        end = position + 1

        if mode_stack[-1] == "template":
            if character == "\\":
                end = position + 2
            elif character == "|":
                mode_stack.pop()
            elif character == "{":
                mode_stack.append("code")

        elif character == '"' or (
            character == "*" and (position == 0 or source_text[position - 1] == "\n")
        ):
            newline_position = source_text.find("\n", position)
            position = len(source_text) if newline_position < 0 else newline_position
            continue

        elif character in "'`":
            while end < len(source_text) and source_text[end] != "\n":
                if source_text[end] != character:
                    end += 1
                elif source_text[end + 1 : end + 2] == character:
                    end += 2
                else:
                    end += 1
                    break

        elif character == "|":
            mode_stack.append("template")

        elif character == "}" and len(mode_stack) > 1:
            mode_stack.pop()

        elif character == "." and len(mode_stack) == 1:
            statement_lines = "".join(characters).split("\n")
            statement = "\n".join(
                line.rstrip() for line in statement_lines if line.strip()
            )
            if statement:
                statements.append((statement_line, statement.strip()))
            characters = []
            statement_line = 0
            position = end
            continue

        if statement_line == 0 and not character.isspace():
            statement_line = line_number

        segment = source_text[position:end]
        line_number += segment.count("\n")
        characters.append(segment)
        position = end

    return statements


def iterate_local_name(element: ET.Element, local_name: str) -> Iterator[ET.Element]:
    """Yield descendants whose tag matches a name without its XML namespace.

    Args:
        element: Element to walk.
        local_name: Tag name without a namespace.
    """
    for candidate in element.iter():
        if candidate.tag.rpartition("}")[2] == local_name:
            yield candidate


def extract_bw_transformation_records(payload: bytes) -> list[dict]:
    """Extract InfoObject mappings and ABAP field routines from a CWM XMI document.

    Args:
        payload: Raw XML bytes.
    """
    parsed = parse_xml_with_lines(payload)
    if parsed is None or parsed[0].tag != "XMI":
        return []

    root, element_lines = parsed
    names = {
        element.get("xmi.id"): element.get("name", "")
        for element in root.iter()
        if element.get("xmi.id")
    }
    records: list[dict] = []

    for transformation in iterate_local_name(root, "TransformationMap"):
        for rule in iterate_local_name(transformation, "FeatureMap"):
            sources, targets = (
                ", ".join(
                    names.get(item.get("xmi.idref"), "")
                    for holder in iterate_local_name(rule, holder_name)
                    for item in holder
                )
                for holder_name in ("FeatureMap.source", "FeatureMap.target")
            )
            owner = {
                "transformation_name": transformation.get("name", ""),
                "rule_name": rule.get("name", ""),
                "source_name": sources,
                "object_name": targets,
            }
            bodies = list(iterate_local_name(rule, "Expression.body"))
            if not bodies:
                records.append(
                    {
                        "kind": "infoobject_mapping",
                        "line": element_lines[rule],
                        **owner,
                        "expression": f"SOURCE_FIELDS-{sources}",
                    }
                )

            for body in bodies:
                first_line = element_lines[body]
                statements = split_abap_statements(body.text or "")
                if not statements:
                    continue

                records.append(
                    {
                        "kind": "field_routine",
                        "line": first_line + statements[0][0] - 1,
                        **owner,
                        "expression": "\n".join(f"{text}." for _, text in statements),
                    }
                )
                for line_number, statement in statements:
                    call_match = ABAP_CONVERSION_CALL_PATTERN.match(statement)
                    if call_match is None and not ABAP_SELECT_PATTERN.match(statement):
                        continue

                    details = (
                        {"kind": "opensql_select"}
                        if call_match is None
                        else {
                            "kind": "conversion_exit_call",
                            "function_name": call_match.group(1).upper(),
                        }
                    )
                    records.append(
                        {
                            **details,
                            "line": first_line + line_number - 1,
                            **owner,
                            "expression": statement,
                        }
                    )

    return records


def extract_abap_records(corpus_path: str, payload: bytes) -> list[dict]:
    """Extract OpenSQL statements, conversion exits or BW routines.

    Args:
        corpus_path: Path of the file inside the corpus.
        payload: Raw file bytes.
    """
    if corpus_path.lower().endswith(".xml"):
        return extract_bw_transformation_records(payload)

    is_function_group = corpus_path.startswith("abap/open_abap_core/")
    if is_function_group and ".fugr." not in corpus_path:
        return []

    records: list[dict] = []
    inside_native_sql = False

    for line_number, statement in split_abap_statements(decode_text(payload)):
        if inside_native_sql:
            inside_native_sql = ABAP_NATIVE_END_PATTERN.search(statement) is None
            continue
        if ABAP_NATIVE_START_PATTERN.match(statement):
            inside_native_sql = True
            continue

        if is_function_group:
            function_match = ABAP_CONVERSION_EXIT_PATTERN.match(statement)
            if function_match is not None:
                records.append(
                    {
                        "kind": "conversion_exit_function",
                        "line": line_number,
                        "function_name": function_match.group(1).upper(),
                    }
                )
        elif ABAP_SELECT_PATTERN.match(statement):
            records.append(
                {
                    "kind": "opensql_select",
                    "line": line_number,
                    "expression": statement,
                }
            )
        elif ABAP_WITH_PATTERN.match(statement):
            records.append(
                {
                    "kind": "opensql_with",
                    "line": line_number,
                    "expression": statement,
                }
            )

    return records


class ExtractionRule(NamedTuple):
    """Rule that maps container files to one extracted JSON Lines file."""

    destination: str
    locations: tuple[tuple[str, str], ...]
    format_tag: str
    extractor: Callable[[str, bytes], list[dict]]


EXTRACTION_RULES = (
    ExtractionRule(
        "extracted/abap_opensql.jsonl",
        (
            ("abap/sap_cheat_sheets/", ".abap"),
            ("abap/open_abap_core/", ".abap"),
            ("cleanroom/sap_bw_xmi/", ".xml"),
        ),
        "abap_opensql_records",
        extract_abap_records,
    ),
    ExtractionRule(
        "extracted/atl_expressions.jsonl",
        (("cleanroom/sap_atl/", ".atl"),),
        "atl_expression_records",
        extract_atl_records,
    ),
    ExtractionRule(
        "extracted/datastage_expressions.jsonl",
        (("etl/", ".dsx"), ("cleanroom/datastage_xml/", ".xml")),
        "datastage_expression_records",
        extract_datastage_records,
    ),
    ExtractionRule(
        "extracted/informatica_expressions.jsonl",
        (("etl/", ".xml"),),
        "informatica_expression_records",
        extract_informatica_records,
    ),
    ExtractionRule(
        "extracted/powerbi_expressions.jsonl",
        (("powerbi/", ".bim"), ("powerbi/", ".dax"), ("powerbi/", ".tmdl")),
        "powerbi_expression_records",
        extract_powerbi_records,
    ),
    ExtractionRule(
        "extracted/ssis_expressions.jsonl",
        (("etl/", ".dtsx"),),
        "ssis_expression_records",
        extract_ssis_records,
    ),
)


def materialize_extracted_expressions(
    destination_root: pathlib.Path, entries: list[dict]
) -> None:
    """Write one JSON Lines file per extraction rule from the materialized files.

    Args:
        destination_root: Target corpus root directory.
        entries: Manifest entry accumulator list.
    """
    container_entries = sorted(
        (entry for entry in entries if not entry["derived"]),
        key=lambda item: item["path"],
    )

    for rule in EXTRACTION_RULES:
        records: list[dict] = []
        contributing_entries: dict[str, dict] = {}

        for entry in container_entries:
            corpus_path = entry["path"]
            if not any(
                corpus_path.startswith(prefix) and corpus_path.lower().endswith(suffix)
                for prefix, suffix in rule.locations
            ):
                continue

            extracted = rule.extractor(
                corpus_path, (destination_root / corpus_path).read_bytes()
            )
            if extracted:
                contributing_entries[entry["source_id"]] = entry
            records.extend(
                {
                    "source_id": entry["source_id"],
                    "corpus_path": corpus_path,
                    "upstream_path": entry["upstream_path"],
                    **record,
                }
                for record in extracted
            )

        contributing_sources = [
            contributing_entries[source_id]
            for source_id in sorted(contributing_entries)
        ]
        write_text_and_record(
            render_json_lines(records),
            destination_root,
            rule.destination,
            {
                "id": EXTRACT_SOURCE_ID,
                "repo": ", ".join(item["repo"] for item in contributing_sources),
                "commit_sha": None,
                "spdx_license": " AND ".join(
                    sorted({item["spdx_license"] for item in contributing_sources})
                ),
            },
            ", ".join(f"{prefix}**/*{suffix}" for prefix, suffix in rule.locations),
            rule.format_tag,
            entries,
            {
                "records": len(records),
                "contributing_sources": [
                    {
                        "id": item["source_id"],
                        "repo": item["repo"],
                        "commit_sha": item["commit_sha"],
                        "spdx_license": item["spdx_license"],
                    }
                    for item in contributing_sources
                ],
            },
        )


def index_first_party_files(
    source_root: pathlib.Path, destination_root: pathlib.Path, entries: list[dict]
) -> None:
    """Record the clean-room fixtures and truth vectors in the manifest entries.

    Args:
        source_root: Corpus directory that holds the committed first-party files.
        destination_root: Target corpus root directory.
        entries: Manifest entry accumulator list.
    """
    for directory_name in FIRST_PARTY_DIRECTORIES:
        source_directory = source_root / directory_name
        if not source_directory.is_dir():
            raise FileNotFoundError(f"Missing first-party directory {source_directory}")

        for source_path in sorted(source_directory.rglob("*")):
            if not source_path.is_file():
                continue

            relative_path = source_path.relative_to(source_root).as_posix()
            destination_path = destination_root / relative_path
            if source_path.resolve() != destination_path.resolve():
                destination_path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source_path, destination_path)

            format_tag = next(
                (
                    tag
                    for prefix, tag in FIRST_PARTY_FORMATS
                    if relative_path.startswith(prefix)
                ),
                "documentation",
            )
            entry = {
                "path": relative_path,
                "source_id": FIRST_PARTY_SOURCE["id"],
                "repo": FIRST_PARTY_SOURCE["repo"],
                "commit_sha": FIRST_PARTY_SOURCE["commit_sha"],
                "spdx_license": FIRST_PARTY_SOURCE["spdx_license"],
                "upstream_path": f"corpus/{relative_path}",
                "domain": directory_name,
                "format": format_tag,
                "bytes": destination_path.stat().st_size,
                "sha256": compute_sha256(destination_path),
                "derived": False,
            }
            if source_path.suffix == ".jsonl":
                entry["records"] = destination_path.read_bytes().count(b"\n")
            entries.append(entry)


def render_attribution_markdown(
    sources_config: dict,
    license_verifications: dict[str, dict],
    entries: list[dict],
) -> str:
    """Render ATTRIBUTION.md summarizing every verified permissive upstream repository.

    Args:
        sources_config: Parsed corpus_sources.json dictionary.
        license_verifications: Map from source ID to license verification record.
        entries: Manifest file records.
    """
    totals_by_source = summarize_entries_by_source(entries)
    lines = [
        "# Open-Source Corpus Attribution and License Provenance",
        "",
        "Every harvested file in this corpus originates from a permissive open-source",
        "repository whose root license file was checked against the allowed SPDX",
        "license list (`MIT`, `Apache-2.0`, `BSD-2-Clause`, `BSD-3-Clause`, `ISC`,",
        "`CC0-1.0`, `Unlicense`). Copyleft, source-available, proprietary, unlicensed,",
        "and `NOASSERTION` repositories are strictly excluded. Files under `cleanroom/`",
        "and `vectors/` are first-party work of this repository.",
        "",
        "## Upstream Repositories",
        "",
        "| Repository | SPDX License | Pinned Commit SHA | Copyright Holder | License File SHA-256 | Files (Bytes) |",
        "| --- | --- | --- | --- | --- | ---: |",
    ]

    for source_spec in sources_config["sources"]:
        source_id = source_spec["id"]
        file_count, byte_count = totals_by_source.get(source_id, (0, 0))
        short_license_hash = license_verifications[source_id]["license_sha256"][:16]
        lines.append(
            f"| [{source_spec['repo']}]({source_spec['url']}) "
            f"| `{source_spec['spdx_license']}` "
            f"| `{source_spec['commit_sha']}` "
            f"| {source_spec['copyright_holder']} "
            f"| `{short_license_hash}...` "
            f"| {file_count} ({byte_count:,}) |"
        )

    lines.extend(
        [
            "",
            "## Extracted Expression Files",
            "",
            "Each file under `extracted/` holds expressions copied out of the container files",
            "above. The original licenses continue to apply to the extracted text.",
            "",
            "| File | Records | Source Repositories | SPDX Licenses |",
            "| --- | ---: | --- | --- |",
        ]
    )
    for entry in sorted(entries, key=lambda item: item["path"]):
        if entry["source_id"] == EXTRACT_SOURCE_ID:
            lines.append(
                f"| `{entry['path']}` | {entry['records']:,} "
                f"| {entry['repo']} | `{entry['spdx_license']}` |"
            )

    lines.extend(
        [
            "",
            "## First-Party Files",
            "",
            "These files were written for this repository from public vendor documentation.",
            "",
            "| File | Format | SPDX License | Bytes |",
            "| --- | --- | --- | ---: |",
        ]
    )
    for entry in sorted(entries, key=lambda item: item["path"]):
        if entry["source_id"] == FIRST_PARTY_SOURCE["id"]:
            lines.append(
                f"| `{entry['path']}` | `{entry['format']}` "
                f"| `{entry['spdx_license']}` | {entry['bytes']:,} |"
            )

    lines.extend(
        [
            "",
            "## License Notices",
            "",
            "Verbatim upstream license texts are vendored under",
            "`licenses/<source_id>.LICENSE` and verified by SHA-256 checksum on every",
            "run of `fetch_corpus.py`. All Apache-2.0 and MIT copyright notices above",
            "apply to their respective harvested files.",
            "",
        ]
    )
    return "\n".join(lines)


def summarize_entries_by_source(entries: list[dict]) -> dict[str, tuple[int, int]]:
    """Aggregate file counts and byte totals keyed by source ID.

    Args:
        entries: List of manifest file records.
    """
    totals: dict[str, list[int]] = {}
    for entry in entries:
        bucket = totals.setdefault(entry["source_id"], [0, 0])
        bucket[0] += 1
        bucket[1] += entry["bytes"]

    return {source_id: (counts[0], counts[1]) for source_id, counts in totals.items()}


def summarize_entries_by_domain(entries: list[dict]) -> dict[str, dict[str, int]]:
    """Aggregate file counts and byte totals keyed by top-level corpus directory.

    Args:
        entries: List of manifest file records.
    """
    totals: dict[str, dict[str, int]] = {}
    for entry in entries:
        bucket = totals.setdefault(entry["domain"], {"files": 0, "bytes": 0})
        bucket["files"] += 1
        bucket["bytes"] += entry["bytes"]

    return dict(sorted(totals.items()))


def build_corpus_manifest(
    sources_config: dict,
    license_verifications: dict[str, dict],
    entries: list[dict],
) -> dict:
    """Construct the manifest dictionary for the whole corpus.

    Args:
        sources_config: Parsed corpus_sources.json dictionary.
        license_verifications: Verified license records by source ID.
        entries: List of materialized file records.
    """
    sorted_entries = sorted(entries, key=lambda item: item["path"])
    totals_by_source = summarize_entries_by_source(sorted_entries)
    extracted_files, extracted_bytes = totals_by_source.get(EXTRACT_SOURCE_ID, (0, 0))
    first_party_files, first_party_bytes = totals_by_source.get(
        FIRST_PARTY_SOURCE["id"], (0, 0)
    )

    source_summaries = []
    for source_spec in sources_config["sources"]:
        source_id = source_spec["id"]
        file_count, byte_count = totals_by_source.get(source_id, (0, 0))
        source_summaries.append(
            {
                "id": source_id,
                "repo": source_spec["repo"],
                "url": source_spec["url"],
                "commit_sha": source_spec["commit_sha"],
                "spdx_license": source_spec["spdx_license"],
                "license_file": license_verifications[source_id]["license_file"],
                "license_sha256": license_verifications[source_id]["license_sha256"],
                "domain": source_spec["domain"],
                "formats": source_spec["formats"],
                "files": file_count,
                "bytes": byte_count,
            }
        )

    return {
        "schema_version": 2,
        "license_policy": {
            "allowed_spdx": sorted(ALLOWED_SPDX_LICENSES),
            "programmatic_root_license_check": True,
        },
        "source_count": len(source_summaries),
        "file_count": len(sorted_entries),
        "total_bytes": sum(item["bytes"] for item in sorted_entries),
        "domains": summarize_entries_by_domain(sorted_entries),
        "sources": source_summaries,
        "extracted": {
            "id": EXTRACT_SOURCE_ID,
            "files": extracted_files,
            "bytes": extracted_bytes,
        },
        "first_party": {
            "id": FIRST_PARTY_SOURCE["id"],
            "spdx_license": FIRST_PARTY_SOURCE["spdx_license"],
            "directories": list(FIRST_PARTY_DIRECTORIES),
            "files": first_party_files,
            "bytes": first_party_bytes,
        },
        "files": sorted_entries,
    }


def verify_corpus_manifest(
    corpus_root: pathlib.Path, manifest_path: pathlib.Path
) -> tuple[int, int]:
    """Verify every file listed in the manifest matches its recorded SHA-256 digest.

    Args:
        corpus_root: Directory containing the materialized corpus.
        manifest_path: Path to corpus_manifest.json.
    """
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Manifest not found: {manifest_path}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    verified_files = 0
    verified_bytes = 0

    for entry in manifest["files"]:
        target_path = corpus_root / entry["path"]
        if not target_path.is_file():
            raise FileNotFoundError(f"Missing corpus file: {target_path}")

        actual_bytes = target_path.stat().st_size
        if actual_bytes != entry["bytes"]:
            raise ValueError(
                f"Size mismatch for {entry['path']}: "
                f"expected {entry['bytes']}, got {actual_bytes}"
            )

        actual_sha256 = compute_sha256(target_path)
        if actual_sha256 != entry["sha256"]:
            raise ValueError(
                f"SHA-256 mismatch for {entry['path']}: "
                f"expected {entry['sha256']}, got {actual_sha256}"
            )

        verified_files += 1
        verified_bytes += actual_bytes

    if verified_files != manifest["file_count"]:
        raise ValueError(
            f"Manifest file count mismatch: expected {manifest['file_count']}, "
            f"verified {verified_files}"
        )

    expected_paths = {entry["path"] for entry in manifest["files"]}
    actual_paths = {
        candidate.relative_to(corpus_root).as_posix()
        for candidate in corpus_root.rglob("*")
        if candidate.is_file() and "__pycache__" not in candidate.parts
    }
    unexpected_files = sorted(actual_paths - expected_paths - CORPUS_METADATA_FILES)
    if unexpected_files:
        preview = ", ".join(unexpected_files[:10])
        raise ValueError(
            f"Unexpected files in {corpus_root.name} not listed in "
            f"{manifest_path.name}: {preview}"
        )

    return verified_files, verified_bytes


def clear_payload_directories(output_directory: pathlib.Path) -> None:
    """Remove the harvested and extracted directories of a previous corpus build.

    Args:
        output_directory: Target root corpus directory.
    """
    existing_directories = [
        output_directory / name
        for name in PAYLOAD_DIRECTORIES
        if (output_directory / name).exists()
    ]
    if (
        existing_directories
        and not (output_directory / "corpus_manifest.json").is_file()
    ):
        raise ValueError(
            f"Refusing to replace {existing_directories[0]}: "
            f"{output_directory} has no corpus_manifest.json"
        )

    for directory in existing_directories:
        shutil.rmtree(directory)


def resolve_sources_path(
    output_directory: pathlib.Path,
    sources_file: pathlib.Path | None = None,
) -> pathlib.Path:
    """Resolve the corpus_sources.json path for a materialization run.

    Args:
        output_directory: Target root corpus directory.
        sources_file: Optional explicit path to corpus_sources.json.
    """
    if sources_file is not None:
        return sources_file

    local_sources = output_directory / "corpus_sources.json"
    if local_sources.is_file():
        return local_sources

    return pathlib.Path(__file__).resolve().parent / "corpus_sources.json"


def build_corpus(
    output_directory: pathlib.Path,
    cache_directory: pathlib.Path,
    sources_file: pathlib.Path | None = None,
) -> None:
    """Checkout pinned repositories, verify licenses and write the corpus and manifest.

    Args:
        output_directory: Target root corpus directory.
        cache_directory: Directory for shallow sparse git clones.
        sources_file: Optional explicit path to corpus_sources.json.
    """
    sources_path = resolve_sources_path(output_directory, sources_file)
    sources_config = json.loads(sources_path.read_text(encoding="utf-8"))
    output_directory.mkdir(parents=True, exist_ok=True)
    cache_directory.mkdir(parents=True, exist_ok=True)

    checked_out_directories: dict[str, pathlib.Path] = {}
    license_verifications: dict[str, dict] = {}

    for source_spec in sources_config["sources"]:
        source_id = source_spec["id"]
        repository_directory = ensure_pinned_checkout(cache_directory, source_spec)
        license_verifications[source_id] = verify_license_file(
            repository_directory, source_spec
        )
        checked_out_directories[source_id] = repository_directory

    clear_payload_directories(output_directory)

    entries: list[dict] = []
    for source_spec in sources_config["sources"]:
        repository_directory = checked_out_directories[source_spec["id"]]
        materialize_source(repository_directory, source_spec, output_directory, entries)
        copy_license_and_record(
            repository_directory / source_spec["license_file"],
            output_directory,
            source_spec,
            entries,
        )

    index_first_party_files(
        pathlib.Path(__file__).resolve().parent, output_directory, entries
    )
    materialize_extracted_expressions(output_directory, entries)

    manifest = build_corpus_manifest(sources_config, license_verifications, entries)
    (output_directory / "corpus_manifest.json").write_text(
        f"{json.dumps(manifest, indent=2)}\n",
        encoding="utf-8",
        newline="\n",
    )
    (output_directory / "ATTRIBUTION.md").write_text(
        render_attribution_markdown(sources_config, license_verifications, entries),
        encoding="utf-8",
        newline="\n",
    )

    sys.stdout.write(
        f"corpus: {manifest['file_count']} files, {manifest['total_bytes']:,} bytes\n"
    )


def parse_arguments(argv: list[str]) -> argparse.Namespace:
    """Parse command-line arguments for fetch_corpus.py.

    Args:
        argv: Argument vector excluding program name.
    """
    default_output = pathlib.Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(
        description="Materialize and SHA-256-verify the permissive open-source corpus."
    )
    parser.add_argument(
        "--output-dir",
        type=pathlib.Path,
        default=default_output,
        help="Target root directory receiving the materialized corpus and manifest.",
    )
    parser.add_argument(
        "--sources-file",
        type=pathlib.Path,
        default=None,
        help="Path to corpus_sources.json (defaults to <output-dir>/corpus_sources.json or sibling of fetch_corpus.py).",
    )
    parser.add_argument(
        "--manifest-dir",
        type=pathlib.Path,
        default=None,
        help="Optional directory holding a reference corpus_manifest.json for --verify.",
    )
    parser.add_argument(
        "--cache-dir",
        type=pathlib.Path,
        default=pathlib.Path("/tmp/bloodglot-oss-corpus-cache"),
        help="Directory for pinned sparse upstream git checkouts.",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Verify materialized files against manifest SHA-256 checksums without fetching.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Run corpus materialization or offline SHA-256 verification.

    Args:
        argv: Optional argument list; defaults to sys.argv[1:].
    """
    arguments = parse_arguments(sys.argv[1:] if argv is None else argv)

    if arguments.verify:
        manifest_root = arguments.manifest_dir or arguments.output_dir
        file_count, byte_count = verify_corpus_manifest(
            arguments.output_dir, manifest_root / "corpus_manifest.json"
        )
        sys.stdout.write(f"verified corpus: {file_count} files, {byte_count:,} bytes\n")
        return 0

    build_corpus(
        arguments.output_dir,
        arguments.cache_dir,
        sources_file=arguments.sources_file,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
