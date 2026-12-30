"""Compares every recorded engine result with the SQL that the compiler emits now."""

from __future__ import annotations

import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import NamedTuple

import record_bigquery
import record_databricks_e4
import record_postgres
import record_snowflake
import record_trino
from record_databricks_e4 import _digest
from target_forms import FORMS_SECTION, target_vectors
from test_corpus_truth_vectors import (
    VECTORS,
    CompiledVector,
    JsonValue,
    TruthVector,
    _request_payload,
)
from test_corpus_truth_vectors import _evaluate_batch as _evaluate_vectors
from test_external_judges import (
    EXTRACTED_LANGUAGE_FILES,
    TPC_DATE_COLUMN_TYPES,
    _evaluate_batch,
    _extracted_payload,
    _read_extracted_records,
    _read_tpc_queries,
    _statement_payload,
)

LEDGER_PATH = Path(__file__).parent / "stale_cloud_records.json"
DIGEST_LENGTH = 16
MAXIMUM_LISTED_KEYS = 10
MISSING_TEXT = "<missing>"
COMPARED_SECTIONS = frozenset(
    {
        "decimal_divisions",
        "engine",
        "extracted_plans",
        "query_probes",
        "scalar_probes",
        "sqlglot_pairs",
        FORMS_SECTION,
        "tpc_h_rows",
        "tpc_plans",
        "vectors",
    }
)

type StaleRecords = dict[str, str | None]
type Ledger = dict[str, dict[str, StaleRecords]]


class RecordedEngine(NamedTuple):
    """Snapshot, probes and compile hooks of one recorded engine."""

    snapshot_path: Path
    probes: dict[str, str]
    needs_credentials: bool
    compile_forms: Callable[[], dict[str, str] | dict[str, dict[str, str]]] | None
    collect_pairs: Callable[[], list[NamedTuple]] | None
    tpch_column_types: dict[str, str] | None = None


class SectionEvidence(NamedTuple):
    """Recorded texts and current compiler texts of one snapshot section by key."""

    recorded: dict[str, str]
    current: dict[str, str]


def _flatten_probes(groups: dict[str, dict[str, str]]) -> dict[str, str]:
    """Merges grouped probe expressions into one map by probe name.

    Args:
        groups: Probe expressions by group and name.
    """
    return {key: sql for probes in groups.values() for key, sql in probes.items()}


RECORDED_ENGINES: dict[str, RecordedEngine] = {
    "bigquery": RecordedEngine(
        record_bigquery.SNAPSHOT_PATH,
        _flatten_probes(record_bigquery.SCALAR_PROBES) | record_bigquery.QUERY_PROBES,
        True,
        record_bigquery._compile_forms,
        record_bigquery.collect_table_free_bigquery_pairs,
    ),
    "databricks": RecordedEngine(
        record_databricks_e4.SNAPSHOT_PATH,
        record_databricks_e4.ENGINE_PROBES
        | record_databricks_e4.COMPILED_FORM_PROBES
        | _flatten_probes(record_databricks_e4.SCALAR_PROBES)
        | record_databricks_e4.QUERY_PROBES,
        True,
        None,
        None,
    ),
    "postgres": RecordedEngine(
        record_postgres.SNAPSHOT_PATH,
        _flatten_probes(record_postgres.SCALAR_PROBES) | record_postgres.QUERY_PROBES,
        False,
        record_postgres._compile_forms,
        record_postgres.collect_table_free_postgres_pairs,
    ),
    "snowflake": RecordedEngine(
        record_snowflake.SNAPSHOT_PATH,
        _flatten_probes(record_snowflake.SCALAR_PROBES) | record_snowflake.QUERY_PROBES,
        True,
        record_snowflake._compile_forms,
        record_snowflake.collect_table_free_snowflake_pairs,
    ),
    "trino": RecordedEngine(
        record_trino.SNAPSHOT_PATH,
        _flatten_probes(record_trino.SCALAR_PROBES)
        | record_trino.QUERY_PROBES
        | {
            key: f"{division.dividend_sql} / {division.divisor_sql}"
            for key, division in record_trino.DECIMAL_DIVISIONS.items()
        },
        False,
        record_trino._compile_forms,
        record_trino.collect_table_free_trino_pairs,
        TPC_DATE_COLUMN_TYPES,
    ),
}


def _read_ledger() -> Ledger:
    """Reads the committed list of stale cloud records."""
    return json.loads(LEDGER_PATH.read_text(encoding="utf-8"))


def keep_compiled_keys(engine: str, section: str, keys: list[str]) -> list[str]:
    """Drops the keys whose input the ledger lists as no longer compiled.

    Args:
        engine: Recorded engine name.
        section: Snapshot section name.
        keys: Recorded keys of the section.
    """
    listed = _read_ledger().get(engine, {}).get(section, {})
    return [key for key in keys if key not in listed or listed[key] is not None]


def find_stale_records(evidence: SectionEvidence) -> StaleRecords:
    """Maps each key without current evidence to a digest of its compiler text.

    Args:
        evidence: Recorded and current texts of one section.
    """
    return {
        key: _digest(evidence.current[key])[:DIGEST_LENGTH]
        if key in evidence.current
        else None
        for key in sorted(evidence.recorded.keys() | evidence.current.keys())
        if evidence.recorded.get(key) != evidence.current.get(key)
    }


def _describe_vector(response: CompiledVector) -> str:
    """Returns the emitted SQL of a vector or the reason why it has no engine run.

    Args:
        response: Batch response of the vector.
    """
    if response["status"] != "compiled":
        return response["reason_code"]
    return "secret_reference" if "SECRET(" in response["sql"] else response["sql"]


def _collect_vectors(
    engine: str, recorded: dict[str, JsonValue], vectors: list[TruthVector]
) -> SectionEvidence:
    """Collects recorded and current SQL or skip reasons of truth vectors.

    Args:
        engine: Recorded engine name.
        recorded: Recorded results and skip reasons by vector id.
        vectors: Truth vectors that the recorder runs.
    """
    responses = _evaluate_vectors(
        [{**_request_payload(vector), "target_dialect": engine} for vector in vectors]
    )
    return SectionEvidence(
        {key: result["sql"] for key, result in recorded["results"].items()}
        | recorded["skipped"],
        {key: _describe_vector(response) for key, response in responses.items()},
    )


def _collect_probes(engine: str, snapshot: dict[str, JsonValue]) -> SectionEvidence:
    """Collects recorded probe SQL and the probe SQL of the recorder.

    Args:
        engine: Recorded engine name.
        snapshot: Decoded engine snapshot.
    """
    has_forms = RECORDED_ENGINES[engine].compile_forms is not None
    scalars = {
        key: record["sql"]
        for key, record in snapshot["scalar_probes"].items()
        if not has_forms or record["group"] != "compiled_form"
    }
    queries = {
        key: record["sql"]
        for section in ("query_probes", "decimal_divisions")
        for key, record in snapshot.get(section, {}).items()
    }
    return SectionEvidence(scalars | queries, RECORDED_ENGINES[engine].probes)


def _collect_forms(engine: str, snapshot: dict[str, JsonValue]) -> SectionEvidence:
    """Collects recorded and current SQL or reason codes of the compiled forms.

    Args:
        engine: Recorded engine name.
        snapshot: Decoded engine snapshot.
    """
    compiled = RECORDED_ENGINES[engine].compile_forms()
    return SectionEvidence(
        {
            key: record["sql"] or record["reason_code"]
            for key, record in snapshot["scalar_probes"].items()
            if record["group"] == "compiled_form"
        },
        {
            key: form if isinstance(form, str) else form["sql"] or form["reason_code"]
            for key, form in compiled.items()
        },
    )


def _collect_pairs(engine: str, snapshot: dict[str, JsonValue]) -> SectionEvidence:
    """Collects recorded and current target SQL of the table-free sqlglot pairs.

    Args:
        engine: Recorded engine name.
        snapshot: Decoded engine snapshot.
    """
    field = f"{engine}_sql"
    return SectionEvidence(
        {key: record[field] for key, record in snapshot["sqlglot_pairs"].items()},
        {
            case.key: getattr(case, field)
            for case in RECORDED_ENGINES[engine].collect_pairs()
        },
    )


def _digest_tpc_queries(
    benchmark: str, engine: str, column_types: dict[str, str] | None
) -> dict[str, str]:
    """Hashes the compiled SQL of every TPC query that compiles to an engine.

    Args:
        benchmark: TPC suite name.
        engine: Recorded engine name.
        column_types: Optional declared column types.
    """
    payloads = [
        _statement_payload(query, "duckdb", engine)
        for query in _read_tpc_queries(benchmark)
    ]
    if column_types is not None:
        payloads = [payload | {"column_types": column_types} for payload in payloads]

    return {
        f"q{number}": _digest(response["sql"])
        for number, response in enumerate(_evaluate_batch(payloads), start=1)
        if response["status"] == "compiled"
    }


def _collect_extracted(
    engine: str, language: str, recorded_keys: list[str]
) -> SectionEvidence:
    """Collects recorded and current digests of one extracted language.

    Args:
        engine: Recorded engine name.
        language: Extracted language name.
        recorded_keys: Digest keys that the engine analyzed.
    """
    responses = _evaluate_batch(
        [
            _extracted_payload(record, language, engine)
            for record in _read_extracted_records(language)
        ]
    )
    current_keys = {
        f"{language}_{_digest(response['sql'])[:DIGEST_LENGTH]}"
        for response in responses
        if response["status"] == "compiled"
    }
    return SectionEvidence(
        {key: key for key in recorded_keys}, {key: key for key in current_keys}
    )


def collect_evidence(engine: str) -> dict[str, SectionEvidence]:
    """Collects recorded and current texts of every snapshot section of an engine.

    Args:
        engine: Key of RECORDED_ENGINES.
    """
    recorded_engine = RECORDED_ENGINES[engine]
    snapshot = json.loads(recorded_engine.snapshot_path.read_text(encoding="utf-8"))
    uncompared = snapshot.keys() - COMPARED_SECTIONS
    assert not uncompared, f"{engine} sections without a comparison: {uncompared}"

    sections = {
        "vectors": _collect_vectors(engine, snapshot["vectors"], VECTORS),
        "probes": _collect_probes(engine, snapshot),
    }
    if vectors := target_vectors(engine):
        recorded = snapshot.get(FORMS_SECTION, {"results": {}, "skipped": {}})
        sections[FORMS_SECTION] = _collect_vectors(engine, recorded, vectors)
    if recorded_engine.compile_forms is not None:
        sections["compiled_forms"] = _collect_forms(engine, snapshot)
    if recorded_engine.collect_pairs is not None:
        sections["sqlglot_pairs"] = _collect_pairs(engine, snapshot)
    if "tpc_h_rows" in snapshot:
        sections["tpc_h_rows"] = SectionEvidence(
            {key: record["sql_sha256"] for key, record in snapshot["tpc_h_rows"].items()},
            _digest_tpc_queries("tpc-h", engine, recorded_engine.tpch_column_types),
        )

    for benchmark, plans in snapshot.get("tpc_plans", {}).items():
        sections[f"tpc_plans/{benchmark}"] = SectionEvidence(
            plans["sql_sha256"], _digest_tpc_queries(benchmark, engine, None)
        )
    if "extracted_plans" in snapshot:
        assert snapshot["extracted_plans"].keys() == EXTRACTED_LANGUAGE_FILES.keys()
        for language, plans in snapshot["extracted_plans"].items():
            sections[f"extracted_plans/{language}"] = _collect_extracted(
                engine, language, plans["unique"]
            )
    return sections


def find_stale_sections(engine: str) -> dict[str, StaleRecords]:
    """Returns the stale records of every section that has at least one.

    Args:
        engine: Key of RECORDED_ENGINES.
    """
    stale = {
        section: find_stale_records(evidence)
        for section, evidence in collect_evidence(engine).items()
    }
    return {section: records for section, records in stale.items() if records}


def describe_mismatch(
    expected: dict[str, StaleRecords], observed: dict[str, StaleRecords]
) -> list[str]:
    """Lists the records whose observed staleness differs from the expected one.

    Args:
        expected: Accepted stale records by section.
        observed: Stale records found now by section.
    """
    lines: list[str] = []
    for section in sorted(expected.keys() | observed.keys()):
        accepted = expected.get(section, {})
        found = observed.get(section, {})
        changed = [
            key
            for key in sorted(accepted.keys() | found.keys())
            if accepted.get(key, MISSING_TEXT) != found.get(key, MISSING_TEXT)
        ]
        if changed:
            listed = ", ".join(changed[:MAXIMUM_LISTED_KEYS])
            lines.append(f"{section}: {len(changed)} records ({listed})")
    return lines


def describe_ledger() -> list[str]:
    """Counts the unproven outputs and obsolete records of each cloud engine."""
    lines: list[str] = []
    for engine, sections in _read_ledger().items():
        digests = [digest for records in sections.values() for digest in records.values()]
        obsolete = digests.count(None)
        lines.append(
            f"{engine}: {len(digests) - obsolete} compiler outputs without a live result"
            f" and {obsolete} obsolete records in {', '.join(sections)}"
            f" (just record-{engine})"
        )
    return lines


def main() -> None:
    """Writes the stale records of every cloud engine to the ledger."""
    stale = {
        engine: find_stale_sections(engine)
        for engine, recorded_engine in RECORDED_ENGINES.items()
        if recorded_engine.needs_credentials
    }
    ledger = {engine: sections for engine, sections in stale.items() if sections}
    LEDGER_PATH.write_text(
        f"{json.dumps(ledger, indent=1, sort_keys=True)}\n", encoding="utf-8"
    )
    lines = describe_ledger() or ["Every cloud record is current."]
    sys.stdout.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
