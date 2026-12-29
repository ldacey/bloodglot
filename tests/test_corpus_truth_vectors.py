"""Executable truth vectors that compare lowered SQL with vendor semantics in live DuckDB."""

from __future__ import annotations

import datetime as dt
import json
import re
import subprocess
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import NotRequired, TypedDict

import duckdb
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
VECTORS_PATH = REPO_ROOT / "corpus" / "vectors" / "e3_truth_vectors.jsonl"
EXTRACTED_DIRECTORY = REPO_ROOT / "corpus" / "extracted"

SOURCE_LANGUAGES = frozenset(
    {
        "abap",
        "atl",
        "bigquery",
        "clickhouse",
        "databricks",
        "datastage",
        "dax",
        "db2",
        "duckdb",
        "hive",
        "informatica",
        "m_query",
        "mysql",
        "netezza",
        "oracle",
        "postgres",
        "redshift",
        "sapopensql",
        "snowflake",
        "spark",
        "sqlite",
        "ssis",
        "teradata",
        "trino",
        "tsql",
    }
)
PARTLY_COVERED_LANGUAGES = frozenset({"sapopensql", "teradata", "trino"})
MIN_VECTORS = 120
MIN_VECTORS_PER_LANGUAGE = 8
MIN_MUTATION_VECTORS = 120
PLACEHOLDER_PATTERN = re.compile(r"('(?:[^']|'')*')|(?<!:):([A-Za-z_]\w*)")

type JsonValue = bool | int | float | str | dict[str, str] | None
type DuckValue = bool | int | float | str | Decimal | dt.date | dt.datetime | None


class TruthVector(TypedDict):
    """One source text with seeded rows and the rows that the vendor would return."""

    id: str
    source_lang: str
    mode: str
    text: str
    semantics: str
    setup_sql: list[str]
    eval_table: str | None
    order_by: str | None
    expected_rows: list[list[JsonValue]]
    mutation_check: bool
    naive_sql: NotRequired[str]
    column_types: NotRequired[dict[str, str]]
    param_names: NotRequired[list[str]]
    param_values: NotRequired[dict[str, str]]
    secret_param_names: NotRequired[list[str]]
    rtrim_comparisons: NotRequired[bool]
    known_defect: NotRequired[str]


class ExtractedExpression(TypedDict):
    """Fields of an extracted clean-room record that these judges read."""

    source_id: str
    expression: str


class CompiledVector(TypedDict):
    """Fields of the batch-eval response that these judges read."""

    id: str
    status: str
    sql: str
    reason_code: str


def _read_json_lines[Record](path: Path, record_type: type[Record]) -> list[Record]:
    """Reads one JSON Lines file.

    Args:
        path: File to read.
        record_type: Typed dictionary that describes each line.
    """
    text = path.read_text(encoding="utf-8")
    return [json.loads(line) for line in text.split("\n") if line]


VECTORS = _read_json_lines(VECTORS_PATH, TruthVector)
MUTATION_VECTORS = [vector for vector in VECTORS if vector["mutation_check"]]
PASSING_VECTORS = [vector for vector in VECTORS if "known_defect" not in vector]


def _vector_id(vector: TruthVector) -> str:
    """Names a parametrized test case after its vector.

    Args:
        vector: Truth vector under test.
    """
    return vector["id"]


def _parity_parameters() -> list[object]:
    """Builds one parity case per vector and marks known defects as strict xfail."""
    return [
        pytest.param(
            vector,
            id=vector["id"],
            marks=pytest.mark.xfail(
                strict=True, raises=AssertionError, reason=vector["known_defect"]
            )
            if "known_defect" in vector
            else (),
        )
        for vector in VECTORS
    ]


def _request_payload(vector: TruthVector) -> dict[str, object]:
    """Builds the batch-eval request for one vector.

    Args:
        vector: Truth vector to compile.
    """
    return {
        "id": vector["id"],
        "mode": vector["mode"],
        "source_lang": vector["source_lang"],
        "target_dialect": "duckdb",
        "text": vector["text"],
        "column_types": vector.get("column_types", {}),
        "params": vector.get("param_names", []),
        "secret_params": vector.get("secret_param_names", []),
        "rtrim_comparisons": vector.get("rtrim_comparisons", False),
    }


def _evaluate_batch(payloads: list[dict[str, object]]) -> dict[str, CompiledVector]:
    """Streams requests through one batch-eval process and keys responses by id.

    Args:
        payloads: Batch-eval requests with unique ids.
    """
    if not BINARY_PATH.exists():
        subprocess.run(["just", "cli"], cwd=REPO_ROOT, check=True)

    request_lines = "".join(f"{json.dumps(payload)}\n" for payload in payloads)
    completed = subprocess.run(
        [str(BINARY_PATH), "batch-eval", "--jsonl"],
        input=request_lines,
        capture_output=True,
        text=True,
        check=True,
    )
    responses = [json.loads(line) for line in completed.stdout.split("\n") if line]
    assert [response["id"] for response in responses] == [
        payload["id"] for payload in payloads
    ]
    return {response["id"]: response for response in responses}


@pytest.fixture(scope="module")
def compiled() -> dict[str, CompiledVector]:
    """Compiles every vector to DuckDB."""
    return _evaluate_batch([_request_payload(vector) for vector in VECTORS])


def _encode_value(value: DuckValue) -> JsonValue:
    """Encodes a DuckDB value as JSON without losing its type.

    Args:
        value: Python value returned by DuckDB.
    """
    if isinstance(value, Decimal):
        return {"decimal": format(value.normalize() + 0, "f")}

    if isinstance(value, dt.datetime):
        return {"timestamp": value.isoformat()}

    if isinstance(value, dt.date):
        return {"date": value.isoformat()}

    return value


def _comparable_value(value: JsonValue) -> str:
    """Reduces an encoded value to text that ignores numeric and temporal types.

    Args:
        value: Encoded JSON value.
    """
    if isinstance(value, dict):
        if "decimal" in value:
            return f"number:{format(Decimal(value['decimal']).normalize() + 0, 'f')}"
        if "date" in value:
            return f"timestamp:{value['date']}T00:00:00"
        return f"timestamp:{value['timestamp']}"

    if isinstance(value, int | float) and not isinstance(value, bool):
        return f"number:{format(Decimal(str(value)).normalize() + 0, 'f')}"

    return json.dumps(value)


def _comparable_rows(rows: list[list[JsonValue]]) -> list[list[str]]:
    """Reduces encoded rows to text that ignores numeric and temporal types.

    Args:
        rows: Encoded rows.
    """
    return [[_comparable_value(value) for value in row] for row in rows]


def _bind_placeholders(sql: str) -> tuple[str, set[str]]:
    """Rewrites :name placeholders outside string literals to DuckDB $name parameters.

    Args:
        sql: SQL text with optional named placeholders.
    """
    names = {
        match.group(2) for match in PLACEHOLDER_PATTERN.finditer(sql) if match.group(2)
    }
    bound_sql = PLACEHOLDER_PATTERN.sub(
        lambda match: match.group(1) or f"${match.group(2)}", sql
    )
    return bound_sql, names


def _execute_vector(vector: TruthVector, sql: str) -> list[list[JsonValue]]:
    """Runs one expression or statement over the vector's seeded rows.

    Args:
        vector: Truth vector that supplies the setup, table and ordering.
        sql: DuckDB expression or statement.
    """
    query = sql
    if vector["mode"] == "expr":
        query = f"SELECT {sql} FROM {vector['eval_table']}"
    elif vector["order_by"] is not None:
        query = f"SELECT * FROM ({sql}) AS result_rows"
    if vector["order_by"] is not None:
        query = f"{query} ORDER BY {vector['order_by']}"

    bound_query, names = _bind_placeholders(query)
    parameter_values = vector.get("param_values", {})
    parameters = {name: parameter_values[name] for name in sorted(names)}

    with duckdb.connect() as connection:
        for statement in vector["setup_sql"]:
            connection.execute(statement)
        rows = connection.execute(bound_query, parameters or None).fetchall()

    return [[_encode_value(value) for value in row] for row in rows]


def test_vectors_cover_every_merged_language() -> None:
    """Checks vector counts, unique ids and the fields that each mode needs."""
    counts = Counter(vector["source_lang"] for vector in PASSING_VECTORS)
    assert len(PASSING_VECTORS) >= MIN_VECTORS
    assert len({vector["id"] for vector in VECTORS}) == len(VECTORS)
    assert set(counts) == SOURCE_LANGUAGES
    assert all(
        counts[language] >= MIN_VECTORS_PER_LANGUAGE
        for language in SOURCE_LANGUAGES - PARTLY_COVERED_LANGUAGES
    )
    assert len(MUTATION_VECTORS) >= MIN_MUTATION_VECTORS

    for vector in VECTORS:
        assert vector["id"].startswith(f"{vector['source_lang']}_")
        assert vector["semantics"].endswith(".")
        assert vector["mutation_check"] == ("naive_sql" in vector)
        if "known_defect" in vector:
            assert vector["known_defect"].endswith(".")
            assert vector["mutation_check"]
        assert vector["mode"] in {"expr", "stmt"}
        if vector["mode"] == "expr":
            assert vector["eval_table"]
            assert vector["order_by"]


@pytest.mark.parametrize(
    ("sql", "expected_sql", "expected_names"),
    [
        (":run_id || a", "$run_id || a", {"run_id"}),
        ("a::type = :type", "a::type = $type", {"type"}),
        ("'x:name it''s :b' || :c", "'x:name it''s :b' || $c", {"c"}),
        ("(a)::VARCHAR", "(a)::VARCHAR", set()),
    ],
)
def test_placeholders_skip_literals_and_casts(
    sql: str, expected_sql: str, expected_names: set[str]
) -> None:
    """Checks that only :name placeholders become DuckDB parameters.

    Args:
        sql: SQL text to rewrite.
        expected_sql: Rewritten SQL text.
        expected_names: Parameter names found in the text.
    """
    assert _bind_placeholders(sql) == (expected_sql, expected_names)


@pytest.mark.parametrize("vector", _parity_parameters())
def test_lowered_sql_matches_vendor_rows(
    vector: TruthVector, compiled: dict[str, CompiledVector]
) -> None:
    """Executes lowered SQL in DuckDB and compares every value and type.

    A known defect fails strictly once its rows match or the source fails closed.

    Args:
        vector: Truth vector under test.
        compiled: Batch-eval responses keyed by vector id.
    """
    response = compiled[vector["id"]]
    if response["status"] != "compiled":
        pytest.fail(f"{vector['id']} did not compile: {response}")

    actual_rows = _execute_vector(vector, response["sql"])
    assert json.dumps(actual_rows) == json.dumps(vector["expected_rows"]), response[
        "sql"
    ]


@pytest.mark.parametrize("vector", MUTATION_VECTORS, ids=_vector_id)
def test_naive_translation_returns_other_rows(vector: TruthVector) -> None:
    """Checks that a plausible wrong lowering runs and returns different values.

    Args:
        vector: Truth vector with a wrong lowering in naive_sql.
    """
    naive_rows = _comparable_rows(_execute_vector(vector, vector["naive_sql"]))
    assert naive_rows != _comparable_rows(vector["expected_rows"])


def test_secret_parameters_stay_references(
    compiled: dict[str, CompiledVector],
) -> None:
    """Checks that a secret parameter is only emitted as a SECRET reference.

    Args:
        compiled: Batch-eval responses keyed by vector id.
    """
    secret_vectors = [vector for vector in VECTORS if "secret_param_names" in vector]
    assert secret_vectors

    for vector in secret_vectors:
        sql = compiled[vector["id"]]["sql"]
        for name in vector["secret_param_names"]:
            bare_name = name.lstrip("$")
            assert f"SECRET('{bare_name}')" in sql
            assert bare_name not in sql.replace(f"SECRET('{bare_name}')", "")


@pytest.mark.parametrize(
    ("source_lang", "secret_name", "staged_count"),
    [("atl", "$G_API_SECRET", 2), ("datastage", "DB_PASS", 0)],
)
def test_clean_room_expressions_compile(
    source_lang: str, secret_name: str, staged_count: int
) -> None:
    """Checks that every extracted clean-room expression compiles or needs a lookup.

    Args:
        source_lang: Frontend that reads the expressions.
        secret_name: Secret parameter used by the fixture.
        staged_count: Number of lookup expressions in the fixture.
    """
    path = EXTRACTED_DIRECTORY / f"{source_lang}_expressions.jsonl"
    expressions = [
        record["expression"]
        for record in _read_json_lines(path, ExtractedExpression)
        if record["source_id"] == "bloodglot_cleanroom"
    ]
    responses = _evaluate_batch(
        [
            {
                "id": str(index),
                "mode": "expr",
                "source_lang": source_lang,
                "target_dialect": "duckdb",
                "text": expression,
                "secret_params": [secret_name],
            }
            for index, expression in enumerate(expressions)
        ]
    )

    statuses = Counter(response["status"] for response in responses.values())
    assert statuses["needs_stage"] == staged_count
    assert statuses["compiled"] == len(expressions) - staged_count > 0
    secret_reference = f"SECRET('{secret_name.lstrip('$')}')"
    assert any(secret_reference in response["sql"] for response in responses.values())
