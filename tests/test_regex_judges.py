"""Judges that compare lowered regular expressions with references for each source engine."""

from __future__ import annotations

import random
import re
from collections.abc import Iterator

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from test_external_judges import (
    BatchEvaluatorClient,
    BatchResponse,
    _evaluate_batch,
    _statement_payload,
)

LINE_SEPARATOR = chr(0x2028)
LINE_ENDS = "\n\r" + chr(0x85) + LINE_SEPARATOR + chr(0x2029)
JAVA_DOT = f"[^{LINE_ENDS}]"
JAVA_END = rf"(?=(?:\r\n|[{LINE_ENDS}])?\Z)(?<!\r(?=\n))"
TEXTS = (
    "",
    "a",
    "ab",
    "aab-12",
    "12",
    "12\n",
    "12\r\n",
    "a\r",
    "a\r\n",
    "a\nb",
    f"a{LINE_SEPARATOR}b",
    f"a{LINE_SEPARATOR}",
    "a\x0bb",
    "a \t b",
    "é1é",
    "٣a",
    "a.b$c",
    "x_y z",
    "bbaabb",
    "-1.50-",
    "\n",
    "\r\n",
    None,
)
ATOMS = (
    "a",
    "b",
    "1",
    "-",
    " ",
    "é",
    ".",
    r"\.",
    r"\d",
    r"\D",
    r"\w",
    r"\W",
    r"\s",
    r"\S",
    r"\n",
    "[ab]",
    "[^a]",
    "[0-9]",
    "[a-z]",
    r"[\s,-]",
    r"[^\d\s]",
    r"[\w.]",
)
QUANTIFIERS = ("", "", "", "*", "+", "?", "{2}", "{1,2}", "{1,}")
RANDOM_PATTERNS = 3000
MIN_COMPILED_MATCHES = 2000
MIN_COMPILED_REPLACEMENTS = 400


@pytest.fixture(scope="module")
def texts() -> Iterator[duckdb.DuckDBPyConnection]:
    """Provides a DuckDB database with every sample text."""
    connection = duckdb.connect()
    connection.execute("CREATE TABLE texts (row_id INT, v VARCHAR)")
    connection.executemany("INSERT INTO texts VALUES (?, ?)", list(enumerate(TEXTS)))
    yield connection
    connection.close()


def _quote(text: str) -> str:
    """Writes text as a string literal of a dialect with backslash escapes.

    Args:
        text: Literal text.
    """
    escaped = text.replace("\\", "\\\\").replace("'", "\\'")
    return "'" + escaped.replace("\n", "\\n").replace("\r", "\\r") + "'"


def _java_pattern(pattern: str) -> re.Pattern[str]:
    """Builds the Python pattern that follows the documented Java rules.

    Args:
        pattern: Java pattern from the grammar of this module.
    """
    tokens = re.findall(r"\\.|\[(?:\\.|[^\]\\])*\]|.", pattern, flags=re.DOTALL)
    translated = {".": JAVA_DOT, "$": JAVA_END, r"\z": r"\Z"}
    return re.compile(
        "".join(translated.get(token, token) for token in tokens), re.ASCII
    )


def _random_pattern(generator: random.Random, allows_choice: bool) -> str:
    """Builds one pattern from the shared grammar.

    Args:
        generator: Seeded random source.
        allows_choice: Whether alternation and repeated groups may appear.
    """
    parts = [
        generator.choice(ATOMS) + generator.choice(QUANTIFIERS)
        for _ in range(generator.randint(1, 4))
    ]
    if generator.random() < 0.4:
        start = generator.randrange(len(parts))
        parts[start] = f"({parts[start]}"
        end = generator.randrange(start, len(parts))
        parts[end] += ")"
        if allows_choice and generator.random() < 0.5:
            parts[end] += generator.choice(("+", "?", "{2}"))
    if allows_choice and generator.random() < 0.3:
        parts.insert(generator.randint(1, len(parts)), "|")
    prefix = "^" if generator.random() < 0.3 else ""
    suffix = "$" if generator.random() < 0.3 else ""
    return prefix + "".join(parts) + suffix


def _patterns(seed: int, allows_choice: bool) -> list[str]:
    """Returns distinct random patterns in a stable order.

    Args:
        seed: Seed of the random source.
        allows_choice: Whether alternation and repeated groups may appear.
    """
    generator = random.Random(seed)
    return sorted(
        {_random_pattern(generator, allows_choice) for _ in range(RANDOM_PATTERNS)}
    )


def _compile_all(source: str, target: str, queries: list[str]) -> list[BatchResponse]:
    """Compiles many queries in one batch.

    Args:
        source: Source dialect.
        target: Target dialect.
        queries: Source queries.
    """
    return _evaluate_batch([_statement_payload(sql, source, target) for sql in queries])


def _column(connection: duckdb.DuckDBPyConnection, sql: str) -> list[object]:
    """Runs a query over the sample texts and returns its value for each text.

    Args:
        connection: DuckDB database with the sample texts.
        sql: Lowered query with a row id and one value.
    """
    return [value for _, value in sorted(connection.execute(sql).fetchall())]


def _marked(reference: re.Pattern[str]) -> list[str | None]:
    """Marks every match of a pattern in each sample text.

    Args:
        reference: Reference pattern.
    """
    return [
        None if text is None else reference.sub(lambda match: f"<{match[0]}>", text)
        for text in TEXTS
    ]


def _found(reference: re.Pattern[str]) -> list[bool | None]:
    """Searches each sample text for a pattern.

    Args:
        reference: Reference pattern.
    """
    return [None if text is None else bool(reference.search(text)) for text in TEXTS]


def test_java_matches_equal_duckdb_matches(texts: duckdb.DuckDBPyConnection) -> None:
    """Verifies every compiled RLIKE pattern against the Java reference.

    Args:
        texts: DuckDB database with the sample texts.
    """
    patterns = _patterns(11, True)
    queries = [f"SELECT row_id, v RLIKE {_quote(p)} FROM texts" for p in patterns]
    compiled = 0
    for pattern, response in zip(
        patterns, _compile_all("databricks", "duckdb", queries), strict=True
    ):
        if response["status"] != "compiled":
            continue
        compiled += 1
        expected = _found(_java_pattern(pattern))
        assert _column(texts, response["sql"]) == expected, (pattern, response["sql"])
    assert compiled >= MIN_COMPILED_MATCHES, compiled


def test_java_replacements_equal_duckdb_replacements(
    texts: duckdb.DuckDBPyConnection,
) -> None:
    """Verifies every compiled REGEXP_REPLACE pattern against the Java reference.

    Args:
        texts: DuckDB database with the sample texts.
    """
    patterns = _patterns(13, False)
    queries = [
        f"SELECT row_id, regexp_replace(v, {_quote(p)}, '<$0>') FROM texts"
        for p in patterns
    ]
    compiled = 0
    for pattern, response in zip(
        patterns, _compile_all("databricks", "duckdb", queries), strict=True
    ):
        if response["status"] != "compiled":
            continue
        compiled += 1
        expected = _marked(_java_pattern(pattern))
        assert _column(texts, response["sql"]) == expected, (pattern, response["sql"])
    assert compiled >= MIN_COMPILED_REPLACEMENTS, compiled


@pytest.mark.parametrize("target", ["databricks", "spark"])
def test_re2_replacements_equal_the_java_reference(
    texts: duckdb.DuckDBPyConnection, target: str
) -> None:
    """Verifies the opposite direction by running the RE2 pattern and reading the Java output.

    BigQuery replaces every match, so its call runs in DuckDB with the global flag.

    Args:
        texts: DuckDB database with the sample texts.
        target: Target dialect with the Java engine.
    """
    patterns = _patterns(17, False)
    queries = [
        f"SELECT REGEXP_REPLACE(v, {_quote(p)}, {_quote(r'<\0>')}) FROM texts"
        for p in patterns
    ]
    compiled = 0
    for pattern, response in zip(
        patterns, _compile_all("bigquery", target, queries), strict=True
    ):
        if response["status"] != "compiled":
            continue
        compiled += 1
        call = sqlglot.parse_one(response["sql"], read=target).find(exp.RegexpReplace)
        assert call is not None
        assert call.args["replacement"].name == "<$0>"
        rows = texts.execute(
            r"SELECT row_id, regexp_replace(v, ?, '<\0>', 'g') FROM texts", [pattern]
        ).fetchall()
        expected = _marked(_java_pattern(call.expression.name))
        assert [value for _, value in sorted(rows)] == expected, response["sql"]
    assert compiled >= MIN_COMPILED_REPLACEMENTS, compiled


def test_snowflake_operator_matches_the_whole_text(
    texts: duckdb.DuckDBPyConnection,
) -> None:
    """Verifies the implicit anchors of the Snowflake operator in DuckDB and Java.

    Args:
        texts: DuckDB database with the sample texts.
    """
    patterns = [p for p in _patterns(19, True) if r"\s" not in p.lower()]
    queries = [f"SELECT row_id, v RLIKE {_quote(p)} FROM texts" for p in patterns]
    lowered = _compile_all("snowflake", "duckdb", queries)
    java = _compile_all("snowflake", "databricks", queries)
    compiled = 0
    for pattern, response, java_response in zip(patterns, lowered, java, strict=True):
        assert response["status"] == java_response["status"], pattern
        if response["status"] != "compiled":
            continue
        compiled += 1
        body = pattern.removesuffix("$")
        whole = re.compile(rf"(?:{body})\Z", re.ASCII)
        expected = [None if t is None else bool(whole.match(t)) for t in TEXTS]
        assert _column(texts, response["sql"]) == expected, (pattern, response["sql"])

        operator = sqlglot.parse_one(java_response["sql"], read="databricks").find(
            exp.RegexpLike
        )
        assert operator is not None
        assert _found(_java_pattern(operator.expression.name)) == expected, pattern
    assert compiled >= MIN_COMPILED_REPLACEMENTS, compiled


@pytest.mark.parametrize(
    ("pattern", "text"), [("a$", "a\n"), (r"a\sb", "a\x0bb"), ("^12$", "12\r\n")]
)
def test_unchanged_patterns_would_change_the_result(
    evaluator: BatchEvaluatorClient, pattern: str, text: str
) -> None:
    """Verifies that a pattern that is copied without a rewrite gives another result.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        pattern: Java pattern.
        text: Text that shows the difference.
    """
    (naive,) = duckdb.execute("SELECT regexp_matches(?, ?)", [text, pattern]).fetchone()
    expected = bool(_java_pattern(pattern).search(text))
    assert naive != expected

    sql = f"SELECT {_quote(text)} RLIKE {_quote(pattern)}"
    response = evaluator.evaluate(
        {"id": "regex", **_statement_payload(sql, "databricks", "duckdb")}
    )
    if response["status"] == "compiled":
        assert duckdb.execute(response["sql"]).fetchall() == [(expected,)]
    else:
        assert response["reason_code"] == "unsupported_construct"


@pytest.mark.parametrize("negated", [False, True])
def test_snowflake_target_searches_with_an_instr_call(
    evaluator: BatchEvaluatorClient, negated: bool
) -> None:
    """Verifies the search form and the class spelling of a Snowflake target.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
        negated: Whether the operator is negated.
    """
    operator = "NOT RLIKE" if negated else "RLIKE"
    sql = f"SELECT v {operator} {_quote(r'^\d+[\s-]')} FROM texts"
    response = evaluator.evaluate(
        {"id": "regex", **_statement_payload(sql, "databricks", "snowflake")}
    )
    comparison = sqlglot.parse_one(response["sql"], read="snowflake").expressions[0]
    assert isinstance(comparison, exp.EQ if negated else exp.GT)
    assert comparison.expression.name == "0"
    assert isinstance(comparison.this, exp.RegexpInstr)
    assert comparison.this.expression.name == r"^\d+[[:space:]-]"
