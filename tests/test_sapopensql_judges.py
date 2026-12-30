"""Standalone judges for unstripped SAP ABAP OpenSQL compilation, lineage, and live DuckDB execution."""

from __future__ import annotations

import datetime as dt
import json
import re
import subprocess
from collections import Counter
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import TypedDict

import duckdb
import pytest
import sqlglot
from sqlglot import exp

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
EXTRACTED_PATH = REPO_ROOT / "corpus" / "extracted" / "abap_opensql.jsonl"
VERIFIED_TARGETS = (
    "duckdb",
    "databricks",
    "spark",
    "snowflake",
    "postgres",
    "trino",
    "bigquery",
)


class DiagnosticItem(TypedDict):
    """Structured diagnostic emitted by bloodglot."""

    code: str
    span_start: int
    span_end: int
    message: str


class EvalResponse(TypedDict):
    """Batch-eval JSON response fields inspected by these judges."""

    id: str
    status: str
    sql: str
    physical_tables: list[str]
    used_columns: list[str]
    diagnostics: list[DiagnosticItem]
    reason_code: str


class OpenSqlBatchClient:
    """Persistent subprocess client sending unstripped sapopensql statements to batch-eval."""

    def __init__(self, binary_path: Path) -> None:
        """Starts a persistent bloodglot batch-eval subprocess.

        Args:
            binary_path: Path to the compiled bloodglot CLI binary.
        """
        self._process = subprocess.Popen(
            [str(binary_path), "batch-eval", "--jsonl"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    def evaluate(
        self,
        text: str,
        target_dialect: str = "duckdb",
        **options: object,
    ) -> EvalResponse:
        """Compiles one unstripped SAP OpenSQL statement.

        Args:
            text: Unstripped SAP ABAP OpenSQL source text.
            target_dialect: Verified target SQL dialect name.
            **options: Optional request overrides such as column_types.
        """
        assert self._process.stdin is not None
        assert self._process.stdout is not None
        payload: dict[str, object] = {
            "id": "sapopensql",
            "mode": "stmt",
            "source_lang": "sapopensql",
            "target_dialect": target_dialect,
            "text": text,
            **options,
        }
        self._process.stdin.write(json.dumps(payload) + "\n")
        self._process.stdin.flush()
        line = self._process.stdout.readline()
        assert line, "bloodglot batch-eval subprocess closed unexpectedly"
        return json.loads(line)

    def compile_sql(
        self,
        text: str,
        target_dialect: str = "duckdb",
        **options: object,
    ) -> str:
        """Compiles unstripped SAP OpenSQL and asserts compiled status.

        Args:
            text: Unstripped SAP ABAP OpenSQL source text.
            target_dialect: Verified target SQL dialect name.
            **options: Optional request overrides.
        """
        response = self.evaluate(text, target_dialect, **options)
        assert response["status"] == "compiled", (
            target_dialect,
            text,
            response["reason_code"],
            response["diagnostics"],
        )
        return response["sql"]

    def close(self) -> None:
        """Closes the batch-eval subprocess."""
        assert self._process.stdin is not None
        self._process.stdin.close()
        self._process.wait(timeout=10)


@pytest.fixture(scope="module")
def sap_client() -> Iterator[OpenSqlBatchClient]:
    """Provides one persistent OpenSqlBatchClient for the module."""
    if not BINARY_PATH.exists():
        pytest.skip("build/bloodglot is missing; run just cli")
    client = OpenSqlBatchClient(BINARY_PATH)
    yield client
    client.close()


def to_duckdb_params(sql: str) -> str:
    """Converts `:name` placeholders to DuckDB `$name` parameter syntax.

    Args:
        sql: Emitted DuckDB SQL string.
    """
    return re.sub(r"(?<![:\w\[\])]):([A-Za-z_]\w*)", r"$\1", sql)


def assert_valid_target_sql(sql: str, target_dialect: str) -> None:
    """Asserts that emitted SQL parses cleanly in sqlglot and never as exp.Command.

    Args:
        sql: Emitted target SQL string.
        target_dialect: Target SQL dialect name.
    """
    check_sql = to_duckdb_params(sql) if target_dialect == "duckdb" else sql
    parsed = sqlglot.parse_one(check_sql, read=target_dialect)
    assert parsed is not None
    assert not isinstance(parsed, exp.Command), (target_dialect, sql)


def scan_outer_clauses(query: str) -> list[str]:
    """Splits an ABAP query into outer words, folding each parenthesized group into its word.

    Args:
        query: Unstripped OpenSQL SELECT or WITH statement.
    """
    words: list[str] = []
    depth = 0
    for token in re.findall(r"'(?:[^']|'')*'|`(?:[^`]|``)*`|[(),]|[^\s(),'`]+", query.rstrip(" .\n")):
        if depth > 0:
            words[-1] += f" {token}"
        elif token == "(" and words and words[-1] not in {",", "INTO"}:
            words[-1] += token
        else:
            words.append(token)
        depth += (token == "(") - (token == ")")
    return words


def read_source_projection(query: str) -> tuple[list[list[str]], int | None]:
    """Reads the column list and the parenthesized INTO target count of an ABAP query.

    Args:
        query: Unstripped OpenSQL SELECT or WITH statement.
    """
    words = scan_outer_clauses(query)
    upper_words = [word.upper() for word in words]
    first = upper_words.index("SELECT") + 1
    while upper_words[first] in {"SINGLE", "DISTINCT", "FOR", "UPDATE"}:
        first += 1
    if upper_words[first] == "FROM":
        first = upper_words.index("FIELDS") + 1
    clause_words = {
        "FROM", "INTO", "APPENDING", "WHERE", "GROUP", "HAVING", "ORDER", "UP",
        "OFFSET", "BYPASSING", "UNION", "INTERSECT", "EXCEPT", "%_HINTS",
    }
    last = next(
        (index for index in range(first, len(words)) if upper_words[index] in clause_words),
        len(words),
    )

    columns: list[list[str]] = [[]]
    for word in words[first:last]:
        if word == ",":
            columns.append([])
        else:
            columns[-1].append(word)
    if len(columns) == 1 and "AS" not in upper_words[first:last]:
        plain = re.compile(r"[\w~/]+|(?:COUNT|SUM|MIN|MAX|AVG)\(.*\)", re.IGNORECASE)
        if all(plain.fullmatch(word) for word in columns[0]):
            columns = [[word] for word in columns[0]]

    targets = None
    for index in range(len(words) - 1):
        if upper_words[index] == "INTO" and words[index + 1].startswith("("):
            targets = words[index + 1].count(",") + 1
    return columns, targets


def assert_projection_width(query: str, sql: str, target_dialect: str) -> None:
    """Asserts that emitted SQL returns one column per source column and INTO target.

    Args:
        query: Unstripped OpenSQL SELECT or WITH statement.
        sql: Emitted target SQL string.
        target_dialect: Target SQL dialect name.
    """
    source_columns, into_targets = read_source_projection(query)
    check_sql = to_duckdb_params(sql) if target_dialect == "duckdb" else sql
    emitted = sqlglot.parse_one(check_sql, read=target_dialect)
    assert len(emitted.selects) == len(source_columns), (query, sql)
    assert into_targets in (None, len(source_columns)), query


def load_opensql_corpus() -> list[str]:
    """Loads all unstripped OpenSQL SELECT and WITH statements from the committed corpus."""
    records = [
        json.loads(line)
        for line in EXTRACTED_PATH.read_text(encoding="utf-8").splitlines()
    ]
    return [
        record["expression"]
        for record in records
        if record["kind"] in ("opensql_select", "opensql_with")
    ]


@pytest.mark.parametrize("target_dialect", VERIFIED_TARGETS)
def test_unstripped_corpus_sweep_across_all_seven_targets(
    sap_client: OpenSqlBatchClient,
    target_dialect: str,
) -> None:
    """Sweeps all 324 unstripped OpenSQL corpus queries with zero regex stripping.

    Args:
        sap_client: Persistent sapopensql batch-eval client.
        target_dialect: Verified target SQL dialect name.
    """
    queries = load_opensql_corpus()
    assert len(queries) == 324

    statuses: Counter[str] = Counter()
    reasons: Counter[str] = Counter()
    for query in queries:
        response = sap_client.evaluate(query, target_dialect)
        statuses[response["status"]] += 1
        if response["status"] == "compiled":
            assert_valid_target_sql(response["sql"], target_dialect)
            assert_projection_width(query, response["sql"], target_dialect)
        else:
            code = response["reason_code"]
            assert code, query
            reasons[code] += 1
            assert code not in {
                "parse_unexpected_token",
                "parse_incomplete",
                "lex_invalid_character",
                "lex_unterminated",
            }, (target_dialect, code, response["diagnostics"], query)

    assert statuses["compiled"] >= 175, (target_dialect, statuses, reasons)


def test_projection_width_judge_rejects_a_lost_column(sap_client: OpenSqlBatchClient) -> None:
    """Checks that the width judge accepts compiled classic SQL and rejects a dropped column.

    Args:
        sap_client: Persistent sapopensql batch-eval client.
    """
    query = "SELECT SINGLE bukrs waers FROM t001 INTO (lv_bukrs, lv_waers) WHERE bukrs = '1000'."
    assert_projection_width(query, sap_client.compile_sql(query), "duckdb")
    with pytest.raises(AssertionError):
        assert_projection_width(query, "SELECT bukrs AS waers FROM t001 LIMIT 1", "duckdb")


@pytest.mark.parametrize(
    ("call", "expected_type", "expected_values"),
    [
        ("AVG( amount AS DEC( 14,2 ) )", "DECIMAL(14,2)", [Decimal("0.33")]),
        ("STRING_AGG( label, ', ' ORDER BY label DESCENDING )", "VARCHAR", ["c, b, a"]),
        ("div( amount, 2 )", "INTEGER", [-3, 2, 2]),
        ("mod( amount, 2 )", "INTEGER", [-1, 0, 0]),
        ("division( -1005, 1000, 2 )", "DECIMAL(3,2)", [Decimal("-1.01")] * 3),
        ("locate( label, 'b' )", "BIGINT", [0, 0, 1]),
        ("concat_with_space( label, label, 2 )", "VARCHAR", ["a  a", "b  b", "c  c"]),
        ("extract_year( utclong`2024-01-11T10:21:32,2` )", "BIGINT", [2024] * 3),
        ("extract_month( utclong`2024-01-11T10:21:32,2` )", "BIGINT", [1] * 3),
        ("extract_day( utclong`2024-01-11T10:21:32,2` )", "BIGINT", [11] * 3),
        ("extract_hour( utclong`2024-01-11T10:21:32,2` )", "BIGINT", [10] * 3),
        ("extract_minute( utclong`2024-01-11T10:21:32,2` )", "BIGINT", [21] * 3),
        ("extract_second( utclong`2024-01-11T10:21:32,2` )", "BIGINT", [32] * 3),
    ],
)
def test_each_lowered_builtin_returns_the_abap_value_in_live_duckdb(
    sap_client: OpenSqlBatchClient,
    call: str,
    expected_type: str,
    expected_values: list[object],
) -> None:
    """Executes one ABAP builtin over three rows and checks its values and type.

    Args:
        sap_client: Persistent sapopensql batch-eval client.
        call: ABAP SQL builtin call.
        expected_type: DuckDB type of the result.
        expected_values: Result values in ascending order.
    """
    sql = sap_client.compile_sql(f"SELECT {call} AS result FROM zdemo_abap_item INTO TABLE @DATA(res).")

    with duckdb.connect() as connection:
        connection.execute(
            "CREATE TABLE zdemo_abap_item AS "
            "SELECT * FROM (VALUES (-7, 'a'), (4, 'b'), (4, 'c')) AS item(amount, label)"
        )
        rows = connection.execute(
            f"SELECT result, typeof(result) FROM ({sql}) ORDER BY result"
        ).fetchall()
    assert rows == [(value, expected_type) for value in expected_values]


@pytest.mark.parametrize("time_zone", ["America/New_York", "Asia/Tokyo"])
@pytest.mark.parametrize("target_dialect", ["duckdb", "snowflake", "postgres", "trino", "bigquery"])
def test_utcl_current_is_a_plain_utc_timestamp_in_any_session_zone(
    sap_client: OpenSqlBatchClient, target_dialect: str, time_zone: str
) -> None:
    """Runs UTCL_CURRENT on DuckDB after a sqlglot transpile and compares it with the Python UTC clock.

    test_spark_parity.py runs the Databricks and Spark form on Spark, because DuckDB has no such interval product.

    Args:
        sap_client: Persistent sapopensql batch-eval client.
        target_dialect: Target SQL dialect name that sqlglot can move to DuckDB.
        time_zone: DuckDB session time zone.
    """
    sql = sap_client.compile_sql(
        "SELECT seen_at, utcl_current( ) AS result FROM zdemo_abap_item "
        "WHERE seen_at < utcl_current( ) INTO TABLE @DATA(res).",
        target_dialect,
    )
    executable = sqlglot.transpile(sql, read=target_dialect, write="duckdb")[0]

    utc_now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    an_hour = dt.timedelta(hours=1)
    with duckdb.connect() as connection:
        connection.execute(f"SET TimeZone = '{time_zone}'")
        connection.execute("CREATE TABLE zdemo_abap_item (seen_at TIMESTAMP)")
        connection.executemany(
            "INSERT INTO zdemo_abap_item VALUES (?)", [(utc_now - an_hour,), (utc_now + an_hour,)]
        )
        rows = connection.execute(
            f"SELECT seen_at, result, typeof(result) FROM ({executable})"
        ).fetchall()

    assert [row[0] for row in rows] == [utc_now - an_hour]
    assert rows[0][2] == "TIMESTAMP"
    assert abs(rows[0][1] - utc_now) < dt.timedelta(seconds=30)


def test_live_duckdb_execution_of_unstripped_opensql_semantics(
    sap_client: OpenSqlBatchClient,
) -> None:
    """Executes compiled unstripped SAP OpenSQL queries live in DuckDB and verifies exact rows.

    Args:
        sap_client: Persistent sapopensql batch-eval client.
    """
    connection = duckdb.connect()
    connection.execute(
        """
        CREATE TABLE zdemo_abap_carr (
            carrid VARCHAR,
            carrname VARCHAR,
            currcode VARCHAR
        );
        INSERT INTO zdemo_abap_carr VALUES
            ('AA', 'American Airlines', 'USD'),
            ('AZ', 'Alitalia', 'EUR'),
            ('DL', 'Delta Air Lines', 'USD'),
            ('JL', 'Japan Airlines', 'JPY'),
            ('LH', 'Lufthansa', 'EUR');

        CREATE TABLE zdemo_abap_flsch (
            carrid VARCHAR,
            connid VARCHAR,
            cityfrom VARCHAR,
            cityto VARCHAR,
            fltime INTEGER
        );
        INSERT INTO zdemo_abap_flsch VALUES
            ('LH', '0400', 'FRANKFURT', 'NEW YORK', 460),
            ('LH', '0402', 'FRANKFURT', 'NEW YORK', 455),
            ('AA', '0017', 'NEW YORK', 'SAN FRANCISCO', 360),
            ('DL', '0106', 'NEW YORK', 'FRANKFURT', 480);

        CREATE TABLE zdemo_abap_target (
            carrid VARCHAR,
            carrname VARCHAR
        );
        """
    )

    single_sql = sap_client.compile_sql(
        "SELECT SINGLE carrid, carrname FROM zdemo_abap_carr "
        "ORDER BY carrid ASCENDING INTO @DATA(wa)."
    )
    assert connection.execute(single_sql).fetchall() == [("AA", "American Airlines")]

    for classic_query in (
        "SELECT SINGLE carrid currcode FROM zdemo_abap_carr INTO (lv_carrid, lv_currcode) WHERE carrid = 'LH'.",
        "SELECT SINGLE carrid currcode INTO (lv_carrid, lv_currcode) FROM zdemo_abap_carr WHERE carrid = 'LH'.",
    ):
        classic = connection.execute(sap_client.compile_sql(classic_query))
        assert [column[0] for column in classic.description] == ["carrid", "currcode"]
        assert classic.fetchall() == [("LH", "EUR")]

    locate_sql = sap_client.compile_sql(
        "SELECT carrid, locate( carrname, 'l' ) AS pos FROM zdemo_abap_carr "
        "ORDER BY carrid INTO TABLE @DATA(positions)."
    )
    assert connection.execute(locate_sql).fetchall() == [
        ("AA", 13),
        ("AZ", 2),
        ("DL", 3),
        ("JL", 10),
        ("LH", 0),
    ]

    fields_sql = sap_client.compile_sql(
        "SELECT FROM zdemo_abap_carr "
        "FIELDS carrid, carrname "
        "WHERE currcode = char`EUR` "
        "ORDER BY carrid DESCENDING "
        "INTO TABLE @DATA(it_eur) "
        "BYPASSING BUFFER."
    )
    assert connection.execute(fields_sql).fetchall() == [
        ("LH", "Lufthansa"),
        ("AZ", "Alitalia"),
    ]

    up_to_3_sql = sap_client.compile_sql(
        "SELECT carrid FROM zdemo_abap_carr ORDER BY carrid INTO TABLE @DATA(top3) UP TO 3 ROWS."
    )
    assert connection.execute(up_to_3_sql).fetchall() == [("AA",), ("AZ",), ("DL",)]

    up_to_0_sql = sap_client.compile_sql(
        "SELECT carrid FROM zdemo_abap_carr ORDER BY carrid INTO TABLE @DATA(all_rows) UP TO 0 ROWS."
    )
    assert len(connection.execute(up_to_0_sql).fetchall()) == 5

    offset_sql = sap_client.compile_sql(
        "SELECT carrid FROM zdemo_abap_carr ORDER BY carrid ASCENDING INTO TABLE @DATA(off) OFFSET 3."
    )
    assert connection.execute(offset_sql).fetchall() == [("JL",), ("LH",)]

    host_sql = to_duckdb_params(
        sap_client.compile_sql(
            "SELECT SINGLE @abap_true FROM zdemo_abap_carr "
            "WHERE carrid = @<buffer>-carrid AND currcode = @lo_ctx->mv_curr "
            "INTO @DATA(exists)."
        )
    )
    assert connection.execute(
        host_sql,
        {"abap_true": "X", "buffer_carrid": "LH", "lo_ctx_mv_curr": "EUR"},
    ).fetchall() == [("X",)]

    cte_sql = sap_client.compile_sql(
        """
        WITH
          +carriers AS (
            SELECT FROM zdemo_abap_carr FIELDS carrid, carrname
          ),
          +summary( code, label, total_time ) AS (
            SELECT c~carrid, c~carrname, SUM( f~fltime )
            FROM +carriers AS c
            INNER JOIN zdemo_abap_flsch AS f ON c~carrid = f~carrid
            GROUP BY c~carrid, c~carrname
          )
        SELECT code, label, total_time
        FROM +summary
        ORDER BY code ASCENDING
        INTO TABLE @DATA(cte_res).
        """
    )
    assert connection.execute(cte_sql).fetchall() == [
        ("AA", "American Airlines", 360),
        ("DL", "Delta Air Lines", 480),
        ("LH", "Lufthansa", 915),
    ]

    literals_sql = sap_client.compile_sql(
        """
        SELECT SINGLE
          char`EST` AS left,
          int4`-2` AS right,
          int8`32984723948723` AS int8,
          datn`20240111` AS date,
          dats`20240812` AS dats_val,
          tims`231256` AS tims_val,
          div( 4, 2 ) AS div,
          mod( 3, 2 ) AS mod,
          division( 1005, 1000, 2 ) AS division,
          division( -1005, 1000, 2 ) AS negative_division,
          division( dec`2.5`, 1, 0 ) AS whole_division,
          d34n`4.4` / d34n`2.2` AS ratio,
          concat_with_space( carrid, carrname, 1 ) AS concat,
          carrid && char`_` && currcode AS glued,
          extract_year( datn`20240111` ) AS yr
        FROM zdemo_abap_carr
        WHERE carrid EQ char`LH`
        INTO @DATA(expr_wa).
        """
    )
    row = connection.execute(literals_sql).fetchone()
    assert row is not None
    assert row[0] == "EST"
    assert row[1] == -2
    assert row[2] == 32984723948723
    assert row[3] == dt.date(2024, 1, 11)
    assert row[4] == "20240812"
    assert row[5] == "231256"
    assert row[6] == 2
    assert row[7] == 1
    assert row[8:11] == (Decimal("1.01"), Decimal("-1.01"), Decimal("3"))
    assert all(isinstance(value, Decimal) for value in row[8:11])
    assert row[11] == 2
    assert row[12] == "LH Lufthansa"
    assert row[13] == "LH_EUR"
    assert row[14] == 2024

    insert_values_sql = sap_client.compile_sql(
        "INSERT INTO zdemo_abap_target (carrid, carrname) VALUES ('BA', 'British Airways')."
    )
    connection.execute(insert_values_sql)
    insert_subquery_sql = sap_client.compile_sql(
        "INSERT zdemo_abap_target FROM ( SELECT carrid, carrname FROM zdemo_abap_carr WHERE carrid = 'LH' ).",
        column_types={"carrid": "VARCHAR(3)", "carrname": "VARCHAR(40)"},
    )
    connection.execute(insert_subquery_sql)
    assert connection.execute(
        "SELECT carrid, carrname FROM zdemo_abap_target ORDER BY carrid"
    ).fetchall() == [
        ("BA", "British Airways"),
        ("LH", "Lufthansa"),
    ]
    connection.close()


@pytest.mark.parametrize("target_dialect", VERIFIED_TARGETS)
def test_representative_unstripped_constructs_compile_for_every_target(
    sap_client: OpenSqlBatchClient,
    target_dialect: str,
) -> None:
    """Checks that representative unstripped OpenSQL queries compile to valid SQL on all 7 targets.

    Args:
        sap_client: Persistent sapopensql batch-eval client.
        target_dialect: Verified target SQL dialect name.
    """
    queries: list[tuple[str, dict[str, object]]] = [
        (
            "SELECT SINGLE carrid, carrname FROM zdemo_abap_carr WHERE carrid = @<buffer>-carrid INTO @DATA(wa).",
            {},
        ),
        (
            "SELECT FROM zdemo_abap_flsch FIELDS carrid, connid WHERE carrid = char`LH` ORDER BY connid DESCENDING INTO TABLE @DATA(it) UP TO 3 ROWS.",
            {},
        ),
        (
            "WITH +c(code, name) AS ( SELECT carrid, carrname FROM zdemo_abap_carr ) SELECT +c~code, +c~name FROM +c INTO TABLE @DATA(res).",
            {},
        ),
        (
            "SELECT SINGLE div( 4, 2 ) AS div, mod( 3, 2 ) AS mod, division( 1, 3, 2 ) AS ratio, concat_with_space( carrid, carrname, 1 ) AS left, datn`20240111` AS date, utclong`2024-01-01T10:01:02,2` AS utc FROM zdemo_abap_carr WHERE carrid EQ 'LH' INTO @DATA(out).",
            {},
        ),
        (
            "SELECT carrid, AVG( fltime AS DEC( 14,2 ) ) AS avg FROM zdemo_abap_flsch GROUP BY carrid INTO TABLE @DATA(agg).",
            {},
        ),
        (
            "INSERT INTO zdemo_abap_carr (carrid, carrname) VALUES ('LH', 'Lufthansa').",
            {},
        ),
        (
            "INSERT zdemo_abap_carr FROM ( SELECT carrid, carrname FROM zdemo_abap_src ).",
            {"column_types": {"carrid": "VARCHAR(3)", "carrname": "VARCHAR(40)"}},
        ),
    ]
    for query, options in queries:
        sql = sap_client.compile_sql(query, target_dialect, **options)
        assert_valid_target_sql(sql, target_dialect)


@pytest.mark.parametrize(
    ("query", "expected_reason", "expected_tables", "expected_columns"),
    [
        (
            "SELECT carrid, connid, cityfrom, cityto "
            "FROM zdemo_abap_flsch "
            "FOR ALL ENTRIES IN @cond_tab "
            "WHERE carrid = @cond_tab-carrid AND connid = @cond_tab-connid "
            "INTO TABLE @DATA(itab_forall)",
            "unsupported_construct",
            ["ZDEMO_ABAP_FLSCH"],
            ["CARRID", "CITYFROM", "CITYTO", "CONNID"],
        ),
        (
            "SELECT carrid, carrname FROM zdemo_abap_carr INTO TABLE @DATA(it) UP TO @lv_max ROWS",
            "unsupported_construct",
            ["ZDEMO_ABAP_CARR"],
            ["CARRID", "CARRNAME"],
        ),
        (
            "SELECT db~key_field, db~char1, it~char2 "
            "FROM zdemo_abap_tab1 AS db "
            "INNER JOIN @itab_h AS it ON it~key_field = db~key_field "
            "INTO TABLE @DATA(itab_i)",
            "unsupported_construct",
            ["ZDEMO_ABAP_TAB1"],
            ["DB.CHAR1", "DB.KEY_FIELD"],
        ),
        (
            "SELECT carrid FROM zdemo_abap_carr WHERE carrid IN @lt_range INTO TABLE @DATA(res)",
            "unsupported_construct",
            ["ZDEMO_ABAP_CARR"],
            ["CARRID"],
        ),
        (
            "SELECT carrier, \\_carr3-carrname FROM zdemo_abap_cds_ve_assoc ORDER BY carrier INTO TABLE @DATA(assoc)",
            "unsupported_construct",
            ["ZDEMO_ABAP_CDS_VE_ASSOC"],
            ["CARRIER"],
        ),
        (
            "SELECT * FROM zdemo_abap_cds_ve_assoc\\_carr3 AS _exp ORDER BY carrid INTO TABLE @DATA(assoc_from)",
            "unsupported_construct",
            ["ZDEMO_ABAP_CDS_VE_ASSOC"],
            [],
        ),
        (
            "SELECT carrid FROM zdemo_abap_carr CLIENT SPECIFIED WHERE mandt = '100' INTO TABLE @DATA(res)",
            "unsupported_construct",
            ["ZDEMO_ABAP_CARR"],
            ["CARRID", "MANDT"],
        ),
        (
            "SELECT carrid FROM zdemo_abap_flsch INTO TABLE @DATA(pkg) PACKAGE SIZE 3",
            "unsupported_construct",
            ["ZDEMO_ABAP_FLSCH"],
            ["CARRID"],
        ),
        (
            "SELECT carrid FROM zdemo_abap_flsch ORDER BY PRIMARY KEY INTO TABLE @DATA(res)",
            "unsupported_construct",
            ["ZDEMO_ABAP_FLSCH"],
            ["CARRID"],
        ),
        (
            "SELECT key_field FROM zdemo_abap_tab1 WHERE num1 IS INITIAL INTO TABLE @DATA(res)",
            "operator_ambiguous",
            ["ZDEMO_ABAP_TAB1"],
            ["KEY_FIELD", "NUM1"],
        ),
        (
            "SELECT SINGLE carrid, like_regexpr( pcre = '\\..', value = url ) AS rx "
            "FROM zdemo_abap_carr WHERE carrid = 'LH' INTO @DATA(res)",
            "function_unsupported",
            ["ZDEMO_ABAP_CARR"],
            ["CARRID", "URL"],
        ),
        (
            "SELECT carrid FROM zdemo_abap_log WHERE created_at <= tstmp_current_utctimestamp( ) INTO TABLE @DATA(res)",
            "function_unsupported",
            ["ZDEMO_ABAP_LOG"],
            ["CARRID", "CREATED_AT"],
        ),
        (
            "SELECT carrid, division( fltime, 3, 2 ) AS third FROM zdemo_abap_flsch INTO TABLE @DATA(res)",
            "function_unsupported",
            ["ZDEMO_ABAP_FLSCH"],
            ["CARRID", "FLTIME"],
        ),
        (
            "INSERT zdemo_abap_carr FROM @ls_wa.",
            "unsupported_construct",
            [],
            [],
        ),
        (
            "UPDATE zdemo_abap_carr SET carrname = 'X' WHERE carrid = 'LH'.",
            "unsupported_statement",
            [],
            [],
        ),
        (
            "DELETE FROM zdemo_abap_carr WHERE carrid = 'LH'.",
            "unsupported_statement",
            [],
            [],
        ),
    ],
)
def test_unsafe_constructs_fail_closed_and_preserve_lineage(
    sap_client: OpenSqlBatchClient,
    query: str,
    expected_reason: str,
    expected_tables: list[str],
    expected_columns: list[str],
) -> None:
    """Verifies fail-closed reason codes and lineage extraction on unsafe OpenSQL constructs.

    Args:
        sap_client: Persistent sapopensql batch-eval client.
        query: Unstripped OpenSQL statement containing an unsupported construct.
        expected_reason: Expected fail-closed reason_code.
        expected_tables: Expected physical_tables extracted before failing closed.
        expected_columns: Expected subset of used_columns extracted before failing closed.
    """
    response = sap_client.evaluate(query, "duckdb")
    assert response["status"] == "failed_closed", response
    assert response["sql"] == ""
    assert response["reason_code"] == expected_reason, response["diagnostics"]
    assert response["physical_tables"] == expected_tables
    for column in expected_columns:
        assert column in response["used_columns"], (column, response["used_columns"])


@pytest.mark.parametrize(
    "type_name", ["D34N", "DECFLOAT34", "D16N", "DECFLOAT16", "NUMC", "NUMC( 6 )"]
)
def test_casts_without_an_exact_target_type_fail_closed(
    sap_client: OpenSqlBatchClient,
    type_name: str,
) -> None:
    """Checks that casts losing decimal digits or zero padding never compile.

    Args:
        sap_client: Persistent sapopensql batch-eval client.
        type_name: ABAP dictionary type without an exact target type.
    """
    query = f"SELECT CAST( posnr AS {type_name} ) AS converted FROM zdemo_abap_item INTO TABLE @DATA(res)."
    for target_dialect in VERIFIED_TARGETS:
        response = sap_client.evaluate(query, target_dialect)
        assert response["status"] == "failed_closed", response
        assert response["reason_code"] == "type_unsupported", response


@pytest.mark.parametrize("target_dialect", VERIFIED_TARGETS)
def test_whole_decimal_literals_never_divide_as_integers(
    sap_client: OpenSqlBatchClient,
    target_dialect: str,
) -> None:
    """Checks that whole ABAP decimal literals stay decimal, or fail closed on Trino, which rounds DECFLOAT34 quotients.

    Args:
        sap_client: Persistent sapopensql batch-eval client.
        target_dialect: Verified target SQL dialect name.
    """
    query = "SELECT d34n`1` / d34n`2` AS half FROM zdemo_abap_carr INTO TABLE @DATA(res)."
    if target_dialect == "trino":
        response = sap_client.evaluate(query, target_dialect)
        assert response["status"] == "failed_closed", response
        assert response["reason_code"] == "unsupported_construct", response
        return

    sql = sap_client.compile_sql(query, target_dialect)
    literals = list(
        sqlglot.parse_one(sql, read=target_dialect).find_all(exp.Literal)
    )
    assert len(literals) == 2
    assert not any(literal.is_int for literal in literals), sql
