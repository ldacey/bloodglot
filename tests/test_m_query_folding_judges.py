"""Differential judges for relational Power Query M folding, lineage, and staging."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Iterator
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import TypedDict

import duckdb
import pytest
import sqlglot
from sqlglot import exp

REPO_ROOT = Path(__file__).resolve().parents[1]
BINARY_PATH = REPO_ROOT / "build" / "bloodglot"
TIER_ONE_TARGETS = (
    "duckdb",
    "databricks",
    "spark",
    "snowflake",
    "postgres",
    "trino",
    "bigquery",
)
SQLGLOT_READ_DIALECT = {
    "duckdb": "duckdb",
    "databricks": "databricks",
    "spark": "spark",
    "snowflake": "snowflake",
    "postgres": "postgres",
    "trino": "trino",
    "bigquery": "bigquery",
}


class DiagnosticEntry(TypedDict):
    """Structured diagnostic emitted by bloodglot."""

    code: str
    severity: str
    span_start: int
    span_end: int
    line: int
    col: int
    message: str


class StageEntry(TypedDict):
    """Structured staging summary emitted under needs_stage."""

    stage_id: int
    kind: str
    relation: str
    key_sql: str
    default_sql: str
    return_sql: str
    span_start: int
    span_end: int


class OutputEntry(TypedDict):
    """Column-level lineage entry emitted by bloodglot."""

    name: str
    kind: str
    inputs: list[str]
    unresolved: list[str]


class StatementEntry(TypedDict):
    """Per-statement summary emitted by bloodglot."""

    kind: str
    target: str
    status: str
    reason_code: str
    sql: str
    fingerprint_sha256: str
    physical_tables: list[str]
    used_columns: list[str]
    row_columns: list[str]
    outputs: list[OutputEntry]


class PipelineResponse(TypedDict):
    """Decoded batch-eval response for relational M query compilation."""

    id: str
    status: str
    sql: str
    statements: list[StatementEntry]
    fingerprint_sha256: str
    fingerprint_blake3: str
    physical_tables: list[str]
    used_columns: list[str]
    row_columns: list[str]
    row_tables: list[str]
    outputs: list[OutputEntry]
    stages: list[StageEntry]
    diagnostics: list[DiagnosticEntry]
    reason_code: str


class FoldingClient:
    """Persistent subprocess client compiling Power Query M pipelines via batch-eval."""

    def __init__(self, binary_path: Path) -> None:
        """Starts a persistent batch-eval subprocess.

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
        mode: str = "stmt",
        source_lang: str = "m_query",
        schemas: dict[str, list[str]] | None = None,
    ) -> PipelineResponse:
        """Compiles one M query or expression and returns the JSON response.

        Args:
            text: Power Query M source text.
            target_dialect: Target SQL dialect name.
            mode: Compilation mode, either 'stmt' or 'expr'.
            source_lang: Source language name or alias.
            schemas: Optional mapping from table name to ordered column list.
        """
        assert self._process.stdin is not None
        assert self._process.stdout is not None

        payload: dict[str, object] = {
            "id": "m_fold",
            "mode": mode,
            "source_lang": source_lang,
            "target_dialect": target_dialect,
            "text": text,
        }
        if schemas is not None:
            payload["schemas"] = schemas

        self._process.stdin.write(json.dumps(payload) + "\n")
        self._process.stdin.flush()
        line = self._process.stdout.readline()
        assert line, "bloodglot batch-eval subprocess closed unexpectedly"
        return json.loads(line)

    def close(self) -> None:
        """Terminates the persistent batch-eval subprocess."""
        if self._process.stdin is not None:
            self._process.stdin.close()
        self._process.wait(timeout=10)


@pytest.fixture(scope="module")
def folding_client() -> Iterator[FoldingClient]:
    """Provides one shared batch-eval subprocess for the folding test module."""
    client = FoldingClient(BINARY_PATH)
    try:
        yield client
    finally:
        client.close()


def _parse_target_query(sql_text: str, target_dialect: str) -> exp.Expr:
    """Parses emitted target SQL with sqlglot and asserts a non-Command AST.

    Args:
        sql_text: Emitted SQL query text.
        target_dialect: Tier 1 target dialect name.
    """
    parsed = sqlglot.parse_one(sql_text, read=SQLGLOT_READ_DIALECT[target_dialect])
    assert not isinstance(parsed, exp.Command), (target_dialect, sql_text)
    return parsed


def _make_orders_connection() -> duckdb.DuckDBPyConnection:
    """Creates an in-memory DuckDB connection populated with orders and customers."""
    connection = duckdb.connect()
    connection.execute("ATTACH ':memory:' AS db")
    connection.execute("USE db")
    connection.execute(
        "CREATE TABLE main.orders ("
        "order_id INT, customer_id INT, amount DOUBLE, qty INT, region VARCHAR)"
    )
    connection.execute(
        "INSERT INTO main.orders VALUES "
        "(1, 10, 0.5, 2, 'EU'), "
        "(2, 10, 1.5, 1, 'EU'), "
        "(3, 20, 2.5, 3, 'US'), "
        "(4, 20, 3.5, 2, 'US'), "
        "(5, 30, NULL, 1, 'APAC'), "
        "(6, 10, 0.5, 2, 'EU')"
    )
    connection.execute(
        "CREATE TABLE main.customers (cust_key INT, tier VARCHAR)"
    )
    connection.execute(
        "INSERT INTO main.customers VALUES (10, 'Gold'), (20, 'Silver')"
    )
    return connection


def test_hash_table_and_from_records_execute_in_duckdb(
    folding_client: FoldingClient,
) -> None:
    """Verifies #table and Table.FromRecords fold and execute with exact rows.

    Args:
        folding_client: Shared batch-eval client.
    """
    connection = duckdb.connect()

    hash_query = '#table({"id", "label"}, {{1, "alpha"}, {2, "beta"}})'
    hash_response = folding_client.evaluate(hash_query, target_dialect="duckdb")
    assert hash_response["status"] == "compiled", hash_response
    assert connection.execute(hash_response["sql"]).fetchall() == [
        (1, "alpha"),
        (2, "beta"),
    ]

    records_query = (
        'Table.FromRecords({[id = 1, label = "first"], [label = "second", id = 2]})'
    )
    records_response = folding_client.evaluate(records_query, target_dialect="duckdb")
    assert records_response["status"] == "compiled", records_response
    assert connection.execute(records_response["sql"]).fetchall() == [
        (1, "first"),
        (2, "second"),
    ]


def test_full_table_pipeline_executes_and_matches_m_semantics(
    folding_client: FoldingClient,
) -> None:
    """Verifies multi-step Table pipeline folding including half-to-even Int64.Type conversion, type ascription, and null-smallest sort.

    Args:
        folding_client: Shared batch-eval client.
    """
    connection = _make_orders_connection()
    schemas = {
        "main.orders": ["order_id", "customer_id", "amount", "qty", "region"],
    }
    query = (
        "let\n"
        '  Source = Sql.Database("srv", "db"),\n'
        '  Orders = Source{[Schema="main", Item="orders"]}[Data],\n'
        "  Filtered = Table.SelectRows(Orders, each [order_id] <= 6),\n"
        '  Added = Table.AddColumn(Filtered, "ascribed_amt", each [amount], Int64.Type),\n'
        '  Typed = Table.TransformColumnTypes(Added, {{"amount", Int64.Type}}),\n'
        '  Bumped = Table.TransformColumns(Typed, {{"qty", each _ + 10}}),\n'
        '  Renamed = Table.RenameColumns(Bumped, {{"order_id", "id"}}),\n'
        '  Removed = Table.RemoveColumns(Renamed, {"region"}),\n'
        '  Selected = Table.SelectColumns(Removed, {"id", "ascribed_amt", "amount", "qty"}),\n'
        "  Dedup = Table.Distinct(Selected),\n"
        '  Sorted = Table.Sort(Dedup, {{"amount", Order.Ascending}, {"id", Order.Ascending}}),\n'
        "  Skipped = Table.Skip(Sorted, 1),\n"
        "  Top = Table.FirstN(Skipped, 4)\n"
        "in\n"
        "  Top"
    )

    response = folding_client.evaluate(
        query, target_dialect="duckdb", schemas=schemas
    )
    assert response["status"] == "compiled", response
    rows = connection.execute(response["sql"]).fetchall()
    assert rows == [
        (1, 0.5, 0, 12),
        (6, 0.5, 0, 12),
        (2, 1.5, 2, 11),
        (3, 2.5, 2, 13),
    ]

    sort_null_query = (
        "let\n"
        '  Source = Sql.Database("srv", "db"),\n'
        '  Orders = Source{[Schema="main", Item="orders"]}[Data],\n'
        '  Selected = Table.SelectColumns(Orders, {"order_id", "amount"}),\n'
        '  Asc = Table.Sort(Selected, {{"amount", Order.Ascending}, {"order_id", Order.Ascending}})\n'
        "in\n"
        "  Asc"
    )
    asc_response = folding_client.evaluate(
        sort_null_query, target_dialect="duckdb", schemas=schemas
    )
    assert asc_response["status"] == "compiled", asc_response
    asc_rows = connection.execute(asc_response["sql"]).fetchall()
    assert asc_rows[0] == (5, None)
    assert asc_rows[-1] == (4, 3.5)

    desc_query = sort_null_query.replace("Order.Ascending", "Order.Descending", 1)
    desc_response = folding_client.evaluate(
        desc_query, target_dialect="duckdb", schemas=schemas
    )
    assert desc_response["status"] == "compiled", desc_response
    desc_rows = connection.execute(desc_response["sql"]).fetchall()
    assert desc_rows[0] == (4, 3.5)
    assert desc_rows[-1] == (5, None)


@pytest.mark.parametrize(
    ("step", "expected_rows"),
    [
        ('Table.AddColumn(T, "x", each [a] / 2, Int64.Type)', [(1, 0.5), (3, 1.5)]),
        ('Table.DuplicateColumn(H, "h", "x", Int64.Type)', [(0.5, 0.5), (1.5, 1.5)]),
        ('Table.TransformColumns(T, {{"a", each _ / 2, Int64.Type}})', [(0.5,), (1.5,)]),
        ('Table.Group(H, {}, {{"x", each List.Max([h]), Int64.Type}})', [(1.5,)]),
        ("Table.FromRows({{0.5}, {1.5}}, type table [x = Int64.Type])", [(0.5,), (1.5,)]),
        (
            "Table.FromList({0.5, 1.5}, Splitter.SplitByNothing(), type table [x = Int64.Type])",
            [(0.5,), (1.5,)],
        ),
        ('Table.AddColumn(T, "x", each [a], type list)', [(1, 1), (3, 3)]),
        ('Table.AddColumn(T, "x", each "abc", Int64.Type)', [(1, "abc"), (3, "abc")]),
        ('Table.TransformColumnTypes(H, {{"h", Int64.Type}})', [(0,), (2,)]),
    ],
)
def test_type_ascription_keeps_values_and_conversion_rounds(
    folding_client: FoldingClient, step: str, expected_rows: list[tuple[object, ...]]
) -> None:
    """Verifies that an ascribed column type leaves values alone and only TransformColumnTypes converts.

    The M specification says that existing column values are not checked against ascribed column types.

    Args:
        folding_client: Shared batch-eval client.
        step: Final M table expression over the inline tables T and H.
        expected_rows: Rows that M returns for the step.
    """
    query = f'let T = #table({{"a"}}, {{{{1}}, {{3}}}}), H = #table({{"h"}}, {{{{0.5}}, {{1.5}}}}) in {step}'
    response = folding_client.evaluate(query, target_dialect="duckdb")
    assert response["status"] == "compiled", response

    rows = duckdb.connect().execute(response["sql"]).fetchall()
    assert sorted(rows) == expected_rows


def test_currency_conversion_rounds_half_to_even_at_four_digits(
    folding_client: FoldingClient,
) -> None:
    """Verifies Currency.Type against decimal half-to-even rounding over its 15 integer digits.

    Args:
        folding_client: Shared batch-eval client.
    """
    values = ["0.00005", "0.00015", "-0.00025", "1.23456", "922337203685477.5807"]
    rows_text = ", ".join(f"{{{value}}}" for value in values)
    query = (
        f'let T = #table({{"fee"}}, {{{rows_text}}}) in '
        'Table.TransformColumnTypes(T, {{"fee", Currency.Type}})'
    )
    response = folding_client.evaluate(query, target_dialect="duckdb")
    assert response["status"] == "compiled", response

    rows = duckdb.connect().execute(response["sql"]).fetchall()
    assert [row[0] for row in rows] == [
        Decimal(value).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN) for value in values
    ]

    decimal_query = query.replace("Currency.Type", "Decimal.Type")
    decimal_response = folding_client.evaluate(decimal_query, target_dialect="duckdb")
    assert decimal_response["status"] == "failed_closed"
    assert decimal_response["reason_code"] == "type_unsupported"


@pytest.mark.parametrize("target_dialect", TIER_ONE_TARGETS)
@pytest.mark.parametrize(
    ("mode", "text"),
    [
        ("expr", "Decimal.From([amount])"),
        ("expr", 'Decimal.From("4.5")'),
        ("stmt", 'Table.TransformColumnTypes(#table({"a"}, {{1.5}}), {{"a", Decimal.Type}})'),
    ],
)
def test_decimal_conversion_fails_closed_on_every_target(
    folding_client: FoldingClient, mode: str, text: str, target_dialect: str
) -> None:
    """Checks that no target receives a fixed scale for the floating scale of the M decimal type.

    Args:
        folding_client: Shared batch-eval client.
        mode: Compilation mode.
        text: M source that converts a value to the decimal type.
        target_dialect: Target SQL dialect name.
    """
    response = folding_client.evaluate(text, target_dialect=target_dialect, mode=mode)
    assert response["status"] == "failed_closed", response["sql"]
    assert response["reason_code"] == "type_unsupported"


def test_no_duckdb_decimal_scale_holds_the_range_of_the_m_decimal() -> None:
    """Checks on DuckDB that no DECIMAL(38, s) keeps both the largest and the smallest M decimal."""
    largest = "79228162514264337593543950335"
    smallest = "0.0000000000000000000000000001"

    def keeps(value: str, scale: int) -> bool:
        """Reports whether one DuckDB decimal type returns the value unchanged.

        Args:
            value: Decimal text.
            scale: Scale of the 38-digit decimal type.
        """
        row = duckdb.connect().execute(
            f"SELECT TRY_CAST('{value}' AS DECIMAL(38, {scale}))"
        ).fetchone()
        return row is not None and row[0] == Decimal(value)

    assert keeps(largest, 0)
    assert keeps(smallest, 28)
    assert not [scale for scale in range(39) if keeps(largest, scale) and keeps(smallest, scale)]


def test_connector_database_separates_tables_of_the_same_name(
    folding_client: FoldingClient,
) -> None:
    """Verifies that two databases with one schema and table name stay two physical tables.

    Args:
        folding_client: Shared batch-eval client.
    """
    query = (
        "Table.Combine({"
        'Sql.Database("srv", "TenantA"){[Schema="main", Item="orders"]}[Data], '
        'Sql.Database("srv", "TenantB"){[Schema="main", Item="orders"]}[Data]})'
    )
    response = folding_client.evaluate(
        query, target_dialect="duckdb", schemas={"main.orders": ["order_id"]}
    )
    assert response["status"] == "compiled", response

    connection = duckdb.connect()
    for row_id, database in enumerate(("TenantA", "TenantB"), start=1):
        connection.execute(f"ATTACH ':memory:' AS {database}")
        connection.execute(f"CREATE TABLE {database}.main.orders AS SELECT {row_id} AS order_id")
    assert sorted(connection.execute(response["sql"]).fetchall()) == [(1,), (2,)]


def test_table_group_distinct_count_includes_nulls(
    folding_client: FoldingClient,
) -> None:
    """Verifies Table.Group folds List.Count(List.Distinct([col])) with M null inclusion.

    Args:
        folding_client: Shared batch-eval client.
    """
    connection = duckdb.connect()
    query = (
        "let\n"
        '  T = #table({"grp", "val"}, {{1, 10}, {1, 10}, {1, null}, {2, null}, {2, null}, {3, 5}, {3, 6}}),\n'
        '  Grouped = Table.Group(T, {"grp"}, {\n'
        '    {"sum_val", each List.Sum([val]), type number},\n'
        '    {"row_cnt", each Table.RowCount(_), Int64.Type},\n'
        '    {"non_null_cnt", each List.NonNullCount([val])},\n'
        '    {"distinct_with_null", each List.Count(List.Distinct([val]))},\n'
        '    {"distinct_non_null", each List.NonNullCount(List.Distinct([val]))}\n'
        "  }),\n"
        '  Ordered = Table.Sort(Grouped, {{"grp", Order.Ascending}})\n'
        "in\n"
        "  Ordered"
    )

    response = folding_client.evaluate(query, target_dialect="duckdb")
    assert response["status"] == "compiled", response
    rows = connection.execute(response["sql"]).fetchall()
    assert rows == [
        (1, 20.0, 3, 2, 2, 1),
        (2, None, 2, 0, 1, 0),
        (3, 11.0, 2, 2, 2, 2),
    ]


def test_table_combine_aligns_columns_by_name_and_table_join_executes(
    folding_client: FoldingClient,
) -> None:
    """Verifies Table.Combine aligns reordered columns by name and Table.Join executes in DuckDB.

    Args:
        folding_client: Shared batch-eval client.
    """
    connection = _make_orders_connection()

    combine_query = (
        "let\n"
        '  Left = Table.FromRecords({[id = 1, code = "A"], [id = 2, code = "B"]}),\n'
        '  Right = Table.FromRecords({[code = "C", id = 3], [code = "D", id = 4]}),\n'
        "  Combined = Table.Combine({Left, Right}),\n"
        '  Sorted = Table.Sort(Combined, {{"id", Order.Ascending}})\n'
        "in\n"
        "  Sorted"
    )
    combine_response = folding_client.evaluate(combine_query, target_dialect="duckdb")
    assert combine_response["status"] == "compiled", combine_response
    assert connection.execute(combine_response["sql"]).fetchall() == [
        (1, "A"),
        (2, "B"),
        (3, "C"),
        (4, "D"),
    ]

    schemas = {
        "main.orders": ["order_id", "customer_id", "amount", "qty", "region"],
        "main.customers": ["cust_key", "tier"],
    }
    join_query = (
        "let\n"
        '  Source = Sql.Database("srv", "db"),\n'
        '  Orders = Source{[Schema="main", Item="orders"]}[Data],\n'
        '  Customers = Source{[Schema="main", Item="customers"]}[Data],\n'
        '  Joined = Table.Join(Orders, {"customer_id"}, Customers, {"cust_key"}, JoinKind.LeftOuter),\n'
        '  Picked = Table.SelectColumns(Joined, {"order_id", "tier"}),\n'
        '  Sorted = Table.Sort(Picked, {{"order_id", Order.Ascending}})\n'
        "in\n"
        "  Sorted"
    )
    join_response = folding_client.evaluate(
        join_query, target_dialect="duckdb", schemas=schemas
    )
    assert join_response["status"] == "compiled", join_response
    assert connection.execute(join_response["sql"]).fetchall() == [
        (1, "Gold"),
        (2, "Gold"),
        (3, "Silver"),
        (4, "Silver"),
        (5, None),
        (6, "Gold"),
    ]


@pytest.mark.parametrize("target_dialect", TIER_ONE_TARGETS)
@pytest.mark.parametrize("source_alias", ("m", "m_query", "powerquery", "power_query_m"))
def test_folded_m_query_emits_valid_sql_and_lineage_across_seven_targets(
    folding_client: FoldingClient,
    target_dialect: str,
    source_alias: str,
) -> None:
    """Verifies relational M folding produces valid SQL, lineage, and fingerprints on all 7 Tier 1 targets.

    Args:
        folding_client: Shared batch-eval client.
        target_dialect: Verified Tier 1 target dialect.
        source_alias: Accepted Power Query M language alias.
    """
    schemas = {
        "db.main.orders": ["order_id", "customer_id", "amount", "region"],
        "db.main.customers": ["cust_key", "tier"],
    }
    query = (
        "let\n"
        '  Source = Sql.Database("srv", "db"),\n'
        '  Orders = Source{[Schema="main", Item="orders"]}[Data],\n'
        '  Customers = Source{[Schema="main", Item="customers"]}[Data],\n'
        "  Filtered = Table.SelectRows(Orders, each [amount] > 10),\n"
        '  Joined = Table.Join(Filtered, {"customer_id"}, Customers, {"cust_key"}, JoinKind.Inner),\n'
        '  Selected = Table.SelectColumns(Joined, {"order_id", "amount", "tier"}),\n'
        '  Sorted = Table.Sort(Selected, {{"order_id", Order.Ascending}}),\n'
        "  Top = Table.FirstN(Sorted, 5)\n"
        "in\n"
        "  Top"
    )

    response = folding_client.evaluate(
        query,
        target_dialect=target_dialect,
        mode="stmt",
        source_lang=source_alias,
        schemas=schemas,
    )
    assert response["status"] == "compiled", (target_dialect, source_alias, response)
    _parse_target_query(response["sql"], target_dialect)

    assert response["physical_tables"] == ["db.main.customers", "db.main.orders"]
    assert set(response["row_columns"]) == {
        "_l.customer_id",
        "_r.cust_key",
        "amount",
        "order_id",
    }
    assert len(response["fingerprint_sha256"]) == 64
    assert len(response["fingerprint_blake3"]) == 64
    outputs_by_name = {entry["name"]: entry for entry in response["outputs"]}
    assert outputs_by_name["order_id"]["inputs"] == ["db.main.orders.order_id"]
    assert outputs_by_name["amount"]["inputs"] == ["db.main.orders.amount"]
    assert outputs_by_name["tier"]["inputs"] == ["db.main.customers.tier"]


def test_external_m_connectors_stage_in_both_stmt_and_expr_modes(
    folding_client: FoldingClient,
) -> None:
    """Verifies Csv.Document(File.Contents(...)) and Web.Contents(...) return needs_stage with stage summaries.

    Args:
        folding_client: Shared batch-eval client.
    """
    csv_stmt = (
        "let\n"
        '  Raw = Csv.Document(File.Contents("sales.csv")),\n'
        "  Filtered = Table.SelectRows(Raw, each [amount] > 0)\n"
        "in\n"
        "  Filtered"
    )
    stmt_csv_response = folding_client.evaluate(
        csv_stmt, target_dialect="duckdb", mode="stmt"
    )
    assert stmt_csv_response["status"] == "needs_stage", stmt_csv_response
    assert stmt_csv_response["reason_code"] == "needs_lookup"
    assert stmt_csv_response["sql"] == ""
    assert [stage["relation"] for stage in stmt_csv_response["stages"]] == [
        "File.Contents",
        "Csv.Document",
    ]
    assert stmt_csv_response["stages"][0]["key_sql"] == "'sales.csv'"

    web_stmt = (
        'let Body = Web.Contents("https://example.com/api/orders") in Body'
    )
    stmt_web_response = folding_client.evaluate(
        web_stmt, target_dialect="databricks", mode="stmt"
    )
    assert stmt_web_response["status"] == "needs_stage", stmt_web_response
    assert stmt_web_response["reason_code"] == "needs_lookup"
    assert len(stmt_web_response["stages"]) == 1
    assert stmt_web_response["stages"][0]["relation"] == "Web.Contents"
    assert (
        stmt_web_response["stages"][0]["key_sql"]
        == "'https://example.com/api/orders'"
    )

    scalar_csv_response = folding_client.evaluate(
        'Csv.Document(File.Contents("a.csv"))',
        target_dialect="duckdb",
        mode="expr",
    )
    assert scalar_csv_response["status"] == "needs_stage", scalar_csv_response
    assert scalar_csv_response["reason_code"] == "needs_lookup"
    assert [stage["relation"] for stage in scalar_csv_response["stages"]] == [
        "File.Contents",
        "Csv.Document",
    ]
    assert scalar_csv_response["stages"][0]["key_sql"] == "'a.csv'"


FROM_ITEM_SHAPES: list[tuple[str, str, list[tuple[object, ...]] | None]] = [
    (
        "filter_over_table_scan",
        (
            "let\n"
            '  Source = Sql.Database("srv", "db"),\n'
            '  Orders = Source{[Schema="main", Item="orders"]}[Data]\n'
            "in\n"
            "  Table.SelectRows(Orders, each [amount] > 1.0)"
        ),
        [
            (2, 10, 1.5, 1, "EU"),
            (3, 20, 2.5, 3, "US"),
            (4, 20, 3.5, 2, "US"),
        ],
    ),
    (
        "filter_over_hash_table",
        (
            'let T = #table({"id", "label"}, {{1, "a"}, {2, "b"}, {3, "c"}})\n'
            "in Table.SelectRows(T, each [id] > 1)"
        ),
        [(2, "b"), (3, "c")],
    ),
    (
        "filter_over_join",
        (
            "let\n"
            '  Source = Sql.Database("srv", "db"),\n'
            '  Orders = Source{[Schema="main", Item="orders"]}[Data],\n'
            '  Customers = Source{[Schema="main", Item="customers"]}[Data],\n'
            '  Joined = Table.Join(Orders, {"customer_id"}, Customers, {"cust_key"}, JoinKind.Inner)\n'
            "in\n"
            "  Table.SelectRows(Joined, each [amount] > 2.0)"
        ),
        [
            (3, 20, 2.5, 3, "US", 20, "Silver"),
            (4, 20, 3.5, 2, "US", 20, "Silver"),
        ],
    ),
    (
        "stacked_filter_over_table_scan",
        (
            "let\n"
            '  Source = Sql.Database("srv", "db"),\n'
            '  Orders = Source{[Schema="main", Item="orders"]}[Data],\n'
            "  F1 = Table.SelectRows(Orders, each [amount] > 0.5),\n"
            "  F2 = Table.SelectRows(F1, each [qty] >= 2)\n"
            "in\n"
            "  F2"
        ),
        [
            (3, 20, 2.5, 3, "US"),
            (4, 20, 3.5, 2, "US"),
        ],
    ),
    (
        "sort_over_table_scan",
        (
            "let\n"
            '  Source = Sql.Database("srv", "db"),\n'
            '  Orders = Source{[Schema="main", Item="orders"]}[Data]\n'
            "in\n"
            '  Table.Sort(Orders, {{"amount", Order.Descending}, {"order_id", Order.Ascending}})'
        ),
        [
            (4, 20, 3.5, 2, "US"),
            (3, 20, 2.5, 3, "US"),
            (2, 10, 1.5, 1, "EU"),
            (1, 10, 0.5, 2, "EU"),
            (6, 10, 0.5, 2, "EU"),
            (5, 30, None, 1, "APAC"),
        ],
    ),
    (
        "sort_over_hash_table",
        (
            'let T = #table({"id", "label"}, {{1, "a"}, {3, "c"}, {2, "b"}})\n'
            'in Table.Sort(T, {{"id", Order.Descending}})'
        ),
        [(3, "c"), (2, "b"), (1, "a")],
    ),
    (
        "first_n_over_table_scan",
        (
            "let\n"
            '  Source = Sql.Database("srv", "db"),\n'
            '  Orders = Source{[Schema="main", Item="orders"]}[Data]\n'
            "in\n"
            "  Table.FirstN(Orders, 2)"
        ),
        None,
    ),
    (
        "skip_over_table_scan",
        (
            "let\n"
            '  Source = Sql.Database("srv", "db"),\n'
            '  Orders = Source{[Schema="main", Item="orders"]}[Data]\n'
            "in\n"
            "  Table.Skip(Orders, 4)"
        ),
        None,
    ),
    (
        "nested_sort_limit_and_stacked_filter_in_select_columns",
        (
            "let\n"
            '  Source = Sql.Database("srv", "db"),\n'
            '  Orders = Source{[Schema="main", Item="orders"]}[Data],\n'
            "  F1 = Table.SelectRows(Orders, each [amount] > 0.5),\n"
            "  F2 = Table.SelectRows(F1, each [qty] >= 1),\n"
            '  Sorted = Table.Sort(F2, {{"order_id", Order.Ascending}}),\n'
            "  Top = Table.FirstN(Sorted, 2)\n"
            "in\n"
            '  Table.SelectColumns(Top, {"order_id", "amount"})'
        ),
        [(2, 1.5), (3, 2.5)],
    ),
    (
        "nested_filter_and_first_n_in_join",
        (
            "let\n"
            '  Source = Sql.Database("srv", "db"),\n'
            '  Orders = Source{[Schema="main", Item="orders"]}[Data],\n'
            '  Customers = Source{[Schema="main", Item="customers"]}[Data],\n'
            "  Active = Table.SelectRows(Orders, each [amount] > 1.0),\n"
            '  TopCust = Table.FirstN(Table.Sort(Customers, {{"cust_key", Order.Ascending}}), 2),\n'
            '  Joined = Table.Join(Active, {"customer_id"}, TopCust, {"cust_key"}, JoinKind.Inner),\n'
            '  Picked = Table.SelectColumns(Joined, {"order_id", "tier"})\n'
            "in\n"
            '  Table.Sort(Picked, {{"order_id", Order.Ascending}})'
        ),
        [(2, "Gold"), (3, "Silver"), (4, "Silver")],
    ),
]


@pytest.mark.parametrize(
    ("shape_name", "query_text", "expected_rows"),
    FROM_ITEM_SHAPES,
    ids=[entry[0] for entry in FROM_ITEM_SHAPES],
)
def test_filter_sort_limit_skip_over_from_items_execute_and_parse_all_targets(
    folding_client: FoldingClient,
    shape_name: str,
    query_text: str,
    expected_rows: list[tuple[object, ...]] | None,
) -> None:
    """Verifies Filter, Sort, FirstN, Skip over FROM-items execute in DuckDB and parse on all 7 targets.

    Args:
        folding_client: Shared batch-eval client.
        shape_name: Human-readable test shape label.
        query_text: Power Query M query text.
        expected_rows: Exact expected DuckDB rows, or None when order is unspecified.
    """
    schemas = {
        "main.orders": ["order_id", "customer_id", "amount", "qty", "region"],
        "main.customers": ["cust_key", "tier"],
    }
    connection = _make_orders_connection()

    duckdb_response = folding_client.evaluate(
        query_text,
        target_dialect="duckdb",
        mode="stmt",
        schemas=schemas,
    )
    assert duckdb_response["status"] == "compiled", (shape_name, duckdb_response)
    actual_rows = connection.execute(duckdb_response["sql"]).fetchall()
    if expected_rows is not None:
        ordered_shapes = {
            "sort_over_table_scan",
            "sort_over_hash_table",
            "nested_sort_limit_and_stacked_filter_in_select_columns",
            "nested_filter_and_first_n_in_join",
        }
        comparable = (
            actual_rows if shape_name in ordered_shapes else sorted(actual_rows)
        )
        assert comparable == expected_rows, (shape_name, duckdb_response["sql"])
    else:
        assert len(actual_rows) == 2, (shape_name, duckdb_response["sql"], actual_rows)

    uses_values_literal = "hash_table" in shape_name
    for target_dialect in TIER_ONE_TARGETS:
        response = folding_client.evaluate(
            query_text,
            target_dialect=target_dialect,
            mode="stmt",
            schemas=schemas,
        )
        if uses_values_literal and target_dialect == "bigquery":
            assert response["status"] == "failed_closed", (shape_name, response)
            assert response["reason_code"] == "unsupported_construct", (
                shape_name,
                response,
            )
            continue
        assert response["status"] == "compiled", (
            shape_name,
            target_dialect,
            response,
        )
        _parse_target_query(response["sql"], target_dialect)


def test_table_from_rows_and_list_dates_execute_and_parse_all_seven_targets(
    folding_client: FoldingClient,
) -> None:
    """Verifies static Table.FromRows and List.Dates + Table.FromList execute in DuckDB and parse on all 7 targets.

    Args:
        folding_client: Shared batch-eval client.
    """
    connection = duckdb.connect()

    from_rows_typed = (
        "let\n"
        '  Source = Table.FromRows({{"Seattle", 20}, {"Austin", 10}}, '
        "let _t = ((type nullable text) meta [Serialized.Text = true]) "
        "in type table [City = _t, Score = Int64.Type]),\n"
        '  Ordered = Table.Sort(Source, {{"City", Order.Ascending}})\n'
        "in\n"
        "  Ordered"
    )
    for target_dialect in TIER_ONE_TARGETS:
        response = folding_client.evaluate(from_rows_typed, target_dialect=target_dialect)
        assert response["status"] == "compiled", (target_dialect, response)
        _parse_target_query(response["sql"], target_dialect)
        if target_dialect == "duckdb":
            assert connection.execute(response["sql"]).fetchall() == [
                ("Austin", 10),
                ("Seattle", 20),
            ]

    from_rows_ascribed = (
        'Table.FromRows({{"Seattle", 2.5}, {"Austin", 1.5}}, '
        "type table [City = type text, Score = Int64.Type])"
    )
    ascribed_duck = folding_client.evaluate(from_rows_ascribed, target_dialect="duckdb")
    assert ascribed_duck["status"] == "compiled", ascribed_duck
    assert connection.execute(ascribed_duck["sql"]).fetchall() == [
        ("Seattle", 2.5),
        ("Austin", 1.5),
    ]

    from_rows_default_cols = 'Table.FromRows({{"x", 10}, {"y", 20}})'
    default_resp = folding_client.evaluate(from_rows_default_cols, target_dialect="duckdb")
    assert default_resp["status"] == "compiled", default_resp
    cursor = connection.execute(default_resp["sql"])
    assert [desc[0] for desc in cursor.description] == ["Column1", "Column2"]
    assert cursor.fetchall() == [("x", 10), ("y", 20)]

    from_list_dates = (
        "let\n"
        "  SpanDays = Duration.Days(#duration(3, 0, 0, 0)),\n"
        "  Dates = List.Dates(#date(2024, 2, 28), SpanDays, #duration(1, 0, 0, 0)),\n"
        '  Cal = Table.FromList(Dates, Splitter.SplitByNothing(), type table [CalDate = type date]),\n'
        '  WithDay = Table.AddColumn(Cal, "DayNum", each Date.Day([CalDate]))\n'
        "in\n"
        "  WithDay"
    )
    for target_dialect in TIER_ONE_TARGETS:
        cal_resp = folding_client.evaluate(from_list_dates, target_dialect=target_dialect)
        assert cal_resp["status"] == "compiled", (target_dialect, cal_resp)
        _parse_target_query(cal_resp["sql"], target_dialect)
        if target_dialect == "duckdb":
            from datetime import date

            assert connection.execute(cal_resp["sql"]).fetchall() == [
                (date(2024, 2, 28), 28),
                (date(2024, 2, 29), 29),
                (date(2024, 3, 1), 1),
            ]

    huge_cal = (
        "let Dates = List.Dates(#date(2020, 1, 1), 401, #duration(1, 0, 0, 0)) "
        "in Table.FromList(Dates, Splitter.SplitByNothing())"
    )
    huge_resp = folding_client.evaluate(huge_cal, target_dialect="duckdb")
    assert huge_resp["status"] == "failed_closed"
    assert huge_resp["reason_code"] == "limit_output_nodes"


def test_duplicate_reorder_replace_and_record_field_execute_across_all_targets(
    folding_client: FoldingClient,
) -> None:
    """Verifies DuplicateColumn, ReorderColumns, ReplaceValue, NBSP, and Record.Field(_, col) execute in DuckDB.

    Args:
        folding_client: Shared batch-eval client.
    """
    connection = _make_orders_connection()
    schemas = {
        "main.orders": ["order_id", "customer_id", "amount", "qty", "region"],
    }
    query = (
        "let\n"
        '  Source = Sql.Database("srv", "db"),\n'
        '  Orders = Source{[Schema="main", Item="orders"]}[Data],\n'
        '  Picked = Table.SelectColumns(Orders,\u00a0{"order_id",\u00a0"amount",\u00a0"region"}),\n'
        '  Duped = Table.DuplicateColumn(Picked, "region", "region_clean", type text),\n'
        '  NullFilled = Table.ReplaceValue(Duped, null, -1.0, Replacer.ReplaceValue, {"amount"}),\n'
        '  ZeroCleared = Table.ReplaceValue(NullFilled, 0.5, 0.0, Replacer.ReplaceValue, {"amount"}),\n'
        '  TextReplaced = Table.ReplaceValue(ZeroCleared, "AP", " Asia-", Replacer.ReplaceText, {"region_clean"}),\n'
        '  Tagged = Table.AddColumn(TextReplaced, "tag", each Text.Trim(Record.Field(_, "region_clean"))),\n'
        '  s7 = Table.ReorderColumns(Tagged, {"tag", "amount", "order_id", "region", "region_clean"}),\n'
        '  Final = Table.SelectColumns(s7, {"order_id", "amount", "tag"}),\n'
        '  Sorted = Table.Sort(Final, {{"order_id", Order.Ascending}})\n'
        "in\n"
        "  Sorted"
    )

    for target_dialect in TIER_ONE_TARGETS:
        response = folding_client.evaluate(
            query, target_dialect=target_dialect, schemas=schemas
        )
        assert response["status"] == "compiled", (target_dialect, response)
        _parse_target_query(response["sql"], target_dialect)
        if target_dialect == "duckdb":
            assert connection.execute(response["sql"]).fetchall() == [
                (1, 0.0, "EU"),
                (2, 1.5, "EU"),
                (3, 2.5, "US"),
                (4, 3.5, "US"),
                (5, -1.0, "Asia-AC"),
                (6, 0.0, "EU"),
            ]


def test_powerbi_enter_data_connectors_native_query_and_unnavigated_db_stage(
    folding_client: FoldingClient,
) -> None:
    """Verifies compressed Enter Data, Power BI connectors, Value.NativeQuery, and unnavigated DB roots stage cleanly.

    Args:
        folding_client: Shared batch-eval client.
    """
    enter_data_q = (
        "let\n"
        '  Source = Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("i44FAA==", BinaryEncoding.Base64), Compression.Deflate)), '
        "let _t = ((type nullable text) meta [Serialized.Text = true]) in type table [City = _t, State = _t]),\n"
        '  Typed = Table.TransformColumnTypes(Source, {{"City", type text}, {"State", type text}})\n'
        "in\n"
        "  Typed"
    )
    enter_resp = folding_client.evaluate(enter_data_q, target_dialect="duckdb")
    assert enter_resp["status"] == "needs_stage", enter_resp
    assert enter_resp["reason_code"] == "needs_lookup"
    assert [stage["relation"] for stage in enter_resp["stages"]] == [
        "Binary.FromText",
        "Binary.Decompress",
        "Json.Document",
    ]

    bad_enter_q = (
        'Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("i44FAA==", BinaryEncoding.Base64), Compression.Deflate)), '
        "type number)"
    )
    bad_enter_resp = folding_client.evaluate(bad_enter_q, target_dialect="duckdb")
    assert bad_enter_resp["status"] == "failed_closed"
    assert bad_enter_resp["reason_code"] == "unsupported_construct"

    native_stmt_resp = folding_client.evaluate(
        'Value.NativeQuery(Sql.Database("srv", "db"), "SELECT 1 AS id")',
        target_dialect="databricks",
        mode="stmt",
    )
    assert native_stmt_resp["status"] == "needs_stage", native_stmt_resp
    assert native_stmt_resp["stages"][0]["relation"] == "Value.NativeQuery"
    assert native_stmt_resp["stages"][0]["key_sql"] == "'SELECT 1 AS id'"

    native_expr_resp = folding_client.evaluate(
        'Value.NativeQuery(Sql.Database("srv", "db"), "SELECT 1 AS id")',
        target_dialect="duckdb",
        mode="expr",
    )
    assert native_expr_resp["status"] == "needs_stage", native_expr_resp
    assert native_expr_resp["stages"][0]["relation"] == "Value.NativeQuery"

    for staged_query, expected_relation in (
        ('Sql.Database("srv", "db")', "Sql.Database"),
        (
            'let Src = Sql.Database("srv", "db"), Tbls = Table.SelectRows(Src, each [Kind] = "Table") in Tbls{0}[Data]',
            "Sql.Database",
        ),
        (
            'let Src = Dynamics365BusinessCentral.ApiContentsWithOptions(null, null, null, null), Rec = Table.First(Src) in Record.Field(Rec, "Code")',
            "Dynamics365BusinessCentral.ApiContentsWithOptions",
        ),
        (
            'AzureDataExplorer.Contents("https://help.kusto.windows.net", "Samples"){[Name="StormEvents"]}[Data]',
            "AzureDataExplorer.Contents",
        ),
        (
            'SharePoint.Files("https://contoso.sharepoint.com/sites/bi"){0}[Content]',
            "SharePoint.Files",
        ),
        (
            'AnalysisServices.Database("asazure://westus.asazure.windows.net/srv", "mdl")',
            "AnalysisServices.Database",
        ),
        (
            'SapHana.Database("hana.local:30015")',
            "SapHana.Database",
        ),
        (
            'Dataverse.Contents("https://org.crm.dynamics.com")',
            "Dataverse.Contents",
        ),
        (
            'Folder.Files("/mnt/drop")',
            "Folder.Files",
        ),
        (
            'Pdf.Tables(File.Contents("report.pdf")){0}[Data]',
            "File.Contents",
        ),
    ):
        resp = folding_client.evaluate(staged_query, target_dialect="duckdb", mode="stmt")
        assert resp["status"] == "needs_stage", (staged_query, resp)
        assert resp["reason_code"] == "needs_lookup"
        assert resp["stages"][0]["relation"] == expected_relation, (staged_query, resp)

    param_partition = '"PRD" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]'
    assert (
        folding_client.evaluate(param_partition, target_dialect="duckdb", mode="stmt")[
            "status"
        ]
        == "failed_closed"
    )
    param_expr_resp = folding_client.evaluate(
        param_partition, target_dialect="duckdb", mode="expr"
    )
    assert param_expr_resp["status"] == "compiled"
    assert param_expr_resp["sql"] == "'PRD'"


ORDERS_NAVIGATION = (
    'let Source = Sql.Database("srv", "db"), '
    'Orders = Source{[Schema="main", Item="orders"]}[Data], '
)
ORDERS_SCHEMA = {
    "main.orders": ["order_id", "customer_id", "amount", "qty", "region"],
}


@pytest.mark.parametrize("target_dialect", TIER_ONE_TARGETS)
def test_unbound_parameter_fails_closed_and_bound_parameter_filters_rows(
    folding_client: FoldingClient, target_dialect: str
) -> None:
    """Verifies a parameter name without a binding never becomes a SQL column.

    Args:
        folding_client: Shared batch-eval client.
        target_dialect: Verified Tier 1 target dialect.
    """
    step = "in Table.SelectRows(Orders, each [order_id] >= RangeStart and [order_id] < RangeEnd)"
    unbound = folding_client.evaluate(
        f"{ORDERS_NAVIGATION}RangeStart = 2 {step}",
        target_dialect=target_dialect,
        schemas=ORDERS_SCHEMA,
    )
    assert unbound["status"] == "failed_closed", unbound
    assert unbound["reason_code"] == "name_unresolved"
    assert unbound["sql"] == ""

    bound = folding_client.evaluate(
        f"{ORDERS_NAVIGATION}RangeStart = 2, RangeEnd = 5 {step}",
        target_dialect=target_dialect,
        schemas=ORDERS_SCHEMA,
    )
    assert bound["status"] == "compiled", bound
    _parse_target_query(bound["sql"], target_dialect)
    if target_dialect == "duckdb":
        rows = _make_orders_connection().execute(bound["sql"]).fetchall()
        assert sorted(row[0] for row in rows) == [2, 3, 4]


SORTED_ROW_LIMITS: list[tuple[str, str, list[int]]] = [
    (
        "filter",
        "Table.FirstN(Table.SelectRows(Sorted, each [qty] > 1), 2)",
        [4, 3],
    ),
    (
        "renamed_and_projected",
        'Table.FirstN(Table.RemoveColumns(Table.RenameColumns(Sorted, {{"amount", "value"}}), {"region"}), 2)',
        [4, 3],
    ),
    (
        "added_column",
        'Table.Skip(Table.AddColumn(Sorted, "twice", each [qty] * 2), 4)',
        [6, 5],
    ),
    ("skip_after_first", "Table.Skip(Table.FirstN(Sorted, 3), 1)", [3, 2]),
    ("first_after_first", "Table.FirstN(Table.FirstN(Sorted, 3), 1)", [4]),
]


@pytest.mark.parametrize("target_dialect", TIER_ONE_TARGETS)
@pytest.mark.parametrize(
    ("shape_name", "step", "expected_ids"),
    SORTED_ROW_LIMITS,
    ids=[entry[0] for entry in SORTED_ROW_LIMITS],
)
def test_row_limit_after_sort_orders_the_limited_query(
    folding_client: FoldingClient,
    shape_name: str,
    step: str,
    expected_ids: list[int],
    target_dialect: str,
) -> None:
    """Verifies sqlglot finds ORDER BY next to every LIMIT or OFFSET and DuckDB returns the ordered rows.

    Args:
        folding_client: Shared batch-eval client.
        shape_name: Human-readable test shape label.
        step: Power Query M expression over the sorted table.
        expected_ids: Order identifiers in result order.
        target_dialect: Verified Tier 1 target dialect.
    """
    response = folding_client.evaluate(
        f"{ORDERS_NAVIGATION}"
        'Sorted = Table.Sort(Orders, {{"amount", Order.Descending}, {"order_id", Order.Ascending}}) '
        f"in {step}",
        target_dialect=target_dialect,
        schemas=ORDERS_SCHEMA,
    )
    assert response["status"] == "compiled", (shape_name, response)

    parsed = _parse_target_query(response["sql"], target_dialect)
    limited = [
        select
        for select in parsed.find_all(exp.Select)
        if select.args.get("limit") or select.args.get("offset")
    ]
    assert limited, response["sql"]
    for select in limited:
        assert select.args.get("order"), response["sql"]

    if target_dialect == "duckdb":
        rows = _make_orders_connection().execute(response["sql"]).fetchall()
        assert [row[0] for row in rows] == expected_ids


def test_row_limit_fails_closed_when_a_step_loses_the_sort_key(
    folding_client: FoldingClient,
) -> None:
    """Verifies a row limit after a dropped or rewritten sort key needs a row order.

    Args:
        folding_client: Shared batch-eval client.
    """
    for step in (
        'Table.FirstN(Table.RemoveColumns(Sorted, {"amount"}), 2)',
        'Table.FirstN(Table.TransformColumns(Sorted, {{"amount", each 0 - _}}), 2)',
    ):
        response = folding_client.evaluate(
            f'{ORDERS_NAVIGATION}Sorted = Table.Sort(Orders, "amount") in {step}',
            schemas=ORDERS_SCHEMA,
        )
        assert response["status"] == "failed_closed", response
        assert response["reason_code"] == "needs_row_order"


def test_from_records_columns_argument_selects_and_orders_columns(
    folding_client: FoldingClient,
) -> None:
    """Verifies the second Table.FromRecords argument sets the output columns.

    Args:
        folding_client: Shared batch-eval client.
    """
    records = '{[a = 1, b = "x"], [b = "y", a = 2]}'
    for columns, names, rows in (
        ('{"b", "a"}', ["b", "a"], [("x", 1), ("y", 2)]),
        ('{"a"}', ["a"], [(1,), (2,)]),
    ):
        response = folding_client.evaluate(f"Table.FromRecords({records}, {columns})")
        assert response["status"] == "compiled", response
        cursor = duckdb.connect().execute(response["sql"])
        assert [column[0] for column in cursor.description] == names
        assert cursor.fetchall() == rows

    missing = folding_client.evaluate(f'Table.FromRecords({records}, {{"a", "z"}})')
    assert missing["status"] == "failed_closed", missing
    assert missing["reason_code"] == "invalid_request"
