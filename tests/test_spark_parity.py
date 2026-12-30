"""Parity judges that run compiled Databricks SQL on a local Spark engine."""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from collections.abc import Iterator

import pytest
from record_databricks_e4 import (
    PLAN_ERROR_MARKER,
    QUERY_PROBES,
    SNAPSHOT_PATH,
    NamedQuery,
    StatementResult,
    _record_extracted_plans,
    _record_queries,
    _record_scalars,
    _record_tpc_plans,
    _record_vectors,
    _sanitize_response,
)
from test_corpus_truth_vectors import _evaluate_batch as _evaluate_vectors

pyspark_sql = pytest.importorskip("pyspark.sql")
pyspark_errors = pytest.importorskip("pyspark.errors")

SNAPSHOT = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))
DATABRICKS_ONLY_PROBES = frozenset({"secret_with_one_argument"})
SPARK_SETTINGS = {
    "spark.sql.ansi.enabled": "true",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.shuffle.partitions": "1",
    "spark.ui.enabled": "false",
}

type SparkValue = (
    bool | int | float | str | dt.date | dt.datetime | list[int] | list[str] | None
)


def _render_value(value: SparkValue) -> str | None:
    """Writes a Spark value the way that the statement execution API writes it.

    Args:
        value: Python value returned by Spark.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        return json.dumps(value)
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, list):
        return json.dumps([str(item) for item in value])
    return str(value)


class SparkClient:
    """Runs recorder statements on a local Spark session."""

    def __init__(self, session: pyspark_sql.SparkSession) -> None:
        """Keeps the session.

        Args:
            session: Local Spark session.
        """
        self.session = session

    def run(
        self, statement: str, catalog: str | None = None, schema: str | None = None
    ) -> StatementResult:
        """Runs one statement and returns the response shape of the recorder.

        Args:
            statement: Databricks SQL text.
            catalog: Unused, because a local session has no sample catalog.
            schema: Unused, because a local session has no sample schema.
        """
        assert catalog is None
        assert schema is None
        try:
            dataframe = self.session.sql(statement)
            rows = [
                [_render_value(value) for value in row] for row in dataframe.collect()
            ]
        except pyspark_errors.PySparkException as error:
            return _failed_response(str(error))

        if rows and str(rows[0][0]).startswith(PLAN_ERROR_MARKER):
            rows = [[line] for row in rows for line in str(row[0]).split("\n")]
        columns = [
            {"name": field.name, "type_text": field.dataType.simpleString()}
            for field in dataframe.schema.fields
        ]
        return _sanitize_response(
            {
                "status": {"state": "SUCCEEDED"},
                "manifest": {"schema": {"columns": columns}},
                "result": {"data_array": rows},
            }
        )


def _failed_response(message: str) -> StatementResult:
    """Builds the response of a rejected statement.

    Args:
        message: Spark error text.
    """
    return _sanitize_response(
        {"status": {"state": "FAILED", "error": {"message": message}}}
    )


@pytest.fixture(scope="module")
def client() -> Iterator[SparkClient]:
    """Starts a local ANSI Spark session in UTC."""
    os.environ["TZ"] = "UTC"
    time.tzset()
    builder = pyspark_sql.SparkSession.builder.master("local[2]")
    for name, value in SPARK_SETTINGS.items():
        builder = builder.config(name, value)

    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("OFF")
    yield SparkClient(session)
    session.stop()


def test_scalar_probes_match_databricks(client: SparkClient) -> None:
    """Compares the value, type and error class of every scalar probe.

    Args:
        client: Local Spark client.
    """
    for key, record in _record_scalars(client).items():
        if key in DATABRICKS_ONLY_PROBES:
            continue
        live = SNAPSHOT["scalar_probes"][key]
        assert record.get("type") == live.get("type"), key
        assert json.dumps(record.get("value")) == json.dumps(live.get("value")), key
        assert record.get("error", {}).get("error_class") == live.get("error", {}).get(
            "error_class"
        ), key


def test_query_probes_match_databricks(client: SparkClient) -> None:
    """Compares the rows and types of every query probe.

    Args:
        client: Local Spark client.
    """
    queries = [NamedQuery(key, sql) for key, sql in QUERY_PROBES.items()]
    records, errors = _record_queries(client, queries, len(queries))
    assert errors == {}

    for key, record in records.items():
        live = SNAPSHOT["query_probes"][key]
        assert record["column_types"] == live["column_types"], key
        assert sorted(map(json.dumps, record["rows"])) == sorted(
            map(json.dumps, live["rows"])
        ), key


def test_compiled_probes_keep_the_live_value(client: SparkClient) -> None:
    """Runs the Databricks form that the compiler emits for each scalar probe.

    Args:
        client: Local Spark client.
    """
    probes = {
        key: record
        for key, record in SNAPSHOT["scalar_probes"].items()
        if "error" not in record
    }
    responses = _evaluate_vectors(
        [
            {
                "id": key,
                "mode": "expr",
                "source_lang": "databricks",
                "target_dialect": "databricks",
                "text": record["sql"],
            }
            for key, record in probes.items()
        ]
    )
    queries = [
        NamedQuery(key, f"SELECT {response['sql']} AS result_value")
        for key, response in responses.items()
        if response["status"] == "compiled"
    ]
    originals = [
        NamedQuery(query.key, f"SELECT {probes[query.key]['sql']} AS result_value")
        for query in queries
    ]
    records, errors = _record_queries(client, queries, len(queries))
    original_records, _ = _record_queries(client, originals, len(originals))
    assert errors == {}
    for key, record in records.items():
        assert record["rows"] == original_records[key]["rows"], key
        assert record["column_types"] == original_records[key]["column_types"], key


def test_vectors_match_databricks(client: SparkClient) -> None:
    """Runs every compiled truth vector and compares it with the live run.

    A vector whose SQL changed since the recording must still give the same outcome.

    Args:
        client: Local Spark client.
    """
    live_results = SNAPSHOT["vectors"]["results"]
    for key, result in _record_vectors(client)["results"].items():
        live = live_results.get(key)
        if live is None:
            assert result["outcome"] in {"equal", "equal_values"}, key
            continue
        if result["sql"] == live["sql"]:
            assert result["outcome"] == live["outcome"], key
            assert result.get("column_types") == live.get("column_types"), key
            assert json.dumps(result.get("rows")) == json.dumps(live.get("rows")), key
        else:
            assert result["outcome"] in {"equal", "equal_values"}, key


def test_fixed_defects_execute_cleanly_on_spark(client: SparkClient) -> None:
    """Runs the fixed Databricks defect expressions live on Spark 4.3.0.

    Args:
        client: Local Spark client.
    """
    cases = [
        ("atl", "cast('2024.01.01', 'datetime')", "2024-01-01T00:00:00"),
        ("mysql", "CASE WHEN 1 THEN 1 ELSE 0 END", "1"),
        ("mysql", "NOT 1", "false"),
        ("mysql", "1 OR 0", "true"),
        ("postgres", "CAST(CAST(2.5 AS DOUBLE PRECISION) AS INTEGER)", "2"),
        ("duckdb", "CAST(CAST(2.5 AS DOUBLE) AS INTEGER)", "2"),
        ("duckdb", "CAST(2.5 AS INTEGER)", "3"),
    ]
    responses = _evaluate_vectors(
        [
            {
                "id": f"fixed_{index}",
                "mode": "expr",
                "source_lang": source_lang,
                "target_dialect": "databricks",
                "text": text,
            }
            for index, (source_lang, text, _) in enumerate(cases)
        ]
    )
    for index, (source_lang, text, expected) in enumerate(cases):
        response = responses[f"fixed_{index}"]
        assert response["status"] == "compiled", (source_lang, text, response)
        result = client.run(f"SELECT {response['sql']} AS result_value")
        assert result["state"] == "SUCCEEDED", (
            source_lang,
            text,
            response["sql"],
            result,
        )
        assert result["rows"][0][0] == expected, (
            source_lang,
            text,
            response["sql"],
            result,
        )


def test_compiled_plans_pass_analysis(client: SparkClient) -> None:
    """Analyzes every compiled TPC query and extracted record on typed stubs.

    Args:
        client: Local Spark client.
    """
    plans = {
        **_record_tpc_plans(client, has_samples=False),
        **_record_extracted_plans(client),
    }
    assert {key: plan["errors"] for key, plan in plans.items() if plan["errors"]} == {}


def test_try_cast_and_array_agg_parity_between_spark_and_duckdb(
    client: SparkClient,
) -> None:
    """Verifies Spark 4.3.0 and compiled DuckDB return matching results for TRY_CAST and ARRAY_AGG.

    Args:
        client: Local Spark client.
    """
    import duckdb

    cases = [
        ("expr", "TRY_CAST('2.7' AS INT)"),
        ("expr", "TRY_CAST('2.0' AS INT)"),
        ("expr", "TRY_CAST(' 42 ' AS INT)"),
        ("expr", "TRY_CAST('+17' AS BIGINT)"),
        ("expr", "TRY_CAST('-9' AS SMALLINT)"),
        ("expr", "TRY_CAST('1e2' AS INT)"),
        ("expr", "TRY_CAST('0x10' AS INT)"),
        ("expr", "TRY_CAST('99999999999999999999' AS INT)"),
        ("stmt", "SELECT ARRAY_AGG(x) FROM (SELECT 1 AS x UNION ALL SELECT NULL UNION ALL SELECT 2) AS t"),
        ("stmt", "SELECT COLLECT_LIST(x) FROM (SELECT CAST(NULL AS INT) AS x) AS t"),
        ("stmt", "SELECT ARRAY_AGG(x) FILTER (WHERE x = 5) FROM (SELECT 1 AS x UNION ALL SELECT NULL) AS t"),
    ]
    responses = _evaluate_vectors(
        [
            {
                "id": f"parity_{index}",
                "mode": mode,
                "source_lang": "databricks",
                "target_dialect": "duckdb",
                "text": sql,
            }
            for index, (mode, sql) in enumerate(cases)
        ]
    )

    with duckdb.connect() as connection:
        for index, (mode, sql) in enumerate(cases):
            response = responses[f"parity_{index}"]
            assert response["status"] == "compiled", (sql, response)
            spark_sql = f"SELECT {sql}" if mode == "expr" else sql
            duck_sql = f"SELECT {response['sql']}" if mode == "expr" else response["sql"]
            spark_res = client.run(spark_sql)
            assert spark_res["state"] == "SUCCEEDED", (spark_sql, spark_res)
            duck_val = connection.execute(duck_sql).fetchone()[0]
            duck_rendered = (
                None
                if duck_val is None
                else json.dumps([str(item) for item in duck_val])
                if isinstance(duck_val, list)
                else str(duck_val)
            )
            assert duck_rendered == spark_res["rows"][0][0], (
                sql,
                response["sql"],
                duck_rendered,
                spark_res["rows"][0][0],
            )


@pytest.mark.parametrize("target_dialect", ["databricks", "spark"])
@pytest.mark.parametrize(
    "instant",
    [
        "CURRENT_TIMESTAMP",
        "TIMESTAMP '2024-11-03 05:30:00.123456Z'",
        "TIMESTAMP '2024-11-03 06:30:00.123456Z'",
        "TIMESTAMP '2024-03-10 02:30:00Z'",
    ],
)
def test_utcl_current_ignores_the_spark_session_zone(
    client: SparkClient, instant: str, target_dialect: str
) -> None:
    """Checks the UTC clock of ABAP SQL in New York, also around both daylight saving changes.

    Args:
        client: Local Spark client.
        instant: Spark expression that replaces the clock.
        target_dialect: Spark family target name.
    """
    response = _evaluate_vectors(
        [
            {
                "id": "utc",
                "mode": "expr",
                "source_lang": "sapopensql",
                "target_dialect": target_dialect,
                "text": "utcl_current( )",
            }
        ]
    )["utc"]
    assert response["status"] == "compiled", response
    assert response["sql"].count("CURRENT_TIMESTAMP") == 1
    clock_sql = response["sql"].replace("CURRENT_TIMESTAMP", instant)

    started = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    client.session.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        value, type_name = client.session.sql(
            f"SELECT {clock_sql}, typeof({clock_sql})"
        ).collect()[0]
    finally:
        client.session.conf.set("spark.sql.session.timeZone", "UTC")

    assert type_name == "timestamp_ntz"
    if instant == "CURRENT_TIMESTAMP":
        assert abs(value - started) < dt.timedelta(minutes=1)
    else:
        assert value == dt.datetime.fromisoformat(instant.split("'")[1].removesuffix("Z"))
