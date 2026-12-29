"""External judge tests for preserved failure facts, per-statement recovery, CLI defaults, and Arrow IPC."""

from __future__ import annotations

import ctypes
import importlib.util
import io
import json
import subprocess

import polars as pl
from conftest import compile_request, compile_sql
from test_external_judges import (
    BINARY_PATH,
    REPO_ROOT,
    BatchEvaluatorClient,
)

SHARED_LIB_PATH = REPO_ROOT / "build" / "libbloodglot.so"


def test_failed_closed_preserves_lineage_fingerprints_line_col_and_all_errors(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies that a failed cross-dialect query preserves full source facts and all diagnostics.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    sql = (
        "SELECT\n"
        "  o.id,\n"
        "  dbo.my_udf(o.amt) AS score,\n"
        "  o.a + o.b AS total\n"
        "FROM raw.orders AS o\n"
        "WHERE o.status = 'OPEN'"
    )
    resp = compile_sql(evaluator, "tsql", "duckdb", sql)
    assert resp["status"] == "failed_closed"
    assert resp["sql"] == ""
    assert len(resp["fingerprint_sha256"]) == 64
    assert len(resp["fingerprint_blake3"]) == 64
    assert resp["physical_tables"] == ["raw.orders"]
    assert resp["row_columns"] == ["o.status"]
    assert resp["row_tables"] == ["raw.orders"]
    assert set(resp["used_columns"]) == {"o.a", "o.amt", "o.b", "o.id", "o.status"}
    assert len(resp["outputs"]) == 3
    assert len(resp["statements"]) == 1
    stmt = resp["statements"][0]
    assert stmt["status"] == "failed_closed"
    assert stmt["line"] == 1
    assert stmt["col"] == 1
    assert stmt["fingerprint_sha256"] == resp["fingerprint_sha256"]

    messages = [d["message"] for d in resp["diagnostics"]]
    lines = {d["line"] for d in resp["diagnostics"]}
    assert any("dbo.my_udf" in msg for msg in messages), messages
    assert any("o.a" in msg and "o.b" in msg for msg in messages), messages
    assert 3 in lines and 4 in lines


def test_multi_statement_recovery_reports_per_statement_sql_and_blocks_top_level_sql(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies parse recovery past SET/EXEC/GRANT while preserving top-level fail-closed safety.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    script = (
        "SET NOCOUNT ON;\n"
        "SELECT id FROM dbo.orders;\n"
        "GRANT SELECT ON dbo.orders TO analyst;\n"
        "SELECT c.name FROM dbo.customers AS c"
    )
    resp = compile_sql(evaluator, "tsql", "duckdb", script)
    assert resp["status"] == "failed_closed"
    assert resp["sql"] == ""
    assert resp["fingerprint_sha256"] == ""
    assert resp["physical_tables"] == ["dbo.customers", "dbo.orders"]
    assert len(resp["statements"]) == 4

    s0, s1, s2, s3 = resp["statements"]
    assert s0["kind"] == "unsupported"
    assert s0["status"] == "failed_closed"
    assert s0["reason_code"] == "unsupported_statement"
    assert s0["line"] == 1
    assert s0["sql"] == ""
    assert s0["fingerprint_sha256"] == ""

    assert s1["kind"] == "query"
    assert s1["status"] == "compiled"
    assert s1["sql"] == "SELECT id FROM dbo.orders"
    assert s1["line"] == 2
    assert len(s1["fingerprint_sha256"]) == 64
    assert s1["physical_tables"] == ["dbo.orders"]

    assert s2["kind"] == "unsupported"
    assert s2["status"] == "failed_closed"
    assert s2["reason_code"] == "unsupported_statement"
    assert s2["line"] == 3

    assert s3["kind"] == "query"
    assert s3["status"] == "compiled"
    assert s3["sql"] == "SELECT c.name FROM dbo.customers AS c"
    assert s3["line"] == 4
    assert s3["physical_tables"] == ["dbo.customers"]


def test_cli_fingerprint_and_lineage_defaults_without_explicit_target() -> None:
    """Verifies CLI fingerprint and lineage exit codes when cross-dialect lowering fails or --to is omitted."""
    sql = "SELECT dbo.my_udf(a) FROM dbo.orders WHERE region = 'EMEA'"
    fp_run = subprocess.run(
        [str(BINARY_PATH), "fingerprint", "--from", "tsql", "--to", "duckdb", sql],
        capture_output=True,
        text=True,
        check=False,
    )
    assert fp_run.returncode == 0, fp_run.stdout + fp_run.stderr
    assert len(fp_run.stdout.strip()) == 64

    lin_default = subprocess.run(
        [str(BINARY_PATH), "lineage", "--from", "tsql", sql],
        capture_output=True,
        text=True,
        check=False,
    )
    assert lin_default.returncode == 0, lin_default.stdout + lin_default.stderr
    lin_payload = json.loads(lin_default.stdout)
    assert lin_payload["status"] == "failed_closed"
    assert lin_payload["sql"] == ""
    assert lin_payload["physical_tables"] == ["dbo.orders"]
    assert lin_payload["row_tables"] == ["dbo.orders"]
    assert lin_payload["fingerprint_sha256"] == fp_run.stdout.strip()

    lin_clean = subprocess.run(
        [str(BINARY_PATH), "lineage", "--from", "tsql", "SELECT TOP 5 a FROM dbo.orders"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert lin_clean.returncode == 0, lin_clean.stdout + lin_clean.stderr
    clean_payload = json.loads(lin_clean.stdout)
    assert clean_payload["status"] == "compiled"
    assert clean_payload["sql"] == "SELECT a FROM dbo.orders LIMIT 5"
    assert clean_payload["physical_tables"] == ["dbo.orders"]

    lin_cross = subprocess.run(
        [str(BINARY_PATH), "lineage", "--from", "tsql", "--to", "duckdb", sql],
        capture_output=True,
        text=True,
        check=False,
    )
    assert lin_cross.returncode == 1
    cross_payload = json.loads(lin_cross.stdout)
    assert cross_payload["status"] == "failed_closed"
    assert cross_payload["physical_tables"] == ["dbo.orders"]
    assert cross_payload["fingerprint_sha256"] == fp_run.stdout.strip()


def test_tier3_failed_expressions_preserve_used_columns_and_lookup_stages(
    evaluator: BatchEvaluatorClient,
) -> None:
    """Verifies failed Tier 3 expressions retain used_columns, physical_tables, and stages.

    Args:
        evaluator: Persistent bloodglot batch-eval client.
    """
    ds_resp = compile_request(
        evaluator,
        "datastage",
        "duckdb",
        "MyCustomFn(InLink.CustomerId, Lookup(dim_customer, InLink.RegionKey))",
        mode="expr",
    )
    assert ds_resp["status"] == "failed_closed"
    assert ds_resp["sql"] == ""
    assert "MYCUSTOMFN" in ds_resp["diagnostics"][0]["message"]
    assert ds_resp["physical_tables"] == ["dim_customer"]
    assert "inlink.customerid" in ds_resp["used_columns"]
    assert "inlink.regionkey" in ds_resp["used_columns"]
    assert len(ds_resp["stages"]) == 1

    atl_resp = compile_request(
        evaluator,
        "atl",
        "duckdb",
        "lookup_ext([DS.OWNER.DIM_ITEM], [ITEM_DESC], ['N/A'], [ITEM_ID, '=', Query.ITEM_ID])",
        mode="expr",
    )
    assert atl_resp["status"] == "needs_stage"
    assert atl_resp["physical_tables"] == ["ds.owner.dim_item"]
    assert atl_resp["stages"][0]["return_sql"] == "ITEM_DESC"
    assert atl_resp["stages"][0]["span_end"] > atl_resp["stages"][0]["span_start"]


def test_cabi_eval_ipc_into_error_codes() -> None:
    """Verifies C-ABI bloodglot_eval_ipc_into validates malformed IPC, dialects, and table names."""
    assert SHARED_LIB_PATH.is_file()
    lib = ctypes.CDLL(str(SHARED_LIB_PATH))
    byte_ptr = ctypes.POINTER(ctypes.c_uint8)
    lib.blood_thread_enter.argtypes = []
    lib.blood_thread_enter.restype = ctypes.c_int32
    lib.blood_thread_leave.argtypes = []
    lib.blood_thread_leave.restype = None
    lib.bloodglot_eval_ipc_into.argtypes = [
        byte_ptr,
        ctypes.c_size_t,
        byte_ptr,
        ctypes.c_size_t,
        byte_ptr,
        ctypes.c_size_t,
        byte_ptr,
        ctypes.c_size_t,
    ]
    lib.bloodglot_eval_ipc_into.restype = ctypes.c_int64

    assert lib.blood_thread_enter() == 0
    try:
        bad = (ctypes.c_uint8 * 3)(1, 2, 3)
        dst = (ctypes.c_uint8 * 64)()

        def _buf(text: str) -> tuple[ctypes.Array[ctypes.c_uint8], int]:
            raw = text.encode("utf-8")
            arr = (ctypes.c_uint8 * len(raw)).from_buffer_copy(raw)
            return arr, len(raw)

        t_ok, t_ok_len = _buf("duckdb")
        t_bad, t_bad_len = _buf("no_such_dialect")
        t_unverified, t_unverified_len = _buf("bigquery")
        tbl_ok, tbl_ok_len = _buf("outcomes")
        tbl_bad, tbl_bad_len = _buf("no_such_table")

        assert lib.bloodglot_eval_ipc_into(bad, 3, t_ok, t_ok_len, tbl_ok, tbl_ok_len, dst, 64) == -1
        assert lib.bloodglot_eval_ipc_into(bad, 3, t_bad, t_bad_len, tbl_ok, tbl_ok_len, dst, 64) == -2
        assert (
            lib.bloodglot_eval_ipc_into(
                bad, 3, t_unverified, t_unverified_len, tbl_ok, tbl_ok_len, dst, 64
            )
            == -2
        )
        assert lib.bloodglot_eval_ipc_into(bad, 3, t_ok, t_ok_len, tbl_bad, tbl_bad_len, dst, 64) == -2
    finally:
        lib.blood_thread_leave()


def _assert_optional_pyarrow_duckdb_bridge(
    outcomes_dataframe: pl.DataFrame,
    statements_dataframe: pl.DataFrame,
    stages_ipc_bytes: bytes,
) -> None:
    """Runs optional PyArrow IPC and DuckDB registration checks when pyarrow is installed.

    Args:
        outcomes_dataframe: Polars outcomes DataFrame decoded from Arrow IPC.
        statements_dataframe: Polars statements DataFrame decoded from Arrow IPC.
        stages_ipc_bytes: Raw Arrow IPC bytes returned by bloodglot_eval_ipc_into.
    """
    import duckdb
    import pyarrow.ipc as pa_ipc

    connection = duckdb.connect()
    try:
        connection.register("outcomes_df", outcomes_dataframe)
        connection.register("stmts_df", statements_dataframe)
        joined = connection.sql(
            "SELECT o.id, s.statement_index, s.status, s.sql "
            "FROM outcomes_df AS o JOIN stmts_df AS s ON o.id = s.id "
            "WHERE o.id = 'e3' ORDER BY s.statement_index"
        ).fetchall()
    finally:
        connection.close()

    assert joined == [
        ("e3", 0, "failed_closed", ""),
        ("e3", 1, "compiled", "SELECT id FROM dbo.orders LIMIT 5"),
    ]

    stages_table = pa_ipc.open_stream(stages_ipc_bytes).read_all()
    assert stages_table.num_rows == 1
    assert stages_table["id"].to_pylist() == ["e1"]
    assert stages_table["relation"].to_pylist() == ["DimProduct"]
    assert stages_table["return_sql"].to_pylist() == ["DimProduct.Category"]


def test_arrow_ipc_roundtrip_cli_cabi_polars() -> None:
    """Verifies zero-disk-write Arrow IPC round-trips across CLI, C-ABI, and native Polars IPC."""
    expressions_dataframe = pl.DataFrame(
        {
            "artifact_name": ["sales.pbix", "sales.pbix", "sales.pbix"],
            "id": ["e1", "e2", "e3"],
            "source_lang": ["dax", "m_query", "tsql"],
            "mode": ["expr", "expr", "stmt"],
            "expression": [
                "RELATED(DimProduct[Category])",
                "Number.Round([Price], 2)",
                "SET NOCOUNT ON;\nSELECT TOP 5 id FROM dbo.orders",
            ],
        }
    )
    in_buf = io.BytesIO()
    expressions_dataframe.write_ipc_stream(
        in_buf, compat_level=pl.CompatLevel.oldest()
    )
    input_ipc_bytes = in_buf.getvalue()

    cli_run = subprocess.run(
        [
            str(BINARY_PATH),
            "batch",
            "--ipc",
            "--to",
            "databricks",
            "--table",
            "outcomes",
        ],
        input=input_ipc_bytes,
        capture_output=True,
        check=True,
    )
    outcomes_dataframe = pl.read_ipc_stream(cli_run.stdout)
    assert outcomes_dataframe.height == 3
    assert outcomes_dataframe["id"].to_list() == ["e1", "e2", "e3"]
    assert outcomes_dataframe["status"].to_list() == [
        "needs_stage",
        "compiled",
        "failed_closed",
    ]
    assert outcomes_dataframe["sql"].to_list()[1] == "BROUND(Price, 2)"
    assert outcomes_dataframe["sql"].to_list()[2] == ""
    assert json.loads(outcomes_dataframe["physical_tables_json"].to_list()[0]) == [
        "dimproduct"
    ]
    assert json.loads(outcomes_dataframe["physical_tables_json"].to_list()[2]) == [
        "dbo.orders"
    ]

    stmts_run = subprocess.run(
        [
            str(BINARY_PATH),
            "batch-eval",
            "--ipc",
            "--to",
            "databricks",
            "--table",
            "statements",
            "--out",
            "-",
        ],
        input=input_ipc_bytes,
        capture_output=True,
        check=True,
    )
    statements_dataframe = pl.read_ipc_stream(stmts_run.stdout)
    joined_rows = (
        outcomes_dataframe.select("id")
        .join(statements_dataframe, on="id")
        .filter(pl.col("id") == "e3")
        .sort("statement_index")
        .select("id", "statement_index", "status", "sql")
        .rows()
    )
    assert joined_rows == [
        ("e3", 0, "failed_closed", ""),
        ("e3", 1, "compiled", "SELECT id FROM dbo.orders LIMIT 5"),
    ]

    lib = ctypes.CDLL(str(SHARED_LIB_PATH))
    byte_ptr = ctypes.POINTER(ctypes.c_uint8)
    lib.blood_thread_enter.argtypes = []
    lib.blood_thread_enter.restype = ctypes.c_int32
    lib.blood_thread_leave.argtypes = []
    lib.blood_thread_leave.restype = None
    lib.bloodglot_eval_ipc_into.argtypes = [
        byte_ptr,
        ctypes.c_size_t,
        byte_ptr,
        ctypes.c_size_t,
        byte_ptr,
        ctypes.c_size_t,
        byte_ptr,
        ctypes.c_size_t,
    ]
    lib.bloodglot_eval_ipc_into.restype = ctypes.c_int64
    assert lib.blood_thread_enter() == 0
    try:
        in_arr = (ctypes.c_uint8 * len(input_ipc_bytes)).from_buffer_copy(
            input_ipc_bytes
        )
        tgt = b"databricks"
        tgt_arr = (ctypes.c_uint8 * len(tgt)).from_buffer_copy(tgt)
        tbl = b"stages"
        tbl_arr = (ctypes.c_uint8 * len(tbl)).from_buffer_copy(tbl)
        tiny = (ctypes.c_uint8 * 8)()
        rc = int(
            lib.bloodglot_eval_ipc_into(
                in_arr,
                len(input_ipc_bytes),
                tgt_arr,
                len(tgt),
                tbl_arr,
                len(tbl),
                tiny,
                8,
            )
        )
        assert rc < -1000
        needed = -rc - 1000
        out_buf = (ctypes.c_uint8 * needed)()
        written = int(
            lib.bloodglot_eval_ipc_into(
                in_arr,
                len(input_ipc_bytes),
                tgt_arr,
                len(tgt),
                tbl_arr,
                len(tbl),
                out_buf,
                needed,
            )
        )
        assert written == needed
        stages_ipc_bytes = bytes(out_buf[:written])
    finally:
        lib.blood_thread_leave()

    stages_dataframe = pl.read_ipc_stream(stages_ipc_bytes)
    assert stages_dataframe.height == 1
    assert stages_dataframe["id"].to_list() == ["e1"]
    assert stages_dataframe["relation"].to_list() == ["DimProduct"]
    assert stages_dataframe["return_sql"].to_list() == ["DimProduct.Category"]

    if importlib.util.find_spec("pyarrow") is not None:
        _assert_optional_pyarrow_duckdb_bridge(
            outcomes_dataframe, statements_dataframe, stages_ipc_bytes
        )


def test_arrow_ipc_schemas_column_types_and_secret_params() -> None:
    """Verifies Arrow IPC batch evaluation handles schemas, column_types, and secret_params columns."""
    shared_schemas = json.dumps(
        {
            "raw.orders": ["order_id", "customer_id"],
            "raw.customers": ["customer_id", "region"],
        }
    )
    request_dataframe = pl.DataFrame(
        {
            "id": ["q1", "q2", "q3", "q4"],
            "source_lang": ["tsql", "duckdb", "datastage", "duckdb"],
            "mode": ["stmt", "stmt", "expr", "stmt"],
            "target_dialect": ["databricks", "duckdb", "snowflake", "duckdb"],
            "text": [
                "SELECT TOP 5 [amt] / [qty] AS unit_price FROM [dbo].[sales]",
                "SELECT region, c.* FROM raw.orders AS o JOIN raw.customers AS c ON o.customer_id = c.customer_id",
                "Trim(in_link.Code) : #API_TOKEN#",
                "SELECT 1",
            ],
            "column_types": [json.dumps({"amt": "INT", "qty": "INT"}), "", "", "not-json"],
            "schemas": ["", shared_schemas, "", ""],
            "secret_params": ["", "", json.dumps(["API_TOKEN"]), ""],
        }
    )
    input_buffer = io.BytesIO()
    request_dataframe.write_ipc_stream(input_buffer, compat_level=pl.CompatLevel.oldest())
    ipc_payload = input_buffer.getvalue()

    outcomes_run = subprocess.run(
        [str(BINARY_PATH), "batch", "--ipc", "--to", "duckdb", "--table", "outcomes"],
        input=ipc_payload,
        capture_output=True,
        check=True,
    )
    outcomes_dataframe = pl.read_ipc_stream(outcomes_run.stdout)
    assert outcomes_dataframe["status"].to_list() == [
        "compiled",
        "compiled",
        "compiled",
        "failed_closed",
    ]
    assert "DIV" in outcomes_dataframe["sql"].to_list()[0]
    assert "SECRET('API_TOKEN')" in outcomes_dataframe["sql"].to_list()[2]
    assert outcomes_dataframe["reason_code"].to_list()[3] == "invalid_request"

    outputs_run = subprocess.run(
        [str(BINARY_PATH), "batch", "--ipc", "--to", "duckdb", "--table", "outputs"],
        input=ipc_payload,
        capture_output=True,
        check=True,
    )
    outputs_dataframe = pl.read_ipc_stream(outputs_run.stdout)
    q2_outputs = outputs_dataframe.filter(pl.col("id") == "q2")
    assert q2_outputs["name"].to_list() == ["region", "customer_id", "region"]
    assert q2_outputs["kind"].to_list() == ["exact", "exact", "exact"]
