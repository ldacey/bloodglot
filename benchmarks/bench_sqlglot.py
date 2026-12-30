"""Reproducible release benchmark harness comparing bloodglot, sqlglot, and sqlglot[c]."""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import importlib.metadata
import io
import json
import logging
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import TypedDict

REPO_ROOT = Path(__file__).resolve().parents[1]
BUILD_DIR = REPO_ROOT / "build"
BINARY_PATH = BUILD_DIR / "bloodglot"
SHARED_LIB_PATH = BUILD_DIR / "libbloodglot.so"
HEADER_PATH = BUILD_DIR / "bloodglot.h"
WASM_PATH = BUILD_DIR / "bloodglot.wasm"
CORPUS_DIR = REPO_ROOT / "corpus"
SQL_PAIRS_PATH = CORPUS_DIR / "sql" / "sqlglot" / "sql_pairs.jsonl"
TPC_FIXTURES_DIR = CORPUS_DIR / "sql" / "sqlglot" / "fixtures" / "optimizer"
TPC_SCHEMAS_PATH = REPO_ROOT / "tests" / "tpc_schemas.json"
DEFAULT_OUTPUT_PATH = BUILD_DIR / "bench_sqlglot.json"

TIER1_TARGETS = (
    "duckdb",
    "databricks",
    "snowflake",
    "spark",
    "postgres",
    "trino",
    "bigquery",
)
TPC_TARGETS = ("databricks", "snowflake", "spark")
COLD_START_QUERY = (
    "SELECT o.order_id, COALESCE(o.discount, 0) AS discount "
    "FROM orders AS o WHERE o.status = 'OPEN' ORDER BY o.order_id DESC LIMIT 10"
)

SQLGLOT_TO_BLOODGLOT_DIALECT: dict[str, str] = {
    "athena": "trino",
    "bigquery": "bigquery",
    "clickhouse": "clickhouse",
    "databricks": "databricks",
    "db2": "db2",
    "duckdb": "duckdb",
    "hive": "hive",
    "mariadb": "mysql",
    "mysql": "mysql",
    "oracle": "oracle",
    "postgres": "postgres",
    "presto": "trino",
    "redshift": "redshift",
    "snowflake": "snowflake",
    "spark": "spark",
    "spark2": "spark",
    "sqlite": "sqlite",
    "teradata": "teradata",
    "trino": "trino",
    "tsql": "tsql",
}

DIALECT_TAGS: dict[str, int] = {
    "duckdb": 0,
    "databricks": 1,
    "spark": 2,
    "snowflake": 3,
    "tsql": 4,
    "oracle": 5,
    "teradata": 6,
    "sapopensql": 7,
    "postgres": 8,
    "trino": 9,
    "bigquery": 10,
    "redshift": 11,
    "db2": 12,
    "mysql": 13,
    "hive": 14,
    "clickhouse": 15,
    "sqlite": 16,
    "netezza": 17,
}


class TimingSummary(TypedDict):
    """Latency and throughput statistics for one engine on one workload."""

    iterations_ms: list[float]
    median_ms: float
    min_ms: float
    max_ms: float
    queries: int
    queries_per_second: float


class PairCase(TypedDict):
    """One cross-dialect SQL transpilation benchmark item."""

    sqlglot_source: str
    bloodglot_source: str
    target_dialect: str
    source_sql: str


class CabiBenchClient:
    """In-process ctypes wrapper around libbloodglot.so with a reused output buffer."""

    def __init__(self, shared_library_path: Path, initial_capacity: int = 262144) -> None:
        """Loads libbloodglot.so, registers the calling thread, and allocates a buffer.

        Args:
            shared_library_path: Path to the release libbloodglot.so shared library.
            initial_capacity: Initial byte capacity of the reused caller output buffer.
        """
        self._library = ctypes.CDLL(str(shared_library_path))

        self._library.blood_thread_enter.argtypes = []
        self._library.blood_thread_enter.restype = ctypes.c_int32

        self._library.blood_thread_leave.argtypes = []
        self._library.blood_thread_leave.restype = None

        self._library.blood_last_trap_code.argtypes = []
        self._library.blood_last_trap_code.restype = ctypes.c_int32

        self._library.bloodglot_abi_version.argtypes = []
        self._library.bloodglot_abi_version.restype = ctypes.c_uint32

        self._library.bloodglot_transpile_into.argtypes = [
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_char_p,
            ctypes.c_size_t,
        ]
        self._library.bloodglot_transpile_into.restype = ctypes.c_int64

        self._library.bloodglot_fingerprint_into.argtypes = [
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.c_uint32,
            ctypes.c_char_p,
            ctypes.c_size_t,
        ]
        self._library.bloodglot_fingerprint_into.restype = ctypes.c_int64

        self._library.bloodglot_eval_json_into.argtypes = [
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.c_char_p,
            ctypes.c_size_t,
        ]
        self._library.bloodglot_eval_json_into.restype = ctypes.c_int64

        self._library.bloodglot_eval_ipc_into.argtypes = [
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.c_char_p,
            ctypes.c_size_t,
            ctypes.c_char_p,
            ctypes.c_size_t,
        ]
        self._library.bloodglot_eval_ipc_into.restype = ctypes.c_int64

        enter_code = int(self._library.blood_thread_enter())
        if enter_code != 0:
            message = f"blood_thread_enter failed with code {enter_code}"
            raise RuntimeError(message)

        self._buffer = ctypes.create_string_buffer(initial_capacity)
        self._capacity = initial_capacity

    def _ensure_capacity(self, needed_bytes: int) -> None:
        """Grows the reused output buffer when a call requires more space.

        Args:
            needed_bytes: Minimum byte capacity required for the next call.
        """
        if needed_bytes > self._capacity:
            self._buffer = ctypes.create_string_buffer(needed_bytes)
            self._capacity = needed_bytes

    def transpile(
        self, source_sql: str, source_tag: int, target_tag: int
    ) -> str | None:
        """Transpiles one SQL statement via bloodglot_transpile_into.

        Args:
            source_sql: Source SQL text.
            source_tag: Bloodglot C-ABI source dialect integer tag.
            target_tag: Bloodglot C-ABI target dialect integer tag.
        """
        encoded = source_sql.encode("utf-8")
        result_code = int(
            self._library.bloodglot_transpile_into(
                encoded,
                len(encoded),
                source_tag,
                target_tag,
                self._buffer,
                self._capacity,
            )
        )
        if result_code < -1000:
            needed_bytes = -result_code - 1000
            self._ensure_capacity(needed_bytes)
            result_code = int(
                self._library.bloodglot_transpile_into(
                    encoded,
                    len(encoded),
                    source_tag,
                    target_tag,
                    self._buffer,
                    self._capacity,
                )
            )

        if int(self._library.blood_last_trap_code()) != 0:
            message = "bloodglot_transpile_into triggered an unexpected trap"
            raise RuntimeError(message)

        if result_code < 0:
            return None

        return self._buffer.raw[:result_code].decode("utf-8")

    def fingerprint(self, source_sql: str, source_tag: int) -> str | None:
        """Computes the canonical SHA-256 AST digest via bloodglot_fingerprint_into.

        Args:
            source_sql: Source SQL text.
            source_tag: Bloodglot C-ABI source dialect integer tag.
        """
        encoded = source_sql.encode("utf-8")
        result_code = int(
            self._library.bloodglot_fingerprint_into(
                encoded,
                len(encoded),
                source_tag,
                self._buffer,
                self._capacity,
            )
        )
        if int(self._library.blood_last_trap_code()) != 0:
            message = "bloodglot_fingerprint_into triggered an unexpected trap"
            raise RuntimeError(message)

        if result_code != 64:
            return None

        return self._buffer.raw[:result_code].decode("utf-8")

    def eval_json(self, payload: dict[str, object]) -> dict[str, object]:
        """Evaluates one structured JSON request via bloodglot_eval_json_into.

        Args:
            payload: Request dictionary matching the batch-eval JSON schema.
        """
        encoded = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        result_code = int(
            self._library.bloodglot_eval_json_into(
                encoded,
                len(encoded),
                self._buffer,
                self._capacity,
            )
        )
        if result_code < -1000:
            needed_bytes = -result_code - 1000
            self._ensure_capacity(needed_bytes)
            result_code = int(
                self._library.bloodglot_eval_json_into(
                    encoded,
                    len(encoded),
                    self._buffer,
                    self._capacity,
                )
            )

        if int(self._library.blood_last_trap_code()) != 0 or result_code < 0:
            message = f"bloodglot_eval_json_into failed with code {result_code}"
            raise RuntimeError(message)

        return json.loads(self._buffer.raw[:result_code].decode("utf-8"))

    def eval_ipc(
        self, request_ipc: bytes, default_target: str, table_name: str
    ) -> bytes:
        """Evaluates an Arrow IPC request stream via bloodglot_eval_ipc_into.

        Args:
            request_ipc: Serialized Arrow IPC stream bytes.
            default_target: Default verified target SQL dialect name.
            table_name: Selected flat Arrow IPC output table name.
        """
        target_bytes = default_target.encode("utf-8")
        table_bytes = table_name.encode("utf-8")
        result_code = int(
            self._library.bloodglot_eval_ipc_into(
                request_ipc,
                len(request_ipc),
                target_bytes,
                len(target_bytes),
                table_bytes,
                len(table_bytes),
                self._buffer,
                self._capacity,
            )
        )
        if result_code < -1000:
            needed_bytes = -result_code - 1000
            self._ensure_capacity(needed_bytes)
            result_code = int(
                self._library.bloodglot_eval_ipc_into(
                    request_ipc,
                    len(request_ipc),
                    target_bytes,
                    len(target_bytes),
                    table_bytes,
                    len(table_bytes),
                    self._buffer,
                    self._capacity,
                )
            )

        if int(self._library.blood_last_trap_code()) != 0 or result_code < 0:
            message = f"bloodglot_eval_ipc_into failed with code {result_code}"
            raise RuntimeError(message)

        return self._buffer.raw[:result_code]

    def close(self) -> None:
        """Unregisters the calling thread from the Blood runtime."""
        self._library.blood_thread_leave()


def encode_polars_ipc_stream(columns: dict[str, list[str]]) -> bytes:
    """Encodes string columns into an in-memory Arrow IPC stream via Polars.

    Args:
        columns: Mapping of column names to equal-length lists of UTF-8 strings.
    """
    import polars as pl

    dataframe = pl.DataFrame(columns)
    stream_buffer = io.BytesIO()
    dataframe.write_ipc_stream(stream_buffer, compat_level=pl.CompatLevel.oldest())
    return stream_buffer.getvalue()


def run_cli_ipc_batch(
    binary_path: Path, columns: dict[str, list[str]], table_name: str
) -> object:
    """Encodes columns as Arrow IPC, runs bloodglot batch --ipc, and decodes into Polars.

    Args:
        binary_path: Path to the release bloodglot CLI binary.
        columns: Mapping of request column names to string lists.
        table_name: Arrow IPC output table name (outcomes or outputs).
    """
    import polars as pl

    request_ipc = encode_polars_ipc_stream(columns)
    completed = subprocess.run(
        [
            str(binary_path),
            "batch",
            "--ipc",
            "--to",
            "duckdb",
            "--table",
            table_name,
        ],
        input=request_ipc,
        capture_output=True,
        check=True,
    )
    return pl.read_ipc_stream(completed.stdout)


def read_vm_hwm_kib() -> int:
    """Reads the current process peak resident set size (VmHWM) in KiB on Linux."""
    status_text = Path("/proc/self/status").read_text(encoding="utf-8")
    for line in status_text.splitlines():
        if line.startswith("VmHWM:"):
            parts = line.split()
            return int(parts[1])
    message = "VmHWM entry not found in /proc/self/status"
    raise RuntimeError(message)


def read_tpc_queries(benchmark_name: str) -> list[str]:
    """Reads source SQL queries from one TPC optimizer fixture file.

    Args:
        benchmark_name: Fixture folder name such as tpc-h or tpc-ds.
    """
    fixture_path = TPC_FIXTURES_DIR / benchmark_name / f"{benchmark_name}.sql"
    raw_text = fixture_path.read_text(encoding="utf-8")
    filtered_lines = [
        line for line in raw_text.split("\n") if not line.startswith(("#", "--"))
    ]
    statements = [part.strip() for part in "\n".join(filtered_lines).split(";")]
    return [statement for statement in statements if statement][::2]


def read_candidate_cross_pairs() -> list[PairCase]:
    """Builds unique cross-dialect SQL statement candidates from sql_pairs.jsonl."""
    raw_lines = SQL_PAIRS_PATH.read_text(encoding="utf-8").splitlines()
    seen_keys: set[tuple[str, str, str]] = set()
    candidates: list[PairCase] = []

    for line in raw_lines:
        if not line:
            continue
        entry = json.loads(line)
        sqlglot_source = str(entry["source_dialect"]).split(",")[0]
        bloodglot_source = SQLGLOT_TO_BLOODGLOT_DIALECT.get(sqlglot_source)
        if bloodglot_source is None:
            continue
        source_sql = str(entry["source_sql"])
        for target_dialect in TIER1_TARGETS:
            if bloodglot_source == target_dialect:
                continue
            dedup_key = (sqlglot_source, target_dialect, source_sql)
            if dedup_key in seen_keys:
                continue
            seen_keys.add(dedup_key)
            candidates.append(
                {
                    "sqlglot_source": sqlglot_source,
                    "bloodglot_source": bloodglot_source,
                    "target_dialect": target_dialect,
                    "source_sql": source_sql,
                }
            )

    return candidates


def summarize_timings(iterations_seconds: list[float], query_count: int) -> TimingSummary:
    """Computes median, min, max milliseconds and throughput from raw iteration times.

    Args:
        iterations_seconds: Measured iteration durations in seconds.
        query_count: Number of queries executed per iteration.
    """
    iterations_ms = [round(duration * 1000.0, 3) for duration in iterations_seconds]
    median_ms = round(statistics.median(iterations_ms), 3)
    min_ms = round(min(iterations_ms), 3)
    max_ms = round(max(iterations_ms), 3)
    queries_per_second = (
        round(query_count / (median_ms / 1000.0), 1) if median_ms > 0 else 0.0
    )

    return {
        "iterations_ms": iterations_ms,
        "median_ms": median_ms,
        "min_ms": min_ms,
        "max_ms": max_ms,
        "queries": query_count,
        "queries_per_second": queries_per_second,
    }


def time_callable(
    action: object, warmup_iterations: int, timed_iterations: int, query_count: int
) -> TimingSummary:
    """Runs warmup and timed iterations of one zero-argument benchmark callable.

    Args:
        action: Zero-argument callable executing one full workload pass.
        warmup_iterations: Number of untimed warmup passes.
        timed_iterations: Number of timed passes.
        query_count: Number of queries executed per pass.
    """
    if not callable(action):
        message = "benchmark action must be callable"
        raise TypeError(message)

    for _ in range(warmup_iterations):
        action()

    durations: list[float] = []
    for _ in range(timed_iterations):
        start_time = time.perf_counter()
        action()
        durations.append(time.perf_counter() - start_time)

    return summarize_timings(durations, query_count)


def verify_sqlglot_engine(engine_name: str) -> dict[str, object]:
    """Verifies whether sqlglotc C extensions are active or absent as required.

    Args:
        engine_name: Either sqlglot_c or sqlglot_py.
    """
    import sqlglot
    import sqlglot.parser

    parser_file = str(sqlglot.parser.__file__)
    sqlglot_version = importlib.metadata.version("sqlglot")
    logging.getLogger("sqlglot").setLevel(logging.CRITICAL)

    if engine_name == "sqlglot_c":
        distribution = importlib.metadata.distribution("sqlglotc")
        if not parser_file.endswith(".so"):
            message = f"expected compiled .so parser for sqlglot[c], got {parser_file}"
            raise RuntimeError(message)
        return {
            "engine": engine_name,
            "sqlglot_version": sqlglot_version,
            "sqlglotc_version": distribution.version,
            "parser_module_path": Path(parser_file).name,
            "compiled_extensions_active": True,
        }

    try:
        importlib.metadata.distribution("sqlglotc")
    except importlib.metadata.PackageNotFoundError:
        pass
    else:
        message = "sqlglotc must not be installed in pure-Python sqlglot worker"
        raise RuntimeError(message)

    if not parser_file.endswith(".py"):
        message = f"expected pure-Python .py parser for sqlglot, got {parser_file}"
        raise RuntimeError(message)

    return {
        "engine": engine_name,
        "sqlglot_version": sqlglot_version,
        "sqlglotc_version": None,
        "parser_module_path": Path(parser_file).name,
        "compiled_extensions_active": False,
    }


def distribution_installed_bytes(distribution_names: list[str]) -> int:
    """Computes total installed bytes on disk across named Python distributions.

    Args:
        distribution_names: Package names installed in the current interpreter.
    """
    seen_paths: set[Path] = set()
    total_bytes = 0

    for distribution_name in distribution_names:
        distribution = importlib.metadata.distribution(distribution_name)
        for relative_file in distribution.files or ():
            located = Path(str(distribution.locate_file(relative_file))).resolve()
            if located in seen_paths or not located.is_file():
                continue
            seen_paths.add(located)
            total_bytes += located.stat().st_size

    return total_bytes


def run_sqlglot_filter(candidates: list[PairCase]) -> list[int]:
    """Returns indices of candidate pairs that sqlglot transpiles cleanly.

    Args:
        candidates: Candidate cross-dialect SQL pairs.
    """
    import sqlglot

    logging.getLogger("sqlglot").setLevel(logging.CRITICAL)
    accepted_indices: list[int] = []

    for index, case in enumerate(candidates):
        try:
            emitted = sqlglot.transpile(
                case["source_sql"],
                read=case["sqlglot_source"],
                write=case["target_dialect"],
            )
        except sqlglot.errors.SqlglotError:
            emitted = []
        if emitted and emitted[0]:
            accepted_indices.append(index)

    return accepted_indices


def measure_sqlglot_cold_start(
    warmup_iterations: int, timed_iterations: int
) -> TimingSummary:
    """Measures fresh Python process startup plus one sqlglot.transpile call.

    Args:
        warmup_iterations: Number of untimed warmup invocations.
        timed_iterations: Number of timed invocations.
    """
    snippet = (
        "import logging, sqlglot; "
        "logging.getLogger('sqlglot').setLevel(logging.CRITICAL); "
        f"out = sqlglot.transpile({COLD_START_QUERY!r}, read='duckdb', write='databricks')[0]; "
        "assert out"
    )

    def run_once() -> None:
        completed = subprocess.run(
            [sys.executable, "-c", snippet],
            capture_output=True,
            text=True,
            check=True,
        )
        if completed.returncode != 0:
            message = "sqlglot cold-start subprocess failed"
            raise RuntimeError(message)

    return time_callable(run_once, warmup_iterations, timed_iterations, 1)


def run_sqlglot_rss_probe(tpcds_queries: list[str]) -> dict[str, object]:
    """Runs all 294 TPC-DS transpilations in a fresh child process and reports peak RSS.

    Args:
        tpcds_queries: Compiled TPC-DS queries.
    """
    completed = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--rss-probe", "sqlglot"],
        input=json.dumps({"tpcds_queries": tpcds_queries}),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(completed.stdout)


def run_sqlglot_worker(engine_name: str) -> dict[str, object]:
    """Executes all sqlglot or sqlglot[c] benchmarks inside an isolated uv worker.

    Args:
        engine_name: Either sqlglot_c or sqlglot_py.
    """
    import sqlglot
    from sqlglot import exp
    from sqlglot.lineage import lineage
    from sqlglot.optimizer.qualify import qualify
    from sqlglot.optimizer.scope import build_scope

    engine_info = verify_sqlglot_engine(engine_name)
    payload = json.loads(sys.stdin.read())
    action = str(payload["action"])

    if action == "filter_pairs":
        return {
            "engine_info": engine_info,
            "accepted_indices": run_sqlglot_filter(payload["candidates"]),
        }

    warmup_iterations = int(payload["warmup"])
    timed_iterations = int(payload["iterations"])
    cross_pairs: list[PairCase] = payload["cross_pairs"]
    tpch_queries: list[str] = payload["tpch_queries"]
    tpcds_queries: list[str] = payload["tpcds_queries"]
    fingerprint_queries: list[str] = payload["fingerprint_queries"]
    tpch_schemas: dict[str, list[str]] = payload["tpch_schemas"]
    typed_schemas = {
        table_name: dict.fromkeys(columns, "VARCHAR")
        for table_name, columns in tpch_schemas.items()
    }

    def run_cross_pairs() -> None:
        for case in cross_pairs:
            emitted = sqlglot.transpile(
                case["source_sql"],
                read=case["sqlglot_source"],
                write=case["target_dialect"],
            )
            if not emitted or not emitted[0]:
                message = "sqlglot produced empty output on cross-dialect pair"
                raise RuntimeError(message)

    def run_tpch_transpile() -> None:
        for query in tpch_queries:
            for target_dialect in TPC_TARGETS:
                emitted = sqlglot.transpile(query, read="duckdb", write=target_dialect)
                if not emitted or not emitted[0]:
                    message = "sqlglot produced empty output on TPC-H query"
                    raise RuntimeError(message)

    def run_tpcds_transpile() -> None:
        for query in tpcds_queries:
            for target_dialect in TPC_TARGETS:
                emitted = sqlglot.transpile(query, read="duckdb", write=target_dialect)
                if not emitted or not emitted[0]:
                    message = "sqlglot produced empty output on TPC-DS query"
                    raise RuntimeError(message)

    def run_tpch_lineage() -> None:
        output_count = 0
        for query in tpch_queries:
            parsed = sqlglot.parse_one(query, read="duckdb")
            qualified = qualify(parsed, schema=typed_schemas, dialect="duckdb")
            scope = build_scope(qualified)
            for output_name in qualified.named_selects:
                root = lineage(
                    output_name,
                    qualified,
                    schema=typed_schemas,
                    dialect="duckdb",
                    scope=scope,
                    copy=False,
                )
                _ = [
                    (node.expression.name, node.name)
                    for node in root.walk()
                    if not node.downstream and isinstance(node.expression, exp.Table)
                ]
                output_count += 1
        if output_count != 76:
            message = f"expected 76 TPC-H lineage outputs, got {output_count}"
            raise RuntimeError(message)

    def run_fingerprint() -> None:
        for query in fingerprint_queries:
            canonical_sql = sqlglot.parse_one(query, read="duckdb").sql(
                dialect="duckdb"
            )
            digest = hashlib.sha256(canonical_sql.encode("utf-8")).hexdigest()
            if len(digest) != 64:
                message = "unexpected SHA-256 digest length"
                raise RuntimeError(message)

    workloads = {
        "cross_dialect_sql_pairs": time_callable(
            run_cross_pairs, warmup_iterations, timed_iterations, len(cross_pairs)
        ),
        "tpch_transpile": time_callable(
            run_tpch_transpile,
            warmup_iterations,
            timed_iterations,
            len(tpch_queries) * len(TPC_TARGETS),
        ),
        "tpcds_transpile": time_callable(
            run_tpcds_transpile,
            warmup_iterations,
            timed_iterations,
            len(tpcds_queries) * len(TPC_TARGETS),
        ),
        "tpch_schema_lineage": time_callable(
            run_tpch_lineage,
            warmup_iterations,
            timed_iterations,
            len(tpch_queries),
        ),
        "tpc_fingerprint": time_callable(
            run_fingerprint,
            warmup_iterations,
            timed_iterations,
            len(fingerprint_queries),
        ),
    }

    cold_start = measure_sqlglot_cold_start(warmup_iterations, timed_iterations)
    rss_probe = run_sqlglot_rss_probe(tpcds_queries)
    distribution_names = ["sqlglot", "sqlglotc"] if engine_name == "sqlglot_c" else ["sqlglot"]
    installed_bytes = distribution_installed_bytes(distribution_names)

    return {
        "engine_info": engine_info,
        "workloads": workloads,
        "cold_start_ms": cold_start,
        "tpcds_rss": rss_probe,
        "installed_bytes": installed_bytes,
    }


def invoke_uv_worker(engine_name: str, payload: dict[str, object]) -> dict[str, object]:
    """Spawns a uv offline worker for sqlglot or sqlglot[c] and returns its JSON output.

    Args:
        engine_name: Either sqlglot_c or sqlglot_py.
        payload: JSON-serializable payload written to the worker stdin.
    """
    requirement = "sqlglot[c]" if engine_name == "sqlglot_c" else "sqlglot"
    command = [
        "uv",
        "run",
        "--offline",
        "--with",
        requirement,
        "python3",
        str(Path(__file__).resolve()),
        "--worker",
        engine_name,
    ]
    completed = subprocess.run(
        command,
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(completed.stdout)


def run_rss_probe(probe_target: str) -> dict[str, object]:
    """Executes one isolated TPC-DS batch and reports peak RSS in KiB.

    Args:
        probe_target: Either bloodglot_cabi or sqlglot.
    """
    payload = json.loads(sys.stdin.read())
    tpcds_queries: list[str] = payload["tpcds_queries"]
    start_time = time.perf_counter()

    if probe_target == "bloodglot_cabi":
        client = CabiBenchClient(SHARED_LIB_PATH)
        try:
            duckdb_tag = DIALECT_TAGS["duckdb"]
            target_tags = [DIALECT_TAGS[dialect] for dialect in TPC_TARGETS]
            for query in tpcds_queries:
                for target_tag in target_tags:
                    emitted = client.transpile(query, duckdb_tag, target_tag)
                    if not emitted:
                        message = "bloodglot C-ABI failed during TPC-DS RSS probe"
                        raise RuntimeError(message)
        finally:
            client.close()
    else:
        import sqlglot

        logging.getLogger("sqlglot").setLevel(logging.CRITICAL)
        for query in tpcds_queries:
            for target_dialect in TPC_TARGETS:
                emitted = sqlglot.transpile(query, read="duckdb", write=target_dialect)
                if not emitted or not emitted[0]:
                    message = "sqlglot failed during TPC-DS RSS probe"
                    raise RuntimeError(message)

    elapsed_ms = round((time.perf_counter() - start_time) * 1000.0, 3)
    peak_rss_kib = read_vm_hwm_kib()
    return {
        "peak_rss_kib": peak_rss_kib,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "elapsed_ms": elapsed_ms,
        "compilations": len(tpcds_queries) * len(TPC_TARGETS),
    }


def measure_bloodglot_cli_rss(tpcds_queries: list[str]) -> dict[str, object]:
    """Measures peak RSS of bloodglot batch --ipc across all TPC-DS queries.

    Args:
        tpcds_queries: Compiled TPC-DS queries.
    """
    import polars as pl

    ids = [
        f"ds-{index}-{target_dialect}"
        for index, _ in enumerate(tpcds_queries)
        for target_dialect in TPC_TARGETS
    ]
    targets = [
        target_dialect
        for _ in tpcds_queries
        for target_dialect in TPC_TARGETS
    ]
    texts = [
        query
        for query in tpcds_queries
        for _ in TPC_TARGETS
    ]
    input_blob = encode_polars_ipc_stream(
        {
            "id": ids,
            "mode": ["stmt"] * len(ids),
            "source_lang": ["duckdb"] * len(ids),
            "target_dialect": targets,
            "text": texts,
        }
    )

    with (
        tempfile.TemporaryFile() as input_file,
        tempfile.TemporaryFile() as output_file,
        tempfile.TemporaryFile() as error_file,
    ):
        input_file.write(input_blob)
        input_file.seek(0)

        start_time = time.perf_counter()
        process = subprocess.Popen(
            [str(BINARY_PATH), "batch", "--ipc", "--to", "duckdb", "--table", "outcomes"],
            stdin=input_file,
            stdout=output_file,
            stderr=error_file,
        )
        _, wait_status, resource_usage = os.wait4(process.pid, 0)
        elapsed_ms = round((time.perf_counter() - start_time) * 1000.0, 3)
        process.returncode = os.waitstatus_to_exitcode(wait_status)

        output_file.seek(0)
        output_bytes = output_file.read()
        error_file.seek(0)
        stderr_bytes = error_file.read()

    if wait_status != 0:
        message = f"bloodglot batch --ipc exited with status {wait_status}: {stderr_bytes.decode('utf-8', errors='replace')}"
        raise RuntimeError(message)

    outcomes_dataframe = pl.read_ipc_stream(output_bytes)
    if outcomes_dataframe.height != len(ids):
        message = (
            f"expected {len(ids)} responses from bloodglot CLI, "
            f"got {outcomes_dataframe.height}"
        )
        raise RuntimeError(message)

    peak_rss_kib = int(resource_usage.ru_maxrss)
    return {
        "peak_rss_kib": peak_rss_kib,
        "peak_rss_mib": round(peak_rss_kib / 1024.0, 2),
        "elapsed_ms": elapsed_ms,
        "compilations": len(ids),
    }


def measure_bloodglot_cabi_rss(tpcds_queries: list[str]) -> dict[str, object]:
    """Measures peak RSS of a fresh Python process using libbloodglot.so on TPC-DS.

    Args:
        tpcds_queries: Compiled TPC-DS queries.
    """
    completed = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--rss-probe", "bloodglot_cabi"],
        input=json.dumps({"tpcds_queries": tpcds_queries}),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(completed.stdout)


def measure_bloodglot_cold_starts(
    warmup_iterations: int, timed_iterations: int
) -> dict[str, TimingSummary]:
    """Measures cold process startup for bloodglot CLI and Python ctypes C-ABI.

    Args:
        warmup_iterations: Number of untimed warmup invocations.
        timed_iterations: Number of timed invocations.
    """
    def run_cli_help() -> None:
        subprocess.run(
            [str(BINARY_PATH), "--help"],
            capture_output=True,
            text=True,
            check=True,
        )

    def run_cli_transpile() -> None:
        completed = subprocess.run(
            [
                str(BINARY_PATH),
                "transpile",
                "--from",
                "duckdb",
                "--to",
                "databricks",
                COLD_START_QUERY,
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        if not completed.stdout.strip():
            message = "bloodglot CLI transpile produced empty output"
            raise RuntimeError(message)

    cabi_snippet = (
        "import ctypes; "
        f"lib = ctypes.CDLL({str(SHARED_LIB_PATH)!r}); "
        "lib.blood_thread_enter.restype = ctypes.c_int32; "
        "lib.blood_thread_leave.restype = None; "
        "lib.bloodglot_transpile_into.argtypes = ["
        "ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint32, "
        "ctypes.c_uint32, ctypes.c_char_p, ctypes.c_size_t]; "
        "lib.bloodglot_transpile_into.restype = ctypes.c_int64; "
        "assert lib.blood_thread_enter() == 0; "
        f"raw = {COLD_START_QUERY!r}.encode('utf-8'); "
        "buf = ctypes.create_string_buffer(4096); "
        "rc = lib.bloodglot_transpile_into(raw, len(raw), 0, 1, buf, 4096); "
        "assert rc > 0; "
        "lib.blood_thread_leave()"
    )

    def run_cabi_transpile() -> None:
        subprocess.run(
            [sys.executable, "-c", cabi_snippet],
            capture_output=True,
            text=True,
            check=True,
        )

    return {
        "bloodglot_cli_help": time_callable(
            run_cli_help, warmup_iterations, timed_iterations, 1
        ),
        "bloodglot_cli_transpile": time_callable(
            run_cli_transpile, warmup_iterations, timed_iterations, 1
        ),
        "bloodglot_cabi_transpile": time_callable(
            run_cabi_transpile, warmup_iterations, timed_iterations, 1
        ),
    }


def detect_cpu_model() -> str:
    """Reads the host CPU model string from /proc/cpuinfo on Linux."""
    cpuinfo_path = Path("/proc/cpuinfo")
    if cpuinfo_path.is_file():
        for line in cpuinfo_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    return platform.processor() or "unknown"


def detect_blood_version() -> str:
    """Reads the installed Blood compiler version string."""
    home_blood = Path.home() / ".blood" / "bin" / "blood"
    blood_executable = str(home_blood) if home_blood.is_file() else "blood"
    completed = subprocess.run(
        [blood_executable, "--version"],
        capture_output=True,
        text=True,
        check=True,
    )
    return completed.stdout.strip()


def run_bloodglot_cabi_workloads(
    cross_pairs: list[PairCase],
    tpch_queries: list[str],
    tpcds_queries: list[str],
    fingerprint_queries: list[str],
    tpch_schemas: dict[str, list[str]],
    warmup_iterations: int,
    timed_iterations: int,
) -> dict[str, TimingSummary]:
    """Benchmarks libbloodglot.so in-process across all five core workloads.

    Args:
        cross_pairs: Shared cross-dialect SQL statement pairs.
        tpch_queries: All 22 TPC-H queries.
        tpcds_queries: All compiled TPC-DS queries.
        fingerprint_queries: All 121 TPC-H and TPC-DS queries.
        tpch_schemas: Schema metadata map for TPC-H tables.
        warmup_iterations: Number of untimed warmup iterations.
        timed_iterations: Number of timed iterations.
    """
    client = CabiBenchClient(SHARED_LIB_PATH)
    try:
        cross_items = [
            (
                case["source_sql"],
                DIALECT_TAGS[case["bloodglot_source"]],
                DIALECT_TAGS[case["target_dialect"]],
            )
            for case in cross_pairs
        ]
        duckdb_tag = DIALECT_TAGS["duckdb"]
        target_tags = [DIALECT_TAGS[dialect] for dialect in TPC_TARGETS]
        schemas_json = json.dumps(tpch_schemas, separators=(",", ":"))
        lineage_columns = {
            "id": [f"tpch-{index}" for index in range(1, len(tpch_queries) + 1)],
            "mode": ["stmt"] * len(tpch_queries),
            "source_lang": ["duckdb"] * len(tpch_queries),
            "target_dialect": ["duckdb"] * len(tpch_queries),
            "text": list(tpch_queries),
            "schemas": [schemas_json] * len(tpch_queries),
        }

        def run_cross_pairs() -> None:
            for source_sql, source_tag, target_tag in cross_items:
                emitted = client.transpile(source_sql, source_tag, target_tag)
                if not emitted:
                    message = "bloodglot C-ABI failed on cross-dialect pair"
                    raise RuntimeError(message)

        def run_tpch_transpile() -> None:
            for query in tpch_queries:
                for target_tag in target_tags:
                    emitted = client.transpile(query, duckdb_tag, target_tag)
                    if not emitted:
                        message = "bloodglot C-ABI failed on TPC-H query"
                        raise RuntimeError(message)

        def run_tpcds_transpile() -> None:
            for query in tpcds_queries:
                for target_tag in target_tags:
                    emitted = client.transpile(query, duckdb_tag, target_tag)
                    if not emitted:
                        message = "bloodglot C-ABI failed on TPC-DS query"
                        raise RuntimeError(message)

        def run_tpch_lineage() -> None:
            import polars as pl

            request_ipc = encode_polars_ipc_stream(lineage_columns)
            outputs_ipc = client.eval_ipc(request_ipc, "duckdb", "outputs")
            outputs_dataframe = pl.read_ipc_stream(outputs_ipc)
            if outputs_dataframe.height != 76:
                message = f"expected 76 TPC-H lineage outputs, got {outputs_dataframe.height}"
                raise RuntimeError(message)

        def run_fingerprint() -> None:
            for query in fingerprint_queries:
                digest = client.fingerprint(query, duckdb_tag)
                if digest is None or len(digest) != 64:
                    message = "bloodglot C-ABI fingerprint failed"
                    raise RuntimeError(message)

        return {
            "cross_dialect_sql_pairs": time_callable(
                run_cross_pairs, warmup_iterations, timed_iterations, len(cross_items)
            ),
            "tpch_transpile": time_callable(
                run_tpch_transpile,
                warmup_iterations,
                timed_iterations,
                len(tpch_queries) * len(target_tags),
            ),
            "tpcds_transpile": time_callable(
                run_tpcds_transpile,
                warmup_iterations,
                timed_iterations,
                len(tpcds_queries) * len(target_tags),
            ),
            "tpch_schema_lineage": time_callable(
                run_tpch_lineage,
                warmup_iterations,
                timed_iterations,
                len(tpch_queries),
            ),
            "tpc_fingerprint": time_callable(
                run_fingerprint,
                warmup_iterations,
                timed_iterations,
                len(fingerprint_queries),
            ),
        }
    finally:
        client.close()


def run_bloodglot_cli_workloads(
    cross_pairs: list[PairCase],
    tpch_queries: list[str],
    tpcds_queries: list[str],
    fingerprint_queries: list[str],
    tpch_schemas: dict[str, list[str]],
    warmup_iterations: int,
    timed_iterations: int,
) -> dict[str, TimingSummary]:
    """Benchmarks bloodglot batch --ipc across all five workloads using Polars Arrow IPC streams.

    Args:
        cross_pairs: Shared cross-dialect SQL statement pairs.
        tpch_queries: All 22 TPC-H queries.
        tpcds_queries: All compiled TPC-DS queries.
        fingerprint_queries: All 121 TPC-H and TPC-DS queries.
        tpch_schemas: Schema metadata map for TPC-H tables.
        warmup_iterations: Number of untimed warmup iterations.
        timed_iterations: Number of timed iterations.
    """
    import polars as pl

    cross_columns = {
        "id": [f"pair-{index}" for index in range(len(cross_pairs))],
        "mode": ["stmt"] * len(cross_pairs),
        "source_lang": [case["bloodglot_source"] for case in cross_pairs],
        "target_dialect": [case["target_dialect"] for case in cross_pairs],
        "text": [case["source_sql"] for case in cross_pairs],
    }
    tpch_columns = {
        "id": [
            f"tpch-{index}-{target_dialect}"
            for index in range(1, len(tpch_queries) + 1)
            for target_dialect in TPC_TARGETS
        ],
        "mode": ["stmt"] * (len(tpch_queries) * len(TPC_TARGETS)),
        "source_lang": ["duckdb"] * (len(tpch_queries) * len(TPC_TARGETS)),
        "target_dialect": [
            target_dialect for _ in tpch_queries for target_dialect in TPC_TARGETS
        ],
        "text": [query for query in tpch_queries for _ in TPC_TARGETS],
    }
    tpcds_columns = {
        "id": [
            f"tpcds-{index}-{target_dialect}"
            for index in range(1, len(tpcds_queries) + 1)
            for target_dialect in TPC_TARGETS
        ],
        "mode": ["stmt"] * (len(tpcds_queries) * len(TPC_TARGETS)),
        "source_lang": ["duckdb"] * (len(tpcds_queries) * len(TPC_TARGETS)),
        "target_dialect": [
            target_dialect for _ in tpcds_queries for target_dialect in TPC_TARGETS
        ],
        "text": [query for query in tpcds_queries for _ in TPC_TARGETS],
    }
    schemas_json = json.dumps(tpch_schemas, separators=(",", ":"))
    lineage_columns = {
        "id": [f"lin-{index}" for index in range(1, len(tpch_queries) + 1)],
        "mode": ["stmt"] * len(tpch_queries),
        "source_lang": ["duckdb"] * len(tpch_queries),
        "target_dialect": ["duckdb"] * len(tpch_queries),
        "text": list(tpch_queries),
        "schemas": [schemas_json] * len(tpch_queries),
    }
    fingerprint_columns = {
        "id": [f"fp-{index}" for index in range(1, len(fingerprint_queries) + 1)],
        "mode": ["stmt"] * len(fingerprint_queries),
        "source_lang": ["duckdb"] * len(fingerprint_queries),
        "target_dialect": ["duckdb"] * len(fingerprint_queries),
        "text": list(fingerprint_queries),
    }

    def run_outcomes_ipc(columns: dict[str, list[str]]) -> None:
        outcomes_dataframe = run_cli_ipc_batch(BINARY_PATH, columns, "outcomes")
        assert isinstance(outcomes_dataframe, pl.DataFrame)
        if not (outcomes_dataframe["status"] == "compiled").all():
            message = "bloodglot CLI batch --ipc returned non-compiled row"
            raise RuntimeError(message)

    def run_lineage_ipc() -> None:
        outputs_dataframe = run_cli_ipc_batch(BINARY_PATH, lineage_columns, "outputs")
        assert isinstance(outputs_dataframe, pl.DataFrame)
        if outputs_dataframe.height != 76:
            message = f"expected 76 TPC-H lineage outputs, got {outputs_dataframe.height}"
            raise RuntimeError(message)

    return {
        "cross_dialect_sql_pairs": time_callable(
            lambda: run_outcomes_ipc(cross_columns),
            warmup_iterations,
            timed_iterations,
            len(cross_pairs),
        ),
        "tpch_transpile": time_callable(
            lambda: run_outcomes_ipc(tpch_columns),
            warmup_iterations,
            timed_iterations,
            len(tpch_queries) * len(TPC_TARGETS),
        ),
        "tpcds_transpile": time_callable(
            lambda: run_outcomes_ipc(tpcds_columns),
            warmup_iterations,
            timed_iterations,
            len(tpcds_queries) * len(TPC_TARGETS),
        ),
        "tpch_schema_lineage": time_callable(
            run_lineage_ipc,
            warmup_iterations,
            timed_iterations,
            len(tpch_queries),
        ),
        "tpc_fingerprint": time_callable(
            lambda: run_outcomes_ipc(fingerprint_columns),
            warmup_iterations,
            timed_iterations,
            len(fingerprint_queries),
        ),
    }


def select_shared_datasets() -> tuple[
    list[PairCase], list[str], list[str], list[str], dict[str, list[str]]
]:
    """Filters workloads to the exact queries where all four engines compile cleanly."""
    candidates = read_candidate_cross_pairs()
    tpch_queries = read_tpc_queries("tpc-h")
    all_tpcds_queries = read_tpc_queries("tpc-ds")
    tpch_schemas: dict[str, list[str]] = json.loads(
        TPC_SCHEMAS_PATH.read_text(encoding="utf-8")
    )["tpc-h"]

    cabi_client = CabiBenchClient(SHARED_LIB_PATH)
    try:
        bloodglot_ok_pairs: list[PairCase] = []
        for case in candidates:
            source_tag = DIALECT_TAGS[case["bloodglot_source"]]
            target_tag = DIALECT_TAGS[case["target_dialect"]]
            if cabi_client.transpile(case["source_sql"], source_tag, target_tag):
                bloodglot_ok_pairs.append(case)

        duckdb_tag = DIALECT_TAGS["duckdb"]
        target_tags = [DIALECT_TAGS[dialect] for dialect in TPC_TARGETS]
        compiled_tpcds: list[str] = []
        for query in all_tpcds_queries:
            if all(
                cabi_client.transpile(query, duckdb_tag, target_tag) is not None
                for target_tag in target_tags
            ):
                compiled_tpcds.append(query)

        fingerprint_queries: list[str] = []
        for query in [*tpch_queries, *all_tpcds_queries]:
            if cabi_client.fingerprint(query, duckdb_tag) is not None:
                fingerprint_queries.append(query)
    finally:
        cabi_client.close()

    filter_c = invoke_uv_worker(
        "sqlglot_c", {"action": "filter_pairs", "candidates": bloodglot_ok_pairs}
    )
    filter_py = invoke_uv_worker(
        "sqlglot_py", {"action": "filter_pairs", "candidates": bloodglot_ok_pairs}
    )
    shared_indices = sorted(
        set(filter_c["accepted_indices"]) & set(filter_py["accepted_indices"])
    )
    shared_pairs = [bloodglot_ok_pairs[index] for index in shared_indices]

    return shared_pairs, tpch_queries, compiled_tpcds, fingerprint_queries, tpch_schemas


def compute_speedup(baseline_ms: float, subject_ms: float) -> float:
    """Computes speedup ratio baseline_ms / subject_ms rounded to two decimal places.

    Args:
        baseline_ms: Baseline engine median latency in milliseconds.
        subject_ms: Subject engine median latency in milliseconds.
    """
    if subject_ms <= 0:
        return 0.0
    return round(baseline_ms / subject_ms, 2)


def format_report_text(report: dict[str, object]) -> str:
    """Formats a concise human-readable benchmark summary for stdout.

    Args:
        report: Structured benchmark report dictionary.
    """
    lines: list[str] = []
    environment = report["environment"]
    assert isinstance(environment, dict)
    lines.append(
        f"CPU: {environment['cpu_model']} ({environment['logical_cpus']} logical CPUs)"
    )
    lines.append(
        f"OS: {environment['os_release']} | Blood: {environment['blood_version']} | "
        f"Python: {environment['python_version']}"
    )
    lines.append(
        f"sqlglot: {environment['sqlglot_version']} | "
        f"sqlglot[c]: {environment['sqlglotc_version']} "
        f"({environment['sqlglotc_parser_module']})"
    )
    lines.append("")

    dataset_counts = report["dataset_counts"]
    assert isinstance(dataset_counts, dict)
    tpch_count = dataset_counts["tpch_queries"]
    tpcds_count = dataset_counts["tpcds_queries"]
    fp_count = dataset_counts["fingerprint_queries"]
    tpc_target_count = len(TPC_TARGETS)

    workload_labels = (
        ("cross_dialect_sql_pairs", "1. Cross-Dialect SQL Pairs"),
        ("tpch_transpile", f"2. TPC-H Transpilation ({tpch_count} x {tpc_target_count})"),
        ("tpcds_transpile", f"3. TPC-DS Transpilation ({tpcds_count} x {tpc_target_count})"),
        (
            "tpch_schema_lineage",
            f"4. TPC-H Schema-Bound Lineage ({tpch_count} queries, {dataset_counts['tpch_lineage_outputs']} outputs)",
        ),
        ("tpc_fingerprint", f"5. Canonical AST Fingerprinting ({fp_count} TPC queries)"),
    )
    workloads = report["workloads"]
    assert isinstance(workloads, dict)

    for key, title in workload_labels:
        section = workloads[key]
        assert isinstance(section, dict)
        engines = section["engines"]
        assert isinstance(engines, dict)
        lines.append(f"=== {title} ({section['queries']} ops/iter) ===")
        lines.append(
            f"{'Engine':<18} {'Median(ms)':>10} {'Min(ms)':>9} {'Max(ms)':>9} "
            f"{'Ops/s':>10} {'vs py':>8} {'vs [c]':>8}"
        )
        for engine_key in ("bloodglot_cabi", "bloodglot_cli", "sqlglot_c", "sqlglot_py"):
            stats = engines[engine_key]
            assert isinstance(stats, dict)
            lines.append(
                f"{engine_key:<18} {stats['median_ms']:>10.3f} {stats['min_ms']:>9.3f} "
                f"{stats['max_ms']:>9.3f} {stats['queries_per_second']:>10.1f} "
                f"{stats['speedup_vs_sqlglot_py']:>7.2f}x {stats['speedup_vs_sqlglot_c']:>7.2f}x"
            )
        lines.append("")

    cold_start = report["cold_start_ms"]
    assert isinstance(cold_start, dict)
    lines.append("=== 6a. Cold-Start Latency ===")
    for name, stats in cold_start.items():
        assert isinstance(stats, dict)
        lines.append(
            f"{name:<28} median={stats['median_ms']:.3f} ms "
            f"(min={stats['min_ms']:.3f}, max={stats['max_ms']:.3f})"
        )
    lines.append("")

    peak_rss = report["tpcds_peak_rss"]
    assert isinstance(peak_rss, dict)
    lines.append(
        f"=== 6b. Peak RSS (TPC-DS {dataset_counts['tpcds_compilations']} Compilations) ==="
    )
    for name, stats in peak_rss.items():
        assert isinstance(stats, dict)
        lines.append(
            f"{name:<18} peak_rss={stats['peak_rss_mib']:.2f} MiB "
            f"({stats['peak_rss_kib']} KiB), elapsed={stats['elapsed_ms']:.2f} ms"
        )
    lines.append("")

    footprint = report["footprint_bytes"]
    assert isinstance(footprint, dict)
    lines.append("=== 6c. Artifact and Installed Footprint ===")
    for name, size_bytes in footprint.items():
        assert isinstance(size_bytes, int)
        lines.append(
            f"{name:<24} {size_bytes:>10,} bytes ({size_bytes / (1024 * 1024):.2f} MiB)"
        )

    return "\n".join(lines) + "\n"


def run_benchmark_suite(
    warmup_iterations: int, timed_iterations: int, output_path: Path
) -> dict[str, object]:
    """Runs all four engines across all six benchmark dimensions and saves JSON output.

    Args:
        warmup_iterations: Number of untimed warmup iterations per workload.
        timed_iterations: Number of timed iterations per workload.
        output_path: Destination JSON file path for structured benchmark results.
    """
    for required_path in (BINARY_PATH, SHARED_LIB_PATH, HEADER_PATH, WASM_PATH):
        if not required_path.is_file():
            message = f"missing release artifact {required_path}; run just release first"
            raise FileNotFoundError(message)

    (
        shared_pairs,
        tpch_queries,
        compiled_tpcds,
        fingerprint_queries,
        tpch_schemas,
    ) = select_shared_datasets()

    cabi_results = run_bloodglot_cabi_workloads(
        shared_pairs,
        tpch_queries,
        compiled_tpcds,
        fingerprint_queries,
        tpch_schemas,
        warmup_iterations,
        timed_iterations,
    )
    cli_results = run_bloodglot_cli_workloads(
        shared_pairs,
        tpch_queries,
        compiled_tpcds,
        fingerprint_queries,
        tpch_schemas,
        warmup_iterations,
        timed_iterations,
    )

    worker_payload: dict[str, object] = {
        "action": "benchmark",
        "warmup": warmup_iterations,
        "iterations": timed_iterations,
        "cross_pairs": shared_pairs,
        "tpch_queries": tpch_queries,
        "tpcds_queries": compiled_tpcds,
        "fingerprint_queries": fingerprint_queries,
        "tpch_schemas": tpch_schemas,
    }
    sqlglot_c_output = invoke_uv_worker("sqlglot_c", worker_payload)
    sqlglot_py_output = invoke_uv_worker("sqlglot_py", worker_payload)

    sqlglot_c_workloads: dict[str, TimingSummary] = sqlglot_c_output["workloads"]
    sqlglot_py_workloads: dict[str, TimingSummary] = sqlglot_py_output["workloads"]

    merged_workloads: dict[str, object] = {}
    for workload_key in (
        "cross_dialect_sql_pairs",
        "tpch_transpile",
        "tpcds_transpile",
        "tpch_schema_lineage",
        "tpc_fingerprint",
    ):
        baseline_py_ms = sqlglot_py_workloads[workload_key]["median_ms"]
        baseline_c_ms = sqlglot_c_workloads[workload_key]["median_ms"]
        raw_engines = {
            "bloodglot_cabi": cabi_results[workload_key],
            "bloodglot_cli": cli_results[workload_key],
            "sqlglot_c": sqlglot_c_workloads[workload_key],
            "sqlglot_py": sqlglot_py_workloads[workload_key],
        }
        enriched_engines: dict[str, object] = {}
        for engine_key, stats in raw_engines.items():
            enriched_engines[engine_key] = {
                **stats,
                "speedup_vs_sqlglot_py": compute_speedup(
                    baseline_py_ms, stats["median_ms"]
                ),
                "speedup_vs_sqlglot_c": compute_speedup(
                    baseline_c_ms, stats["median_ms"]
                ),
            }
        merged_workloads[workload_key] = {
            "queries": cabi_results[workload_key]["queries"],
            "engines": enriched_engines,
        }

    bloodglot_cold_starts = measure_bloodglot_cold_starts(
        warmup_iterations, timed_iterations
    )
    cold_start_ms = {
        **bloodglot_cold_starts,
        "sqlglot_c_transpile": sqlglot_c_output["cold_start_ms"],
        "sqlglot_py_transpile": sqlglot_py_output["cold_start_ms"],
    }

    tpcds_peak_rss = {
        "bloodglot_cli": measure_bloodglot_cli_rss(compiled_tpcds),
        "bloodglot_cabi": measure_bloodglot_cabi_rss(compiled_tpcds),
        "sqlglot_c": sqlglot_c_output["tpcds_rss"],
        "sqlglot_py": sqlglot_py_output["tpcds_rss"],
    }

    footprint_bytes = {
        "bloodglot_cli_bin": BINARY_PATH.stat().st_size,
        "libbloodglot_so": SHARED_LIB_PATH.stat().st_size,
        "bloodglot_h": HEADER_PATH.stat().st_size,
        "bloodglot_wasm": WASM_PATH.stat().st_size,
        "sqlglot_py_installed": int(sqlglot_py_output["installed_bytes"]),
        "sqlglot_c_installed": int(sqlglot_c_output["installed_bytes"]),
    }

    sqlglot_c_info = sqlglot_c_output["engine_info"]
    sqlglot_py_info = sqlglot_py_output["engine_info"]
    assert isinstance(sqlglot_c_info, dict)
    assert isinstance(sqlglot_py_info, dict)

    report: dict[str, object] = {
        "environment": {
            "cpu_model": detect_cpu_model(),
            "architecture": platform.machine(),
            "logical_cpus": os.cpu_count(),
            "os_release": f"{platform.system()} {platform.release()}",
            "blood_version": detect_blood_version(),
            "blood_release_flags": "--release --opt 3 --lto thin",
            "python_version": platform.python_version(),
            "sqlglot_version": sqlglot_py_info["sqlglot_version"],
            "sqlglotc_version": sqlglot_c_info["sqlglotc_version"],
            "sqlglot_py_parser_module": sqlglot_py_info["parser_module_path"],
            "sqlglotc_parser_module": sqlglot_c_info["parser_module_path"],
            "warmup_iterations": warmup_iterations,
            "timed_iterations": timed_iterations,
        },
        "dataset_counts": {
            "cross_dialect_sql_pairs": len(shared_pairs),
            "tpch_queries": len(tpch_queries),
            "tpch_compilations": len(tpch_queries) * len(TPC_TARGETS),
            "tpcds_queries": len(compiled_tpcds),
            "tpcds_compilations": len(compiled_tpcds) * len(TPC_TARGETS),
            "tpch_lineage_queries": len(tpch_queries),
            "tpch_lineage_outputs": 76,
            "fingerprint_queries": len(fingerprint_queries),
        },
        "workloads": merged_workloads,
        "cold_start_ms": cold_start_ms,
        "tpcds_peak_rss": tpcds_peak_rss,
        "footprint_bytes": footprint_bytes,
    }

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    """Parses CLI flags for orchestrator, worker, and RSS probe modes.

    Args:
        argv: Optional argument list overriding sys.argv.
    """
    parser = argparse.ArgumentParser(
        description="Benchmark release bloodglot against sqlglot and sqlglot[c]."
    )
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--iterations", type=int, default=5)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT_PATH)
    parser.add_argument(
        "--worker", choices=("sqlglot_c", "sqlglot_py"), default=None
    )
    parser.add_argument(
        "--rss-probe", choices=("bloodglot_cabi", "sqlglot"), default=None
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Dispatches orchestrator, uv worker, or RSS probe execution.

    Args:
        argv: Optional CLI argument list.
    """
    arguments = parse_arguments(argv)
    if arguments.worker is not None:
        result = run_sqlglot_worker(arguments.worker)
        sys.stdout.write(json.dumps(result) + "\n")
        return

    if arguments.rss_probe is not None:
        result = run_rss_probe(arguments.rss_probe)
        sys.stdout.write(json.dumps(result) + "\n")
        return

    report = run_benchmark_suite(
        arguments.warmup, arguments.iterations, arguments.output
    )
    sys.stdout.write(format_report_text(report))


if __name__ == "__main__":
    main()
