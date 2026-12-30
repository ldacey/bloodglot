# Benchmarks

Throughput, cold start, peak memory, and binary size measurements comparing `bloodglot` against pure-Python `sqlglot` (`30.41.0`) and `mypyc`-compiled `sqlglot[c]` (`30.41.0`) on identical query sets.

`bloodglot` has one compiler core, measured through both Python integration paths: calling the C shared library in-process (`libbloodglot.so` via `ctypes`) and streaming an Arrow IPC batch through the CLI (`bloodglot batch --ipc`).

## Throughput and Latency

Median elapsed time per iteration in milliseconds (lower is better). Speedups compare the faster `bloodglot` path against `sqlglot[c]` and pure-Python `sqlglot`.

| Workload | Queries | `bloodglot` (C library) | `bloodglot` (CLI batch) | `sqlglot[c]` | `sqlglot` (Python) | vs `sqlglot[c]` | vs `sqlglot` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Cross-Dialect SQL Pairs | 5,916 | 56.00 ms | 38.36 ms | 247.06 ms | 953.42 ms | 6.44x | 24.86x |
| TPC-H Transpilation (`22 x 3`) | 66 | 3.08 ms | 3.51 ms | 18.68 ms | 52.86 ms | 6.06x | 17.16x |
| TPC-DS Transpilation (`98 x 3`) | 294 | 32.44 ms | 32.36 ms | 164.12 ms | 505.00 ms | 5.07x | 15.61x |
| TPC-H Column Lineage (76 outputs) | 22 | 1.40 ms | 1.88 ms | 33.23 ms | 60.44 ms | 23.67x | 43.05x |
| AST Fingerprinting (TPC-H + TPC-DS) | 121 | 13.07 ms | 13.56 ms | 57.54 ms | 176.82 ms | 4.40x | 13.53x |

On 5,916 small queries (`Cross-Dialect SQL Pairs`), CLI batch (`38.36 ms`, `154,235` queries/s) beats per-query C library calls (`56.00 ms`, `105,649` queries/s) because sending one Arrow IPC buffer avoids 5,916 Python `ctypes` calls and UTF-8 string round-trips. On fewer, larger queries (TPC-H, lineage, and fingerprinting), calling `libbloodglot.so` in-process avoids subprocess startup and is fastest.

## Cold Start

Fresh child-process startup through completion of one `duckdb` to `databricks` query (`SELECT o.order_id, COALESCE(o.discount, 0) AS discount FROM orders AS o WHERE o.status = 'OPEN' ORDER BY o.order_id DESC LIMIT 10`), invoking the environment Python executable directly without `uv` launcher overhead.

| Runtime | Median (ms) | Speedup vs `sqlglot[c]` | Speedup vs `sqlglot` |
| --- | ---: | ---: | ---: |
| `bloodglot` CLI (`transpile`) | 0.44 | 156.87x | 171.40x |
| `bloodglot` C library (fresh Python + `ctypes`) | 7.69 | 8.87x | 9.69x |
| `sqlglot[c]` (fresh Python + `import sqlglot`) | 68.24 | 1.00x | 1.09x |
| `sqlglot` (fresh Python + `import sqlglot`) | 74.56 | 0.92x | 1.00x |

`bloodglot --help` alone completes in `0.34 ms`.

## Peak Memory

Peak resident set size in an isolated child process running all 294 TPC-DS transpilations (`VmHWM` from `/proc/self/status` for Python probes and `ru_maxrss` from `os.wait4` for the CLI).

| Runtime | Peak RSS (MiB) | Batch Time (ms) | Notes |
| --- | ---: | ---: | --- |
| `bloodglot` (C library) | 30.58 | 35.25 | Reuses one caller buffer, one query at a time |
| `bloodglot` (CLI batch) | 88.36 | 37.13 | Buffers all 294 outcomes to emit one Arrow `RecordBatch` |
| `sqlglot[c]` | 79.53 | 206.61 | Compiled `mypyc` C extensions |
| `sqlglot` (Python) | 48.41 | 542.07 | Pure Python |

Streaming line-by-line `bloodglot batch` JSONL drops each row immediately after writing its line rather than holding the entire Arrow `RecordBatch` in memory.

## Binary and Package Size

The single `bloodglot` compiler core builds into three independent targets. You ship only the one target your runtime uses (plus the 2.52 KiB `bloodglot.h` header when linking from C).

| Target or Package | Size (MiB) | Size (Bytes) | Notes |
| --- | ---: | ---: | --- |
| `bloodglot` CLI (`bloodglot`) | 4.28 | 4,486,256 | Standalone native binary (`--release --opt 3 --lto thin`) |
| `bloodglot` C library (`libbloodglot.so`) | 4.15 | 4,349,176 | Shared library linking only `libc.so.6` (`bloodglot.h` is 2,577 bytes) |
| `bloodglot` WebAssembly (`bloodglot.wasm`) | 3.90 | 4,085,758 | Freestanding `wasm32-unknown-unknown` module, zero host imports |
| `sqlglot` (pure Python) | 3.31 | 3,471,708 | Installed `site-packages` files (excludes Python runtime) |
| `sqlglot[c]` (`sqlglot` + `sqlglotc`) | 61.08 | 64,049,618 | Compiled `mypyc` `.so` extensions (excludes Python runtime) |

## Scope and Trade-offs

| Dimension | `bloodglot` | `sqlglot` and `sqlglot[c]` |
| --- | --- | --- |
| Compilation model | Fail-closed compiler with closed `ReasonCode` values that stops when cross-dialect equivalence cannot be proven | Permissive best-effort SQL parser, transpiler, and AST toolkit that falls back to `Command` nodes and best-effort rewrites |
| Dialect coverage | 25 languages in 3 tiers: 7 SQL targets (`databricks`, `duckdb`, `spark`, `snowflake`, `postgres`, `trino`, `bigquery`), 11 source-only SQL dialects, and 7 legacy ETL/BI expression frontends | 31+ bidirectional SQL dialects covering DDL, DML, and administrative statements |
| Legacy expression frontends | Native frontends for DataStage, Power Query M, SAP Data Services ATL, Informatica PowerCenter, SSIS, Power BI DAX, and SAP ABAP with `needs_stage` lookup and filter decomposition | SQL dialects only |
| Verification | Differential tests against live DuckDB execution, independent pure-Python vendor evaluators, `sqlglot[c]`, PySpark 4.3 on demand, and recorded Databricks SQL 2026.49, Snowflake 10.44, PostgreSQL 17, Trino, and ZetaSQL BigQuery snapshots | Unit test suite of dialect string pairs and optimizer tests |
| Schema-bound column lineage | Single-pass extraction of `physical_tables`, `used_columns`, `row_columns`, and per-output `outputs` with `ambiguous`, `partial`, `missing`, and `star` states | Python `sqlglot.lineage` and `sqlglot.optimizer.scope` APIs with interactive AST node inspection |
| Secret isolation | Tracks `secret_params` with `Secrecy.Secret` and emits `SECRET('<name>')` placeholders so credential values never appear in SQL or diagnostics | Not built into the parser or emitter |
| Safety budgets | Hard `1 MiB` input cap, depth ceiling `256`, parser step budget `16 * tokens + 256`, and rewrite `OutputBudget` `64 * input_nodes + 1024` | Unbounded Python recursion and memory growth on deeply nested SQL |
| AST rewriting and optimization | Bounded lowering passes for semantic preservation across targets with a fixed JSON, Arrow IPC, and C-ABI surface | Python AST manipulation API (`exp.*`, `.transform()`, `optimizer.optimize`, custom rules, `sqlglot.diff`, SQL executor) |
| Deployment targets | ~4 MiB native CLI, C11 shared library (`libc`-only), or freestanding WebAssembly module | Python wheel (`pip` / `uv`), optional 61.08 MiB `mypyc` compiled extension wheel (`sqlglot[c]`) |

- **`bloodglot`** fits batch migrations targeting Databricks, DuckDB, Spark, Snowflake, PostgreSQL, Trino, or BigQuery where ambiguous or unmapped constructs must stop with a reason code instead of emitting approximate SQL, legacy ETL and BI expression translation, single-pass column lineage, sub-millisecond CLI startup, and C11 or WebAssembly embedding.
- **`sqlglot` and `sqlglot[c]`** fit broad bidirectional parsing across 31+ SQL dialects (including administrative DDL and procedural commands), Python AST manipulation (`exp.*`, `.transform()`, custom optimizer rules), and structural SQL diffing (`sqlglot.diff`).

## Why It Is Fast

- `bloodglot` stores tokens in structure-of-arrays slices (`Token.SoA`) and IR nodes in flat `Copy`-indexed arenas seeded with `SipKey`, avoiding per-node Python object headers, dictionary attributes, and garbage collection overhead.
- `bloodglot.resolve` and `bloodglot.lineage` resolve physical tables, CTE boundaries, star expansions, row-affecting clauses, and projected output columns in one compiled traversal instead of per-column lineage graph walks in Python.
- Every tree traversal uses an explicit `Vec` worklist with bounded depth, step, and output-node limits, compiled with `--release --opt 3 --lto thin` in Blood `v0.0.26`.
- `bloodglot_transpile_into`, `bloodglot_fingerprint_into`, `bloodglot_eval_json_into`, and `bloodglot_eval_ipc_into` write UTF-8 or Arrow IPC bytes directly into a reused caller slice with zero cross-ABI heap allocation.

## Method and Environment

### Workloads and Harness Rules

- **Identical query sets**: Every workload filters to queries that compile cleanly across all four runners, so every runner executes the exact same query count per iteration.
- **Cross-Dialect SQL Pairs (5,916)**: Unique source statements from `corpus/sql/sqlglot/sql_pairs.jsonl` transpiled to each distinct Tier 1 target (`duckdb`, `databricks`, `snowflake`, `spark`, `postgres`, `trino`, `bigquery`). The C library calls `bloodglot_transpile_into` once per pair, the CLI batch runner streams all 5,916 pairs in one Arrow IPC batch, and `sqlglot` calls `sqlglot.transpile(sql, read=source, write=target)[0]`.
- **TPC-H (66) and TPC-DS (294)**: All 22 TPC-H queries (`corpus/sql/sqlglot/fixtures/optimizer/tpc-h/tpc-h.sql`) and 98 TPC-DS queries (`corpus/sql/sqlglot/fixtures/optimizer/tpc-ds/tpc-ds.sql`) transpiled from `duckdb` to `databricks`, `snowflake`, and `spark`.
- **TPC-H Column Lineage (22 queries, 76 outputs)**: Schema-bound base-table column provenance using `tests/tpc_schemas.json`. `bloodglot` evaluates an Arrow IPC request batch (`bloodglot_eval_ipc_into` or `batch --ipc --table outputs`) and returns the 76-row flat `outputs` Arrow table, while `sqlglot` runs `parse_one`, `qualify(..., schema=...)`, `build_scope(tree)`, and `lineage(..., copy=False)` per output column.
- **AST Fingerprinting (121)**: 64-character SHA-256 structural digest across all 22 TPC-H and 99 TPC-DS queries (`bloodglot_fingerprint_into` or `batch --ipc` versus `sqlglot.parse_one(...).sql(...)` + `hashlib.sha256`).
- **Engine isolation**: `sqlglot[c]` runs in an isolated offline `uv` environment asserting `sqlglotc` is installed and `sqlglot.parser` resolves to a compiled `.so` extension, while pure-Python `sqlglot` runs in a separate offline `uv` environment asserting `sqlglotc` is absent and `sqlglot.parser` resolves to `.py`.
- **Full Python caller round trips**: C library timings include Python UTF-8 encoding, `ctypes` invocation into a reused buffer, `blood_last_trap_code() == 0` checks, and UTF-8 or Arrow IPC decoding. CLI timings include Polars Arrow IPC serialization, subprocess execution of `bloodglot batch --ipc`, and decoding the Arrow IPC response back into a Polars `DataFrame`.

### Machine and Tooling

| Component | Version or Specification |
| --- | --- |
| CPU | AMD Ryzen 7 9800X3D 8-Core Processor (`x86_64`, 16 logical CPUs) |
| Operating System | Linux `7.3.10-1-omarchy` |
| Blood Compiler | `blood 0.0.26 (#9278c48e, store vintage #33f2e756)` |
| Build Flags | `--release --opt 3 --lto thin` |
| Python | `3.14.3` |
| `sqlglot` / `sqlglot[c]` | `30.41.0` (`parser.py` versus `sqlglotc` `parser.cpython-314-x86_64-linux-gnu.so`) |
| Iterations | 1 warmup iteration followed by 5 timed iterations per workload |

Reproduce from the repository root with `just bench`, which runs `just release` and executes `benchmarks/bench_sqlglot.py` (writing structured JSON results to `build/bench_sqlglot.json`).
