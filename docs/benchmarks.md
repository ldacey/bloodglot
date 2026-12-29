# Benchmarks

This page reports latency, throughput, column lineage, AST fingerprinting, cold-start, peak memory, and binary size measurements comparing release builds of `bloodglot` against pure-Python `sqlglot` and `mypyc`-compiled `sqlglot[c]`.

## Method

Every benchmark run enforces four rules:

- **Identical query sets across all four engines.** Each workload filters to queries that compile cleanly in `bloodglot` C-ABI, `bloodglot` CLI, `sqlglot[c]`, and pure-Python `sqlglot`, so every engine executes the same query count per iteration.
- **Engine isolation.** The benchmark runner launches `sqlglot[c]` inside an isolated offline `uv` environment and asserts that `importlib.metadata.distribution("sqlglotc")` is installed and that `sqlglot.parser` resolves to a compiled `.so` extension module. Pure-Python `sqlglot` runs in a separate offline `uv` environment that asserts `sqlglotc` is absent and `sqlglot.parser` resolves to `.py`.
- **Full Python caller round trips.** In-process `bloodglot` C-ABI calls encode Python `str` inputs to UTF-8, invoke `libbloodglot.so` through `ctypes` using a reused caller-owned output buffer, check `blood_last_trap_code() == 0`, and decode UTF-8 output strings (or evaluate an Arrow IPC stream with `bloodglot_eval_ipc_into` and decode into Polars for column lineage). Subprocess `bloodglot` CLI measurements serialize request columns into an Arrow IPC stream with Polars, execute `bloodglot batch --ipc`, and decode the Arrow IPC response table back into a Polars `DataFrame` inside every timed iteration.
- **Release builds.** All `bloodglot` artifacts are compiled with `just release` (`blood build --release --opt 3 --lto thin`) and checked with the differential test suite in `tests/` (`DuckDB`, `sqlglot[c]`, vendor reference evaluators, and recorded Databricks SQL 2026.49 and Snowflake 10.44 snapshots).

## Environment

Measurements were recorded on the following system:

| Component | Version or Specification |
|---|---|
| CPU | AMD Ryzen 7 9800X3D 8-Core Processor (`x86_64`, 16 logical CPUs) |
| Operating System | Linux `7.3.10-1-omarchy` |
| Blood Compiler | `blood 0.0.26 (#9278c48e, store vintage #33f2e756)` |
| Blood Build Flags | `--release --opt 3 --lto thin` |
| Python | `3.14.3` |
| `sqlglot` (pure Python) | `30.41.0` (`parser.py`, `sqlglotc` absent) |
| `sqlglot[c]` (`mypyc` C extensions) | `30.41.0` (`sqlglotc` `30.41.0`, `parser.cpython-314-x86_64-linux-gnu.so`) |
| Iterations | 1 warmup iteration followed by 5 timed iterations per workload |

Build the release artifacts and run the benchmark suite from the repository root:

```sh
just bench
```

`just bench` runs `just release` and then executes `benchmarks/bench_sqlglot.py` (via `uv run --with polars`), writing structured JSON results to `build/bench_sqlglot.json` and printing a summary table to standard output.

## Summary

| Workload | Operations per Iteration | `bloodglot` C-ABI Median (ms) | `bloodglot` CLI `--ipc` Median (ms) | `sqlglot[c]` Median (ms) | `sqlglot` Python Median (ms) | C-ABI vs Python | C-ABI vs `sqlglot[c]` |
|---|---:|---:|---:|---:|---:|---:|---:|
| Cross-Dialect SQL Pairs | 2,962 | 29.985 | 19.117 | 126.060 | 398.347 | 13.28x | 4.20x |
| TPC-H Transpilation (`22 x 3`) | 66 | 2.872 | 3.429 | 17.966 | 49.596 | 17.27x | 6.26x |
| TPC-DS Transpilation (`98 x 3`) | 294 | 29.603 | 31.463 | 167.254 | 499.667 | 16.88x | 5.65x |
| TPC-H Schema-Bound Lineage (76 outputs) | 22 | 1.391 | 1.816 | 32.064 | 58.194 | 41.84x | 23.05x |
| Canonical AST Fingerprinting (TPC-H + TPC-DS) | 121 | 11.951 | 12.875 | 56.433 | 171.982 | 14.39x | 4.72x |

## Cross-Dialect Pairs

Input: every unique source SQL statement from `corpus/sql/sqlglot/sql_pairs.jsonl` across all supported source dialects, transpiled to every distinct Tier 1 target (`duckdb`, `databricks`, `snowflake`, `spark`) where all four engines succeed (2,962 compilations per iteration). `bloodglot` C-ABI calls `bloodglot_transpile_into` once per pair in Python, `bloodglot` CLI streams all 2,962 requests in one Arrow IPC batch to `batch --ipc`, and both `sqlglot` engines call `sqlglot.transpile(sql, read=source, write=target)[0]`.

| Engine | Median (ms) | Min (ms) | Max (ms) | Queries/s | Ratio vs `sqlglot` | Ratio vs `sqlglot[c]` |
|---|---:|---:|---:|---:|---:|---:|
| `bloodglot` CLI (`batch --ipc`) | 19.117 | 18.758 | 19.754 | 154,940.6 | 20.84x | 6.59x |
| `bloodglot` C-ABI (`bloodglot_transpile_into`) | 29.985 | 29.790 | 30.199 | 98,782.7 | 13.28x | 4.20x |
| `sqlglot[c]` (`mypyc` `30.41.0`) | 126.060 | 124.063 | 131.831 | 23,496.7 | 3.16x | 1.00x |
| `sqlglot` (pure Python `30.41.0`) | 398.347 | 392.003 | 403.101 | 7,435.7 | 1.00x | 0.32x |

On 2,962 small queries, `bloodglot batch --ipc` (`19.117` ms) encodes and decodes one columnar Arrow IPC buffer in Polars instead of crossing the Python `ctypes` boundary and encoding individual UTF-8 strings 2,962 times (`29.985` ms).

## TPC-H

Input: all 22 TPC-H queries from `corpus/sql/sqlglot/fixtures/optimizer/tpc-h/tpc-h.sql` transpiled from `duckdb` to `databricks`, `snowflake`, and `spark` (66 compilations per iteration).

| Engine | Median (ms) | Min (ms) | Max (ms) | Queries/s | Ratio vs `sqlglot` | Ratio vs `sqlglot[c]` |
|---|---:|---:|---:|---:|---:|---:|
| `bloodglot` C-ABI (`bloodglot_transpile_into`) | 2.872 | 2.862 | 2.985 | 22,980.5 | 17.27x | 6.26x |
| `bloodglot` CLI (`batch --ipc`) | 3.429 | 3.349 | 3.617 | 19,247.6 | 14.46x | 5.24x |
| `sqlglot[c]` (`mypyc` `30.41.0`) | 17.966 | 16.654 | 21.082 | 3,673.6 | 2.76x | 1.00x |
| `sqlglot` (pure Python `30.41.0`) | 49.596 | 48.975 | 59.123 | 1,330.8 | 1.00x | 0.36x |

## TPC-DS

Input: all 98 TPC-DS queries from `corpus/sql/sqlglot/fixtures/optimizer/tpc-ds/tpc-ds.sql` that compile across `databricks`, `snowflake`, and `spark` (294 compilations per iteration).

| Engine | Median (ms) | Min (ms) | Max (ms) | Queries/s | Ratio vs `sqlglot` | Ratio vs `sqlglot[c]` |
|---|---:|---:|---:|---:|---:|---:|
| `bloodglot` C-ABI (`bloodglot_transpile_into`) | 29.603 | 29.423 | 29.861 | 9,931.4 | 16.88x | 5.65x |
| `bloodglot` CLI (`batch --ipc`) | 31.463 | 29.958 | 32.823 | 9,344.3 | 15.88x | 5.32x |
| `sqlglot[c]` (`mypyc` `30.41.0`) | 167.254 | 161.706 | 173.709 | 1,757.8 | 2.99x | 1.00x |
| `sqlglot` (pure Python `30.41.0`) | 499.667 | 495.574 | 503.286 | 588.4 | 1.00x | 0.33x |

## Column Lineage

Input: schema-bound base-table column provenance for all 22 TPC-H queries (76 projected output columns) using the table schemas in `tests/tpc_schemas.json`. For `bloodglot`, `bloodglot_eval_ipc_into` and `batch --ipc --table outputs` evaluate an Arrow IPC request batch carrying the `schemas` column (reusing parsed schemas across consecutive rows that share the same JSON string) and return the 76-row flat `outputs` Arrow IPC table into Polars. For `sqlglot` and `sqlglot[c]`, the runner calls `parse_one`, a single `qualify(..., schema=...)`, a single `build_scope(tree)`, and `lineage(name, tree, schema=..., scope=scope, copy=False)` per output column with downstream base-table collection, matching `tests/sqlglot_lineage.py`.

| Engine | Median (ms) | Min (ms) | Max (ms) | Queries/s | Ratio vs `sqlglot` | Ratio vs `sqlglot[c]` |
|---|---:|---:|---:|---:|---:|---:|
| `bloodglot` C-ABI (`bloodglot_eval_ipc_into`) | 1.391 | 1.317 | 1.509 | 15,816.0 | 41.84x | 23.05x |
| `bloodglot` CLI (`batch --ipc`) | 1.816 | 1.714 | 1.849 | 12,114.5 | 32.05x | 17.66x |
| `sqlglot[c]` (`qualify` + `lineage`) | 32.064 | 29.583 | 32.759 | 686.1 | 1.81x | 1.00x |
| `sqlglot` (pure Python `qualify` + `lineage`) | 58.194 | 56.208 | 59.889 | 378.0 | 1.00x | 0.55x |

## Fingerprinting

Input: 64-character SHA-256 structural digest across all 22 TPC-H and 99 TPC-DS queries (121 queries per iteration). `bloodglot` C-ABI invokes `bloodglot_fingerprint_into` over the normalized IR directly, `bloodglot` CLI reads `fingerprint_sha256` from the `outcomes` Arrow IPC table produced by `batch --ipc`, and both `sqlglot` engines run `sqlglot.parse_one(query, read="duckdb").sql(dialect="duckdb")` followed by `hashlib.sha256`.

| Engine | Median (ms) | Min (ms) | Max (ms) | Queries/s | Ratio vs `sqlglot` | Ratio vs `sqlglot[c]` |
|---|---:|---:|---:|---:|---:|---:|
| `bloodglot` C-ABI (`bloodglot_fingerprint_into`) | 11.951 | 11.863 | 12.142 | 10,124.7 | 14.39x | 4.72x |
| `bloodglot` CLI (`batch --ipc`) | 12.875 | 12.612 | 13.200 | 9,398.1 | 13.36x | 4.38x |
| `sqlglot[c]` (`parse_one` + `.sql()` + SHA-256) | 56.433 | 54.032 | 57.775 | 2,144.1 | 3.05x | 1.00x |
| `sqlglot` (pure Python `parse_one` + `.sql()` + SHA-256) | 171.982 | 170.573 | 173.544 | 703.6 | 1.00x | 0.33x |

## Startup, Memory, and Size

### Cold Start

Fresh child-process startup through completion of one `duckdb` to `databricks` transpilation (`SELECT o.order_id, COALESCE(o.discount, 0) AS discount FROM orders AS o WHERE o.status = 'OPEN' ORDER BY o.order_id DESC LIMIT 10`), invoking the environment Python executable directly without `uv` launcher overhead:

| Command or Engine | Median (ms) | Min (ms) | Max (ms) | Ratio vs `sqlglot` | Ratio vs `sqlglot[c]` |
|---|---:|---:|---:|---:|---:|
| `bloodglot` CLI (`--help`) | 0.318 | 0.273 | 0.427 | n/a | n/a |
| `bloodglot` CLI (`transpile`) | 0.412 | 0.364 | 0.446 | 174.95x | 163.23x |
| `bloodglot` C-ABI (fresh Python + `ctypes`) | 7.605 | 7.439 | 7.906 | 9.48x | 8.84x |
| `sqlglot[c]` (fresh venv Python + `import sqlglot`) | 67.250 | 66.219 | 68.223 | 1.07x | 1.00x |
| `sqlglot` (fresh venv Python + `import sqlglot`) | 72.078 | 71.108 | 74.074 | 1.00x | 0.93x |

### Peak RSS

Peak resident set size in an isolated child process running all 294 TPC-DS transpilations (`VmHWM` from `/proc/self/status` for Python probes and `ru_maxrss` from `os.wait4` for the native CLI):

| Engine | Peak RSS (MiB) | Peak RSS (KiB) | Batch Elapsed (ms) | Ratio vs `sqlglot[c]` RSS | Ratio vs `sqlglot` RSS |
|---|---:|---:|---:|---:|---:|
| `bloodglot` C-ABI (Python + `libbloodglot.so`) | 29.11 | 29,812 | 31.17 | 2.73x lower | 1.66x lower |
| `sqlglot` (pure Python) | 48.43 | 49,592 | 527.50 | 1.64x lower | 1.00x |
| `bloodglot` CLI (`batch --ipc`) | 78.79 | 80,676 | 28.76 | 1.01x lower | 1.63x higher |
| `sqlglot[c]` (`mypyc` C extensions) | 79.49 | 81,396 | 193.48 | 1.00x | 1.64x higher |

`bloodglot batch --ipc` holds all 294 evaluated `Outcome` records in memory at once to encode one columnar Arrow `RecordBatch`, while `bloodglot` C-ABI evaluates one query at a time into a reused buffer (`29.11` MiB) and streaming `bloodglot batch` JSONL drops each row immediately after writing its line.

### Binary and Package Size

| Artifact or Distribution | Size (Bytes) | Size (MiB) | Notes |
|---|---:|---:|---|
| `build/bloodglot.h` | 2,577 | 0.00 | Generated C11 ABI header (`2.52 KiB`) |
| `build/bloodglot.wasm` | 2,844,990 | 2.71 | `wasm32-unknown-unknown` WebAssembly module, no host imports |
| `build/libbloodglot.so` | 3,083,616 | 2.94 | C11 shared library linking only `libc.so.6` |
| `build/bloodglot` | 3,103,728 | 2.96 | Standalone native CLI binary (`--release --opt 3 --lto thin`) |
| `sqlglot` (pure Python installed) | 3,471,708 | 3.31 | Installed site-packages files (excludes Python runtime) |
| `sqlglot[c]` (`sqlglot` + `sqlglotc` installed) | 64,049,618 | 61.08 | Compiled `mypyc` `.so` extensions (excludes Python runtime) |

### Implementation Factors

- `bloodglot` stores tokens in structure-of-arrays slices (`Token.SoA`) and IR nodes in flat `Copy`-indexed arenas seeded with `SipKey`, avoiding per-node Python object headers, dictionary attributes, and garbage collection overhead.
- `bloodglot.resolve` and `bloodglot.lineage` resolve physical tables, CTE boundaries, star expansions, row-affecting clauses, and projected output columns in one compiled traversal instead of per-column lineage graph walks in Python.
- Every tree traversal uses an explicit `Vec` worklist with bounded depth, step, and output-node limits, compiled with `--release --opt 3 --lto thin` in Blood `v0.0.26`.
- `bloodglot_transpile_into`, `bloodglot_fingerprint_into`, `bloodglot_eval_json_into`, and `bloodglot_eval_ipc_into` write UTF-8 or Arrow IPC bytes directly into a reused caller slice with zero cross-ABI heap allocation.

## Scope

| Dimension | `bloodglot` | `sqlglot` and `sqlglot[c]` |
|---|---|---|
| Compilation model | Fail-closed compiler with closed `ReasonCode` values that stops when cross-dialect equivalence cannot be proven | Permissive best-effort SQL parser, transpiler, and AST toolkit that falls back to `Command` nodes and best-effort rewrites |
| Dialect coverage | 25 languages in 3 tiers: 4 SQL targets (`databricks`, `duckdb`, `spark`, `snowflake`), 14 source-only SQL dialects, and 7 legacy ETL/BI expression frontends | 31+ bidirectional SQL dialects covering DDL, DML, and administrative statements |
| Legacy expression frontends | Native frontends for DataStage, Power Query M, SAP Data Services ATL, Informatica PowerCenter, SSIS, Power BI DAX, and SAP ABAP with `needs_stage` lookup and filter decomposition | SQL dialects only |
| Verification | Differential tests against live DuckDB execution, independent pure-Python vendor evaluators, `sqlglot[c]`, PySpark 4.3 on demand, and recorded Databricks SQL 2026.49 and Snowflake 10.44 snapshots | Unit test suite of dialect string pairs and optimizer tests |
| Schema-bound column lineage | Single-pass extraction of `physical_tables`, `used_columns`, `row_columns`, and per-output `outputs` with `ambiguous`, `partial`, `missing`, and `star` states | Python `sqlglot.lineage` and `sqlglot.optimizer.scope` APIs with interactive AST node inspection |
| Secret isolation | Tracks `secret_params` with `Secrecy.Secret` and emits `SECRET('<name>')` placeholders so credential values never appear in SQL or diagnostics | Not built into the parser or emitter |
| Safety budgets | Hard `1 MiB` input cap, depth ceiling `256`, parser step budget `16 * tokens + 256`, and rewrite `OutputBudget` `64 * input_nodes + 1024` | Unbounded Python recursion and memory growth on deeply nested SQL |
| AST rewriting and optimization | Bounded lowering passes for semantic preservation across targets with a fixed JSON, Arrow IPC, and C-ABI surface | Python AST manipulation API (`exp.*`, `.transform()`, `optimizer.optimize`, custom rules, `sqlglot.diff`, SQL executor) |
| Deployment artifacts | 2.96 MiB native CLI, 2.94 MiB C11 shared library (`libc`-only), and 2.71 MiB WebAssembly module (`wasm32-unknown-unknown`, no host imports) | Python wheel (`pip` / `uv`), optional 61.08 MiB `mypyc` compiled extension wheel (`sqlglot[c]`) |

### Trade-offs

- **`bloodglot`** fits batch migrations targeting Databricks, DuckDB, Spark, or Snowflake where ambiguous or unmapped constructs must stop with a reason code instead of emitting approximate SQL, legacy ETL and BI expression translation (DataStage, Power Query M, ATL, Informatica, SSIS, DAX, ABAP), single-pass column lineage, sub-millisecond CLI startup, and C11 or WebAssembly embedding.
- **`sqlglot` and `sqlglot[c]`** fit broad bidirectional parsing across 31+ SQL dialects (including administrative DDL and procedural commands), Python AST manipulation (`exp.*`, `.transform()`, custom optimizer rules), and structural SQL diffing (`sqlglot.diff`).
