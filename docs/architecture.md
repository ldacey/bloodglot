# Architecture

`bloodglot` is a Blood (`v0.0.26`) workspace with no Python runtime dependency. Python files under `tests/` and `benchmarks/` are used only as an external test, coverage, and benchmark harness against `build/bloodglot`, `build/libbloodglot.so`, and `build/bloodglot.wasm`.

## Workspace Packages

In Blood, `caps` in `package.blood` lists the host operating-system permissions a package can use (such as filesystem, standard I/O, environment variables, clock, or randomness). Every compiler package from `bloodglot.ir` through `bloodglot.pipeline` declares `caps: []` with no FFI block, and `bloodglot.cabi` exports C11 and WebAssembly symbols while keeping `caps: []` so `bloodglot.wasm` (`wasm32-unknown-unknown`) compiles with no host imports.

| Package | Path | `package.blood` Capabilities | Role |
|---|---|---|---|
| `bloodglot.ir` | `pkg/ir` | `caps: []` | Arena handles, SipHash string interner, canonical nodes, diagnostics, IR checker, and BLAKE3 / SHA-256 fingerprinter |
| `bloodglot.dialect` | `pkg/dialect` | `caps: []` | Declarative dialect specifications and function alias tables |
| `bloodglot.syntax` | `pkg/syntax` | `caps: []` | Structure-of-arrays byte lexer (`Token.SoA`) and bounded-depth Pratt SQL parser |
| `bloodglot.frontend.datastage` | `pkg/frontend/datastage` | `caps: []` | DataStage expression parser (`Trim` options, substring slices, `#Param#` bindings, scope precedence) |
| `bloodglot.frontend.m_query` | `pkg/frontend/m_query` | `caps: []` | Power Query M scalar and relational query-folding parser (`Table.*`, `meta`, null-safe equality, ties-to-even rounding, connector stages) |
| `bloodglot.frontend.atl` | `pkg/frontend/atl` | `caps: []` | SAP Data Services ATL parser (condition-pair `decode`, zero-index `substr`, `$G_*` variables, `lookup_ext` stages) |
| `bloodglot.frontend.informatica` | `pkg/frontend/informatica` | `caps: []` | Informatica PowerCenter parser (`DECODE`, `IIF`, `$$` parameters, session variables, `:LKP` lookup stages) |
| `bloodglot.frontend.ssis` | `pkg/frontend/ssis` | `caps: []` | SSIS expression parser (`DT_*` casts, `@[User::Name]` variables, typed `+` and `/` disambiguation) |
| `bloodglot.frontend.dax` | `pkg/frontend/dax` | `caps: []` | Power BI DAX scalar, iterator, and filter-context staging parser (BLANK coercion, `VAR ... RETURN`, `CALCULATE`, `SUMX`, and `RELATED` stages) |
| `bloodglot.frontend.abap` | `pkg/frontend/abap` | `caps: []` | SAP ABAP whole-unit OpenSQL splitter and BW field routine parser (ALPHA conversion exits, string templates, `SELECT SINGLE` stages) |
| `bloodglot.resolve` | `pkg/resolve` | `caps: []` | Bottom-up `ScopeGraph` separating physical base tables from CTEs, subqueries, and table functions |
| `bloodglot.lineage` | `pkg/lineage` | `caps: []` | Output column lineage across CTEs, joins, subqueries, and set operations, plus row-filtering column extraction |
| `bloodglot.rewrite` | `pkg/rewrite` | `caps: []` | Cross-dialect lowering passes bounded by `OutputBudget` |
| `bloodglot.emit` | `pkg/emit` | `caps: []` | Iterative read-only SQL emitter writing into reusable `std.bytes.Bytes` buffers |
| `bloodglot.pipeline` | `pkg/pipeline` | `caps: []` | Compilation entrypoints and sequential multi-statement `CatalogEnv` DDL propagation shared by the CLI, C shared library, and WebAssembly module |
| `bloodglot.cabi` | `pkg/cabi` | `caps: []` (`ffi: bloodglot_*`) | C11 shared library (`libbloodglot.so`, `bloodglot.h`) and WebAssembly (`bloodglot.wasm`) entrypoints |
| `bloodglot.cli` | `pkg/cli` | `caps: [.Fs, .Stdio, .Env, .Random]` | Command-line binary (`transpile`, `lineage`, `fingerprint`, `batch`, `languages`) with file (`-f`) and recursive directory (`--dir`) scanning |

## Design Notes

- **Flat arena IR without parent pointers**: `ir.Store` stores `ExprNode`, `RelNode`, and `StmtNode` as fixed-size `Copy` values referencing 4-byte `ExprId`, `RelId`, `SymId`, and `TypeId` handles and 8-byte `ListRange` slices. Omitting mutable parent pointers avoids reference cycles and lets append-only rewrite passes share unchanged subtrees.
- **Side-tables for spans, trivia, and types**: Byte spans (`LineIndex`), comments (`TriviaStore`), and resolved types (`Vec<TypeId>`) live in parallel arrays indexed by handle, so structural fingerprinting and lineage passes never inspect comments or formatting.
- **Shared IR across SQL and legacy expressions**: All seven legacy expression frontends depend only on `bloodglot.ir` and lower into the same expression nodes as the SQL parser, sharing scope resolution, lineage extraction, dialect rewriting, and SQL emission.
- **Iterative traversals and hard limits**: Tree walkers in `ir`, `resolve`, `lineage`, `rewrite`, and `emit` run on explicit heap worklists (`Vec`) rather than recursive call stacks, and every request enforces four limits: `1 MiB` input size (`limit_input`), nesting depth `256` (`limit_depth`), parser and emitter step caps (`limit_steps`), and rewrite node allocation budget `64 * input_nodes + 1024` (`limit_output_nodes`).
- **One meaning per source expression**: A lowering rule may emit different SQL per target but never a different meaning. Text compared with a number in an expression language fails closed with `operator_ambiguous` on every target, or lowers to the constant that Power Query M defines, instead of using the implicit coercion of the target ([rules and sources](cli-and-language-reference.md#text-compared-with-a-number)).
- **Read-only emitter**: Target dialect adjustments happen in `bloodglot.rewrite` before emission, so `bloodglot.emit` borrows `ir.Store` immutably and formats target SQL into a caller buffer.
- **Schema-free and schema-bound lineage**: Without table schemas, unqualified columns shared across joined tables stay `ambiguous` or `partial` and wildcards stay `star`. Supplying `schemas` resolves column ownership, expands stars in source-dialect column order, and marks nonexistent columns as `missing` without changing the emitted SQL or AST fingerprint.
- **Differential test suites**: Tests under `tests/` check emitted SQL and lineage against `sqlglot[c]` `30.41`, live DuckDB queries, on-demand PySpark 4.3 (`just pytest-spark`), Python reference evaluators for the seven expression frontends, and recorded Databricks SQL 2026.49, Snowflake 10.44, PostgreSQL 17, Trino, and ZetaSQL BigQuery engine snapshots.
- **Exact numbers or no result**: PostgreSQL `NUMERIC` and fixed-scale `DECIMAL` (`Databricks`, `Spark`, `Trino`, `Snowflake`, `BigQuery`) division and `AVG` on DuckDB, `DECIMAL` division and `AVG` on Trino (including Snowflake `INT / INT`), and PostgreSQL numeric division and `AVG` targeting fixed-scale or float dialects return the exact source value, raise an error on the target, or fail closed at compile time, and they never return a rounded neighbor. The rule exists because a value that differs in a late digit passes a review unseen, while an error does not. The PostgreSQL scale rule comes from `select_div_scale` in [`numeric.c`](https://github.com/postgres/postgres/blob/REL_17_STABLE/src/backend/utils/adt/numeric.c), DuckDB `DOUBLE` division and `AVG` from its [numeric types page](https://duckdb.org/docs/stable/sql/data_types/numeric), Spark Catalyst decimal division and `AVG` from Apache Spark `DecimalPrecisionTypeCoercion.scala`, Snowflake fixed-scale division and `AVG` from [Snowflake arithmetic operators](https://docs.snowflake.com/en/sql-reference/operators-arithmetic), BigQuery `NUMERIC` division and `AVG` from GoogleSQL `numeric_value.cc`, and Trino 484 Catalyst division and `AVG` rounding from the recorded run in `tests/trino_live.json`, which differs from the Trino documentation. Expression frontends follow their documented division semantics on Trino and DuckDB (`m_query`, `dax`, and `datastage` divide as IEEE-754 `DOUBLE`; `ssis`, `informatica`, `atl`, and `abap` fail closed on fixed-point decimal division).
- **One copy of each bound operand**: A lowering that needs an operand several times binds it once in a DuckDB `LAMBDA`, because a second copy of a subquery or a volatile call can return another value. Shared nodes that the emitter writes more than once are charged to `OutputBudget` for every copy.

## Work Limits Without a Clock

No compiler test reads a clock, because the time of a subprocess round trip depends on the machine load. `tests/instruction_meter.py` runs the WebAssembly build with the [fuel counter of Wasmtime](https://docs.wasmtime.dev/api/wasmtime/struct.Config.html#method.consume_fuel), which counts executed instructions and gives the same number on every run of one build.

- Hostile inputs, long inputs, and every DAX and ABAP corpus text must finish within `40,000,000 + 15,000 * input_bytes` instructions. The meter stops a run at the limit, so an endless loop fails the test.
- `tests/test_instruction_budget_judges.py` compiles an input at single and double length and rejects more than `2.5` times the work, which a quadratic pass cannot meet.
- `just bench` measures speed.

## Recorded Engine Evidence

The files `tests/postgres_17.json`, `tests/trino_live.json`, `tests/e4_databricks_2026_49.json`, `tests/snowflake_10_44.json` and `tests/bigquery_zetasql.json` hold the SQL that ran on a real engine and the result. A record proves only the SQL text that ran, so `tests/recorded_evidence.py` compares every recorded text with the current compiler output.

- **PostgreSQL and Trino records are always current**: `just pytest` fails when one text differs. Docker is enough to record them again (`just record-postgres`, `just record-trino`).
- **A stale cloud record is listed by name**: Databricks, Snowflake and BigQuery need credentials, so `tests/stale_cloud_records.json` names each output without a live result and each obsolete record. The gate fails when the list differs from the compiler in either direction, and a second change to a listed output fails again because the list stores a digest of the SQL. `just stale-records` writes the list, and every pytest run prints its totals.
- **A value judges a lowering, not its text**: `tests/target_forms.py` holds source forms with seed rows. The recorders run the emitted SQL on the real PostgreSQL, Trino or BigQuery, and the rows must equal the rows of the source engine (live DuckDB, or the documented vendor result). A test that compares the emitted text is named `*_sql_text_is_unchanged`. It detects a change and proves nothing, because `sqlglot` parses SQL that the engine rejects or evaluates differently.
- **A probe that fails closed is an asserted result**: Each judge lists the source probes without a proven DuckDB form in `FAIL_CLOSED_PROBE_REASONS`. A test passes only when the reason code equals the listed one, so a probe that newly fails closed, changes its reason or starts to compile fails the gate.
- **A recorded value is always compared**: No recorded-engine test skips. The rule follows the `none` record mode of [VCR.py](https://vcrpy.readthedocs.io/en/latest/usage.html), which raises an error for a request without a recording.
