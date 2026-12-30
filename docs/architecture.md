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
- **Read-only emitter**: Target dialect adjustments happen in `bloodglot.rewrite` before emission, so `bloodglot.emit` borrows `ir.Store` immutably and formats target SQL into a caller buffer.
- **Schema-free and schema-bound lineage**: Without table schemas, unqualified columns shared across joined tables stay `ambiguous` or `partial` and wildcards stay `star`. Supplying `schemas` resolves column ownership, expands stars in source-dialect column order, and marks nonexistent columns as `missing` without changing the emitted SQL or AST fingerprint.
- **Differential test suites**: Tests under `tests/` check emitted SQL and lineage against `sqlglot[c]` `30.41`, live DuckDB queries, on-demand PySpark 4.3 (`just pytest-spark`), Python reference evaluators for the seven expression frontends, and recorded Databricks SQL 2026.49, Snowflake 10.44, PostgreSQL 17, Trino, and ZetaSQL BigQuery engine snapshots.
