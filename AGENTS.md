# bloodglot

`bloodglot` is an MIT-licensed pure-Blood (`v0.0.26`) multi-dialect SQL and legacy expression compiler, scope resolver, lineage extractor, AST fingerprinter, C11 shared library, and freestanding WebAssembly module targeting Databricks, DuckDB, Spark, Snowflake, PostgreSQL, Trino, and BigQuery. Python in `tests/` and `benchmarks/` is the external differential test and benchmark harness only and must never become a shipped runtime package (see [docs/architecture.md](docs/architecture.md) for architecture decisions).

## Package Layer DAG

Preserve the strict downward dependency graph. Higher layers may import lower layers, and lower layers must never import higher layers:

1. `bloodglot.ir` (`pkg/ir`)
2. `bloodglot.dialect` (`pkg/dialect`) -> `ir`
3. `bloodglot.syntax` (`pkg/syntax`) -> `ir`, `dialect`
4. `bloodglot.frontend.datastage` (`pkg/frontend/datastage`) -> `ir`
5. `bloodglot.frontend.m_query` (`pkg/frontend/m_query`) -> `ir`
6. `bloodglot.frontend.atl` (`pkg/frontend/atl`) -> `ir`
7. `bloodglot.frontend.informatica` (`pkg/frontend/informatica`) -> `ir`
8. `bloodglot.frontend.ssis` (`pkg/frontend/ssis`) -> `ir`
9. `bloodglot.frontend.dax` (`pkg/frontend/dax`) -> `ir`
10. `bloodglot.frontend.abap` (`pkg/frontend/abap`) -> `ir`
11. `bloodglot.resolve` (`pkg/resolve`) -> `ir`, `dialect`
12. `bloodglot.lineage` (`pkg/lineage`) -> `ir`, `dialect`, `resolve`
13. `bloodglot.rewrite` (`pkg/rewrite`) -> `ir`, `dialect`, `resolve`
14. `bloodglot.emit` (`pkg/emit`) -> `ir`, `dialect`
15. `bloodglot.pipeline` (`pkg/pipeline`) -> `ir`, `dialect`, `syntax`, `frontend.*`, `resolve`, `lineage`, `rewrite`, `emit`
16. `bloodglot.cabi` (`pkg/cabi`) -> `ir`, `dialect`, `pipeline`
17. `bloodglot.cli` (`pkg/cli`) -> `ir`, `dialect`, `pipeline`

## Capability and FFI Purity

- Every core package from `bloodglot.ir` through `bloodglot.pipeline` MUST declare `caps: []` and `test_caps: []` with no `ffi:` block.
- Only `bloodglot.cabi` declares `ffi: Ffi { symbols: ["bloodglot_*"] }` for C11 and Wasm32 exports while remaining `caps: []`.
- Only `bloodglot.cli` declares host capabilities (`[.Fs, .Stdio, .Env, .Random]`).
- Every change must pass `just wasm` (`blood build bloodglot.cabi --target wasm32-unknown-unknown --emit cdylib`) to prove zero OS capability leakage across the pure compiler closure.

## Algorithmic Safety and Budgets

- Never recurse unconditionally over arbitrary AST depth. Tree walkers in `ir`, `resolve`, `lineage`, `rewrite`, and `emit` MUST use explicit heap worklists (`Vec`).
- Lexers MUST advance at least one byte per iteration with fixed lookahead and emit a single `LexUnterminated` diagnostic to EOF on unterminated literals, comments, or delimiters.
- Parsers MUST enforce explicit `max_depth` (default and hard ceiling 256, so callers can only lower it) and `max_steps` (`16 * tokens + 256`) budgets, returning `FailedClosed` with `LimitDepth` or `LimitSteps`.
- Rewriters MUST charge every newly allocated node against `OutputBudget` (`64 * input_nodes + 1024`), returning `FailedClosed` with `LimitOutputNodes` before exponential blowup.

## Three-State Frontend Contract

- Every compilation returns `FrontendStatus` (`Compiled`, `NeedsStage`, or `FailedClosed`) paired with a closed `ReasonCode` enum.
- Never silently swallow unsupported SQL statements into a catch-all command node or drop unknown functions down to their argument expressions.
- Secrets carry `Secrecy.Secret` on bindings, emit as `SECRET('<name>')` placeholders via `ParamStyle.SecretRef`, and must never leak secret values into emitted SQL or diagnostics.

## Verification

- Run native `blood` commands (`blood check`, `blood lint`, `blood lint --dead`, `blood test`, `blood test --fuzz 5s`) during development, and run `just check` before considering any change finished. The `just check` gate runs `blood check`, `blood lint`, `blood lint --dead`, `blood test`, `just wasm`, `just cabi`, `just cli`, `just corpus-verify`, `just coverage-check`, and `just pytest`.
- Differential tests against reference engines (`sqlglot[c]`, DuckDB live execution, PySpark via `just pytest-spark`, independent vendor reference evaluators in `tests/`, and recorded Databricks, Snowflake, PostgreSQL, Trino, and ZetaSQL BigQuery snapshots) verify AST parsing, lineage, and value semantics outside the compiler.
- Never store client company names, client paths, report IDs, or client object names anywhere in this repository.

## Blood `0.0.26` Traps

| Trap | Required Pattern |
|---|---|
| `std.SecureMap.new()` needs `.Random` | Use `std.SecureMap.with_key(key)` in `caps: []` packages and pass `SipKey.random()` from host entrypoints. |
| `caps: []` allows parametric `needs` | Gate zero-capability purity with `just wasm` (`wasm32-unknown-unknown`). |
| `@export` requires `ffi.symbols` | Keep `@export` inside `pkg/cabi` with `ffi: Ffi { symbols: ["bloodglot_*"] }`. |
| `view T` does not auto-deref | Use `get_cloned_str` for `Copy` handles and `Token.SoA.view_of()` slices for indexed token reads. |
| Lexicon stutter (`lex_stutter_type`) | Avoid repeating the package name inside type names (`ir.Store`, `dialect.Spec`, `emit.Writer`). |
| `try expr` wraps one error type | Narrow each layer to one error type or handle multiple errors inside `try { ... } catch { ... }`. |
| `str.clear()` taints pure tests | Reuse `std.bytes.Bytes` with `buf.clear()` in formatting and emit loops. |
| `std.hash.Blake3` and `std.crypto.Sha256` | Pre-alpha unaudited crypto used for deterministic AST content fingerprinting only. |
| Hand-written helper that `std` or a dependency already has | Run `blood map --sig '<pattern>'` first and use `std` and the packages in `package.lock` (`arrow` for Arrow IPC, `std.json` for JSON layout). |

## Commits

- Follow [CONTRIBUTING.md](CONTRIBUTING.md): bare Conventional Commits without scopes (`feat:`, `fix:`, `perf:`, `refactor:`, `docs:`, `test:`, `chore:`), under 72 characters with no trailing period.
