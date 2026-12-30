# Contributing

## Checks and Tests

Before opening a pull request or pushing, run the full check gate from the repository root:

```bash
just check
```

`just check` runs every verification tier in order:

| Tier | Command | Requirements |
| --- | --- | --- |
| Typecheck and lint | `blood check && blood lint && blood lint --dead` | Blood `v0.0.26` (`blood-lint.json` enforces zero findings and zero dead definitions) |
| Unit and property | `blood test` (`blood test --fuzz 5s` for fuzz sweeps) | Blood `v0.0.26` |
| Freestanding Wasm | `just wasm` | Clang 16+ (`wasm32-unknown-unknown`, zero host imports) |
| Native targets | `just cabi && just cli` | Clang 16+ |
| Corpus checksums | `just corpus-verify` | Python 3 (`corpus/corpus_manifest.json` SHA-256 verification) |
| Coverage freshness | `just coverage-check` | `uv` (checks `docs/coverage.md` against live corpus rates, refreshed via `just coverage`) |
| Differential tests | `just pytest` | `uv` (or Python `pytest` with `duckdb`, `polars`, `wasmtime`, and `sqlglot[c]`), Node.js with `npm` (installs the pinned `@abaplint/core` oracle) |

### Recorded engine results

A change to emitted SQL makes recorded engine results stale, and `just pytest` names them.

- For PostgreSQL and Trino, run `just record-postgres` or `just record-trino` (Docker only) and commit the snapshot.
- For Databricks, Snowflake and BigQuery, run the matching `just record-*` recipe if you have credentials. If not, run `just stale-records` and commit `tests/stale_cloud_records.json`, so that the reviewer sees which outputs have no live result.

When changing hot lexing, parsing, resolution, lineage, lowering, or emission code (`pkg/syntax`, `pkg/resolve`, `pkg/lineage`, `pkg/rewrite`, `pkg/emit`, or `pkg/cabi`), run `just bench` to check release throughput and resident memory against `sqlglot` and `sqlglot[c]`.

## Boundaries and Licensing

- Core packages (`pkg/ir` through `pkg/pipeline`, including all seven `pkg/frontend/*` packages) declare `caps: []` and `test_caps: []` with no `ffi:` block. Only `pkg/cabi` exports C11 and WebAssembly symbols (`caps: []`), and only `pkg/cli` uses host capabilities.
- `bloodglot` is MIT-licensed (`LICENSE`). Third-party corpus attributions are recorded in `corpus/ATTRIBUTION.md` and excluded repositories are listed in `corpus/rejected_sources.json`. Never copy, vendor, or link GPL, LGPL, AGPL, MPL, or SSPL code, and never commit client names, paths, credentials, or account identifiers.
- Keep documentation headings short and prose direct, with no promotional phrasing.

## Branches and History

Keep commit history linear. Rebase feature branches onto `main` (`git rebase main`) and integrate without merge commits.

## Commit Messages

This repository uses [Conventional Commits](https://www.conventionalcommits.org/) without scopes:

```text
<type>: <description>

- <optional bullet, only when needed>
```

- Write the subject under 72 characters with no trailing period.
- Skip bullets for most commits. Add at most two single-line bullets (lowercase start, no trailing period) only for context that does not fit in the subject.
- A `!` before `:` marks a breaking change.

```text
feat: stream Arrow IPC batches over stdout with --ipc
fix: preserve null-only LISTAGG parity on Snowflake
perf: reuse lower context across rewrite passes
feat!: cap default emission to verified targets
```

### Types

| Type | Use |
| --- | --- |
| `feat` | New feature or dialect support. |
| `fix` | Bug fix. |
| `refactor` | Code restructuring with unchanged behavior. |
| `perf` | Performance or memory improvement. |
| `test` | New or updated tests. |
| `docs` | Documentation change. |
| `build` | Build script or toolchain change. |
| `ci` | Continuous integration configuration change. |
| `chore` | Maintenance that does not fit another type. |
