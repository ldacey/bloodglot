# bloodglot

`bloodglot` translates SQL queries and legacy ETL or BI expressions into SQL for Databricks, DuckDB, Spark, and Snowflake. It also extracts table and column lineage and computes structural query fingerprints from the command line, a C shared library, or WebAssembly.

When a query or expression uses a construct whose target behavior does not match the source language, `bloodglot` stops and returns an error code instead of emitting approximate SQL.

## Install and Build

Building from source requires:

- [Blood](https://github.com/anomalyco/blood/releases) (`v0.0.26`), installed via `curl -fsSL https://raw.githubusercontent.com/anomalyco/blood/HEAD/tools/install/install.sh | sh` into `~/.blood/bin/blood` (or placed on `PATH`)
- Clang 16 or newer, used by Blood for native linking and WebAssembly builds
- `just`, to run the build and test recipes in `justfile`
- `uv` (optional), to run the external Python test suites (`just pytest`, `just pytest-spark`) and benchmarks (`just bench`)

Build the CLI binary, C shared library, or WebAssembly module from the repository root:

```sh
just cli
just cabi
just wasm
just release
```

Run the typechecker, linter, and unit tests directly with `blood`, or run the full build and differential test suite with `just check`:

```sh
blood check
blood lint --dead
blood test
just check
```

## CLI Usage

### Transpile SQL

Pass `--from` and `--to` to translate between dialects. When an operator such as T-SQL `/` depends on operand types (truncating on integers and promoting on decimals or floats), `--column-types` supplies the base column types:

```sh
SQL="SELECT TOP 10 [o].[order_id], ISNULL([o].[discount], 0) AS discount, [o].[amount] / [o].[qty] AS unit_price FROM [dbo].[orders] AS [o] ORDER BY [o].[order_id] DESC"
TYPES='{"o.amount":"INT","o.qty":"INT"}'

./build/bloodglot transpile --from tsql --to databricks --column-types "$TYPES" "$SQL"
./build/bloodglot transpile --from tsql --to duckdb     --column-types "$TYPES" "$SQL"
./build/bloodglot transpile --from tsql --to snowflake  --column-types "$TYPES" "$SQL"
```

```sql
-- databricks
SELECT `o`.`order_id`, COALESCE(`o`.`discount`, 0) AS discount, `o`.`amount` DIV `o`.`qty` AS unit_price FROM `dbo`.`orders` AS `o` ORDER BY `o`.`order_id` DESC LIMIT 10

-- duckdb
SELECT "o"."order_id", COALESCE("o"."discount", 0) AS discount, "o"."amount" // "o"."qty" AS unit_price FROM "dbo"."orders" AS "o" ORDER BY "o"."order_id" DESC LIMIT 10

-- snowflake
SELECT "o"."order_id", COALESCE("o"."discount", 0) AS discount, TRUNC("o"."amount" / "o"."qty") AS unit_price FROM "dbo"."orders" AS "o" ORDER BY "o"."order_id" DESC NULLS LAST LIMIT 10
```

### Translate Legacy Expressions

Pass `--expr` to translate scalar expressions from DataStage, Power Query M, SAP Data Services ATL, Informatica PowerCenter, SSIS, Power BI DAX, or SAP ABAP:

```sh
./build/bloodglot transpile --from datastage   --to databricks --expr "Trim(in_link.CustomerName)"
./build/bloodglot transpile --from m_query     --to duckdb     --expr "let total = [Price] * [Qty] in Number.Round(total, 2)"
./build/bloodglot transpile --from informatica --to snowflake  --expr "DECODE(STATUS, 'A', 'ACTIVE', 'OTHER')"
```

```sql
-- datastage -> databricks
REGEXP_REPLACE(TRIM(BOTH ' \t' FROM in_link.CustomerName), '[ \\t]+', ' ')

-- m_query -> duckdb
round_even(Price * Qty, 2)

-- informatica -> snowflake
CASE WHEN STATUS IS NOT DISTINCT FROM 'A' THEN 'ACTIVE' ELSE 'OTHER' END
```

### Extract Column Lineage

`bloodglot lineage` emits a JSON report listing physical base tables, columns read in `WHERE` / `JOIN` / `GROUP BY` clauses, and output column provenance. Passing `--schemas` disambiguates unqualified columns and expands `SELECT *`:

```sh
./build/bloodglot lineage --from duckdb --to duckdb \
  --schemas '{"raw.orders":["order_id","customer_id","amount"],"raw.customers":["customer_id","region"]}' \
  "SELECT o.order_id, region, c.* FROM raw.orders AS o JOIN raw.customers AS c ON o.customer_id = c.customer_id"
```

### Fingerprint Queries and Stream Batches

`bloodglot fingerprint` computes a 64-character SHA-256 digest over the normalized AST (ignoring comments, whitespace, and dialect-folded identifier casing), and `bloodglot batch` reads newline-delimited JSON requests (or Arrow IPC streams with `--ipc`) from standard input:

```sh
./build/bloodglot fingerprint --from duckdb "SELECT o.ORDER_ID, SUM(o.AMOUNT) FROM DBO.ORDERS AS o GROUP BY o.ORDER_ID"

printf '%s\n' \
  '{"id":"q1","source_lang":"tsql","target_dialect":"databricks","text":"SELECT TOP 5 [id], ISNULL([amt], 0) AS amt FROM [dbo].[sales]"}' \
  '{"id":"q2","mode":"expr","source_lang":"informatica","target_dialect":"duckdb","text":":LKP.LKP_TAX(REGION_ID)"}' \
  | ./build/bloodglot batch
```

## Languages

`bloodglot` supports 25 languages grouped into three tiers. By default, SQL emission targets the 4 target dialects (`databricks`, `duckdb`, `spark`, `snowflake`); targeting one of the 14 source-only SQL dialects returns `unsupported_dialect` while still reporting parsed source lineage and fingerprints unless `--allow-unverified-target` is passed. Run `./build/bloodglot languages` or see [docs/cli-and-language-reference.md](docs/cli-and-language-reference.md#language-catalog) for accepted aliases.

| Tier | Direction | Modes | Count | Languages |
|---|---|---|---:|---|
| SQL Targets and Sources | Source + Target | `stmt`, `expr` | 4 | `databricks`, `duckdb`, `spark`, `snowflake` |
| Source-Only SQL Dialects | Source Only | `stmt`, `expr` | 14 | `tsql`, `oracle`, `teradata`, `sapopensql`, `postgres`, `trino`, `bigquery`, `redshift`, `db2`, `mysql`, `hive`, `clickhouse`, `sqlite`, `netezza` |
| Source-Only Expression Frontends | Source Only | `expr` | 7 | `datastage`, `m_query`, `atl`, `informatica`, `ssis`, `dax`, `abap` |

## Benchmarks

`just bench` builds release binaries (`--release --opt 3 --lto thin`) and runs `benchmarks/bench_sqlglot.py` against `sqlglot` `30.41.0` and `mypyc`-compiled `sqlglot[c]` `30.41.0` on identical query sets on an AMD Ryzen 7 9800X3D Linux machine (`bloodglot` CLI runs `batch --ipc` over Polars Arrow IPC streams).

| Workload | Operations | `bloodglot` C-ABI (ms) | `bloodglot` CLI `--ipc` (ms) | `sqlglot[c]` (ms) | `sqlglot` Python (ms) |
|---|---:|---:|---:|---:|---:|
| Cross-Dialect SQL Pairs | 2,962 | 29.99 | 19.12 | 126.06 | 398.35 |
| TPC-H Transpilation (`22 x 3`) | 66 | 2.87 | 3.43 | 17.97 | 49.60 |
| TPC-DS Transpilation (`98 x 3`) | 294 | 29.60 | 31.46 | 167.25 | 499.67 |
| TPC-H Schema-Bound Lineage (76 outputs) | 22 | 1.39 | 1.82 | 32.06 | 58.19 |
| AST Fingerprinting (TPC-H + TPC-DS) | 121 | 11.95 | 12.88 | 56.43 | 171.98 |

Startup latency, peak resident memory, binary and wheel sizes, and trade-offs (including when `sqlglot` is the better choice) are in [docs/benchmarks.md](docs/benchmarks.md).

## Coverage and Corpus

No SQL dialect is fully covered. [docs/coverage.md](docs/coverage.md) lists the compiled share of the corpus for each dialect and source alongside out-of-scope DDL counts, reason-code breakdowns, and known defects. `just coverage` measures those rates and rewrites `docs/coverage.md` so this README does not carry stale numbers. A SQL file counts only when all of its statements compile, and a compiled result is not always a correct one.

The `corpus/` directory holds 4,783 committed files from 20 open-source repositories pinned to 40-character commits in `corpus/corpus_sources.json` (excluding one 15.8 MB DataStage export generated in memory by `tests/test_corpus_extractors.py`), six extracted expression files, and nine clean-room fixtures:

- `corpus/sql/`: 2,616 `.sql` files and 11,197 `sqlglot` transpilation pairs in `sql/sqlglot/sql_pairs.jsonl`.
- `corpus/abap/`, `corpus/etl/`, and `corpus/powerbi/`: ABAP sources, DataStage `.dsx`, Informatica XML, SSIS `.dtsx`, Power Query M `.pq`, `.tmdl`, `.dax`, and `.bim` files.
- `corpus/extracted/*.jsonl`: expressions extracted from the ABAP, ATL, DataStage, Informatica, Power BI, and SSIS files.
- `corpus/cleanroom/`: first-party MIT fixtures for DataStage `<DSExport>` XML, SAP Data Services `.atl`, SAP BW XMI, and unported previews for BEx, Tableau, and SAS.
- `corpus/vectors/e3_truth_vectors.jsonl`: 278 executable test vectors with input rows and expected vendor output rows.
- `corpus/ATTRIBUTION.md`, `corpus/corpus_manifest.json`, and `corpus/rejected_sources.json`: license attribution, SHA-256 checksums (`just corpus-verify`), and repositories excluded during license checks.

Differential tests in `tests/` (`just pytest` and `just pytest-spark`) check emitted SQL against `sqlglot[c]` `30.41` syntax and scope parsers, live DuckDB execution, local PySpark 4.3 execution, Python vendor reference evaluators for the seven expression languages, and recorded Databricks SQL 2026.49 and Snowflake 10.44 snapshots.

## Documentation

| Guide | Contents |
|---|---|
| [Getting Started](docs/getting-started.md) | Toolchain setup, build targets, language tiers, and CLI examples for SQL, legacy expressions, lineage, fingerprints, and batch streams |
| [CLI and Language Reference](docs/cli-and-language-reference.md) | Subcommands, flags, JSON request and response fields, status and `ReasonCode` values, limits, and lowering rules |
| [C, WebAssembly, and Python](docs/cabi-wasm-and-python.md) | Embedding `libbloodglot.so`, `bloodglot.h`, and `bloodglot.wasm` from C11, Node.js, browsers, Python `ctypes`, Polars, and DuckDB |
| [Benchmarks](docs/benchmarks.md) | Latency, lineage, fingerprinting, cold start, peak RSS, binary sizes, and scope comparison with `sqlglot` and `sqlglot[c]` |
| [Coverage](docs/coverage.md) | Measured corpus compilation rates across SQL files, statements, `sqlglot` pairs, TPC queries, and legacy expressions |
| [Architecture](docs/architecture.md) | Workspace packages, Blood capability boundaries, arena IR design, limits, and test harness layout |
| [Agent Skill](skills/bloodglot/SKILL.md) | Ordered multi-pass workflow guide for coding agents migrating SQL, expressions, and column lineage |
| [Contributing](CONTRIBUTING.md) | Verification gate, licensing rules, branch workflow, and commit conventions |

## License

`bloodglot` is released under the MIT License (`LICENSE`). Third-party corpus attributions are listed in `corpus/ATTRIBUTION.md`.
