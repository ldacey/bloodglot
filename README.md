# bloodglot

`bloodglot` translates SQL queries and legacy ETL or BI formulas (DataStage, Power Query M, SAP Data Services, Informatica, SSIS, Power BI DAX, and SAP ABAP) into SQL for Databricks, DuckDB, Spark, Snowflake, PostgreSQL, Trino, and BigQuery. It also extracts base-table and column lineage and computes structural query fingerprints for deduplicating queries across formatting and comment changes.

When a query uses an ambiguous operator or an unmapped vendor function whose behavior could differ on the target database, `bloodglot` stops and returns a reason code instead of guessing.

## Install

Download a prebuilt archive from [GitHub Releases](https://github.com/ldacey/bloodglot/releases) and extract `bloodglot` onto `PATH` (no Blood or Python toolchain required):

| Platform | Archive | CLI install command |
|---|---|---|
| Linux x86_64 | `bloodglot-linux-x86_64.tar.gz` | `curl -fsSL https://github.com/ldacey/bloodglot/releases/latest/download/bloodglot-linux-x86_64.tar.gz \| tar -xz -C ~/.local/bin bloodglot` |
| Linux arm64 | `bloodglot-linux-arm64.tar.gz` | `curl -fsSL https://github.com/ldacey/bloodglot/releases/latest/download/bloodglot-linux-arm64.tar.gz \| tar -xz -C ~/.local/bin bloodglot` |
| macOS Apple Silicon | `bloodglot-macos-arm64.tar.gz` | `curl -fsSL https://github.com/ldacey/bloodglot/releases/latest/download/bloodglot-macos-arm64.tar.gz \| tar -xz -C ~/.local/bin bloodglot` |

Make sure `~/.local/bin` exists and is on `PATH` (`mkdir -p ~/.local/bin && export PATH="$HOME/.local/bin:$PATH"`), or [build from source](#build-from-source) with `just install`.

## CLI Usage

### Transpile SQL

Pass `--from` and `--to` to translate SQL between dialects. When an operator such as T-SQL `/` depends on column types (truncating on integers and keeping decimals on floats or `DECIMAL`), `--column-types` supplies the column types so `bloodglot` emits the matching target operator:

```sh
SQL="SELECT TOP 10 [o].[order_id], ISNULL([o].[discount], 0) AS discount, [o].[amount] / [o].[qty] AS unit_price FROM [dbo].[orders] AS [o] ORDER BY [o].[order_id] DESC"
TYPES='{"o.amount":"INT","o.qty":"INT"}'

bloodglot transpile --from tsql --to databricks --column-types "$TYPES" "$SQL"
bloodglot transpile --from tsql --to duckdb     --column-types "$TYPES" "$SQL"
bloodglot transpile --from tsql --to snowflake  --column-types "$TYPES" "$SQL"
```

```sql
-- databricks
SELECT `o`.`order_id`, COALESCE(`o`.`discount`, 0) AS discount, `o`.`amount` DIV `o`.`qty` AS unit_price FROM `dbo`.`orders` AS `o` ORDER BY `o`.`order_id` DESC LIMIT 10

-- duckdb
SELECT "o"."order_id", COALESCE("o"."discount", 0) AS discount, "o"."amount" // "o"."qty" AS unit_price FROM "dbo"."orders" AS "o" ORDER BY "o"."order_id" DESC LIMIT 10

-- snowflake
SELECT "o"."order_id", COALESCE("o"."discount", 0) AS discount, TRUNC("o"."amount" / "o"."qty") AS unit_price FROM "dbo"."orders" AS "o" ORDER BY "o"."order_id" DESC NULLS LAST LIMIT 10
```

### Translate Legacy ETL and BI Formulas

Pass `--expr` to translate scalar formulas from DataStage, Power Query M, SAP Data Services ATL, Informatica PowerCenter, SSIS, Power BI DAX, or SAP ABAP:

```sh
bloodglot transpile --from datastage   --to databricks --expr "Trim(in_link.CustomerName)"
bloodglot transpile --from m_query     --to duckdb     --expr "let total = [Price] * [Qty] in Number.Round(total, 2)"
bloodglot transpile --from informatica --to snowflake  --expr "DECODE(STATUS, 'A', 'ACTIVE', 'OTHER')"
```

```sql
-- datastage -> databricks
REGEXP_REPLACE(TRIM(BOTH ' \t' FROM in_link.CustomerName), '[ \\t]+', ' ')

-- m_query -> duckdb
round_even(Price * Qty, 2)

-- informatica -> snowflake
CASE WHEN STATUS IS NOT DISTINCT FROM 'A' THEN 'ACTIVE' ELSE 'OTHER' END
```

### Extract Table and Column Lineage

`bloodglot lineage` outputs a JSON report listing physical base tables (excluding CTEs and subquery aliases), columns read in `WHERE`, `JOIN`, and `GROUP BY` clauses, and output column provenance. Passing `--schemas` resolves unqualified columns across joins and expands `SELECT *`:

```sh
bloodglot lineage --from duckdb --to duckdb \
  --schemas '{"raw.orders":["order_id","customer_id","amount"],"raw.customers":["customer_id","region"]}' \
  "SELECT o.order_id, region, c.* FROM raw.orders AS o JOIN raw.customers AS c ON o.customer_id = c.customer_id"
```

### Fingerprint Queries, Read Files, and Scan Directories

Pass `-f` / `--file` to `transpile`, `lineage`, or `fingerprint` to compile a `.sql`, `.pq`, `.m`, `.dax`, or `.abap` file directly from disk, or pass file and directory paths (`--dir`) to `bloodglot batch` alongside newline-delimited JSON or Apache Arrow IPC streams (`--ipc`):

```sh
bloodglot transpile --from tsql --to databricks -f queries/orders.sql
bloodglot fingerprint --from duckdb "SELECT o.ORDER_ID, SUM(o.AMOUNT) FROM DBO.ORDERS AS o GROUP BY o.ORDER_ID"
bloodglot batch --to duckdb --dir queries/

printf '%s\n' \
  '{"id":"q1","source_lang":"tsql","target_dialect":"databricks","text":"SELECT TOP 5 [id], ISNULL([amt], 0) AS amt FROM [dbo].[sales]"}' \
  '{"id":"q2","mode":"expr","source_lang":"informatica","target_dialect":"duckdb","text":":LKP.LKP_TAX(REGION_ID)"}' \
  | bloodglot batch
```

## Polars and DuckDB

For batch translation and lineage audits in Python, stream a Polars `DataFrame` straight through `bloodglot batch --ipc` using Arrow IPC in memory (no temporary files and no `pyarrow` dependency required):

```python
import io
import subprocess

import polars


def compile_queries(requests_dataframe: polars.DataFrame, target_dialect: str = "duckdb") -> polars.DataFrame:
    """Compiles a Polars DataFrame of SQL queries or ETL expressions via bloodglot batch --ipc.

    Args:
        requests_dataframe: DataFrame with text (or expression) and optional id, source_lang, mode, schemas, or column_types columns.
        target_dialect: Target SQL dialect (databricks, duckdb, spark, snowflake, postgres, trino, or bigquery).
    """
    buffer = io.BytesIO()
    requests_dataframe.write_ipc_stream(buffer, compat_level=polars.CompatLevel.oldest())

    completed = subprocess.run(
        ["bloodglot", "batch", "--ipc", "--to", target_dialect, "--table", "outcomes"],
        input=buffer.getvalue(),
        capture_output=True,
        check=True,
    )

    return polars.read_ipc_stream(completed.stdout)
```

See [docs/polars-and-duckdb.md](docs/polars-and-duckdb.md) for schema-bound column lineage (`--table outputs`), lookup stage joins (`--table stages`), DuckDB SQL queries, and piping Power BI formulas directly from `bloodpbi`.

## Supported Languages

`bloodglot` reads 25 languages grouped into three tiers. By default, SQL emission targets the 7 verified dialects (`databricks`, `duckdb`, `spark`, `snowflake`, `postgres`, `trino`, `bigquery`), while targeting one of the 11 source-only SQL dialects returns `unsupported_dialect` (preserving parsed source lineage and fingerprints) unless `--allow-unverified-target` is passed. Run `bloodglot languages` or see [docs/cli-and-language-reference.md](docs/cli-and-language-reference.md#language-catalog) for accepted aliases.

| Tier | Direction | Modes | Count | Languages |
|---|---|---|---:|---|
| SQL Targets and Sources | Source + Target | `stmt`, `expr` | 7 | `databricks`, `duckdb`, `spark`, `snowflake`, `postgres`, `trino`, `bigquery` |
| Source-Only SQL Dialects | Source Only | `stmt`, `expr` | 11 | `tsql`, `oracle`, `teradata`, `sapopensql`, `redshift`, `db2`, `mysql`, `hive`, `clickhouse`, `sqlite`, `netezza` |
| Source-Only Expression Frontends | Source Only | `expr` (`stmt` for `m_query`, `abap`) | 7 | `datastage`, `m_query`, `atl`, `informatica`, `ssis`, `dax`, `abap` |

## Benchmarks vs `sqlglot`

Measured against pure-Python `sqlglot` (`30.41.0`) and `mypyc`-compiled `sqlglot[c]` (`30.41.0`) on identical query sets on an AMD Ryzen 7 9800X3D Linux machine (`just bench`). `bloodglot` has one compiler core, measured both in-process via `libbloodglot.so` and in batch mode via `bloodglot batch --ipc` (median milliseconds, lower is better):

| Workload | Queries | `bloodglot` (C library) | `bloodglot` (CLI batch) | `sqlglot[c]` | `sqlglot` (Python) |
|---|---:|---:|---:|---:|---:|
| Cross-Dialect SQL Pairs | 5,916 | 56.00 ms | 38.36 ms | 247.06 ms | 953.42 ms |
| TPC-H Transpilation (`22 x 3`) | 66 | 3.08 ms | 3.51 ms | 18.68 ms | 52.86 ms |
| TPC-DS Transpilation (`98 x 3`) | 294 | 32.44 ms | 32.36 ms | 164.12 ms | 505.00 ms |
| TPC-H Column Lineage (76 outputs) | 22 | 1.40 ms | 1.88 ms | 33.23 ms | 60.44 ms |
| AST Fingerprinting (TPC-H + TPC-DS) | 121 | 13.07 ms | 13.56 ms | 57.54 ms | 176.82 ms |

Cold-start latency, memory usage, binary sizes, and trade-offs (including when `sqlglot` is the better choice) are in [docs/benchmarks.md](docs/benchmarks.md).

## Coverage and Test Corpus

No SQL dialect is completely covered. [docs/coverage.md](docs/coverage.md) reports the compiled share of the test corpus for each dialect and ETL language alongside out-of-scope DDL counts, error reason codes, and known defects (`just coverage` regenerates the page automatically and `just check` verifies it stays current).

The `corpus/` directory holds 6,417 committed files from 49 open-source repositories pinned in `corpus/corpus_sources.json`, six extracted ETL/BI expression sets, nine clean-room fixtures, and 278 executable test vectors (`corpus/ATTRIBUTION.md` records every license). Differential tests in `tests/` check emitted SQL against `sqlglot[c]`, live DuckDB queries, PySpark 4.3 (`just pytest-spark`), Python reference evaluators for the seven expression languages, and recorded Databricks SQL, Snowflake, PostgreSQL 17, Trino, and ZetaSQL BigQuery engine snapshots.

## Build from Source

Building from source requires [Blood](https://github.com/anomalyco/blood/releases) (`v0.0.26`), Clang 16 or newer, and `just` (plus `uv` and Node.js with `npm` to run the external test suites and benchmarks):

```sh
curl -fsSL https://raw.githubusercontent.com/anomalyco/blood/HEAD/tools/install/install.sh | sh
export PATH="$HOME/.blood/bin:$PATH"

just install
just check
```

`just install` builds release targets and copies `bloodglot` into `~/.local/bin` (override with `PREFIX=/custom/dir just install`). Each release archive and `just release` build also produces `libbloodglot.so` (or `.dylib`), `bloodglot.h`, and `bloodglot.wasm` for embedding in C, Rust, Node.js, or browsers (see [docs/cabi-wasm-and-python.md](docs/cabi-wasm-and-python.md)).

## Documentation

| Guide | Contents |
|---|---|
| [Getting Started](docs/getting-started.md) | Install options, language tiers, and runnable CLI walkthroughs for SQL, ETL formulas, lineage, fingerprints, and batch streams |
| [Polars and DuckDB](docs/polars-and-duckdb.md) | Bulk query translation, schema-bound column lineage, lookup-stage joins, and Power BI formula pipelines in Python, Polars, and DuckDB |
| [CLI and Language Reference](docs/cli-and-language-reference.md) | Subcommands, flags, JSON and Arrow IPC schemas, status and `ReasonCode` values, limits, and cross-dialect translation rules |
| [Benchmarks vs `sqlglot`](docs/benchmarks.md) | Throughput, lineage, fingerprinting, cold start, memory usage, binary sizes, and scope comparison with `sqlglot` and `sqlglot[c]` |
| [Corpus Coverage](docs/coverage.md) | Measured compilation rates across SQL files, statements, `sqlglot` pairs, TPC-H / TPC-DS queries, and ETL/BI formulas |
| [C, WebAssembly, and Python FFI](docs/cabi-wasm-and-python.md) | Embedding `libbloodglot`, `bloodglot.h`, and `bloodglot.wasm` from C11, Node.js, browsers, and `ctypes` |
| [Architecture](docs/architecture.md) | Internal package layout, Blood capability boundaries, arena IR design, and differential test layout |
| [Agent Skill](skills/bloodglot/SKILL.md) | Ordered multi-pass workflow guide for coding agents migrating SQL, ETL formulas, and column lineage |
| [Contributing](CONTRIBUTING.md) | Test gate, licensing rules, branch workflow, and commit conventions |

## License

`bloodglot` is released under the MIT License (`LICENSE`). Third-party corpus attributions are listed in `corpus/ATTRIBUTION.md`.
