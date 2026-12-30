---
name: bloodglot
description: >-
  Transpile SQL across dialects and compile legacy ETL or BI expressions (DataStage, Power Query M,
  SAP Data Services ATL, Informatica PowerCenter, SSIS, Power BI DAX, SAP ABAP) to Databricks,
  DuckDB, Spark, Snowflake, PostgreSQL, Trino, and BigQuery, extract physical tables and
  schema-bound column lineage, and compute structural AST fingerprints using bloodglot. Use whenever
  migrating, auditing, or fingerprinting SQL or legacy ETL/BI expressions.
---

# bloodglot Workflow Guide

`bloodglot` fails closed whenever target semantics cannot be matched, returning a structured `reason_code` while still preserving parsed table/column lineage and AST fingerprints. Follow the multi-pass order below instead of spawning per-query subprocesses or hand-patching SQL on the first error.

## 1. Pick the Right Surface First

Check `command -v bloodglot` first (or `./build/bloodglot` inside a `bloodglot` checkout, building with `just release` before large batches).

| Task | Fastest Path | Avoid |
|---|---|---|
| Compile or extract lineage for **more than 5 inputs** or a source folder | One `bloodglot batch --dir <folder>` (or `bloodglot batch` JSONL / `bloodglot batch --ipc` Arrow IPC stream), or `libbloodglot.so` via `ctypes` | Spawning `bloodglot transpile` or `bloodglot lineage` inside a shell or Python loop |
| Compile expressions from a Power BI artifact | `bloodpbi expressions model.pbix \| bloodglot batch --to <target>` or `bloodglot batch --ipc --to <target> --table outcomes < catalog/expressions.ipc` | Renaming columns or writing one file per expression (`batch --ipc` accepts `text` or `expression` directly) |
| Translate one SQL query, source file, or scalar expression | `bloodglot transpile [--from <src>] --to <dst> [--column-types '<json>'] [--expr] (-f <file> \| "<text>")` | Forgetting `--expr` (`"mode": "expr"`) on scalar formulas (`m_query` and `abap` also support `"stmt"` mode, and `-f` infers `.sql`, `.pq`, `.m`, `.dax`, and `.abap` automatically) |
| Extract base tables, filter columns, and output lineage | `bloodglot lineage --from <src> [--to <dst>] [--schemas '<json>'] "<sql>"` (or `batch` in bulk) | Regex-scraping SQL for table names, which confuses CTEs, derived aliases, write targets, and `read_parquet` table functions with base tables |
| Deduplicate queries across formatting and comments | `bloodglot fingerprint --from <src> "<sql>"` (or `fingerprint_sha256` / `fingerprint_blake3` in `batch`) | Hashing raw SQL text |

Default supported `--to` targets are `databricks`, `duckdb`, `spark`, `snowflake`, `postgres`, `trino`, and `bigquery` (run `bloodglot languages` for all 25 language names and aliases).

## 2. Run Migrations and Audits in Four Passes

### Pass 1: Stream Everything Through `batch`

Send all SQL scripts (`"mode": "stmt"`) and scalar ETL/BI expressions (`"mode": "expr"`) through a single `bloodglot batch` process. Put any credential parameter names in `"secret_params"` (never put secret values in requests) so emitted SQL renders `SECRET('<name>')` placeholders:

```sh
printf '%s\n' \
  '{"id":"q1","source_lang":"tsql","target_dialect":"databricks","text":"SELECT TOP 5 [id], [amt] / [qty] AS unit_price FROM [dbo].[sales]"}' \
  '{"id":"q2","mode":"expr","source_lang":"datastage","target_dialect":"snowflake","text":"Trim(in_link.Code) : #API_KEY#","secret_params":["API_KEY"]}' \
  '{"id":"q3","mode":"expr","source_lang":"informatica","target_dialect":"duckdb","text":":LKP.LKP_TAX(REGION_ID)"}' \
  | bloodglot batch
```

Group responses by `(status, reason_code)` before modifying any query.

### Pass 2: Supply `column_types` and `schemas` from Metadata

1. **Resolve `operator_ambiguous` automatically**: When a row returns `"status": "failed_closed"` with `"reason_code": "operator_ambiguous"` (for example untyped T-SQL `+`, `/`, or `AVG`, cross-dialect float/integer casts, SSIS `+` or `/`, or ABAP `CONVERSION_EXIT_ALPHA_INPUT` needing `RESULT` width), read `physical_tables` and `used_columns` already present on that failed response. Look up the column types in the source catalog (`INFORMATION_SCHEMA.COLUMNS`, DDL, or `bloodpbi` `columns.parquet`), populate `"column_types"` using the exact qualifier spelling listed in `used_columns` (for example `{"amt": "INT", "qty": "INT"}` for unqualified `[amt] / [qty]`, `{"s.amt": "INT", "s.qty": "INT"}` for aliased `[s].[amt] / [s].[qty]`, or `{"RESULT": "CHAR(10)"}`), and re-run only those rows. Unqualified keys in `column_types` bind only to physical base tables, never to CTE or subquery aliases.
2. **Resolve `ambiguous`, `partial`, and `star` lineage**: Supply `"schemas"` (`{"dbo.sales": ["id", "amt", "qty"]}` matching source-dialect quoting and case folding) to disambiguate unqualified columns into `"kind": "exact"`, expand `SELECT *` in source-dialect column order, and flag nonexistent references as `"kind": "missing"` (listed in `outputs[].missing`). `schemas` refines `outputs` only and never alters emitted `sql` or fingerprints. In multi-statement DDL pipelines, use `statement.target` and `[o["name"] for o in statement["outputs"]]` from an earlier `CREATE VIEW` or `CREATE TABLE` as a `"schemas"` entry for downstream queries.

### Pass 3: Assemble `"needs_stage"` Lookups and Filtered Measures

Expressions that depend on external relations or filter contexts (Informatica `:LKP`, DataStage lookups, SAP BODS `lookup_ext`, DAX `RELATED` and `CALCULATE`, ABAP `SELECT SINGLE`) return `"status": "needs_stage"` and `"reason_code": "needs_lookup"`:

- `sql` contains `__stage_0()`, `__stage_1()` placeholders in the lowered scalar expression.
- `physical_tables` already includes normalized lookup relation names.
- `stages[]` provides `stage_id`, `kind` (`lookup_join`, `bods_lookup_ext`, `filtered_measure`, `ordered_state`), `relation`, lowered `key_sql`, `return_sql`, and `default_sql`.

Build the enclosing SQL query by adding one `LEFT JOIN <relation>` per `lookup_join` or `bods_lookup_ext` stage (wrapping the projected lookup column in `COALESCE(..., <default_sql>)` when `default_sql` is non-empty) and substituting that expression for `__stage_<stage_id>()`, or by turning `filtered_measure` (`CALCULATE`) stages into conditional aggregates filtered by `key_sql`.

### Pass 4: Harvest Partial Scripts, Lineage, and Collation Warnings

- **Multi-statement SQL scripts (`SET`, `GO`, `EXEC`, `MERGE`, `DECLARE`)**: Top-level `sql` is `""` whenever any statement in a script fails closed. Always check `statements[]` on `failed_closed` script responses: `bloodglot` recovers at top-level `;` and `GO` boundaries, propagates sequential `CatalogEnv` schemas across `CREATE TABLE`, `CREATE VIEW`, `ALTER TABLE`, and `DROP TABLE` / `DROP VIEW` statements, and populates per-statement `"status"`, target `statement.sql`, 1-based `line` and `col` span, `fingerprint_sha256`, and lineage across every supported `SELECT`, `CREATE VIEW`, `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `DROP VIEW`, `TRUNCATE TABLE`, `INSERT`, `UPDATE`, `DELETE`, or pure SQL `CREATE FUNCTION` inside the script.
- **Lineage on uncompilable queries**: Whenever source parsing succeeds, `failed_closed` responses still populate `physical_tables`, `used_columns`, `row_columns`, `row_tables`, `table_functions` (with file URIs in `locations` for `read_parquet` / `OPENROWSET`), `outputs`, and `fingerprint_sha256`.
- **Collation and trailing spaces**: Lowering case-insensitive T-SQL or MySQL text comparisons to case-sensitive targets (`duckdb`, `databricks`, `spark`, `snowflake`, `postgres`, `trino`, `bigquery`) returns `"status": "compiled"` with a `"severity": "warning"` entry in `diagnostics[]`. Pass `--strict-collation` (`"strict_collation": true`) to fail closed instead, and pass `--rtrim` (`"rtrim_comparisons": true`) when migrating `PAD SPACE` trailing-space comparison semantics.
- **Tier 2 target opt-in**: Targeting one of the 11 source-only SQL dialects fails closed with `unsupported_dialect` by default, so pass `--allow-unverified-target` (`"allow_unverified_target": true`) only when unverified SQL emission to a Tier 2 dialect is explicitly wanted.

## 3. Columnar Audits with `batch --ipc`

When auditing hundreds or thousands of queries or Power BI expressions in Python, skip JSON parsing and evaluate Arrow IPC tables directly into Polars and DuckDB (`outcomes`, `outputs`, `statements`, `stages`, or `diagnostics`, all keyed by `id`). Input Arrow IPC streams accept `text` or `expression` plus optional `id`, `source_lang`, `mode`, `target_dialect`, `column_types` (`column_types_json`), `schemas` (`schemas_json`), `params` (`params_json`), and `secret_params` (`secret_params_json`) UTF-8 JSON columns, reusing parsed `schemas` and `column_types` across consecutive rows that share the same JSON string:

```python
import subprocess

import duckdb
import polars


def audit_ipc_batch(ipc_request_bytes: bytes, target_dialect: str) -> polars.DataFrame:
    """Evaluates an Arrow IPC expression stream and joins outcomes with lookup stages.

    Args:
        ipc_request_bytes: Arrow IPC stream with text or expression and optional metadata columns.
        target_dialect: Verified target SQL dialect (databricks, duckdb, spark, snowflake, postgres, trino, or bigquery).
    """
    outcomes_bytes = subprocess.run(
        ["bloodglot", "batch", "--ipc", "--to", target_dialect, "--table", "outcomes"],
        input=ipc_request_bytes,
        capture_output=True,
        check=True,
    ).stdout
    stages_bytes = subprocess.run(
        ["bloodglot", "batch", "--ipc", "--to", target_dialect, "--table", "stages"],
        input=ipc_request_bytes,
        capture_output=True,
        check=True,
    ).stdout

    outcomes_dataframe = polars.read_ipc_stream(outcomes_bytes)
    stages_dataframe = polars.read_ipc_stream(stages_bytes)

    with duckdb.connect() as connection:
        return connection.sql(
            """
            SELECT
                outcomes_dataframe.id,
                outcomes_dataframe.status,
                outcomes_dataframe.reason_code,
                outcomes_dataframe.sql,
                stages_dataframe.kind AS stage_kind,
                stages_dataframe.relation,
                stages_dataframe.key_sql
            FROM outcomes_dataframe
            LEFT JOIN stages_dataframe USING (id)
            ORDER BY outcomes_dataframe.id, stages_dataframe.stage_id
            """
        ).pl()
```
