# Polars and DuckDB

`bloodglot batch --ipc` reads and writes Apache Arrow IPC streams over standard input and standard output, so Python pipelines can translate thousands of SQL queries or legacy ETL/BI formulas, trace column lineage, and inspect diagnostics directly in Polars and DuckDB without writing temporary files or `ctypes` wrappers.

Polars includes native Rust Arrow IPC support (`DataFrame.write_ipc_stream` and `polars.read_ipc_stream`), so Polars-only pipelines need zero `pyarrow` dependency. Install `pyarrow` only when using DuckDB's Python `.pl()` or `connection.register()` bridge.

## Arrow IPC Input and Output Tables

Every Arrow IPC request stream passed to `bloodglot batch --ipc` requires a `text` (or `expression`) column and accepts these optional columns:

| Input Column | Default | Purpose |
|---|---|---|
| `id` | Row index (`"0"`, `"1"`, ...) | Correlation key echoed across all five output tables |
| `source_lang` | `"duckdb"` | Source SQL dialect or ETL/BI language (`tsql`, `oracle`, `snowflake`, `datastage`, `m_query`, `atl`, `informatica`, `ssis`, `dax`, `abap`, and others) |
| `mode` | `"stmt"` | `"stmt"` for SQL queries/scripts, or `"expr"` for scalar formulas |
| `target_dialect` | `--to <dialect>` (`"duckdb"`) | Per-row target SQL dialect (`databricks`, `duckdb`, `spark`, `snowflake`, `postgres`, `trino`, or `bigquery`) |
| `column_types` (or `column_types_json`) | `"{}"` | JSON object mapping column names to SQL types (for example `'{"o.amount":"INT","o.qty":"INT"}'`) |
| `schemas` (or `schemas_json`) | `"{}"` | JSON object mapping table names to ordered column arrays for column lineage and `SELECT *` expansion |
| `params` (or `params_json`) | `"[]"` | JSON array of public job parameter names |
| `secret_params` (or `secret_params_json`) | `"[]"` | JSON array of secret parameter names emitted as `SECRET('<name>')` placeholders |

Pass `--table <name>` to select one of five flat Arrow IPC output tables keyed by `id`:

| `--table` | Grain | Columns |
|---|---|---|
| `outcomes` (default) | One row per input request | `id`, `status`, `reason_code`, `sql`, `fingerprint_sha256`, `fingerprint_blake3`, `physical_tables_json`, `used_columns_json`, `row_columns_json`, `row_tables_json`, `statement_count`, `stage_count`, `diagnostic_count` |
| `outputs` | One row per projected output column | `id`, `output_index`, `name`, `kind`, `inputs_json`, `unresolved_json`, `missing_json`, `excluded_json` |
| `statements` | One row per SQL statement in a script | `id`, `statement_index`, `kind`, `target`, `status`, `reason_code`, `span_start`, `span_end`, `line`, `col`, `sql`, `fingerprint_sha256`, `physical_tables_json`, `used_columns_json`, `row_columns_json` |
| `stages` | One row per lookup or filtered-measure stage | `id`, `stage_id`, `kind`, `relation`, `key_sql`, `default_sql`, `return_sql`, `span_start`, `span_end` |
| `diagnostics` | One row per error or warning | `id`, `diagnostic_index`, `code`, `severity`, `span_start`, `span_end`, `line`, `col`, `message` |

## 1. Bulk SQL and ETL Formula Translation in Polars

Pass `compat_level=polars.CompatLevel.oldest()` to `write_ipc_stream` so Polars writes standard Arrow `LargeUtf8` string arrays:

```python
import io
import subprocess

import polars


def eval_bloodglot_ipc(
    requests_dataframe: polars.DataFrame,
    target_dialect: str = "databricks",
    table_name: str = "outcomes",
) -> polars.DataFrame:
    """Evaluates a Polars DataFrame through bloodglot batch --ipc and returns the selected output table.

    Args:
        requests_dataframe: Input DataFrame containing text or expression and optional metadata columns.
        target_dialect: Default target SQL dialect (databricks, duckdb, spark, snowflake, postgres, trino, or bigquery).
        table_name: Output Arrow IPC table (outcomes, outputs, statements, stages, or diagnostics).
    """
    stream_buffer = io.BytesIO()
    requests_dataframe.write_ipc_stream(
        stream_buffer,
        compat_level=polars.CompatLevel.oldest(),
    )

    completed = subprocess.run(
        ["bloodglot", "batch", "--ipc", "--to", target_dialect, "--table", table_name],
        input=stream_buffer.getvalue(),
        capture_output=True,
        check=True,
    )

    return polars.read_ipc_stream(completed.stdout)
```

Translate mixed T-SQL queries, DataStage formulas, and Informatica lookups in one call:

```python
import polars

batch_dataframe = polars.DataFrame(
    {
        "id": ["orders_top10", "ds_customer_trim", "infa_tax_lookup"],
        "source_lang": ["tsql", "datastage", "informatica"],
        "mode": ["stmt", "expr", "expr"],
        "target_dialect": ["databricks", "snowflake", "duckdb"],
        "text": [
            "SELECT TOP 10 [o].[id], [o].[amt] / [o].[qty] AS unit_price FROM [dbo].[orders] AS [o]",
            "Trim(in_link.CustomerCode) : '-' : #API_TOKEN#",
            "IIF(ISNULL(:LKP.LKP_TAX(REGION_ID)), 0, :LKP.LKP_TAX(REGION_ID))",
        ],
        "column_types": ['{"o.amt":"INT","o.qty":"INT"}', "", ""],
        "secret_params": ["", '["API_TOKEN"]', ""],
    }
)

outcomes_dataframe = eval_bloodglot_ipc(batch_dataframe)
```

## 2. Schema-Bound Column Lineage (`--table outputs`)

Supply table schemas in the `schemas` column to disambiguate unqualified columns across joins and expand `SELECT *` into individual base-table columns. Consecutive rows sharing the same `schemas` JSON string reuse the parsed schema definition automatically:

```python
import json

import polars

warehouse_schemas = json.dumps(
    {
        "raw.orders": ["order_id", "customer_id", "amount", "status"],
        "raw.customers": ["customer_id", "customer_name", "region"],
    },
    separators=(",", ":"),
)

queries_dataframe = polars.DataFrame(
    {
        "id": ["regional_revenue", "active_customer_export"],
        "source_lang": ["duckdb", "duckdb"],
        "text": [
            "SELECT region, SUM(o.amount) AS revenue FROM raw.orders AS o JOIN raw.customers AS c ON o.customer_id = c.customer_id GROUP BY region",
            "SELECT o.order_id, c.* FROM raw.orders AS o JOIN raw.customers AS c ON o.customer_id = c.customer_id WHERE o.status = 'OPEN'",
        ],
        "schemas": [warehouse_schemas, warehouse_schemas],
    }
)

lineage_dataframe = eval_bloodglot_ipc(
    queries_dataframe,
    target_dialect="duckdb",
    table_name="outputs",
)
```

Each row in `lineage_dataframe` reports `(id, output_index, name, kind, inputs_json, unresolved_json, missing_json, excluded_json)`, where `kind` is `"exact"` or `"derived"` when proven against the schema, `"missing"` if a referenced column does not exist on any table in scope, or `"ambiguous"` / `"star"` when schemas were omitted.

## 3. Joining Outcomes, Lookup Stages, and Diagnostics in DuckDB

When translating ETL or BI formulas that reference external lookup tables (Informatica `:LKP`, SAP Data Services `lookup_ext`, DAX `RELATED` and `CALCULATE`, or ABAP `SELECT SINGLE`), `outcomes` returns `status = 'needs_stage'` with `__stage_0()` placeholders in `sql`, while `--table stages` returns the structured join keys and lookup table names:

```python
import duckdb
import polars


def summarize_migration_in_duckdb(requests_dataframe: polars.DataFrame) -> polars.DataFrame:
    """Joins bloodglot outcomes, lookup stages, and diagnostics in DuckDB and returns Polars.

    Args:
        requests_dataframe: Polars DataFrame of SQL queries and ETL expressions.
    """
    outcomes_dataframe = eval_bloodglot_ipc(requests_dataframe, table_name="outcomes")
    stages_dataframe = eval_bloodglot_ipc(requests_dataframe, table_name="stages")
    diagnostics_dataframe = eval_bloodglot_ipc(requests_dataframe, table_name="diagnostics")

    with duckdb.connect() as connection:
        return connection.sql(
            """
            SELECT
                outcomes_dataframe.id,
                outcomes_dataframe.status,
                outcomes_dataframe.reason_code,
                outcomes_dataframe.sql,
                stages_dataframe.kind AS stage_kind,
                stages_dataframe.relation AS lookup_table,
                stages_dataframe.key_sql AS lookup_predicate,
                diagnostics_dataframe.message AS diagnostic_message
            FROM outcomes_dataframe
            LEFT JOIN stages_dataframe USING (id)
            LEFT JOIN diagnostics_dataframe USING (id)
            ORDER BY outcomes_dataframe.id, stages_dataframe.stage_id, diagnostics_dataframe.diagnostic_index
            """
        ).pl()
```

## 4. Translating Power BI Formulas Extracted by `bloodpbi`

The `expressions` catalog table exported by `bloodpbi` already contains `id`, `source_lang` (`dax`, `m_query`, or `tsql`), `mode` (`expr` or `stmt`), and `expression`, so it pipes directly into `bloodglot batch --ipc` with zero column renaming:

```sh
bloodpbi export-catalog --out-dir catalog/ --format ipc Sales.pbix
bloodglot batch --ipc --to databricks --table outcomes < catalog/expressions.ipc > outcomes.ipc
```

In Python, join `catalog/expressions.ipc` with `outcomes.ipc` in Polars to inspect every Power BI measure, calculated column, Power Query partition, and native SQL query alongside its compiled target SQL or `reason_code`:

```python
from pathlib import Path

import polars


def join_powerbi_expressions_with_outcomes(
    expressions_ipc_path: Path,
    outcomes_ipc_path: Path,
) -> polars.DataFrame:
    """Joins bloodpbi expressions.ipc with bloodglot outcomes.ipc on expression id.

    Args:
        expressions_ipc_path: Path to expressions.ipc written by bloodpbi export-catalog.
        outcomes_ipc_path: Path to outcomes.ipc written by bloodglot batch --ipc.
    """
    expressions_dataframe = polars.read_ipc_stream(expressions_ipc_path)
    outcomes_dataframe = polars.read_ipc_stream(outcomes_ipc_path)

    return expressions_dataframe.join(
        outcomes_dataframe.select("id", "status", "reason_code", "sql", "physical_tables_json"),
        on="id",
        how="left",
    )
```

## In-Process C11 and WebAssembly Embedding (Optional)

For low-latency single-query loops in C11, Node.js, browsers (`bloodglot.wasm`), or in-process Python `ctypes` (`libbloodglot.so`), see [C, WebAssembly, and Python FFI](cabi-wasm-and-python.md).
