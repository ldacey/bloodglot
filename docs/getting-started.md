# Getting Started

This guide covers installing `bloodglot`, inspecting the 25 supported SQL and ETL/BI languages, and running the CLI for SQL transpilation, legacy expression translation, table and column lineage, query fingerprinting, file (`-f` / `--file`) and directory (`--dir`) scanning, and batch streams.

## Install

Download a prebuilt archive (`bloodglot-linux-x86_64.tar.gz`, `bloodglot-linux-arm64.tar.gz`, or `bloodglot-macos-arm64.tar.gz`) from [GitHub Releases](https://github.com/ldacey/bloodglot/releases) and extract `bloodglot` into `~/.local/bin`:

```sh
mkdir -p ~/.local/bin
curl -fsSL https://github.com/ldacey/bloodglot/releases/latest/download/bloodglot-linux-x86_64.tar.gz \
  | tar -xz -C ~/.local/bin bloodglot
export PATH="$HOME/.local/bin:$PATH"
```

To build from source instead, see [Building from Source](#building-from-source) at the end of this guide.

## Overview

SQL dialects and legacy ETL/BI expression languages differ on integer division, decimal scale, `NULL` propagation, string truncation, rounding tie-breaks, regular expression syntax, and default `NULL` sort order. `bloodglot` handles four tasks in one tool:

- **Cross-dialect translation without silent approximations:** SQL statements and legacy ETL or BI formulas translate into target SQL for Databricks, DuckDB, Spark, Snowflake, PostgreSQL, Trino, and BigQuery. When an operator or vendor function cannot be translated with matching behavior, `bloodglot` stops with `"status": "failed_closed"` and a `reason_code` instead of guessing.
- **Physical base-table extraction:** Separates real base tables read by a query (`physical_tables`) from CTE names, subquery aliases, write targets, and `FROM` table functions such as `read_parquet`.
- **Column lineage:** Traces projected output columns back to base-table columns across CTEs, joins, subqueries, and `UNION` branches. Passing `--schemas` disambiguates unqualified columns across joins, expands `SELECT *` in table order, and flags column names missing from the schema.
- **Query fingerprinting:** Computes a 64-character SHA-256 digest over the normalized query structure so equivalent queries produce the same hash regardless of comments, whitespace, or identifier casing.

## Languages

`bloodglot` groups its 25 supported languages into three tiers. Tier 1 SQL dialects act as both source languages and target dialects. Tier 2 SQL dialects and Tier 3 legacy expression frontends act as source readers.

| Tier | Role | Modes | Count | Languages |
|---|---|---|---|---|
| Tier 1 | SQL Targets and Sources | `stmt`, `expr` | 7 | `databricks`, `duckdb`, `spark`, `snowflake`, `postgres`, `trino`, `bigquery` |
| Tier 2 | Source-Only SQL Dialects | `stmt`, `expr` | 11 | `tsql`, `oracle`, `teradata`, `sapopensql`, `redshift`, `db2`, `mysql`, `hive`, `clickhouse`, `sqlite`, `netezza` |
| Tier 3 | Source-Only Expression Frontends | `expr` (`stmt` for `m_query`, `abap`) | 7 | `datastage`, `m_query`, `atl`, `informatica`, `ssis`, `dax`, `abap` |

Each Tier 1 target is tested against its engine or recorded warehouse snapshots alongside `sqlglot[c]`:

- `databricks`: tested against recorded Databricks SQL 2026.49 runs and `sqlglot[c]`.
- `duckdb`: tested against live DuckDB execution inside `just check`.
- `spark`: tested against local PySpark 4.3 (`just pytest-spark`) and `sqlglot[c]`.
- `snowflake`: tested against recorded Snowflake 10.44 runs and `sqlglot[c]`.
- `postgres`: tested against recorded PostgreSQL 17 runs (`just record-postgres`) and `sqlglot[c]`.
- `trino`: tested against recorded Trino runs (`just record-trino`) and `sqlglot[c]`.
- `bigquery`: tested against recorded ZetaSQL BigQuery runs (`just record-bigquery`) and `sqlglot[c]`.

By default, SQL emission across `transpile`, `lineage`, `batch`, and the C / WebAssembly entrypoints is restricted to the seven Tier 1 targets. Targeting one of the 11 Tier 2 SQL dialects returns `failed_closed` with `unsupported_dialect` while still preserving parsed source lineage and AST fingerprints. Callers that want best-effort SQL emission to a Tier 2 dialect can pass `--allow-unverified-target` on the CLI or `"allow_unverified_target": true` in JSON requests.

The seven Tier 3 expression frontends run in `expr` mode (`m_query` and `abap` also accept `stmt` mode for relational queries and whole-unit OpenSQL extraction) and cannot be used as target dialects. Each Tier 3 frontend is tested against a Python reference evaluator in `tests/`.

Inspect the catalog and accepted aliases from the CLI:

```sh
bloodglot languages
bloodglot languages --json
```

```text
Tier 1: Verified SQL Targets and Sources (source_and_target; modes: stmt, expr)
  databricks  aliases: databricks  [recorded Databricks SQL 2026.49 + sqlglot]
  duckdb  aliases: duckdb, ansi  [live DuckDB in gate]
  spark  aliases: spark, sparksql, spark2  [on-demand PySpark 4.3 + sqlglot]
  snowflake  aliases: snowflake  [recorded Snowflake 10.44 + sqlglot]
  postgres  aliases: postgres, postgresql  [recorded PostgreSQL 17 + sqlglot]
  trino  aliases: trino, presto  [recorded Trino + sqlglot]
  bigquery  aliases: bigquery, bq  [recorded ZetaSQL BigQuery + sqlglot]

Tier 2: Source-Only SQL Dialects (source_only; modes: stmt, expr)
  tsql  aliases: tsql, mssql, sqlserver
  oracle  aliases: oracle
  teradata  aliases: teradata
  sapopensql  aliases: sapopensql, sap, opensql
  redshift  aliases: redshift
  db2  aliases: db2
  mysql  aliases: mysql, mariadb
  hive  aliases: hive, impala
  clickhouse  aliases: clickhouse, ch
  sqlite  aliases: sqlite, sqlite3
  netezza  aliases: netezza, nzsql

Tier 3: Source-Only Legacy Expression Frontends (source_only; modes: expr)
  datastage  aliases: datastage, ds
  m_query  aliases: m_query, m, powerquery, power_query_m  [modes: expr, stmt]
  atl  aliases: atl, bods
  informatica  aliases: informatica, infa, powercenter
  ssis  aliases: ssis, dtsx
  dax  aliases: dax, powerbi_dax
  abap  aliases: abap, bw_abap, abap_routine  [modes: expr, stmt]
```

## Examples

### SQL Transpilation

Consider a T-SQL query that combines `TOP 10`, bracketed identifiers, `ISNULL`, `DATEADD`, integer division (`/`), a text equality predicate, and descending ordering. Because T-SQL `/` truncates on integers while promoting on floats or decimals, passing `--column-types` declares the base column types so `bloodglot` can lower `/` instead of stopping with `operator_ambiguous`.

```sh
TSQL="SELECT TOP 10 [o].[order_id], ISNULL([o].[discount], 0) AS discount, DATEADD(day, 7, [o].[order_date]) AS due_date, [o].[amount] / [o].[qty] AS unit_price FROM [dbo].[orders] AS [o] WHERE [o].[status] = 'OPEN' ORDER BY [o].[order_id] DESC"
CT='{"o.order_date":"DATE","o.amount":"INT","o.qty":"INT","o.status":"VARCHAR"}'

bloodglot transpile --from tsql --to databricks --column-types "$CT" "$TSQL"
bloodglot transpile --from tsql --to duckdb     --column-types "$CT" "$TSQL"
bloodglot transpile --from tsql --to spark      --column-types "$CT" "$TSQL"
bloodglot transpile --from tsql --to snowflake  --column-types "$CT" "$TSQL"
```

The four targets emit:

```sql
-- Databricks
SELECT `o`.`order_id`, COALESCE(`o`.`discount`, 0) AS discount, DATEADD(DAY, 7, `o`.`order_date`) AS due_date, `o`.`amount` DIV `o`.`qty` AS unit_price FROM `dbo`.`orders` AS `o` WHERE `o`.`status` = 'OPEN' ORDER BY `o`.`order_id` DESC LIMIT 10

-- DuckDB
SELECT "o"."order_id", COALESCE("o"."discount", 0) AS discount, ("o"."order_date" + CAST(7 AS BIGINT) * INTERVAL 1 DAY) AS due_date, "o"."amount" // "o"."qty" AS unit_price FROM "dbo"."orders" AS "o" WHERE "o"."status" = 'OPEN' ORDER BY "o"."order_id" DESC LIMIT 10

-- Spark
SELECT `o`.`order_id`, COALESCE(`o`.`discount`, 0) AS discount, DATEADD(DAY, 7, `o`.`order_date`) AS due_date, `o`.`amount` DIV `o`.`qty` AS unit_price FROM `dbo`.`orders` AS `o` WHERE `o`.`status` = 'OPEN' ORDER BY `o`.`order_id` DESC LIMIT 10

-- Snowflake
SELECT "o"."order_id", COALESCE("o"."discount", 0) AS discount, DATEADD(DAY, 7, "o"."order_date") AS due_date, TRUNC("o"."amount" / "o"."qty") AS unit_price FROM "dbo"."orders" AS "o" WHERE "o"."status" = 'OPEN' ORDER BY "o"."order_id" DESC NULLS LAST LIMIT 10
```

Key rewrites in the output above:

- `ISNULL` becomes `COALESCE`, `TOP 10` becomes `LIMIT 10`, and `[bracket]` quotes adapt to backticks or double quotes.
- Integer division lowers to `DIV` on Databricks and Spark, `//` on DuckDB, and `TRUNC(... / ...)` on Snowflake.
- T-SQL sorts `NULL` lowest, so `ORDER BY ... DESC` puts `NULL` values last. Snowflake sorts `NULL` highest by default, so `bloodglot` adds `NULLS LAST` on Snowflake.

Because T-SQL uses case-insensitive default text collation while DuckDB, Databricks, Spark, and Snowflake default to case-sensitive collation, inspecting the same query with `bloodglot lineage` returns `"status": "compiled"` with a `"severity": "warning"` diagnostic on `WHERE [o].[status] = 'OPEN'`:

```sh
bloodglot lineage --from tsql --to duckdb --column-types "$CT" "$TSQL"
```

```json
{
  "id": "cli",
  "status": "compiled",
  "reason_code": "",
  "diagnostics": [
    {
      "code": "unsupported_construct",
      "severity": "warning",
      "span_start": 188,
      "span_end": 209,
      "line": 1,
      "col": 189,
      "message": "source dialect uses case-insensitive default text collation, while target dialect uses case-sensitive collation unless a case-insensitive column collation (such as UTF8_LCASE, NOCASE, or en-ci) is configured"
    }
  ]
}
```

Passing `--strict-collation` turns cross-collation text comparisons into an error (exit code `1`):

```sh
bloodglot transpile --from tsql --to duckdb --strict-collation --column-types "$CT" "$TSQL"
```

```text
error: unsupported_construct
```

### Legacy Expressions (`--expr`)

Tier 3 frontends compile scalar expressions and routines in `--expr` mode. When an expression depends on a lookup table or filtered measure that cannot be written as one scalar SQL expression, `bloodglot` returns `"status": "needs_stage"` with stage records and `__stage_N()` placeholders.

#### DataStage `Trim`

Single-argument DataStage `Trim(x)` strips leading and trailing spaces and tabs and collapses interior runs:

```sh
bloodglot transpile --from datastage --to duckdb --expr "Trim(in_link.CustomerName)"
bloodglot transpile --from datastage --to databricks --expr "Trim(in_link.CustomerName)"
```

```sql
-- DuckDB
REGEXP_REPLACE(TRIM(CAST(in_link.CustomerName AS VARCHAR), ' ' || CHR(9)), '[ \t]+', ' ', 'g')

-- Databricks
REGEXP_REPLACE(TRIM(BOTH ' \t' FROM in_link.CustomerName), '[ \\t]+', ' ')
```

#### Power Query M `let ... in` with `Number.Round`

Power Query M expands scalar `let` bindings in scope and preserves ties-to-even rounding (`round_even` on DuckDB, `BROUND` on Databricks and Spark):

```sh
bloodglot transpile --from m_query --to duckdb --expr "let total = [Price] * [Qty] in Number.Round(total, 2)"
bloodglot transpile --from m_query --to databricks --expr "let total = [Price] * [Qty] in Number.Round(total, 2)"
```

```sql
-- DuckDB
round_even(Price * Qty, 2)

-- Databricks
BROUND(Price * Qty, 2)
```

#### Informatica PowerCenter `DECODE` and `:LKP` Lookup Stages

Informatica `DECODE` matches `NULL` with `NULL`, so it lowers using `IS NOT DISTINCT FROM`. Unconnected `:LKP` calls return `needs_stage` with `lookup_join` stage descriptors and list the normalized lookup table in `physical_tables`:

```sh
bloodglot transpile --from informatica --to snowflake --expr "DECODE(STATUS, 'A', 'ACTIVE', 'I', 'INACTIVE', 'OTHER')"
```

```sql
CASE WHEN STATUS IS NOT DISTINCT FROM 'A' THEN 'ACTIVE' WHEN STATUS IS NOT DISTINCT FROM 'I' THEN 'INACTIVE' ELSE 'OTHER' END
```

```sh
bloodglot lineage --from informatica --to databricks --expr "IIF(ISNULL(:LKP.LKP_REGION(CUST_ID)), 'UNKNOWN', :LKP.LKP_REGION(CUST_ID))"
```

```json
{
  "id": "cli",
  "status": "needs_stage",
  "sql": "CASE WHEN __stage_0() IS NULL THEN 'UNKNOWN' ELSE __stage_1() END",
  "physical_tables": ["lkp_region"],
  "used_columns": ["cust_id"],
  "outputs": [{"name": "expr", "kind": "no_columns", "inputs": [], "unresolved": []}],
  "stages": [
    {"stage_id": 0, "kind": "lookup_join", "relation": "LKP_REGION", "key_sql": "CUST_ID", "default_sql": "", "return_sql": "", "span_start": 11, "span_end": 35},
    {"stage_id": 1, "kind": "lookup_join", "relation": "LKP_REGION", "key_sql": "CUST_ID", "default_sql": "", "return_sql": "", "span_start": 49, "span_end": 73}
  ],
  "diagnostics": [],
  "reason_code": "needs_lookup"
}
```

#### Power BI DAX `CALCULATE` and `RELATED` Stages

`CALCULATE` lowers filter predicates under a `filtered_measure` stage, and `RELATED` emits a `lookup_join` stage:

```sh
bloodglot lineage --from dax --to duckdb --expr 'CALCULATE([Total Sales], Sales[Region] = "West")'
bloodglot lineage --from dax --to duckdb --expr 'RELATED(DimCustomer[Segment])'
```

```json
{
  "status": "needs_stage",
  "sql": "__stage_0(\"Total Sales\")",
  "used_columns": ["sales.region", "total sales"],
  "outputs": [{"name": "expr", "kind": "derived", "inputs": ["total sales"], "unresolved": []}],
  "stages": [
    {
      "stage_id": 0,
      "kind": "filtered_measure",
      "relation": "Total Sales",
      "key_sql": "LOWER(CAST(COALESCE(Sales.Region, '') AS VARCHAR)) = 'west'",
      "default_sql": ""
    }
  ],
  "reason_code": "needs_lookup"
}
```

```json
{
  "status": "needs_stage",
  "sql": "__stage_0()",
  "physical_tables": ["dimcustomer"],
  "used_columns": ["dimcustomer.segment"],
  "outputs": [{"name": "expr", "kind": "no_columns", "inputs": [], "unresolved": []}],
  "stages": [
    {
      "stage_id": 0,
      "kind": "lookup_join",
      "relation": "DimCustomer",
      "key_sql": "DimCustomer.Segment",
      "default_sql": ""
    }
  ],
  "reason_code": "needs_lookup"
}
```

#### SAP ABAP `CONVERSION_EXIT_ALPHA_INPUT`

Passing `--column-types` supplies the target `RESULT` character width (`CHAR(10)`) used to pad digit-only strings with leading zeros while leaving non-numeric text unpadded:

```sh
bloodglot transpile --from abap --to duckdb --expr \
  --column-types '{"RESULT":"CHAR(10)","SOURCE_FIELDS-MATNR":"CHAR(18)"}' \
  "CALL FUNCTION 'CONVERSION_EXIT_ALPHA_INPUT' EXPORTING INPUT = SOURCE_FIELDS-MATNR IMPORTING OUTPUT = RESULT."
```

```sql
CASE WHEN TRIM(CAST(source_fields.matnr AS VARCHAR)) <> '' AND LTRIM(CAST(TRIM(CAST(source_fields.matnr AS VARCHAR)) AS VARCHAR), '0123456789') = '' AND LENGTH(CAST(LTRIM(CAST(TRIM(CAST(source_fields.matnr AS VARCHAR)) AS VARCHAR), '0') AS VARCHAR)) <= 10 THEN LPAD(CAST(LTRIM(CAST(TRIM(CAST(source_fields.matnr AS VARCHAR)) AS VARCHAR), '0') AS VARCHAR), CAST(10 AS INT), '0') ELSE SUBSTRING(CAST(RTRIM(CAST(source_fields.matnr AS VARCHAR)) AS VARCHAR), CAST(1 AS BIGINT), CAST(10 AS BIGINT)) END
```

### Physical Tables and Column Lineage

Running `bloodglot lineage` without table schemas reports physical tables read, row-filtering columns (`WHERE`, `JOIN ON`, `GROUP BY`, `HAVING`, `QUALIFY`, `ORDER BY`), statement metadata (`statements`), and output column provenance. Unqualified columns shared across joined tables stay `ambiguous` or `partial`, and wildcards stay `star`:

```sh
LIN_SQL="CREATE VIEW reporting.order_summary AS SELECT o.order_id, o.amount + o.tax AS gross, region, o.amount + fee AS net_amount, c.* FROM raw.orders AS o JOIN raw.customers AS c ON o.customer_id = c.customer_id WHERE o.status = 'ACTIVE'"

bloodglot lineage --from duckdb --to duckdb "$LIN_SQL"
```

```json
{
  "id": "cli",
  "status": "compiled",
  "sql": "CREATE VIEW reporting.order_summary AS SELECT o.order_id, o.amount + o.tax AS gross, region, o.amount + fee AS net_amount, c.* FROM raw.orders AS o INNER JOIN raw.customers AS c ON o.customer_id = c.customer_id WHERE o.status = 'ACTIVE'",
  "physical_tables": ["raw.customers", "raw.orders"],
  "used_columns": ["c.customer_id", "fee", "o.amount", "o.customer_id", "o.order_id", "o.status", "o.tax", "region"],
  "row_columns": ["c.customer_id", "o.customer_id", "o.status"],
  "outputs": [
    {"name": "order_id", "kind": "exact", "inputs": ["raw.orders.order_id"], "unresolved": []},
    {"name": "gross", "kind": "derived", "inputs": ["raw.orders.amount", "raw.orders.tax"], "unresolved": []},
    {"name": "region", "kind": "ambiguous", "inputs": [], "unresolved": ["raw.customers.region", "raw.orders.region"]},
    {"name": "net_amount", "kind": "partial", "inputs": ["raw.orders.amount"], "unresolved": ["raw.customers.fee", "raw.orders.fee"]},
    {"name": "*", "kind": "star", "inputs": [], "unresolved": ["raw.customers.*"]}
  ],
  "reason_code": ""
}
```

Passing `--schemas` supplies the ordered column lists of `raw.orders` and `raw.customers`. Table schemas refine `outputs` without altering the emitted SQL or `fingerprint_sha256`:

```sh
SCHEMAS='{"raw.orders":["order_id","customer_id","amount","tax","status"],"raw.customers":["customer_id","customer_name","region"]}'

bloodglot lineage --from duckdb --to duckdb --schemas "$SCHEMAS" "$LIN_SQL"
```

```json
{
  "fingerprint_sha256": "7c98e1c41739e47b5d601c57beaa2505fda78fe050d8b129ffc76611d9d1ded5",
  "outputs": [
    {"name": "order_id", "kind": "exact", "inputs": ["raw.orders.order_id"], "unresolved": []},
    {"name": "gross", "kind": "derived", "inputs": ["raw.orders.amount", "raw.orders.tax"], "unresolved": []},
    {"name": "region", "kind": "exact", "inputs": ["raw.customers.region"], "unresolved": []},
    {"name": "net_amount", "kind": "missing", "inputs": ["raw.orders.amount"], "unresolved": [], "missing": ["fee"]},
    {"name": "customer_id", "kind": "exact", "inputs": ["raw.customers.customer_id"], "unresolved": []},
    {"name": "customer_name", "kind": "exact", "inputs": ["raw.customers.customer_name"], "unresolved": []},
    {"name": "region", "kind": "exact", "inputs": ["raw.customers.region"], "unresolved": []}
  ]
}
```

With `--schemas` supplied, `region` resolves to `raw.customers.region` (`"kind": "exact"`), `c.*` expands in table order to three columns, and `net_amount` reports `"kind": "missing"` with `"missing": ["fee"]` because neither table schema contains `fee`.

Table functions in `FROM` (such as DuckDB `read_parquet` or T-SQL `OPENROWSET`) appear under `table_functions` rather than `physical_tables`, and columns sourced from them reference `<id>.<column>`:

```sh
bloodglot lineage --from duckdb --to duckdb \
  "SELECT f.order_id, f.total FROM read_parquet('s3://bucket/orders.parquet') AS f WHERE f.total > 0"
```

```json
{
  "table_functions": [
    {
      "id": "read_parquet#1",
      "name": "read_parquet",
      "alias": "f",
      "locations": ["s3://bucket/orders.parquet"],
      "data_source": "",
      "format": ""
    }
  ],
  "physical_tables": [],
  "row_columns": ["f.total"],
  "outputs": [
    {"name": "order_id", "kind": "exact", "inputs": ["read_parquet#1.order_id"], "unresolved": []},
    {"name": "total", "kind": "exact", "inputs": ["read_parquet#1.total"], "unresolved": []}
  ]
}
```

### AST Fingerprinting

`bloodglot fingerprint` prints a 64-character SHA-256 hex digest computed over the normalized AST. Comments, line breaks, indentation, and dialect-folded identifier casing do not change the digest:

```sh
bloodglot fingerprint --from duckdb \
  "SELECT o.order_id, SUM(o.amount) AS total FROM dbo.orders AS o GROUP BY o.order_id"

bloodglot fingerprint --from duckdb "/* nightly report */
SELECT
    o.ORDER_ID,
    SUM(o.AMOUNT) AS total -- gross total
FROM DBO.ORDERS AS o
GROUP BY o.ORDER_ID"
```

Both commands print the same digest:

```text
967e757dccdbca43bec93895e9118a98ff6260e34d8b972958222ea5271e8cb9
967e757dccdbca43bec93895e9118a98ff6260e34d8b972958222ea5271e8cb9
```

### File Input (`-f`) and Directory Scanning (`--dir`)

Pass `-f` / `--file` to `transpile`, `lineage`, or `fingerprint` to compile a `.sql`, `.pq`, `.m`, `.dax`, or `.abap` file from disk (inferring source language and `stmt` or `expr` mode automatically when `--from` is omitted, or reading `stdin` with `-f -`). Pass `-f`, `--dir`, or positional paths to `bloodglot batch` to scan directories recursively in deterministic lexicographic order into JSON Lines or Arrow IPC (`--ipc`):

```sh
bloodglot transpile --from tsql --to databricks -f queries/orders.sql
bloodglot lineage -f etl/transform.pq --to duckdb
bloodglot batch --from tsql --to databricks --dir queries/
bloodglot batch --ipc --from tsql --to databricks --table outcomes --dir queries/ > outcomes.ipc
```

### Batch Evaluation (`batch`)

`bloodglot batch` reads newline-delimited JSON requests from `stdin` and writes one JSON response line per request to `stdout` (or to `--out <path>`). One process can evaluate mixed SQL dialects, legacy expression languages, `secret_params`, `needs_stage` lookups, and `failed_closed` diagnostics without spawning a subprocess per query:

```sh
printf '%s\n' \
  '{"id":"q1","source_lang":"tsql","target_dialect":"databricks","text":"SELECT TOP 5 [id], ISNULL([amt], 0) AS amt FROM [dbo].[sales]"}' \
  '{"id":"q2","mode":"expr","source_lang":"datastage","target_dialect":"snowflake","text":"Trim(in_link.Code) : #API_TOKEN#","secret_params":["API_TOKEN"]}' \
  '{"id":"q3","mode":"expr","source_lang":"informatica","target_dialect":"duckdb","text":":LKP.LKP_TAX(REGION_ID)"}' \
  '{"id":"q4","source_lang":"tsql","target_dialect":"duckdb","text":"SELECT a + b FROM dbo.t"}' \
  | bloodglot batch
```

```json
{"id":"q1","status":"compiled","sql":"SELECT `id`, COALESCE(`amt`, 0) AS amt FROM `dbo`.`sales` LIMIT 5","statements":[{"kind":"query","target":"","status":"compiled","reason_code":"","span_start":0,"span_end":61,"line":1,"col":1,"sql":"SELECT `id`, COALESCE(`amt`, 0) AS amt FROM `dbo`.`sales` LIMIT 5","fingerprint_sha256":"2d5cd53b2c3ca2fc76425f23516b4ed3025af8bd69b79e1c83c493f4cd38522a","physical_tables":["dbo.sales"],"used_columns":["amt","id"],"row_columns":[],"outputs":[{"name":"id","kind":"exact","inputs":["dbo.sales.id"],"unresolved":[]},{"name":"amt","kind":"derived","inputs":["dbo.sales.amt"],"unresolved":[]}]}],"table_functions":[],"fingerprint_sha256":"2d5cd53b2c3ca2fc76425f23516b4ed3025af8bd69b79e1c83c493f4cd38522a","fingerprint_blake3":"52b0bbd7ad70b7b01818fd20b41f53d259b24e3eba0a503b30123b43876ca09c","physical_tables":["dbo.sales"],"used_columns":["amt","id"],"row_columns":[],"row_tables":[],"outputs":[{"name":"id","kind":"exact","inputs":["dbo.sales.id"],"unresolved":[]},{"name":"amt","kind":"derived","inputs":["dbo.sales.amt"],"unresolved":[]}],"stages":[],"diagnostics":[],"reason_code":""}
{"id":"q2","status":"compiled","sql":"REGEXP_REPLACE(TRIM(in_link.Code, ' \\t'), '[ \\\\t]+', ' ') || SECRET('API_TOKEN')","statements":[{"kind":"expression","target":"","status":"compiled","reason_code":"","span_start":0,"span_end":32,"line":1,"col":1,"sql":"REGEXP_REPLACE(TRIM(in_link.Code, ' \\t'), '[ \\\\t]+', ' ') || SECRET('API_TOKEN')","fingerprint_sha256":"e201571dae7373ea3b700886bbefc024b0aa83e5291d85c5512e1950a24e7d31","physical_tables":[],"used_columns":["in_link.code"],"row_columns":[],"outputs":[{"name":"expr","kind":"derived","inputs":["in_link.code"],"unresolved":[]}]}],"table_functions":[],"fingerprint_sha256":"e201571dae7373ea3b700886bbefc024b0aa83e5291d85c5512e1950a24e7d31","fingerprint_blake3":"83c0111ca323328e593d23a9fb7784071722eebbd2f0041289ee8300e0bab560","physical_tables":[],"used_columns":["in_link.code"],"row_columns":[],"row_tables":[],"outputs":[{"name":"expr","kind":"derived","inputs":["in_link.code"],"unresolved":[]}],"stages":[],"diagnostics":[],"reason_code":""}
{"id":"q3","status":"needs_stage","sql":"__stage_0()","statements":[{"kind":"expression","target":"","status":"needs_stage","reason_code":"needs_lookup","span_start":0,"span_end":23,"line":1,"col":1,"sql":"__stage_0()","fingerprint_sha256":"8cfa9b8ff300c5fe49ccd7f28e4e3ba47000447c1f19a3118bb53a85c182909d","physical_tables":["lkp_tax"],"used_columns":["region_id"],"row_columns":[],"outputs":[{"name":"expr","kind":"no_columns","inputs":[],"unresolved":[]}]}],"table_functions":[],"fingerprint_sha256":"8cfa9b8ff300c5fe49ccd7f28e4e3ba47000447c1f19a3118bb53a85c182909d","fingerprint_blake3":"7c70fb87b446d7382ac5576655a0e4f64cf61bf26ded8efd6517b9859f87efb1","physical_tables":["lkp_tax"],"used_columns":["region_id"],"row_columns":[],"row_tables":[],"outputs":[{"name":"expr","kind":"no_columns","inputs":[],"unresolved":[]}],"stages":[{"stage_id":0,"kind":"lookup_join","relation":"LKP_TAX","key_sql":"REGION_ID","default_sql":"","return_sql":"","span_start":0,"span_end":23}],"diagnostics":[],"reason_code":"needs_lookup"}
{"id":"q4","status":"failed_closed","sql":"","statements":[{"kind":"query","target":"","status":"failed_closed","reason_code":"operator_ambiguous","span_start":0,"span_end":23,"line":1,"col":1,"sql":"","fingerprint_sha256":"5a177e1dcbbeeb8b05029dc5edb984a41cf42e551a97694b1e6102a7ae2b2d48","physical_tables":["dbo.t"],"used_columns":["a","b"],"row_columns":[],"outputs":[{"name":"col_0","kind":"derived","inputs":["dbo.t.a","dbo.t.b"],"unresolved":[]}]}],"table_functions":[],"fingerprint_sha256":"5a177e1dcbbeeb8b05029dc5edb984a41cf42e551a97694b1e6102a7ae2b2d48","fingerprint_blake3":"7994879ed03700481eb38b2b789639647e691e587a9421f9c00d98eb760634e2","physical_tables":["dbo.t"],"used_columns":["a","b"],"row_columns":[],"row_tables":[],"outputs":[{"name":"col_0","kind":"derived","inputs":["dbo.t.a","dbo.t.b"],"unresolved":[]}],"stages":[],"diagnostics":[{"code":"operator_ambiguous","severity":"error","span_start":7,"span_end":12,"line":1,"col":8,"message":"T-SQL '+' between untyped operands (a, b) is ambiguous between addition and string concatenation"}],"reason_code":"operator_ambiguous"}
```

In the responses above, `q2` emits `SECRET('API_TOKEN')` instead of interpolating a secret value, `q3` extracts `:LKP.LKP_TAX(REGION_ID)` into a `lookup_join` stage and records `"lkp_tax"` in `physical_tables`, and `q4` returns `failed_closed` with `operator_ambiguous` while preserving `physical_tables`, `used_columns`, `outputs`, `statements`, `fingerprint_sha256`, `fingerprint_blake3`, and 1-based `line` and `col` coordinates.

For Arrow IPC workflows, `batch --ipc` reads an Apache Arrow IPC stream from `stdin` (requiring a `text` or `expression` column matching the `bloodpbi` `expressions` catalog table, plus optional `id`, `source_lang`, `mode`, `target_dialect`, `column_types` or `column_types_json`, `schemas` or `schemas_json`, `params` or `params_json`, and `secret_params` or `secret_params_json` UTF-8 JSON columns) and writes a flat Arrow IPC stream to `stdout` (or `--out <path>`):

```sh
bloodpbi export-catalog --out-dir catalog/ --format ipc model.pbix
bloodglot batch --ipc --to databricks --table outcomes < catalog/expressions.ipc > outcomes.ipc
```

## Building from Source

Building `bloodglot` from source requires [Blood](https://github.com/anomalyco/blood/releases) (`v0.0.26`), Clang 16 or newer, and `just` (plus `uv` and Node.js with `npm` to run the external Python differential test suites, `@abaplint/core` oracle, coverage checks, and benchmarks):

```sh
curl -fsSL https://raw.githubusercontent.com/anomalyco/blood/HEAD/tools/install/install.sh | sh
export PATH="$HOME/.blood/bin:$PATH"
```

| Command | Artifact or Check | Purpose |
|---|---|---|
| `just install` | `~/.local/bin/bloodglot` | Builds release targets and installs `bloodglot` into `$PREFIX/bin` (default `~/.local/bin`). |
| `just release` | `build/` | Builds optimized CLI, C11 shared library and header, and WebAssembly module. |
| `just dist` | `build/dist/bloodglot-<target>.tar.gz` | Packages the stripped release CLI, shared library, header, WebAssembly module, `LICENSE`, and `README.md`. |
| `just cli` / `just cabi` / `just wasm` | `build/` | Builds an individual target during development. |
| `just check` | Full offline gate | Runs `blood check`, `blood lint`, `blood lint --dead`, `blood test`, `just wasm`, `just cabi`, `just cli`, `just corpus-verify`, `just coverage-check`, and `just pytest`. |
| `just coverage` | `docs/coverage.md` | Measures corpus compilation rates and updates `docs/coverage.md`. |
| `just bench` | `build/bench_sqlglot.json` | Builds release artifacts and benchmarks against `sqlglot` and `sqlglot[c]`. |

## See Also

- [Polars and DuckDB](polars-and-duckdb.md): bulk Arrow IPC query translation, column lineage, lookup-stage joins, and `bloodpbi` pipelines in Python.
- [CLI and Language Reference](cli-and-language-reference.md): subcommands, flags, JSON fields, `ReasonCode` values, limits, and cross-dialect rules.
- [Benchmarks vs `sqlglot`](benchmarks.md): speed, memory usage, binary size, and trade-offs compared to `sqlglot` and `sqlglot[c]`.
- [C, WebAssembly, and Python FFI](cabi-wasm-and-python.md): embedding `libbloodglot` and `bloodglot.wasm`.
