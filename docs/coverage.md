# Corpus Coverage

`just coverage` writes this page. Do not edit it by hand. Measured with `sqlglot` 30.41.0 and DuckDB 2.0.1.

A compiled input is one that bloodglot translated. Every other input failed closed with a reason code or needs a stage. Whole-file counts require every statement in a SQL file to compile, while per-statement counts reflect individual statements returned in `statements[]`. Rates are rounded down.

## Summary

| Input | Compiled | Total | Rate |
|---|---:|---:|---:|
| SQL files to their own dialect (whole file) | 419 | 2616 | 16.0% |
| SQL statements to their own dialect (per statement) | 2250 | 15298 | 14.7% |
| SQL files to DuckDB (whole file) | 326 | 2616 | 12.4% |
| SQL statements to DuckDB (per statement) | 1683 | 15298 | 11.0% |
| `sqlglot` sources to their own dialect | 4141 | 7623 | 54.3% |
| `sqlglot` pairs to another dialect | 869 | 4302 | 20.1% |
| TPC queries from DuckDB to four targets | 483 | 484 | 99.7% |
| Extracted expressions to four targets | 4552 | 7592 | 59.9% |
| Power Query files and row expressions | 82 | 630 | 13.0% |

## Analytic Queries and Modeled Statements vs Out-of-Scope DDL

Out-of-scope DDL and administrative commands (`CREATE TABLE (...)`, `ALTER`, `DROP`, `GRANT`, `SET`, `EXEC`, `MERGE`, `UPDATE`, `DELETE`, `DECLARE`, and session commands) fail closed with `unsupported_statement` by design. Separating those statements shows coverage over analytic queries and modeled write or function statements.

| Sweep | Compiled | Analytic & Modeled | Modeled Rate | Out-of-Scope DDL & Admin | Total |
|---|---:|---:|---:|---:|---:|
| SQL fixture statements (own dialect) | 2250 | 6536 | 34.4% | 8762 | 15298 |
| SQL fixture statements (to DuckDB) | 1683 | 6536 | 25.7% | 8762 | 15298 |
| `sqlglot` sources (own dialect) | 4141 | 6167 | 67.1% | 1456 | 7623 |
| `sqlglot` pairs (cross dialect) | 869 | 4076 | 21.3% | 226 | 4302 |

## Fail-Closed Reason Code Breakdown

| Sweep | Failed Closed | Top Reason Codes |
|---|---:|---:|
| SQL fixture files (own dialect, whole file) | 2197 | `unsupported_statement` (1229), `parse_unexpected_token` (348), `lex_invalid_character` (273), `parse_incomplete` (191), `unsupported_construct` (139), `type_unsupported` (13), other (4) |
| SQL fixture statements (own dialect, per statement) | 13048 | `unsupported_statement` (8762), `parse_unexpected_token` (2351), `parse_incomplete` (805), `unsupported_construct` (783), `lex_invalid_character` (273), `type_unsupported` (70), other (4) |
| SQL fixture statements (to DuckDB, per statement) | 13615 | `unsupported_statement` (8762), `parse_unexpected_token` (2351), `unsupported_construct` (1062), `parse_incomplete` (805), `lex_invalid_character` (273), `function_unsupported` (261), other (101) |
| `sqlglot` sources (own dialect) | 3482 | `unsupported_statement` (1456), `parse_unexpected_token` (755), `parse_incomplete` (467), `lex_invalid_character` (342), `unsupported_construct` (325), `type_unsupported` (120), other (17) |
| `sqlglot` pairs (cross dialect) | 3433 | `function_unsupported` (1981), `unsupported_construct` (581), `unsupported_statement` (226), `parse_unexpected_token` (224), `parse_incomplete` (145), `lex_invalid_character` (92), other (184) |
| TPC queries (to four targets) | 1 | `operator_ambiguous` (1) |
| Extracted expressions (to four targets) | 2556 | `function_unsupported` (1880), `parse_unexpected_token` (392), `parse_incomplete` (208), `lex_invalid_character` (32), `type_unsupported` (16), `unsupported_construct` (12), other (16) |
| Power Query files (to DuckDB) | 324 | `lex_invalid_character` (314), `parse_unexpected_token` (8), `function_unsupported` (1), `parse_incomplete` (1) |

## `sqlglot` Sources by Dialect

`Own dialect` counts unique source texts that compile back to their dialect. `As target` counts unique pairs that compile to the dialect from a different one. `Equal rows` counts pairs from the dialect to DuckDB that return the same rows as the `sqlglot` output. Only pairs that read no table and return stable rows are compared.

| Dialect | Own dialect | Sources | Rate | As target | Pairs | Rate | Equal rows | Compared |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| athena | 22 | 55 | 40.0% | 0 | 3 | 0.0% | 0 | 0 |
| bigquery | 445 | 753 | 59.0% | 60 | 380 | 15.7% | 17 | 17 |
| clickhouse | 204 | 458 | 44.5% | 29 | 127 | 22.8% | 3 | 3 |
| databricks | 120 | 243 | 49.3% | 39 | 174 | 22.4% | 1 | 1 |
| duckdb | 534 | 796 | 67.0% | 181 | 1147 | 15.7% | 0 | 0 |
| hive | 85 | 194 | 43.8% | 61 | 264 | 23.1% | 6 | 6 |
| mysql | 193 | 567 | 34.0% | 34 | 145 | 23.4% | 2 | 2 |
| oracle | 93 | 282 | 32.9% | 11 | 63 | 17.4% | 1 | 1 |
| postgres | 305 | 707 | 43.1% | 61 | 276 | 22.1% | 2 | 2 |
| presto | 188 | 262 | 71.7% | 82 | 323 | 25.3% | 4 | 4 |
| redshift | 92 | 193 | 47.6% | 6 | 61 | 9.8% | 2 | 2 |
| snowflake | 1038 | 1577 | 65.8% | 60 | 348 | 17.2% | 49 | 49 |
| spark | 258 | 406 | 63.5% | 149 | 547 | 27.2% | 13 | 14 |
| spark2 | 9 | 15 | 60.0% | 14 | 48 | 29.1% | 0 | 0 |
| sqlite | 107 | 219 | 48.8% | 25 | 135 | 18.5% | 1 | 1 |
| teradata | 80 | 187 | 42.7% | 12 | 50 | 24.0% | 1 | 1 |
| trino | 126 | 245 | 51.4% | 11 | 77 | 14.2% | 0 | 0 |
| tsql | 242 | 464 | 52.1% | 34 | 134 | 25.3% | 3 | 3 |

These counts leave out unique sources in languages that the SQL parser does not read: `dax` (11), `doris` (4), `dremio` (2), `drill` (4), `exasol` (1), `fabric` (47), `generic` (66), `singlestore` (1), `starrocks` (5), `tableau` (7).

## SQL Files by Source (Whole-File and Per-Statement)

| Source | Own files | DuckDB files | Files | Own file rate | Own stmts | DuckDB stmts | Modeled stmts | DDL/Admin | Total stmts | Own modeled rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| analysis_services_tsql | 2 | 2 | 8 | 25.0% | 4 | 4 | 5 | 5 | 10 | 80.0% |
| datafusion_sqlparser | 115 | 95 | 321 | 35.8% | 120 | 98 | 253 | 245 | 498 | 47.4% |
| fabric_samples | 0 | 0 | 5 | 0.0% | 4 | 4 | 12 | 11 | 23 | 33.3% |
| informatica_companion | 0 | 0 | 2 | 0.0% | 10 | 10 | 10 | 30 | 40 | 100.0% |
| sqlfluff/ansi | 101 | 101 | 217 | 46.5% | 195 | 195 | 256 | 147 | 403 | 76.1% |
| sqlfluff/bigquery | 32 | 17 | 153 | 20.9% | 128 | 93 | 385 | 221 | 606 | 33.2% |
| sqlfluff/clickhouse | 9 | 6 | 85 | 10.5% | 119 | 89 | 526 | 633 | 1159 | 22.6% |
| sqlfluff/databricks | 8 | 4 | 119 | 6.7% | 87 | 54 | 274 | 661 | 935 | 31.7% |
| sqlfluff/db2 | 6 | 6 | 34 | 17.6% | 41 | 36 | 95 | 309 | 404 | 43.1% |
| sqlfluff/duckdb | 13 | 13 | 69 | 18.8% | 124 | 124 | 316 | 234 | 550 | 39.2% |
| sqlfluff/hive | 7 | 5 | 49 | 14.2% | 28 | 16 | 93 | 36 | 129 | 30.1% |
| sqlfluff/mysql | 9 | 6 | 297 | 3.0% | 79 | 60 | 604 | 473 | 1077 | 13.0% |
| sqlfluff/oracle | 9 | 4 | 110 | 8.1% | 91 | 65 | 377 | 281 | 658 | 24.1% |
| sqlfluff/postgres | 16 | 12 | 244 | 6.5% | 168 | 104 | 625 | 1441 | 2066 | 26.8% |
| sqlfluff/redshift | 8 | 6 | 92 | 8.6% | 101 | 82 | 309 | 456 | 765 | 32.6% |
| sqlfluff/snowflake | 22 | 13 | 303 | 7.2% | 217 | 145 | 754 | 1696 | 2450 | 28.7% |
| sqlfluff/sparksql | 27 | 16 | 146 | 18.4% | 256 | 174 | 490 | 414 | 904 | 52.2% |
| sqlfluff/sqlite | 5 | 3 | 53 | 9.4% | 63 | 39 | 155 | 194 | 349 | 40.6% |
| sqlfluff/teradata | 2 | 2 | 20 | 10.0% | 23 | 21 | 79 | 46 | 125 | 29.1% |
| sqlfluff/trino | 12 | 5 | 40 | 30.0% | 64 | 35 | 95 | 141 | 236 | 67.3% |
| sqlfluff/tsql | 15 | 9 | 220 | 6.8% | 165 | 72 | 581 | 1068 | 1649 | 28.3% |
| sqlglot | 1 | 1 | 29 | 3.4% | 163 | 163 | 242 | 20 | 262 | 67.3% |

## TPC Queries

| Queries and target | Compiled | Total | Rate |
|---|---:|---:|---:|
| tpc-ds/databricks | 99 | 99 | 100.0% |
| tpc-ds/duckdb | 99 | 99 | 100.0% |
| tpc-ds/snowflake | 98 | 99 | 98.9% |
| tpc-ds/spark | 99 | 99 | 100.0% |
| tpc-h/databricks | 22 | 22 | 100.0% |
| tpc-h/duckdb | 22 | 22 | 100.0% |
| tpc-h/snowflake | 22 | 22 | 100.0% |
| tpc-h/spark | 22 | 22 | 100.0% |

## Extracted Expressions

| Language and target | Compiled | Total | Rate | Needs a stage |
|---|---:|---:|---:|---:|
| abap/databricks | 11 | 17 | 64.7% | 1 |
| abap/duckdb | 11 | 17 | 64.7% | 1 |
| abap/snowflake | 11 | 17 | 64.7% | 1 |
| abap/spark | 11 | 17 | 64.7% | 1 |
| atl/databricks | 22 | 24 | 91.6% | 2 |
| atl/duckdb | 22 | 24 | 91.6% | 2 |
| atl/snowflake | 22 | 24 | 91.6% | 2 |
| atl/spark | 22 | 24 | 91.6% | 2 |
| datastage/databricks | 153 | 171 | 89.4% | 0 |
| datastage/duckdb | 153 | 171 | 89.4% | 0 |
| datastage/snowflake | 153 | 171 | 89.4% | 0 |
| datastage/spark | 153 | 171 | 89.4% | 0 |
| dax/databricks | 239 | 811 | 29.4% | 118 |
| dax/duckdb | 239 | 811 | 29.4% | 118 |
| dax/snowflake | 239 | 811 | 29.4% | 118 |
| dax/spark | 239 | 811 | 29.4% | 118 |
| informatica/databricks | 546 | 546 | 100.0% | 0 |
| informatica/duckdb | 546 | 546 | 100.0% | 0 |
| informatica/snowflake | 546 | 546 | 100.0% | 0 |
| informatica/spark | 546 | 546 | 100.0% | 0 |
| sapopensql/databricks | 162 | 324 | 50.0% | 0 |
| sapopensql/duckdb | 162 | 324 | 50.0% | 0 |
| sapopensql/snowflake | 162 | 324 | 50.0% | 0 |
| sapopensql/spark | 162 | 324 | 50.0% | 0 |
| ssis/databricks | 5 | 5 | 100.0% | 0 |
| ssis/duckdb | 5 | 5 | 100.0% | 0 |
| ssis/snowflake | 5 | 5 | 100.0% | 0 |
| ssis/spark | 5 | 5 | 100.0% | 0 |

| Power Query input | Compiled | Total | Rate |
|---|---:|---:|---:|
| file | 0 | 324 | 0.0% |
| row expression | 82 | 306 | 26.7% |

## Known Round Trip Defects

These sources compile to their own dialect with another meaning. The test suite fails once an entry is fixed, so that the entry is removed.

None.

## Known DuckDB Row Mismatches

These pairs compile to DuckDB, but the output fails there or returns other rows than the `sqlglot` output.

| Dialect | Source | Reason |
|---|---|---|
| spark | `SELECT ARRAY_AGG(x) FILTER (WHERE x = 5) FROM (SELECT 1 UNION ALL SELECT NULL) AS t(x)` | Spark 4.3.0 returns [] on an empty ARRAY_AGG FILTER while sqlglot emits DuckDB ARRAY_AGG(...) returning NULL. |
