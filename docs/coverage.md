# Corpus Coverage

`just coverage` writes this page. Do not edit it by hand. Measured with `sqlglot` 30.41.0 and DuckDB 2.0.1.

A compiled input is one that bloodglot translated. Every other input failed closed with a reason code or needs a stage. Whole-file counts require every statement in a SQL file to compile, while per-statement counts reflect individual statements returned in `statements[]`. Rates are rounded down.

## Summary

| Input | Compiled | Total | Rate |
|---|---:|---:|---:|
| SQL files to their own dialect (whole file) | 745 | 3256 | 22.8% |
| SQL statements to their own dialect (per statement) | 4099 | 18562 | 22.0% |
| SQL files to DuckDB (whole file) | 581 | 3256 | 17.8% |
| SQL statements to DuckDB (per statement) | 3168 | 18562 | 17.0% |
| `sqlglot` sources to their own dialect | 4311 | 7623 | 56.5% |
| `sqlglot` pairs to another dialect | 932 | 4302 | 21.6% |
| TPC queries from DuckDB to seven targets | 846 | 847 | 99.8% |
| Extracted expressions to seven targets | 29878 | 52115 | 57.3% |
| Power Query files, partitions, and row expressions | 128 | 1686 | 7.5% |

## Analytic Queries and Modeled Statements vs Out-of-Scope DDL

Out-of-scope DDL and administrative commands (`CREATE TABLE (...)`, `ALTER`, `DROP`, `GRANT`, `SET`, `EXEC`, `MERGE`, `UPDATE`, `DELETE`, `DECLARE`, and session commands) fail closed with `unsupported_statement` by design. Separating those statements shows coverage over analytic queries and modeled write or function statements.

| Sweep | Compiled | Analytic & Modeled | Modeled Rate | Out-of-Scope DDL & Admin | Total |
|---|---:|---:|---:|---:|---:|
| SQL fixture statements (own dialect) | 4099 | 9415 | 43.5% | 9147 | 18562 |
| SQL fixture statements (to DuckDB) | 3168 | 9415 | 33.6% | 9147 | 18562 |
| `sqlglot` sources (own dialect) | 4311 | 6478 | 66.5% | 1145 | 7623 |
| `sqlglot` pairs (cross dialect) | 932 | 4205 | 22.1% | 97 | 4302 |

## Fail-Closed Reason Code Breakdown

| Sweep | Failed Closed | Top Reason Codes |
|---|---:|---:|
| SQL fixture files (own dialect, whole file) | 2511 | `unsupported_statement` (1210), `parse_unexpected_token` (412), `lex_invalid_character` (323), `unsupported_construct` (280), `parse_incomplete` (241), `type_unsupported` (41), other (4) |
| SQL fixture statements (own dialect, per statement) | 14463 | `unsupported_statement` (9147), `parse_unexpected_token` (2422), `unsupported_construct` (1543), `parse_incomplete` (855), `lex_invalid_character` (323), `type_unsupported` (168), other (5) |
| SQL fixture statements (to DuckDB, per statement) | 15394 | `unsupported_statement` (9147), `parse_unexpected_token` (2422), `unsupported_construct` (1942), `parse_incomplete` (855), `function_unsupported` (400), `lex_invalid_character` (323), other (305) |
| `sqlglot` sources (own dialect) | 3312 | `unsupported_statement` (1145), `unsupported_construct` (625), `parse_unexpected_token` (607), `parse_incomplete` (432), `lex_invalid_character` (342), `type_unsupported` (144), other (17) |
| `sqlglot` pairs (cross dialect) | 3370 | `function_unsupported` (1980), `unsupported_construct` (656), `parse_unexpected_token` (173), `parse_incomplete` (144), `type_unsupported` (104), `unsupported_statement` (97), other (216) |
| TPC queries (to seven targets) | 1 | `operator_ambiguous` (1) |
| Extracted expressions (to seven targets) | 16119 | `function_unsupported` (13268), `name_unresolved` (1225), `unsupported_construct` (1071), `parse_unexpected_token` (259), `operator_ambiguous` (124), `arity_invalid` (112), other (60) |
| Power Query files (expr, to DuckDB) | 458 | `unsupported_construct` (300), `parse_unexpected_token` (79), `function_unsupported` (67), `lex_invalid_character` (10), `parse_incomplete` (2) |
| Power Query files and partitions (stmt, to DuckDB) | 849 | `unsupported_construct` (398), `function_unsupported` (287), `parse_unexpected_token` (79), `parse_incomplete` (52), `lex_invalid_character` (33) |

## `sqlglot` Sources by Dialect

`Own dialect` counts unique source texts that compile back to their dialect. `As target` counts unique pairs that compile to the dialect from a different one. `Equal rows` counts pairs from the dialect to DuckDB that return the same rows as the `sqlglot` output. Only pairs that read no table and return stable rows are compared.

| Dialect | Own dialect | Sources | Rate | As target | Pairs | Rate | Equal rows | Compared |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| athena | 26 | 55 | 47.2% | 0 | 3 | 0.0% | 0 | 0 |
| bigquery | 475 | 753 | 63.0% | 71 | 380 | 18.6% | 21 | 21 |
| clickhouse | 206 | 458 | 44.9% | 29 | 127 | 22.8% | 3 | 3 |
| databricks | 126 | 243 | 51.8% | 44 | 174 | 25.2% | 1 | 1 |
| duckdb | 566 | 796 | 71.1% | 193 | 1147 | 16.8% | 0 | 0 |
| hive | 90 | 194 | 46.3% | 65 | 264 | 24.6% | 6 | 6 |
| mysql | 200 | 567 | 35.2% | 38 | 145 | 26.2% | 2 | 2 |
| oracle | 93 | 282 | 32.9% | 13 | 63 | 20.6% | 1 | 1 |
| postgres | 318 | 707 | 44.9% | 69 | 276 | 25.0% | 2 | 2 |
| presto | 190 | 262 | 72.5% | 86 | 323 | 26.6% | 4 | 4 |
| redshift | 98 | 193 | 50.7% | 8 | 61 | 13.1% | 2 | 2 |
| snowflake | 1044 | 1577 | 66.2% | 61 | 348 | 17.5% | 49 | 49 |
| spark | 273 | 406 | 67.2% | 153 | 547 | 27.9% | 13 | 14 |
| spark2 | 12 | 15 | 80.0% | 15 | 48 | 31.2% | 0 | 0 |
| sqlite | 128 | 219 | 58.4% | 26 | 135 | 19.2% | 1 | 1 |
| teradata | 83 | 187 | 44.3% | 12 | 50 | 24.0% | 1 | 1 |
| trino | 131 | 245 | 53.4% | 13 | 77 | 16.8% | 0 | 0 |
| tsql | 252 | 464 | 54.3% | 36 | 134 | 26.8% | 3 | 3 |

These counts leave out unique sources in languages that the SQL parser does not read: `dax` (11), `doris` (4), `dremio` (2), `drill` (4), `exasol` (1), `fabric` (47), `generic` (66), `singlestore` (1), `starrocks` (5), `tableau` (7).

## SQL Files by Source (Whole-File and Per-Statement)

| Source | Own files | DuckDB files | Files | Own file rate | Own stmts | DuckDB stmts | Modeled stmts | DDL/Admin | Total stmts | Own modeled rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| analysis_services_tsql | 2 | 2 | 8 | 25.0% | 4 | 4 | 9 | 1 | 10 | 44.4% |
| bigquery_utils | 19 | 1 | 55 | 34.5% | 36 | 13 | 77 | 28 | 105 | 46.7% |
| clickhouse_examples/clickhouse | 26 | 2 | 67 | 38.8% | 62 | 38 | 67 | 92 | 159 | 92.5% |
| clickhouse_examples/postgres | 2 | 2 | 4 | 50.0% | 11 | 11 | 11 | 20 | 31 | 100.0% |
| datafusion_sqlparser | 137 | 115 | 321 | 42.6% | 142 | 118 | 291 | 207 | 498 | 48.7% |
| duckdb_benchmarks | 164 | 164 | 171 | 95.9% | 226 | 226 | 248 | 45 | 293 | 91.1% |
| fabric_samples | 0 | 0 | 5 | 0.0% | 4 | 4 | 15 | 8 | 23 | 26.6% |
| hive_metastore/hive | 0 | 0 | 4 | 0.0% | 41 | 24 | 43 | 76 | 119 | 95.3% |
| hive_metastore/mysql | 0 | 0 | 4 | 0.0% | 16 | 16 | 100 | 43 | 143 | 16.0% |
| hive_metastore/oracle | 0 | 0 | 4 | 0.0% | 72 | 29 | 100 | 185 | 285 | 72.0% |
| hive_metastore/postgres | 0 | 0 | 4 | 0.0% | 90 | 90 | 100 | 187 | 287 | 90.0% |
| hive_metastore/tsql | 0 | 0 | 4 | 0.0% | 75 | 75 | 99 | 192 | 291 | 75.7% |
| ibis_schemas/clickhouse | 0 | 0 | 1 | 0.0% | 7 | 2 | 7 | 13 | 20 | 100.0% |
| ibis_schemas/duckdb | 1 | 1 | 1 | 100.0% | 15 | 15 | 15 | 0 | 15 | 100.0% |
| ibis_schemas/mysql | 0 | 0 | 1 | 0.0% | 12 | 11 | 19 | 0 | 19 | 63.1% |
| ibis_schemas/oracle | 0 | 0 | 1 | 0.0% | 11 | 11 | 16 | 1 | 17 | 68.7% |
| ibis_schemas/postgres | 0 | 0 | 1 | 0.0% | 21 | 16 | 45 | 20 | 65 | 46.6% |
| ibis_schemas/snowflake | 1 | 0 | 1 | 100.0% | 17 | 9 | 17 | 0 | 17 | 100.0% |
| ibis_schemas/sqlite | 0 | 0 | 1 | 0.0% | 17 | 17 | 19 | 0 | 19 | 89.4% |
| ibis_schemas/trino | 0 | 0 | 1 | 0.0% | 20 | 15 | 28 | 1 | 29 | 71.4% |
| ibis_schemas/tsql | 0 | 0 | 1 | 0.0% | 11 | 11 | 16 | 0 | 16 | 68.7% |
| informatica_companion | 0 | 0 | 2 | 0.0% | 29 | 29 | 33 | 7 | 40 | 87.8% |
| redshift_utils | 37 | 18 | 79 | 46.8% | 37 | 18 | 79 | 0 | 79 | 46.8% |
| snowflake_quickstarts | 1 | 0 | 25 | 4.0% | 113 | 56 | 165 | 89 | 254 | 68.4% |
| spark_sql_tests | 2 | 0 | 44 | 4.5% | 592 | 480 | 618 | 129 | 747 | 95.7% |
| sqlc/bigquery | 0 | 0 | 2 | 0.0% | 0 | 0 | 2 | 0 | 2 | 0.0% |
| sqlc/clickhouse | 0 | 0 | 2 | 0.0% | 3 | 2 | 3 | 2 | 5 | 100.0% |
| sqlc/duckdb | 0 | 0 | 4 | 0.0% | 2 | 2 | 5 | 6 | 11 | 40.0% |
| sqlc/mysql | 1 | 1 | 9 | 11.1% | 17 | 12 | 21 | 13 | 34 | 80.9% |
| sqlc/postgres | 1 | 1 | 13 | 7.6% | 5 | 5 | 17 | 20 | 37 | 29.4% |
| sqlc/sqlite | 1 | 1 | 9 | 11.1% | 14 | 11 | 21 | 13 | 34 | 66.6% |
| sqlc/tsql | 0 | 0 | 2 | 0.0% | 2 | 2 | 3 | 2 | 5 | 66.6% |
| sqlfluff/ansi | 111 | 111 | 217 | 51.1% | 207 | 207 | 281 | 122 | 403 | 73.6% |
| sqlfluff/bigquery | 34 | 18 | 153 | 22.2% | 145 | 108 | 410 | 196 | 606 | 35.3% |
| sqlfluff/clickhouse | 9 | 6 | 85 | 10.5% | 129 | 99 | 644 | 515 | 1159 | 20.0% |
| sqlfluff/databricks | 8 | 5 | 119 | 6.7% | 94 | 63 | 305 | 630 | 935 | 30.8% |
| sqlfluff/db2 | 6 | 6 | 34 | 17.6% | 41 | 36 | 141 | 263 | 404 | 29.0% |
| sqlfluff/duckdb | 14 | 14 | 69 | 20.2% | 161 | 161 | 342 | 208 | 550 | 47.0% |
| sqlfluff/hive | 7 | 5 | 49 | 14.2% | 30 | 18 | 107 | 22 | 129 | 28.0% |
| sqlfluff/mysql | 9 | 6 | 297 | 3.0% | 96 | 78 | 655 | 422 | 1077 | 14.6% |
| sqlfluff/oracle | 9 | 4 | 110 | 8.1% | 91 | 65 | 399 | 259 | 658 | 22.8% |
| sqlfluff/postgres | 18 | 14 | 244 | 7.3% | 201 | 131 | 698 | 1368 | 2066 | 28.7% |
| sqlfluff/redshift | 9 | 7 | 92 | 9.7% | 107 | 89 | 344 | 421 | 765 | 31.1% |
| sqlfluff/snowflake | 26 | 15 | 303 | 8.5% | 223 | 153 | 792 | 1658 | 2450 | 28.1% |
| sqlfluff/sparksql | 31 | 20 | 146 | 21.2% | 286 | 193 | 547 | 357 | 904 | 52.2% |
| sqlfluff/sqlite | 5 | 3 | 53 | 9.4% | 93 | 50 | 218 | 131 | 349 | 42.6% |
| sqlfluff/teradata | 2 | 2 | 20 | 10.0% | 24 | 22 | 82 | 43 | 125 | 29.2% |
| sqlfluff/trino | 13 | 6 | 40 | 32.5% | 70 | 41 | 105 | 131 | 236 | 66.6% |
| sqlfluff/tsql | 15 | 9 | 220 | 6.8% | 186 | 93 | 666 | 983 | 1649 | 27.9% |
| sqlglot | 1 | 1 | 29 | 3.4% | 167 | 167 | 244 | 18 | 262 | 68.4% |
| trino_sql_tests | 23 | 21 | 125 | 18.4% | 24 | 22 | 126 | 0 | 126 | 19.0% |

## TPC Queries

| Queries and target | Compiled | Total | Rate |
|---|---:|---:|---:|
| tpc-ds/bigquery | 99 | 99 | 100.0% |
| tpc-ds/databricks | 99 | 99 | 100.0% |
| tpc-ds/duckdb | 99 | 99 | 100.0% |
| tpc-ds/postgres | 99 | 99 | 100.0% |
| tpc-ds/snowflake | 98 | 99 | 98.9% |
| tpc-ds/spark | 99 | 99 | 100.0% |
| tpc-ds/trino | 99 | 99 | 100.0% |
| tpc-h/bigquery | 22 | 22 | 100.0% |
| tpc-h/databricks | 22 | 22 | 100.0% |
| tpc-h/duckdb | 22 | 22 | 100.0% |
| tpc-h/postgres | 22 | 22 | 100.0% |
| tpc-h/snowflake | 22 | 22 | 100.0% |
| tpc-h/spark | 22 | 22 | 100.0% |
| tpc-h/trino | 22 | 22 | 100.0% |

## Extracted Expressions

| Language and target | Compiled | Total | Rate | Needs a stage |
|---|---:|---:|---:|---:|
| abap/bigquery | 11 | 17 | 64.7% | 1 |
| abap/databricks | 11 | 17 | 64.7% | 1 |
| abap/duckdb | 11 | 17 | 64.7% | 1 |
| abap/postgres | 11 | 17 | 64.7% | 1 |
| abap/snowflake | 11 | 17 | 64.7% | 1 |
| abap/spark | 11 | 17 | 64.7% | 1 |
| abap/trino | 11 | 17 | 64.7% | 1 |
| atl/bigquery | 22 | 24 | 91.6% | 2 |
| atl/databricks | 22 | 24 | 91.6% | 2 |
| atl/duckdb | 22 | 24 | 91.6% | 2 |
| atl/postgres | 22 | 24 | 91.6% | 2 |
| atl/snowflake | 22 | 24 | 91.6% | 2 |
| atl/spark | 22 | 24 | 91.6% | 2 |
| atl/trino | 22 | 24 | 91.6% | 2 |
| datastage/bigquery | 153 | 171 | 89.4% | 0 |
| datastage/databricks | 167 | 171 | 97.6% | 0 |
| datastage/duckdb | 167 | 171 | 97.6% | 0 |
| datastage/postgres | 167 | 171 | 97.6% | 0 |
| datastage/snowflake | 167 | 171 | 97.6% | 0 |
| datastage/spark | 167 | 171 | 97.6% | 0 |
| datastage/trino | 167 | 171 | 97.6% | 0 |
| dax/bigquery | 2511 | 5502 | 45.6% | 871 |
| dax/databricks | 2511 | 5502 | 45.6% | 871 |
| dax/duckdb | 2511 | 5502 | 45.6% | 871 |
| dax/postgres | 2511 | 5502 | 45.6% | 871 |
| dax/snowflake | 2511 | 5502 | 45.6% | 871 |
| dax/spark | 2511 | 5502 | 45.6% | 871 |
| dax/trino | 2511 | 5502 | 45.6% | 871 |
| informatica/bigquery | 742 | 745 | 99.5% | 0 |
| informatica/databricks | 742 | 745 | 99.5% | 0 |
| informatica/duckdb | 742 | 745 | 99.5% | 0 |
| informatica/postgres | 742 | 745 | 99.5% | 0 |
| informatica/snowflake | 742 | 745 | 99.5% | 0 |
| informatica/spark | 742 | 745 | 99.5% | 0 |
| informatica/trino | 742 | 745 | 99.5% | 0 |
| sapopensql/bigquery | 177 | 324 | 54.6% | 0 |
| sapopensql/databricks | 177 | 324 | 54.6% | 0 |
| sapopensql/duckdb | 177 | 324 | 54.6% | 0 |
| sapopensql/postgres | 177 | 324 | 54.6% | 0 |
| sapopensql/snowflake | 177 | 324 | 54.6% | 0 |
| sapopensql/spark | 177 | 324 | 54.6% | 0 |
| sapopensql/trino | 177 | 324 | 54.6% | 0 |
| ssis/bigquery | 658 | 662 | 99.3% | 0 |
| ssis/databricks | 596 | 662 | 90.0% | 0 |
| ssis/duckdb | 658 | 662 | 99.3% | 0 |
| ssis/postgres | 658 | 662 | 99.3% | 0 |
| ssis/snowflake | 658 | 662 | 99.3% | 0 |
| ssis/spark | 596 | 662 | 90.0% | 0 |
| ssis/trino | 658 | 662 | 99.3% | 0 |

| Power Query input | Compiled | Total | Rate | Needs a stage |
|---|---:|---:|---:|---:|
| extracted partition (stmt) | 4 | 441 | 0.9% | 47 |
| file (expr) | 1 | 459 | 0.2% | 0 |
| file (stmt) | 0 | 459 | 0.0% | 0 |
| row expression | 123 | 327 | 37.6% | 0 |

## Known Round Trip Defects

These sources compile to their own dialect with another meaning. The test suite fails once an entry is fixed, so that the entry is removed.

None.

## Known DuckDB Row Mismatches

These pairs compile to DuckDB, but the output fails there or returns other rows than the `sqlglot` output.

| Dialect | Source | Reason |
|---|---|---|
| spark | `SELECT ARRAY_AGG(x) FILTER (WHERE x = 5) FROM (SELECT 1 UNION ALL SELECT NULL) AS t(x)` | Spark 4.3.0 returns [] on an empty ARRAY_AGG FILTER while sqlglot emits DuckDB ARRAY_AGG(...) returning NULL. |
