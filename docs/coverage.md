# Corpus Coverage

`just coverage` writes this page. Do not edit it by hand. Measured with `sqlglot` 30.41.0 and DuckDB 2.0.1.

A compiled input is one that bloodglot translated. Every other input failed closed with a reason code or needs a stage. Whole-file counts require every statement in a SQL file to compile, while per-statement counts reflect individual statements returned in `statements[]`. Rates are rounded down.

## Summary

| Input | Compiled | Total | Rate |
|---|---:|---:|---:|
| SQL files to their own dialect (whole file) | 693 | 3256 | 21.2% |
| SQL statements to their own dialect (per statement) | 3473 | 18562 | 18.7% |
| SQL files to DuckDB (whole file) | 535 | 3256 | 16.4% |
| SQL statements to DuckDB (per statement) | 2649 | 18562 | 14.2% |
| `sqlglot` sources to their own dialect | 4242 | 7623 | 55.6% |
| `sqlglot` pairs to another dialect | 900 | 4302 | 20.9% |
| TPC queries from DuckDB to seven targets | 846 | 847 | 99.8% |
| Extracted expressions to seven targets | 29689 | 52115 | 56.9% |
| Power Query files and row expressions | 120 | 786 | 15.2% |

## Analytic Queries and Modeled Statements vs Out-of-Scope DDL

Out-of-scope DDL and administrative commands (`CREATE TABLE (...)`, `ALTER`, `DROP`, `GRANT`, `SET`, `EXEC`, `MERGE`, `UPDATE`, `DELETE`, `DECLARE`, and session commands) fail closed with `unsupported_statement` by design. Separating those statements shows coverage over analytic queries and modeled write or function statements.

| Sweep | Compiled | Analytic & Modeled | Modeled Rate | Out-of-Scope DDL & Admin | Total |
|---|---:|---:|---:|---:|---:|
| SQL fixture statements (own dialect) | 3473 | 7963 | 43.6% | 10599 | 18562 |
| SQL fixture statements (to DuckDB) | 2649 | 7963 | 33.2% | 10599 | 18562 |
| `sqlglot` sources (own dialect) | 4242 | 6167 | 68.7% | 1456 | 7623 |
| `sqlglot` pairs (cross dialect) | 900 | 4076 | 22.0% | 226 | 4302 |

## Fail-Closed Reason Code Breakdown

| Sweep | Failed Closed | Top Reason Codes |
|---|---:|---:|
| SQL fixture files (own dialect, whole file) | 2563 | `unsupported_statement` (1410), `parse_unexpected_token` (390), `lex_invalid_character` (323), `parse_incomplete` (240), `unsupported_construct` (179), `type_unsupported` (17), other (4) |
| SQL fixture statements (own dialect, per statement) | 15089 | `unsupported_statement` (10599), `parse_unexpected_token` (2309), `unsupported_construct` (924), `parse_incomplete` (854), `lex_invalid_character` (323), `type_unsupported` (75), other (5) |
| SQL fixture statements (to DuckDB, per statement) | 15913 | `unsupported_statement` (10599), `parse_unexpected_token` (2309), `unsupported_construct` (1293), `parse_incomplete` (854), `function_unsupported` (398), `lex_invalid_character` (323), other (137) |
| `sqlglot` sources (own dialect) | 3381 | `unsupported_statement` (1456), `parse_unexpected_token` (590), `parse_incomplete` (432), `unsupported_construct` (425), `lex_invalid_character` (342), `type_unsupported` (119), other (17) |
| `sqlglot` pairs (cross dialect) | 3402 | `function_unsupported` (1980), `unsupported_construct` (610), `unsupported_statement` (226), `parse_unexpected_token` (162), `parse_incomplete` (144), `lex_invalid_character` (92), other (188) |
| TPC queries (to seven targets) | 1 | `operator_ambiguous` (1) |
| Extracted expressions (to seven targets) | 20298 | `function_unsupported` (17381), `name_unresolved` (1211), `parse_unexpected_token` (924), `parse_incomplete` (364), `operator_ambiguous` (124), `unsupported_construct` (84), other (210) |
| Power Query files (to DuckDB) | 456 | `lex_invalid_character` (379), `parse_unexpected_token` (42), `function_unsupported` (29), `parse_incomplete` (3), `lex_unterminated` (3) |

## `sqlglot` Sources by Dialect

`Own dialect` counts unique source texts that compile back to their dialect. `As target` counts unique pairs that compile to the dialect from a different one. `Equal rows` counts pairs from the dialect to DuckDB that return the same rows as the `sqlglot` output. Only pairs that read no table and return stable rows are compared.

| Dialect | Own dialect | Sources | Rate | As target | Pairs | Rate | Equal rows | Compared |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| athena | 22 | 55 | 40.0% | 0 | 3 | 0.0% | 0 | 0 |
| bigquery | 471 | 753 | 62.5% | 70 | 380 | 18.4% | 21 | 21 |
| clickhouse | 206 | 458 | 44.9% | 29 | 127 | 22.8% | 3 | 3 |
| databricks | 124 | 243 | 51.0% | 43 | 174 | 24.7% | 1 | 1 |
| duckdb | 564 | 796 | 70.8% | 185 | 1147 | 16.1% | 0 | 0 |
| hive | 88 | 194 | 45.3% | 62 | 264 | 23.4% | 6 | 6 |
| mysql | 193 | 567 | 34.0% | 36 | 145 | 24.8% | 2 | 2 |
| oracle | 93 | 282 | 32.9% | 11 | 63 | 17.4% | 1 | 1 |
| postgres | 305 | 707 | 43.1% | 64 | 276 | 23.1% | 2 | 2 |
| presto | 188 | 262 | 71.7% | 84 | 323 | 26.0% | 4 | 4 |
| redshift | 92 | 193 | 47.6% | 6 | 61 | 9.8% | 2 | 2 |
| snowflake | 1040 | 1577 | 65.9% | 60 | 348 | 17.2% | 49 | 49 |
| spark | 269 | 406 | 66.2% | 152 | 547 | 27.7% | 13 | 14 |
| spark2 | 12 | 15 | 80.0% | 14 | 48 | 29.1% | 0 | 0 |
| sqlite | 122 | 219 | 55.7% | 25 | 135 | 18.5% | 1 | 1 |
| teradata | 80 | 187 | 42.7% | 12 | 50 | 24.0% | 1 | 1 |
| trino | 131 | 245 | 53.4% | 13 | 77 | 16.8% | 0 | 0 |
| tsql | 242 | 464 | 52.1% | 34 | 134 | 25.3% | 3 | 3 |

These counts leave out unique sources in languages that the SQL parser does not read: `dax` (11), `doris` (4), `dremio` (2), `drill` (4), `exasol` (1), `fabric` (47), `generic` (66), `singlestore` (1), `starrocks` (5), `tableau` (7).

## SQL Files by Source (Whole-File and Per-Statement)

| Source | Own files | DuckDB files | Files | Own file rate | Own stmts | DuckDB stmts | Modeled stmts | DDL/Admin | Total stmts | Own modeled rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| analysis_services_tsql | 2 | 2 | 8 | 25.0% | 4 | 4 | 5 | 5 | 10 | 80.0% |
| bigquery_utils | 19 | 1 | 55 | 34.5% | 35 | 13 | 75 | 30 | 105 | 46.6% |
| clickhouse_examples/clickhouse | 26 | 2 | 67 | 38.8% | 62 | 38 | 67 | 92 | 159 | 92.5% |
| clickhouse_examples/postgres | 1 | 1 | 4 | 25.0% | 10 | 10 | 10 | 21 | 31 | 100.0% |
| datafusion_sqlparser | 116 | 96 | 321 | 36.1% | 121 | 99 | 253 | 245 | 498 | 47.8% |
| duckdb_benchmarks | 161 | 161 | 171 | 94.1% | 164 | 164 | 186 | 107 | 293 | 88.1% |
| fabric_samples | 0 | 0 | 5 | 0.0% | 4 | 4 | 12 | 11 | 23 | 33.3% |
| hive_metastore/hive | 0 | 0 | 4 | 0.0% | 32 | 15 | 34 | 85 | 119 | 94.1% |
| hive_metastore/mysql | 0 | 0 | 4 | 0.0% | 15 | 15 | 15 | 128 | 143 | 100.0% |
| hive_metastore/oracle | 0 | 0 | 4 | 0.0% | 15 | 15 | 15 | 270 | 285 | 100.0% |
| hive_metastore/postgres | 0 | 0 | 4 | 0.0% | 15 | 15 | 15 | 272 | 287 | 100.0% |
| hive_metastore/tsql | 0 | 0 | 4 | 0.0% | 15 | 15 | 15 | 276 | 291 | 100.0% |
| ibis_schemas/clickhouse | 0 | 0 | 1 | 0.0% | 7 | 2 | 7 | 13 | 20 | 100.0% |
| ibis_schemas/duckdb | 0 | 0 | 1 | 0.0% | 8 | 8 | 8 | 7 | 15 | 100.0% |
| ibis_schemas/mysql | 0 | 0 | 1 | 0.0% | 3 | 3 | 3 | 16 | 19 | 100.0% |
| ibis_schemas/oracle | 0 | 0 | 1 | 0.0% | 0 | 0 | 2 | 15 | 17 | 0.0% |
| ibis_schemas/postgres | 0 | 0 | 1 | 0.0% | 8 | 7 | 11 | 54 | 65 | 72.7% |
| ibis_schemas/snowflake | 0 | 0 | 1 | 0.0% | 6 | 2 | 6 | 11 | 17 | 100.0% |
| ibis_schemas/sqlite | 0 | 0 | 1 | 0.0% | 3 | 3 | 3 | 16 | 19 | 100.0% |
| ibis_schemas/trino | 0 | 0 | 1 | 0.0% | 10 | 7 | 11 | 18 | 29 | 90.9% |
| ibis_schemas/tsql | 0 | 0 | 1 | 0.0% | 2 | 2 | 7 | 9 | 16 | 28.5% |
| informatica_companion | 0 | 0 | 2 | 0.0% | 10 | 10 | 10 | 30 | 40 | 100.0% |
| redshift_utils | 37 | 18 | 79 | 46.8% | 37 | 18 | 79 | 0 | 79 | 46.8% |
| snowflake_quickstarts | 1 | 0 | 25 | 4.0% | 71 | 31 | 77 | 177 | 254 | 92.2% |
| spark_sql_tests | 2 | 0 | 44 | 4.5% | 583 | 474 | 609 | 138 | 747 | 95.7% |
| sqlc/bigquery | 0 | 0 | 2 | 0.0% | 0 | 0 | 1 | 1 | 2 | 0.0% |
| sqlc/clickhouse | 0 | 0 | 2 | 0.0% | 3 | 2 | 3 | 2 | 5 | 100.0% |
| sqlc/duckdb | 0 | 0 | 4 | 0.0% | 0 | 0 | 2 | 9 | 11 | 0.0% |
| sqlc/mysql | 0 | 0 | 9 | 0.0% | 16 | 11 | 16 | 18 | 34 | 100.0% |
| sqlc/postgres | 0 | 0 | 13 | 0.0% | 0 | 0 | 6 | 31 | 37 | 0.0% |
| sqlc/sqlite | 0 | 0 | 9 | 0.0% | 13 | 10 | 16 | 18 | 34 | 81.2% |
| sqlc/tsql | 0 | 0 | 2 | 0.0% | 2 | 2 | 2 | 3 | 5 | 100.0% |
| sqlfluff/ansi | 102 | 102 | 217 | 47.0% | 196 | 196 | 256 | 147 | 403 | 76.5% |
| sqlfluff/bigquery | 32 | 18 | 153 | 20.9% | 134 | 102 | 385 | 221 | 606 | 34.8% |
| sqlfluff/clickhouse | 9 | 6 | 85 | 10.5% | 119 | 89 | 526 | 633 | 1159 | 22.6% |
| sqlfluff/databricks | 8 | 4 | 119 | 6.7% | 87 | 54 | 274 | 661 | 935 | 31.7% |
| sqlfluff/db2 | 6 | 6 | 34 | 17.6% | 41 | 36 | 95 | 309 | 404 | 43.1% |
| sqlfluff/duckdb | 14 | 14 | 69 | 20.2% | 144 | 144 | 316 | 234 | 550 | 45.5% |
| sqlfluff/hive | 7 | 5 | 49 | 14.2% | 28 | 16 | 93 | 36 | 129 | 30.1% |
| sqlfluff/mysql | 9 | 6 | 297 | 3.0% | 91 | 74 | 604 | 473 | 1077 | 15.0% |
| sqlfluff/oracle | 9 | 4 | 110 | 8.1% | 91 | 65 | 377 | 281 | 658 | 24.1% |
| sqlfluff/postgres | 17 | 13 | 244 | 6.9% | 181 | 116 | 625 | 1441 | 2066 | 28.9% |
| sqlfluff/redshift | 8 | 6 | 92 | 8.6% | 101 | 83 | 309 | 456 | 765 | 32.6% |
| sqlfluff/snowflake | 22 | 13 | 303 | 7.2% | 213 | 145 | 754 | 1696 | 2450 | 28.2% |
| sqlfluff/sparksql | 27 | 16 | 146 | 18.4% | 251 | 174 | 490 | 414 | 904 | 51.2% |
| sqlfluff/sqlite | 5 | 3 | 53 | 9.4% | 79 | 39 | 155 | 194 | 349 | 50.9% |
| sqlfluff/teradata | 2 | 2 | 20 | 10.0% | 23 | 21 | 79 | 46 | 125 | 29.1% |
| sqlfluff/trino | 12 | 5 | 40 | 30.0% | 66 | 37 | 95 | 141 | 236 | 69.4% |
| sqlfluff/tsql | 15 | 9 | 220 | 6.8% | 165 | 72 | 581 | 1068 | 1649 | 28.3% |
| sqlglot | 1 | 1 | 29 | 3.4% | 165 | 165 | 242 | 20 | 262 | 68.1% |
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
| datastage/databricks | 153 | 171 | 89.4% | 0 |
| datastage/duckdb | 153 | 171 | 89.4% | 0 |
| datastage/postgres | 153 | 171 | 89.4% | 0 |
| datastage/snowflake | 153 | 171 | 89.4% | 0 |
| datastage/spark | 153 | 171 | 89.4% | 0 |
| datastage/trino | 153 | 171 | 89.4% | 0 |
| dax/bigquery | 2511 | 5502 | 45.6% | 301 |
| dax/databricks | 2511 | 5502 | 45.6% | 301 |
| dax/duckdb | 2511 | 5502 | 45.6% | 301 |
| dax/postgres | 2511 | 5502 | 45.6% | 301 |
| dax/snowflake | 2511 | 5502 | 45.6% | 301 |
| dax/spark | 2511 | 5502 | 45.6% | 301 |
| dax/trino | 2511 | 5502 | 45.6% | 301 |
| informatica/bigquery | 742 | 745 | 99.5% | 0 |
| informatica/databricks | 742 | 745 | 99.5% | 0 |
| informatica/duckdb | 742 | 745 | 99.5% | 0 |
| informatica/postgres | 742 | 745 | 99.5% | 0 |
| informatica/snowflake | 742 | 745 | 99.5% | 0 |
| informatica/spark | 742 | 745 | 99.5% | 0 |
| informatica/trino | 742 | 745 | 99.5% | 0 |
| sapopensql/bigquery | 162 | 324 | 50.0% | 0 |
| sapopensql/databricks | 162 | 324 | 50.0% | 0 |
| sapopensql/duckdb | 162 | 324 | 50.0% | 0 |
| sapopensql/postgres | 162 | 324 | 50.0% | 0 |
| sapopensql/snowflake | 162 | 324 | 50.0% | 0 |
| sapopensql/spark | 162 | 324 | 50.0% | 0 |
| sapopensql/trino | 162 | 324 | 50.0% | 0 |
| ssis/bigquery | 658 | 662 | 99.3% | 0 |
| ssis/databricks | 596 | 662 | 90.0% | 0 |
| ssis/duckdb | 658 | 662 | 99.3% | 0 |
| ssis/postgres | 658 | 662 | 99.3% | 0 |
| ssis/snowflake | 658 | 662 | 99.3% | 0 |
| ssis/spark | 596 | 662 | 90.0% | 0 |
| ssis/trino | 658 | 662 | 99.3% | 0 |

| Power Query input | Compiled | Total | Rate |
|---|---:|---:|---:|
| file | 3 | 459 | 0.6% |
| row expression | 117 | 327 | 35.7% |

## Known Round Trip Defects

These sources compile to their own dialect with another meaning. The test suite fails once an entry is fixed, so that the entry is removed.

None.

## Known DuckDB Row Mismatches

These pairs compile to DuckDB, but the output fails there or returns other rows than the `sqlglot` output.

| Dialect | Source | Reason |
|---|---|---|
| spark | `SELECT ARRAY_AGG(x) FILTER (WHERE x = 5) FROM (SELECT 1 UNION ALL SELECT NULL) AS t(x)` | Spark 4.3.0 returns [] on an empty ARRAY_AGG FILTER while sqlglot emits DuckDB ARRAY_AGG(...) returning NULL. |
