# Corpus Coverage

`just coverage` writes this page. Do not edit it by hand. Measured with `sqlglot` 30.41.0 and DuckDB 2.0.1.

A compiled input is one that bloodglot translated. Every other input failed closed with a reason code or needs a stage. Whole-file counts require every statement in a SQL file to compile, while per-statement counts reflect individual statements returned in `statements[]`. Rates are rounded down.

## Summary

| Input | Compiled | Total | Rate |
|---|---:|---:|---:|
| SQL files to their own dialect (whole file) | 785 | 3256 | 24.1% |
| SQL statements to their own dialect (per statement) | 4410 | 18562 | 23.7% |
| SQL files to DuckDB (whole file) | 592 | 3256 | 18.1% |
| SQL statements to DuckDB (per statement) | 3376 | 18562 | 18.1% |
| `sqlglot` sources to their own dialect | 4379 | 7623 | 57.4% |
| `sqlglot` pairs to another dialect | 943 | 4302 | 21.9% |
| TPC queries from DuckDB to seven targets | 847 | 847 | 100.0% |
| Extracted expressions to seven targets | 29360 | 52115 | 56.3% |
| Power Query files, partitions, and row expressions | 139 | 1686 | 8.2% |

## Analytic Queries and Modeled Statements vs Out-of-Scope DDL

Out-of-scope administrative, index, and procedural commands (`CREATE INDEX`, `GRANT`, `REVOKE`, `SHOW`, `SET`, `EXEC`, `MERGE`, `DECLARE`, `CREATE PROCEDURE`, and unmodeled `ALTER` or `DROP` forms) fail closed with `unsupported_statement` by design. Separating those statements shows coverage over analytic queries and modeled DDL, DML, or function statements.

| Sweep | Compiled | Analytic & Modeled | Modeled Rate | Out-of-Scope DDL & Admin | Total |
|---|---:|---:|---:|---:|---:|
| SQL fixture statements (own dialect) | 4410 | 10575 | 41.7% | 7987 | 18562 |
| SQL fixture statements (to DuckDB) | 3376 | 10575 | 31.9% | 7987 | 18562 |
| `sqlglot` sources (own dialect) | 4379 | 6720 | 65.1% | 903 | 7623 |
| `sqlglot` pairs (cross dialect) | 943 | 4228 | 22.3% | 74 | 4302 |

## Fail-Closed Reason Code Breakdown

| Sweep | Failed Closed | Top Reason Codes |
|---|---:|---:|
| SQL fixture files (own dialect, whole file) | 2471 | `unsupported_statement` (1108), `parse_unexpected_token` (424), `unsupported_construct` (328), `lex_invalid_character` (323), `parse_incomplete` (242), `type_unsupported` (42), other (4) |
| SQL fixture statements (own dialect, per statement) | 14152 | `unsupported_statement` (7987), `parse_unexpected_token` (2499), `unsupported_construct` (2287), `parse_incomplete` (855), `lex_invalid_character` (323), `type_unsupported` (196), other (5) |
| SQL fixture statements (to DuckDB, per statement) | 15186 | `unsupported_statement` (7987), `unsupported_construct` (2760), `parse_unexpected_token` (2499), `parse_incomplete` (855), `function_unsupported` (405), `lex_invalid_character` (323), other (357) |
| `sqlglot` sources (own dialect) | 3244 | `unsupported_statement` (903), `unsupported_construct` (784), `parse_unexpected_token` (614), `parse_incomplete` (432), `lex_invalid_character` (350), `type_unsupported` (144), other (17) |
| `sqlglot` pairs (cross dialect) | 3359 | `function_unsupported` (1981), `unsupported_construct` (666), `parse_unexpected_token` (173), `parse_incomplete` (144), `type_unsupported` (104), `lex_invalid_character` (92), other (199) |
| TPC queries (to seven targets) | 4 | `operator_ambiguous` (4) |
| Extracted expressions (to seven targets) | 6382 | `function_unsupported` (3104), `unsupported_construct` (1295), `name_unresolved` (1211), `arity_invalid` (399), `parse_unexpected_token` (133), `operator_ambiguous` (131), other (109) |
| Power Query files (expr, to DuckDB) | 449 | `unsupported_construct` (304), `parse_unexpected_token` (78), `function_unsupported` (62), `parse_incomplete` (2), `lex_invalid_character` (2), `dependency_cycle` (1) |
| Power Query files and partitions (stmt, to DuckDB) | 627 | `unsupported_construct` (445), `function_unsupported` (90), `parse_unexpected_token` (78), `parse_incomplete` (11), `lex_invalid_character` (2), `dependency_cycle` (1) |

## `sqlglot` Sources by Dialect

`Own dialect` counts unique source texts that compile back to their dialect. `As target` counts unique pairs that compile to the dialect from a different one. `Equal rows` counts pairs from the dialect to DuckDB that return the same rows as the `sqlglot` output. Only pairs that read no table and return stable rows are compared.

| Dialect | Own dialect | Sources | Rate | As target | Pairs | Rate | Equal rows | Compared |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| athena | 28 | 55 | 50.9% | 0 | 3 | 0.0% | 0 | 0 |
| bigquery | 483 | 753 | 64.1% | 71 | 380 | 18.6% | 21 | 21 |
| clickhouse | 206 | 458 | 44.9% | 29 | 127 | 22.8% | 3 | 3 |
| databricks | 129 | 243 | 53.0% | 44 | 174 | 25.2% | 1 | 1 |
| duckdb | 566 | 796 | 71.1% | 193 | 1147 | 16.8% | 0 | 0 |
| hive | 90 | 194 | 46.3% | 65 | 264 | 24.6% | 6 | 6 |
| mysql | 212 | 567 | 37.3% | 40 | 145 | 27.5% | 2 | 2 |
| oracle | 94 | 282 | 33.3% | 13 | 63 | 20.6% | 1 | 1 |
| postgres | 335 | 707 | 47.3% | 71 | 276 | 25.7% | 2 | 2 |
| presto | 190 | 262 | 72.5% | 86 | 323 | 26.6% | 4 | 4 |
| redshift | 99 | 193 | 51.2% | 8 | 61 | 13.1% | 2 | 2 |
| snowflake | 1054 | 1577 | 66.8% | 63 | 348 | 18.1% | 49 | 49 |
| spark | 274 | 406 | 67.4% | 153 | 547 | 27.9% | 13 | 14 |
| spark2 | 12 | 15 | 80.0% | 15 | 48 | 31.2% | 0 | 0 |
| sqlite | 132 | 219 | 60.2% | 29 | 135 | 21.4% | 1 | 1 |
| teradata | 86 | 187 | 45.9% | 12 | 50 | 24.0% | 1 | 1 |
| trino | 135 | 245 | 55.1% | 13 | 77 | 16.8% | 0 | 0 |
| tsql | 254 | 464 | 54.7% | 38 | 134 | 28.3% | 3 | 3 |

These counts leave out unique sources in languages that the SQL parser does not read: `dax` (11), `doris` (4), `dremio` (2), `drill` (4), `exasol` (1), `fabric` (47), `generic` (66), `singlestore` (1), `starrocks` (5), `tableau` (7).

## SQL Files by Source (Whole-File and Per-Statement)

| Source | Own files | DuckDB files | Files | Own file rate | Own stmts | DuckDB stmts | Modeled stmts | DDL/Admin | Total stmts | Own modeled rate |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| analysis_services_tsql | 2 | 2 | 8 | 25.0% | 4 | 4 | 9 | 1 | 10 | 44.4% |
| bigquery_utils | 19 | 1 | 55 | 34.5% | 36 | 13 | 79 | 26 | 105 | 45.5% |
| clickhouse_examples/clickhouse | 26 | 2 | 67 | 38.8% | 62 | 38 | 67 | 92 | 159 | 92.5% |
| clickhouse_examples/postgres | 4 | 3 | 4 | 100.0% | 31 | 26 | 31 | 0 | 31 | 100.0% |
| datafusion_sqlparser | 145 | 121 | 321 | 45.1% | 152 | 126 | 317 | 181 | 498 | 47.9% |
| duckdb_benchmarks | 164 | 164 | 171 | 95.9% | 226 | 226 | 248 | 45 | 293 | 91.1% |
| fabric_samples | 0 | 0 | 5 | 0.0% | 4 | 4 | 15 | 8 | 23 | 26.6% |
| hive_metastore/hive | 0 | 0 | 4 | 0.0% | 41 | 24 | 43 | 76 | 119 | 95.3% |
| hive_metastore/mysql | 0 | 0 | 4 | 0.0% | 22 | 21 | 111 | 32 | 143 | 19.8% |
| hive_metastore/oracle | 1 | 0 | 4 | 25.0% | 84 | 34 | 205 | 80 | 285 | 40.9% |
| hive_metastore/postgres | 1 | 0 | 4 | 25.0% | 105 | 99 | 214 | 73 | 287 | 49.0% |
| hive_metastore/tsql | 1 | 0 | 4 | 25.0% | 91 | 87 | 102 | 189 | 291 | 89.2% |
| ibis_schemas/clickhouse | 0 | 0 | 1 | 0.0% | 7 | 2 | 7 | 13 | 20 | 100.0% |
| ibis_schemas/duckdb | 1 | 1 | 1 | 100.0% | 15 | 15 | 15 | 0 | 15 | 100.0% |
| ibis_schemas/mysql | 0 | 0 | 1 | 0.0% | 12 | 11 | 19 | 0 | 19 | 63.1% |
| ibis_schemas/oracle | 0 | 0 | 1 | 0.0% | 11 | 11 | 16 | 1 | 17 | 68.7% |
| ibis_schemas/postgres | 0 | 0 | 1 | 0.0% | 21 | 16 | 45 | 20 | 65 | 46.6% |
| ibis_schemas/snowflake | 1 | 0 | 1 | 100.0% | 17 | 9 | 17 | 0 | 17 | 100.0% |
| ibis_schemas/sqlite | 0 | 0 | 1 | 0.0% | 18 | 18 | 19 | 0 | 19 | 94.7% |
| ibis_schemas/trino | 0 | 0 | 1 | 0.0% | 20 | 15 | 28 | 1 | 29 | 71.4% |
| ibis_schemas/tsql | 0 | 0 | 1 | 0.0% | 11 | 11 | 16 | 0 | 16 | 68.7% |
| informatica_companion | 0 | 0 | 2 | 0.0% | 29 | 29 | 36 | 4 | 40 | 80.5% |
| redshift_utils | 37 | 18 | 79 | 46.8% | 37 | 18 | 79 | 0 | 79 | 46.8% |
| snowflake_quickstarts | 2 | 0 | 25 | 8.0% | 150 | 67 | 167 | 87 | 254 | 89.8% |
| spark_sql_tests | 2 | 0 | 44 | 4.5% | 592 | 478 | 618 | 129 | 747 | 95.7% |
| sqlc/bigquery | 0 | 0 | 2 | 0.0% | 0 | 0 | 2 | 0 | 2 | 0.0% |
| sqlc/clickhouse | 0 | 0 | 2 | 0.0% | 3 | 2 | 3 | 2 | 5 | 100.0% |
| sqlc/duckdb | 0 | 0 | 4 | 0.0% | 2 | 2 | 5 | 6 | 11 | 40.0% |
| sqlc/mysql | 6 | 1 | 9 | 66.6% | 28 | 22 | 32 | 2 | 34 | 87.5% |
| sqlc/postgres | 2 | 1 | 13 | 15.3% | 10 | 7 | 27 | 10 | 37 | 37.0% |
| sqlc/sqlite | 6 | 1 | 9 | 66.6% | 26 | 19 | 32 | 2 | 34 | 81.2% |
| sqlc/tsql | 1 | 0 | 2 | 50.0% | 4 | 3 | 4 | 1 | 5 | 100.0% |
| sqlfluff/ansi | 117 | 117 | 217 | 53.9% | 221 | 221 | 296 | 107 | 403 | 74.6% |
| sqlfluff/bigquery | 34 | 18 | 153 | 22.2% | 147 | 110 | 432 | 174 | 606 | 34.0% |
| sqlfluff/clickhouse | 9 | 6 | 85 | 10.5% | 129 | 99 | 644 | 515 | 1159 | 20.0% |
| sqlfluff/databricks | 8 | 5 | 119 | 6.7% | 106 | 70 | 371 | 564 | 935 | 28.5% |
| sqlfluff/db2 | 6 | 6 | 34 | 17.6% | 50 | 43 | 229 | 175 | 404 | 21.8% |
| sqlfluff/duckdb | 14 | 14 | 69 | 20.2% | 170 | 170 | 348 | 202 | 550 | 48.8% |
| sqlfluff/hive | 7 | 5 | 49 | 14.2% | 30 | 18 | 107 | 22 | 129 | 28.0% |
| sqlfluff/mysql | 10 | 6 | 297 | 3.3% | 113 | 88 | 779 | 298 | 1077 | 14.5% |
| sqlfluff/oracle | 9 | 4 | 110 | 8.1% | 96 | 70 | 431 | 227 | 658 | 22.2% |
| sqlfluff/postgres | 18 | 14 | 244 | 7.3% | 210 | 139 | 750 | 1316 | 2066 | 28.0% |
| sqlfluff/redshift | 9 | 7 | 92 | 9.7% | 124 | 101 | 384 | 381 | 765 | 32.2% |
| sqlfluff/snowflake | 27 | 16 | 303 | 8.9% | 245 | 170 | 986 | 1464 | 2450 | 24.8% |
| sqlfluff/sparksql | 33 | 21 | 146 | 22.6% | 302 | 205 | 647 | 257 | 904 | 46.6% |
| sqlfluff/sqlite | 8 | 3 | 53 | 15.0% | 106 | 58 | 247 | 102 | 349 | 42.9% |
| sqlfluff/teradata | 2 | 2 | 20 | 10.0% | 28 | 26 | 87 | 38 | 125 | 32.1% |
| sqlfluff/trino | 13 | 6 | 40 | 32.5% | 75 | 45 | 132 | 104 | 236 | 56.8% |
| sqlfluff/tsql | 16 | 9 | 220 | 7.2% | 194 | 99 | 703 | 946 | 1649 | 27.5% |
| sqlglot | 1 | 1 | 29 | 3.4% | 169 | 169 | 248 | 14 | 262 | 68.1% |
| trino_sql_tests | 23 | 17 | 125 | 18.4% | 24 | 18 | 126 | 0 | 126 | 19.0% |

## TPC Queries

| Queries and target | Compiled | Total | Rate |
|---|---:|---:|---:|
| tpc-ds/bigquery | 99 | 99 | 100.0% |
| tpc-ds/databricks | 99 | 99 | 100.0% |
| tpc-ds/duckdb | 99 | 99 | 100.0% |
| tpc-ds/postgres | 99 | 99 | 100.0% |
| tpc-ds/snowflake | 99 | 99 | 100.0% |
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
| datastage/bigquery | 152 | 171 | 88.8% | 0 |
| datastage/databricks | 166 | 171 | 97.0% | 0 |
| datastage/duckdb | 166 | 171 | 97.0% | 0 |
| datastage/postgres | 166 | 171 | 97.0% | 0 |
| datastage/snowflake | 166 | 171 | 97.0% | 0 |
| datastage/spark | 166 | 171 | 97.0% | 0 |
| datastage/trino | 166 | 171 | 97.0% | 0 |
| dax/bigquery | 2440 | 5502 | 44.3% | 2336 |
| dax/databricks | 2440 | 5502 | 44.3% | 2336 |
| dax/duckdb | 2440 | 5502 | 44.3% | 2336 |
| dax/postgres | 2440 | 5502 | 44.3% | 2336 |
| dax/snowflake | 2440 | 5502 | 44.3% | 2336 |
| dax/spark | 2440 | 5502 | 44.3% | 2336 |
| dax/trino | 2440 | 5502 | 44.3% | 2336 |
| informatica/bigquery | 742 | 745 | 99.5% | 0 |
| informatica/databricks | 742 | 745 | 99.5% | 0 |
| informatica/duckdb | 742 | 745 | 99.5% | 0 |
| informatica/postgres | 742 | 745 | 99.5% | 0 |
| informatica/snowflake | 742 | 745 | 99.5% | 0 |
| informatica/spark | 742 | 745 | 99.5% | 0 |
| informatica/trino | 742 | 745 | 99.5% | 0 |
| sapopensql/bigquery | 175 | 324 | 54.0% | 0 |
| sapopensql/databricks | 175 | 324 | 54.0% | 0 |
| sapopensql/duckdb | 175 | 324 | 54.0% | 0 |
| sapopensql/postgres | 175 | 324 | 54.0% | 0 |
| sapopensql/snowflake | 175 | 324 | 54.0% | 0 |
| sapopensql/spark | 175 | 324 | 54.0% | 0 |
| sapopensql/trino | 175 | 324 | 54.0% | 0 |
| ssis/bigquery | 658 | 662 | 99.3% | 0 |
| ssis/databricks | 596 | 662 | 90.0% | 0 |
| ssis/duckdb | 658 | 662 | 99.3% | 0 |
| ssis/postgres | 658 | 662 | 99.3% | 0 |
| ssis/snowflake | 658 | 662 | 99.3% | 0 |
| ssis/spark | 596 | 662 | 90.0% | 0 |
| ssis/trino | 658 | 662 | 99.3% | 0 |

| Power Query input | Compiled | Total | Rate | Needs a stage |
|---|---:|---:|---:|---:|
| extracted partition (stmt) | 5 | 441 | 1.1% | 255 |
| file (expr) | 1 | 459 | 0.2% | 9 |
| file (stmt) | 0 | 459 | 0.0% | 13 |
| row expression | 133 | 327 | 40.6% | 0 |

## Known Round Trip Defects

These sources compile to their own dialect with another meaning. The test suite fails once an entry is fixed, so that the entry is removed.

None.

## Known DuckDB Row Mismatches

These pairs compile to DuckDB, but the output fails there or returns other rows than the `sqlglot` output.

| Dialect | Source | Reason |
|---|---|---|
| spark | `SELECT ARRAY_AGG(x) FILTER (WHERE x = 5) FROM (SELECT 1 UNION ALL SELECT NULL) AS t(x)` | Spark 4.3.0 returns [] on an empty ARRAY_AGG FILTER while sqlglot emits DuckDB ARRAY_AGG(...) returning NULL. |
