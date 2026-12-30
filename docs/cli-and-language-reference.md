# CLI and Language Reference

This page lists the Bloodglot CLI subcommands, flags, JSON request and response fields, status values, `ReasonCode` values, input and execution limits, and cross-dialect lowering rules.

## Commands and Flags

```text
bloodglot <command> [options] [input]
bloodglot --help | -h | help
bloodglot --version | -V | version
```

### Input Resolution

- For `transpile`, `lineage`, and `fingerprint`, Bloodglot reads `-f <path>` / `--file <path>` when passed (`-` reads `stdin`), or compiles the positional `[input]` argument when present. If neither `--file` nor a positional argument is supplied, Bloodglot reads the entire input from `stdin`. When `--from` is omitted with `--file <path>`, Bloodglot infers `(source_lang, mode)` from `.sql` (`duckdb`, `stmt`), `.pq` or `.m` (`m_query`, `stmt`), `.dax` (`dax`, `expr`), and `.abap` (`abap`, `stmt`).
- For `batch` (alias `batch-eval`), passing `-f` / `--file <path>`, `--dir <path>`, or positional file and directory paths scans regular `.sql`, `.pq`, `.m`, `.dax`, and `.abap` files in deterministic lexicographic order (skipping hidden folders, build directories, and multi-object container archives such as `.atl`, `.dsx`, `.dtsx`, `.xml`, `.pbix`, and `.zip`) and emits either JSON Lines or Arrow IPC (`--ipc`). Without file or directory arguments, JSON Lines is the default `stdin` wire format without requiring `--jsonl`: Bloodglot reads newline-delimited UTF-8 JSON objects from `stdin`, skips blank or whitespace-only lines, and writes one compact JSON object line per non-empty input line to `stdout` (or to `--out <path>`). Passing `--jsonl` is accepted as a backward-compatible no-op.
- For `batch --ipc` (alias `batch-eval --ipc`), Bloodglot reads an Apache Arrow IPC stream from `stdin` and writes the selected flat Arrow IPC output table to `stdout` by default (`--out -`) or to `--out <path>`. Input streams must include a `text` or `expression` column (so `bloodpbi` `expressions` streams pipe directly without renaming) and may include `id`, `source_lang`, `mode`, `target_dialect`, `column_types` (or `column_types_json`), `schemas` (or `schemas_json`), `params` (or `params_json`), and `secret_params` (or `secret_params_json`). Malformed JSON metadata cells fail closed on that row with `reason_code = "invalid_request"`.

### Subcommands and Exit Codes

| Subcommand | Output on `stdout` | Exit Code `0` | Exit Code `1` |
|---|---|---|---|
| `transpile` | Lowered target SQL on `compiled` or `needs_stage`, or `error: <reason_code>` (plus detail for `unsupported_dialect`) on `failed_closed`. | Compilation returned `compiled` or `needs_stage`. | Compilation returned `failed_closed` (including source-only `--to` targets without `--allow-unverified-target`), or a CLI flag or target dialect argument was invalid. |
| `lineage` | One compact JSON response object matching the `batch` schema with `"id": "cli"`. | Source parsing succeeded when `--to` was omitted (defaulting to the source dialect if it is a Tier 1 target, else `duckdb`), or explicit target compilation succeeded. | Source parsing failed, an explicit `--to` target failed closed (including source-only targets without `--allow-unverified-target`), or a CLI flag or JSON option was invalid. |
| `fingerprint` | 64-character lowercase SHA-256 hex digest whenever all source statements parsed cleanly, or `error: <reason_code>` otherwise. | All source statements parsed cleanly, even if cross-dialect target lowering failed closed. | Source parsing failed, or a CLI flag or argument was invalid. |
| `batch` (`batch-eval`) | One compact JSON response line per non-empty request line on `stdin` or per scanned file (or written to `--out <path>`). A path selected more than once is evaluated once. An unreadable file, subdirectory, or broken source symlink returns a `failed_closed` line with `invalid_request`. | Every request line or file was evaluated, even when some returned `failed_closed`. | Unknown flag, missing `--file` or `--dir` path, unverified `--to` target without `--allow-unverified-target`, or output write failure (message on `stderr`). |
| `batch --ipc` (`batch-eval --ipc`) | Binary Apache Arrow IPC stream on `stdout` (default) or written to `--out <path>`. | Arrow IPC stream was evaluated and written cleanly. | Malformed Arrow IPC stream, unrecognized or unverified `--to` target dialect without `--allow-unverified-target`, unknown `--table`, or write failure. |
| `languages [--json]` | Three-tier text catalog, or structured JSON catalog when `--json` is passed. | Catalog printed successfully. | Unknown flag passed to `languages`. |
| `--help`, `-h`, `help` | Usage summary covering subcommands and flags. | Help text printed successfully. | Not applicable (passing zero arguments prints a one-line usage message and exits `1`). |
| `--version`, `-V`, `version` | Release version string (`bloodglot 0.2.0`). | Version printed successfully. | Not applicable. |

Passing `--help` or `-h` after any subcommand prints the help text and exits `0`.

### CLI Flags

| Flag | Applies To | Default | Behavior |
|---|---|---|---|
| `-f <path>`, `--file <path>` | `transpile`, `lineage`, `fingerprint`, `batch` | Off | Reads input from `<path>` (`-` for `stdin`; repeatable on `batch`). Infers `(source_lang, mode)` from `.sql`, `.pq`, `.m`, `.dax`, and `.abap` when `--from` is omitted. |
| `--dir <path>` | `batch` | Off | Recursively scans `<path>` in deterministic lexicographic order for `.sql`, `.pq`, `.m`, `.dax`, and `.abap` source files (repeatable). |
| `--from <name>` | `transpile`, `lineage`, `fingerprint`, `batch` | `duckdb` (or inferred from file extension) | Sets the source SQL dialect or Tier 3 expression frontend name (case-insensitive). Alias: `--lang <name>`. |
| `--to <dialect>` | `transpile`, `lineage`, `fingerprint`, `batch` | Tier 1 source dialect or `duckdb` for `lineage` without `--to`, and `duckdb` elsewhere | Sets the target SQL dialect (case-insensitive). Default supported targets are `databricks`, `duckdb`, `spark`, `snowflake`, `postgres`, `trino`, and `bigquery`. Source-only SQL dialects fail closed with `unsupported_dialect` unless `--allow-unverified-target` is passed. Passing a Tier 3 expression frontend fails with `error: source-only expression frontend cannot be a target dialect: <name>` and exit code `1`. |
| `--allow-unverified-target` | `transpile`, `lineage`, `fingerprint`, `batch` | `false` | Permits SQL emission to the 11 source-only SQL dialects (`tsql`, `oracle`, `teradata`, `sapopensql`, `redshift`, `db2`, `mysql`, `hive`, `clickhouse`, `sqlite`, `netezza`) instead of failing closed with `unsupported_dialect`. |
| `--expr` | `transpile`, `lineage`, `fingerprint`, `batch` | Statement mode (`stmt`) | Parses input as an expression fragment (`mode = "expr"`). Required for Tier 3 scalar expression frontends and scalar SQL expression fragments when `"mode"` is not set per row. |
| `--rtrim` | `transpile`, `lineage`, `fingerprint`, `batch` | `false` | Enables `PAD SPACE` trailing-space normalization by wrapping string comparison operands in `RTRIM` (unless overridden per JSON request). |
| `--strict-collation` | `transpile`, `lineage`, `fingerprint`, `batch` | `false` | Fails closed with `unsupported_construct` when lowering case-insensitive text comparisons (T-SQL or MySQL) to a case-sensitive target instead of emitting a `warning` diagnostic (unless overridden per JSON request). |
| `--max-input-bytes <n>` | `transpile`, `lineage`, `fingerprint`, `batch` | `1048576` | Overrides maximum input byte budget up to the hard `1 MiB` ceiling (unless overridden per JSON request). |
| `--column-types <json>` | `transpile`, `lineage`, `fingerprint` | `{}` | JSON object mapping column names (for example `"o.amount"` or `"RESULT"`) to SQL type strings (for example `"INT"`, `"DECIMAL(10, 2)"`, `"CHAR(10)"`). |
| `--schemas <json>` | `lineage` | `{}` | JSON object mapping source-dialect table names to ordered JSON arrays of column names for schema-bound column lineage and star expansion. |
| `--jsonl` | `batch` | Default batch mode | Backward-compatible no-op flag selecting newline-delimited JSON framing. Equivalent to `--in-format jsonl --format jsonl` on `stdin` or `--format jsonl` on scanned files. |
| `--ipc` | `batch` | Off | Evaluates an Arrow IPC stream from `stdin` (or scanned `-f` / `--dir` files) and writes the selected flat Arrow IPC output table to `stdout` (or `--out <path>`). |
| `--in-format <ipc\|jsonl>` | `batch` | `jsonl` | Selects the input framing format for `batch`. |
| `--format <ipc\|jsonl>` | `batch` | `jsonl` | Selects the output framing format for `batch`. |
| `--table <name>` | `batch --ipc` | `outcomes` | Selects the flat Arrow IPC output table: `outcomes`, `outputs`, `statements`, `stages`, or `diagnostics`. |
| `--out <path\|->` | `batch` | `-` (`stdout`) | Writes batch output (JSONL or Arrow IPC) to `stdout` (`-`) or directly to `<path>`. |
| `--json` | `languages` | `false` | Emits the 25-language catalog as JSON with top-level `languages` and `tiers` arrays. |

### C11 and Wasm32 Entrypoints (`bloodglot.cabi`)

The native shared library (`build/libbloodglot.so` with `build/bloodglot.h`) and WebAssembly module (`build/bloodglot.wasm`) expose seven functions (`bloodglot_abi_version` returning `1`, `bloodglot_eval_json_into` using the JSON schema in [JSON Schema](#json-schema), `bloodglot_eval_ipc_into` for Arrow IPC streams, `bloodglot_transpile_into`, `bloodglot_fingerprint_into`, `bloodglot_transpile_sql`, and `bloodglot_fingerprint_len`). Buffer-writing functions return bytes written on success, `-1` on compile, malformed IPC, or UTF-8 failure, `-2` on invalid dialect tag, source-only target dialect (`4..7` or `11..17` in raw transpile functions or source-only `default_target_dialect` in IPC), or unknown IPC table name, or `-(needed + 1000)` when the caller buffer is too small.

## JSON Schema

`bloodglot batch` (alias `batch-eval`) and `bloodglot_eval_json_into` evaluate one JSON object per request and return one JSON object per response. `bloodglot lineage` returns the same response object with `"id": "cli"`.

### Request Fields

| Field | Type | Default | Behavior |
|---|---|---|---|
| `id` | string or integer | `""` | Caller correlation identifier echoed in the response as a string. Integer values are converted to decimal strings. |
| `mode` | string | `"stmt"` | Parse target: `"stmt"` (SQL statement or batch), `"expr"` or `"expression"` (scalar expression or Tier 3 frontend), `"datatype"` or `"type"` (SQL type fragment), `"table"` (table reference fragment), or `"column"` (column reference fragment). |
| `source_lang` | string | `"duckdb"` | Case-insensitive source SQL dialect or Tier 3 expression frontend name or alias. Unknown names fail closed with `unsupported_dialect`. |
| `target_dialect` | string | `"duckdb"` | Case-insensitive target SQL dialect name or alias. Default supported targets are `databricks`, `duckdb`, `spark`, `snowflake`, `postgres`, `trino`, and `bigquery`. Source-only SQL dialects fail closed with `unsupported_dialect` (preserving source lineage and fingerprints) unless `allow_unverified_target` is `true`. Unknown names or Tier 3 frontend names fail closed with `unsupported_dialect`. |
| `allow_unverified_target` | boolean | `false` | When `true`, permits SQL emission to the 11 source-only SQL dialects instead of failing closed with `unsupported_dialect`. |
| `text` | string | `""` | UTF-8 SQL statement, batch, or expression source text. Subject to the `1 MiB` (`1,048,576` bytes) input ceiling. |
| `rtrim_comparisons` | boolean | `false` | Wraps string operands of `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`, and simple `CASE` in trailing-space `RTRIM`, skipping operands already right-trimmed. |
| `collapse_tabs` | boolean | `true` | Controls DataStage `Trim`, `TrimF`, and `TrimB` tab stripping and collapsing (Server engine behavior when `true`, spaces only when `false`). |
| `strict_collation` | boolean | `false` | When `true`, T-SQL and MySQL text comparisons targeting case-sensitive dialects fail closed with `unsupported_construct` instead of returning `compiled` with a `warning` diagnostic. |
| `max_depth` | unsigned 32-bit integer | `256` | Maximum AST and expression nesting depth. Values equal to `0` or greater than `256` clamp to the hard ceiling of `256`. |
| `max_input_bytes` | unsigned 64-bit integer | `1048576` | Optional caller override for maximum input size in bytes, clamped to the `1 MiB` hard ceiling. |
| `params` | array of strings | `[]` | Public parameter names declared as `BindingKind.JobParameter` with `Secrecy.Public` for Tier 3 frontends. |
| `secret_params` | array of strings | `[]` | Secret parameter names declared with `Secrecy.Secret`. References emit `SECRET('<name>')` placeholders and never expose secret values. |
| `column_types` | object (`{string: string}`) | `{}` | Maps column or variable names to SQL type declarations parsed in the source dialect. Used for typed disambiguation of `+`, `/`, `AVG`, integer casts, SSIS operators, DAX text comparisons, and ABAP `CONVERSION_EXIT_ALPHA_INPUT` widths. Unqualified entries bind strictly to physical base tables, never to derived aliases. |
| `schemas` | object (`{string: string[]}`) | `{}` | Maps source-dialect table names to ordered column lists for schema-bound column lineage. Names follow source-dialect quoting and case folding and match only when every name part matches. Schemas affect `outputs` only and never alter the IR, emitted SQL, or fingerprints. |

### Response Fields

| Field | Type | Present In | Description |
|---|---|---|---|
| `id` | string | JSON and Blood API | Correlation ID from the request (`"cli"` for `bloodglot lineage`). |
| `status` | string | JSON and Blood API | Three-state compilation outcome: `"compiled"`, `"needs_stage"`, or `"failed_closed"`. |
| `reason_code` | string | JSON and Blood API | Closed snake_case `ReasonCode` string (`""` when `status` is `"compiled"`, `"needs_lookup"` on staged lookups or filtered measures, or the primary failure code on `"failed_closed"`). |
| `sql` | string | JSON and Blood API | Emitted target SQL text (multiple statements separated by `;\n`), or `""` on `failed_closed`. On `needs_stage`, staged subexpressions emit `__stage_<id>()` placeholders. Top-level `sql` is always `""` whenever any statement in a multi-statement input fails closed. |
| `fingerprint_sha256` | string | JSON and Blood API | 64-character lowercase SHA-256 hex digest of the canonical AST (including staged requirements) whenever all source statements parsed cleanly, preserved even when cross-dialect lowering fails closed, or `""` when parsing failed. |
| `fingerprint_blake3` | string | JSON and Blood API | 64-character lowercase BLAKE3 hex digest of the canonical AST exposed in both `pipeline.Outcome` and JSON responses (`lineage`, `batch`, `bloodglot_eval_json_into`). |
| `used_columns` | array of strings | JSON and Blood API | Sorted deduplicated list of normalized column references read across the query or expression (including stage keys, predicates, and parsed arguments of failed calls). Preserved on `failed_closed`. |
| `physical_tables` | array of strings | JSON and Blood API | Sorted deduplicated list of physical base tables read (including normalized `LookupJoin.relation` tables from staged lookups). Excludes CTEs, derived aliases, write targets, and `FROM` table functions. Preserved on `failed_closed`. |
| `row_columns` | array of strings | JSON and Blood API | Sorted deduplicated list of columns affecting row selection, joining, grouping, or ordering (`WHERE`, `ON`, `GROUP BY`, `HAVING`, `QUALIFY`, `ORDER BY`). Preserved on `failed_closed`. |
| `row_tables` | array of strings | JSON and Blood API | Sorted deduplicated list of base tables owning `row_columns` references. Preserved on `failed_closed`. |
| `outputs` | array of `OutputPayload` | JSON and Blood API | Per-output column lineage entries in projection order. Preserved on `failed_closed`. |
| `statements` | array of `StatementPayload` | JSON and Blood API | Per-statement classification, status, reason code, byte and 1-based line/column spans, per-statement emitted SQL, per-statement SHA-256 fingerprint, and per-statement lineage. Preserved on `failed_closed`. |
| `table_functions` | array of `TableFunctionPayload` | JSON and Blood API | Every table function invoked in `FROM`, including file locations and format metadata for file readers. Preserved on `failed_closed`. |
| `stages` | array of `StagePayload` | JSON and Blood API | Structured relational or filter-context dependencies populated under `needs_stage` and preserved on `failed_closed`. |
| `diagnostics` | array of `DiagPayload` | JSON and Blood API | Fatal `error` diagnostics collected across all independent failures on `failed_closed`, and non-fatal `warning` diagnostics on `compiled`. |

### Nested Response Objects

#### `outputs[]` (`OutputPayload`)

| Field | Type | Description |
|---|---|---|
| `name` | string | Projected output column name (`"*"` for an unexpanded star, `"expr"` for scalar expression mode, or `col_N` when an expression has no proven alias). |
| `kind` | string | Provenance classification: `"exact"`, `"derived"`, `"partial"`, `"missing"`, `"ambiguous"`, `"star"`, `"param"`, `"no_columns"`, or `"unknown"`. |
| `inputs` | array of strings | Proven base inputs as `<table>.<column>` or `<table_function_id>.<column>`. |
| `unresolved` | array of strings | Candidate columns or stars (`<table>.*`) that require table schemas to prove. |
| `missing` | array of strings (omitted when empty) | Present only when `kind` is `"missing"`. Lists column names referenced in the expression that do not appear in any table schema in scope. |
| `excluded` | array of strings (omitted when empty) | Present on star outputs modified by `* EXCLUDE (...)` or `* EXCEPT (...)`. Lists the excluded column names. |

#### `statements[]` (`StatementPayload`)

| Field | Type | Values and Description |
|---|---|---|
| `kind` | string | `"query"`, `"create_view"`, `"create_table"`, `"drop_table"`, `"drop_view"`, `"truncate_table"`, `"alter_table"`, `"insert_into"`, `"insert_overwrite"`, `"update"`, `"delete"`, `"create_schema"`, `"create_database"`, `"create_function"`, `"expression"`, `"type"`, `"table"`, `"unsupported"`, or an abaplint-aligned PascalCase ABAP statement class name (such as `"Select"`, `"With"`, `"InsertDatabase"`, `"UpdateDatabase"`, `"DeleteDatabase"`, or `"Data"`) in ABAP `stmt` mode. |
| `target` | string | Normalized target object name for write, namespace, or function DDL statements, or `""` for read queries and fragments. |
| `status` | string | Per-statement compilation status: `"compiled"`, `"needs_stage"`, or `"failed_closed"`. |
| `reason_code` | string | Primary `ReasonCode` string for the statement (`""` when `"compiled"`). |
| `span_start` | unsigned 32-bit integer | Inclusive UTF-8 byte offset where the statement starts. |
| `span_end` | unsigned 32-bit integer | Exclusive UTF-8 byte offset where the statement ends. |
| `line` | unsigned 32-bit integer | One-based source line number of `span_start`. |
| `col` | unsigned 32-bit integer | One-based source column number of `span_start`. |
| `sql` | string | Emitted target SQL for the statement when compiled, or `""` when the statement failed closed. |
| `fingerprint_sha256` | string | 64-character SHA-256 hex digest of the single statement AST, or `""` when unparsed or unsupported. |
| `physical_tables` | array of strings | Sorted physical tables read by the statement. |
| `used_columns` | array of strings | Sorted columns read by the statement. |
| `row_columns` | array of strings | Sorted row-affecting columns read by the statement. |
| `outputs` | array of `OutputPayload` | Projected output column lineage for the statement. |

#### `table_functions[]` (`TableFunctionPayload`)

| Field | Type | Description |
|---|---|---|
| `id` | string | Unique lineage handle within the request (for example `"read_parquet#1"` or `"openrowset#1"`). Columns read from the table function reference `<id>.<column>` in `outputs[].inputs`. |
| `name` | string | Normalized function name. |
| `alias` | string | Normalized table alias if assigned, otherwise `""`. |
| `locations` | array of strings | Literal file paths or URIs extracted from file-reading functions (`OPENROWSET(BULK ...)`, `read_*`, `read_files`). |
| `data_source` | string | Value of `DATA_SOURCE` argument when present, otherwise `""`. |
| `format` | string | Value of `FORMAT` argument when present, otherwise `""`. |

#### `stages[]` (`StagePayload`)

| Field | Type | Description |
|---|---|---|
| `stage_id` | unsigned 32-bit integer | Zero-based stage index corresponding to `__stage_<stage_id>()` in `sql`. |
| `kind` | string | `"lookup_join"` (DataStage, Informatica `:LKP`, DAX `RELATED`, ABAP `SELECT SINGLE`), `"bods_lookup_ext"` (SAP Data Services ATL `lookup_ext`), `"ordered_state"` (stateful row-order dependency), or `"filtered_measure"` (DAX `CALCULATE`). |
| `relation` | string | Lookup relation name, DAX base measure name, or state variable name. For `lookup_join` and `bods_lookup_ext`, the normalized relation name is also included in `physical_tables`. |
| `key_sql` | string | Lowered target SQL for the lookup key expression or DAX `CALCULATE` filter predicate. |
| `default_sql` | string | Lowered target SQL for the lookup default value when supplied, otherwise `""`. |
| `return_sql` | string | Lowered target SQL for the lookup return column when present (ABAP `SELECT SINGLE`, ATL `lookup_ext`, DAX `RELATED`), otherwise `""`. |
| `span_start` | unsigned 32-bit integer | Inclusive UTF-8 byte offset of the staged call or statement. |
| `span_end` | unsigned 32-bit integer | Exclusive UTF-8 byte offset of the staged call or statement. |

#### `diagnostics[]` (`DiagPayload`)

| Field | Type | Description |
|---|---|---|
| `code` | string | Closed snake_case `ReasonCode` value. |
| `severity` | string | `"error"` (fatal failure) or `"warning"` (non-fatal advisory attached to a `"compiled"` outcome, such as cross-collation text comparison). |
| `span_start` | unsigned 32-bit integer | Inclusive UTF-8 byte offset in the source text where the diagnostic starts. |
| `span_end` | unsigned 32-bit integer | Exclusive UTF-8 byte offset in the source text where the diagnostic ends. |
| `line` | unsigned 32-bit integer | One-based source line number of `span_start`. |
| `col` | unsigned 32-bit integer | One-based source column number of `span_start`. |
| `message` | string | Human-readable diagnostic explanation naming the offending function or operand identifiers when known. Secret values are never interpolated into diagnostic messages. |

## Status and Reason Codes

Every compilation returns one of three `FrontendStatus` states:

- **`compiled`:** The input parsed, passed pre-rewrite and post-rewrite `verify_ir` checks, lowered cleanly within all safety budgets, and emitted valid target SQL with an empty `reason_code`. Non-fatal `diagnostics` with `"severity": "warning"` may still be attached (for example, case-insensitive T-SQL or MySQL text comparisons lowered to a case-sensitive target without `strict_collation`).
- **`needs_stage`:** Scalar expression compilation succeeded except for explicit relational or filter-context dependencies (`lookup_join`, `bods_lookup_ext`, `ordered_state`, or `filtered_measure`). Emitted `sql` contains `__stage_<id>()` placeholders, `stages` contains every lowered dependency descriptor, `physical_tables` includes normalized lookup relations, `used_columns` includes all stage key, return, and predicate columns, and `reason_code` is `"needs_lookup"`.
- **`failed_closed`:** Compilation refused to guess or drop unsupported semantics. Top-level `sql` is `""`, `reason_code` holds the primary `ReasonCode`, and `diagnostics` contains every independent `"severity": "error"` finding in source order. Whenever one or more source statements parsed cleanly, `failed_closed` preserves `fingerprint_sha256`, `fingerprint_blake3`, `statements`, `table_functions`, `physical_tables`, `used_columns`, `row_columns`, `row_tables`, `outputs`, and `stages`. In multi-statement SQL scripts, parse recovery synchronizes past unsupported commands (`SET`, `EXEC`, `ALTER SESSION`, `GRANT`, `MERGE`, `DECLARE`) at top-level `;` or `GO` boundaries so remaining statements still report their individual `statements[]` status, SQL, lineage, and fingerprints while top-level `sql` remains `""`.

### `ReasonCode` Values

The `ReasonCode` enum in `pkg/ir/src/meta.blood` defines 24 closed variants (`None` plus 23 non-empty machine-readable strings):

| Enum Variant | Serialized `reason_code` | Trigger Condition |
|---|---|---|
| `None` | `""` | Clean `compiled` outcome with no failure or stage requirement. |
| `InvalidRequest` | `"invalid_request"` | Empty or malformed JSON request, invalid UTF-8 bytes, malformed `column_types` or `schemas` JSON, invalid schema table names, or out-of-range substring length requests. |
| `UnsupportedDialect` | `"unsupported_dialect"` | Unrecognized `source_lang` or `target_dialect` name, unported dialect (`bex`, `sas`, `tableau`, `vertica`), source-only SQL dialect targeted without `allow_unverified_target`, or Tier 3 expression frontend used as a target dialect. |
| `LexInvalidChar` | `"lex_invalid_character"` | Illegal byte, unrecognized character, or unsupported escape sequence (such as octal, hex, or unicode escapes in backslash-escaping dialects or invalid ABAP template escapes). |
| `LexUnterminated` | `"lex_unterminated"` | Unterminated string literal, dollar-quoted raw string, quoted identifier, block comment, or ABAP string template (emitted once to EOF). |
| `ParseUnexpectedToken` | `"parse_unexpected_token"` | Unexpected token, syntax error, or condition used where a value expression is required. |
| `ParseIncomplete` | `"parse_incomplete"` | Unexpected end of input, missing closing delimiter or ABAP period, or unconsumed trailing tokens. |
| `LimitInput` | `"limit_input"` | Input text exceeds the `1 MiB` (`1,048,576` bytes) input size ceiling. |
| `LimitDepth` | `"limit_depth"` | Expression, subquery, or statement nesting exceeds `max_depth` (default and hard ceiling `256`). |
| `LimitSteps` | `"limit_steps"` | Parser worklist steps exceed `16 * tokens + 256` (including nested named-window or chained ABAP statement expansion), or iterative emitter steps exceed `500,000`. |
| `LimitOutputNodes` | `"limit_output_nodes"` | Newly allocated IR nodes during rewriting or scalar binding expansion (`let`, `VAR`, ABAP) exceed `OutputBudget` (`64 * input_nodes + 1024`). |
| `UnsupportedStatement` | `"unsupported_statement"` | Unsupported SQL DDL or DML statement in strict mode (such as `MERGE`, `GRANT`, `EXEC`, external or procedural UDFs, metric views, or unsupported write or `ALTER` clauses). |
| `UnsupportedConstruct` | `"unsupported_construct"` | Unsupported SQL or frontend construct or cross-dialect mismatch (such as `strict_collation` failures, `DATETIMEOFFSET` local-clock extraction outside T-SQL and Snowflake, non-portable regex features, unsupported `COLLATE` targets, ClickHouse `PREWHERE`/`FINAL`, `QUALIFY` with `SELECT *`, or unsupported ABAP/DAX constructs). |
| `TypeUnsupported` | `"type_unsupported"` | Unmapped or non-portable type declaration or cast (such as arbitrary-scale bare `DECIMAL` from Postgres, Oracle, or Trino, `UUID`/`TIME` on Databricks or Spark, Postgres `MONEY`, T-SQL `TIMESTAMP` rowversion, `TIMESTAMP_NTZ` on Databricks or Spark, unmapped SSIS `DT_*` types, or invalid `--column-types` SQL types). |
| `OperatorAmbiguous` | `"operator_ambiguous"` | Operator or cast semantics depend on unknown operand types (such as untyped T-SQL `+`, `/`, or `AVG`, untyped cross-dialect integer casts, untyped SSIS `+` or `/`, ABAP integer `/`, an ISO date literal compared with an untyped operand on Trino, text compared with a number in an expression language, or untyped `INSERT` values when `cast_to_int_rounds` differs). Pass `column_types` to resolve. |
| `FunctionUnsupported` | `"function_unsupported"` | Unmapped vendor function across dialects, unsupported table function, `TRY_CAST` or `SPLIT_PART` on unsupported targets, `MRoundEven` on targets without ties-to-even rounding, or unsupported Tier 3 builtins (`FORMAT`, `RANKX`, `Json.Document`, fractional `DATE_DIFF`). |
| `ArityInvalid` | `"arity_invalid"` | Function or operator called with an invalid number of arguments. |
| `NameAmbiguous` | `"name_ambiguous"` | Conflicting identifier bindings (such as two SSIS variables colliding onto one emitted name, or an ABAP routine assigning multiple variables without assigning `RESULT`). |
| `NameUnresolved` | `"name_unresolved"` | Reference to an undefined named window, undefined bare DAX identifier, invalid SSIS lineage identifier, or ABAP `SELECT SINGLE` column selector not matching the target table. |
| `DependencyCycle` | `"dependency_cycle"` | Cyclic scalar binding dependency detected in Power Query M `let ... in` or DAX `VAR ... RETURN`. |
| `NeedsLookup` | `"needs_lookup"` | Expression requires a relational lookup or filtered measure stage (`needs_stage` for DataStage, ATL `lookup_ext`, Informatica `:LKP`, DAX `CALCULATE`/`RELATED`, and ABAP `SELECT SINGLE`, or `failed_closed` for ABAP `READ TABLE`). |
| `NeedsRowOrder` | `"needs_row_order"` | Routine depends on cross-row ordering or mutable state across records (such as ABAP `sy-tabix`, `sy-index`, or `STATICS`). |
| `ConversionExitUnsupported` | `"conversion_exit_unsupported"` | SAP ABAP `CALL FUNCTION` conversion exit or formatting exit other than supported `CONVERSION_EXIT_ALPHA_INPUT` and `CONVERSION_EXIT_ALPHA_OUTPUT`. |
| `InternalInvariant` | `"internal_invariant"` | Internal IR verification (`verify_ir`) or missing specification invariant tripped before or after rewriting. |

## Secrets and Limits

### Secrets

Parameters listed in `secret_params` are registered in the IR as `Binding` records with `Secrecy.Secret`. Across DataStage (`#Param#`), SAP Data Services ATL (`$G_*`), Informatica (`$$Name`, `$PMName`, `$$PMName`), SSIS (`@[User::Name]`, `@[$Project::Name]`), DAX, and ABAP, any secret binding emits a host placeholder via `ParamStyle.SecretRef`:

```sql
SECRET('<name>')
```

Bloodglot never stores secret values in the IR, never writes secret values into emitted SQL, and never interpolates secret values into diagnostics.

### Limits

Every traversal in `bloodglot.ir`, `bloodglot.resolve`, `bloodglot.lineage`, `bloodglot.rewrite`, and `bloodglot.emit` runs on an explicit heap worklist (`Vec`) rather than unbounded call-stack recursion, keeping stack usage bounded on both native binaries and Wasm32 runtimes. Every lexer advances at least one byte per loop iteration with fixed lookahead and emits at most one `lex_unterminated` diagnostic to EOF.

| Budget | Limit | Scope | Failure Code |
|---|---|---|---|
| Input size (`limit_input`) | `1 MiB` (`1,048,576` bytes) | Request text accepted by the compiler pipeline | `limit_input` |
| Nesting depth (`max_depth`) | Default and hard ceiling `256` (callers may only lower it) | SQL parser and all 7 expression frontends | `limit_depth` |
| Step budget (`max_steps`) | `16 * tokens + 256` in parsers and `500,000` worklist steps in emitter | SQL parser, all 7 expression frontends, and SQL emitter | `limit_steps` |
| Node allocation (`OutputBudget`) | `64 * input_nodes + 1024` allocated nodes | Rewriter lowering passes and M, DAX, and ABAP binding expansion | `limit_output_nodes` |
| Batch path count | `50,000` source files and subdirectories | `batch` with `--file`, `--dir`, or positional paths | Exit code `1` before any output |
| Batch source size | `256 MiB` (`268,435,456` bytes) of source files that fit the input size limit | `batch` with `--file`, `--dir`, or positional paths | Exit code `1` before any output |

## Lowering Rules

### Language Catalog

| Tier | Canonical Name | Accepted Aliases | Direction | Modes |
|---|---|---|---|---|
| Tier 1 | `databricks` | `databricks` | Source and Target | `stmt`, `expr` |
| Tier 1 | `duckdb` | `duckdb`, `ansi` | Source and Target | `stmt`, `expr` |
| Tier 1 | `spark` | `spark`, `sparksql`, `spark2` | Source and Target | `stmt`, `expr` |
| Tier 1 | `snowflake` | `snowflake` | Source and Target | `stmt`, `expr` |
| Tier 1 | `postgres` | `postgres`, `postgresql` | Source and Target | `stmt`, `expr` |
| Tier 1 | `trino` | `trino`, `presto` | Source and Target | `stmt`, `expr` |
| Tier 1 | `bigquery` | `bigquery`, `bq` | Source and Target | `stmt`, `expr` |
| Tier 2 | `tsql` | `tsql`, `mssql`, `sqlserver` | Source Only | `stmt`, `expr` |
| Tier 2 | `oracle` | `oracle` | Source Only | `stmt`, `expr` |
| Tier 2 | `teradata` | `teradata` | Source Only | `stmt`, `expr` |
| Tier 2 | `sapopensql` | `sapopensql`, `sap`, `opensql` | Source Only | `stmt`, `expr` |
| Tier 2 | `redshift` | `redshift` | Source Only | `stmt`, `expr` |
| Tier 2 | `db2` | `db2` | Source Only | `stmt`, `expr` |
| Tier 2 | `mysql` | `mysql`, `mariadb` | Source Only | `stmt`, `expr` |
| Tier 2 | `hive` | `hive`, `impala` | Source Only | `stmt`, `expr` |
| Tier 2 | `clickhouse` | `clickhouse`, `ch` | Source Only | `stmt`, `expr` |
| Tier 2 | `sqlite` | `sqlite`, `sqlite3` | Source Only | `stmt`, `expr` |
| Tier 2 | `netezza` | `netezza`, `nzsql` | Source Only | `stmt`, `expr` |
| Tier 3 | `datastage` | `datastage`, `ds` | Source Only | `expr` |
| Tier 3 | `m_query` | `m_query`, `m`, `powerquery`, `power_query_m` | Source Only | `expr`, `stmt` |
| Tier 3 | `atl` | `atl`, `bods` | Source Only | `expr` |
| Tier 3 | `informatica` | `informatica`, `infa`, `powercenter` | Source Only | `expr` |
| Tier 3 | `ssis` | `ssis`, `dtsx` | Source Only | `expr` |
| Tier 3 | `dax` | `dax`, `powerbi_dax` | Source Only | `expr` |
| Tier 3 | `abap` | `abap`, `bw_abap`, `abap_routine` | Source Only | `expr`, `stmt` |

### Cross-Dialect SQL Rules

| Semantic Area | Cross-Dialect Lowering Rule | Fail-Closed Boundary |
|---|---|---|
| Integer division (`/`, `DIV`, `//`) | `(Int, Int)` division from truncating dialects (such as T-SQL and Netezza) lowers to 64-bit integer division without `NULLIF` (`//` on DuckDB, `DIV` on Databricks and Spark, `TRUNC(... / ...)` on Snowflake). MySQL, Hive, and SQLite `/` and `%` wrap divisors in `NULLIF(x, 0)` on targets that error on zero. | Untyped potentially-integer division fails closed with `operator_ambiguous` unless `column_types` proves operand types. |
| `AVG` and `/` decimal scale | T-SQL and Redshift integer `AVG` truncates toward zero (`CAST(TRUNC(AVG(...)) AS BIGINT)` on DuckDB and Snowflake, `CAST(AVG(...) AS BIGINT)` on Databricks and Spark). MySQL integer `AVG` and `/` preserve 4 decimals, Snowflake and Netezza integer `AVG` (and Snowflake integer `/`) preserve 6 decimals, Redshift and Trino `DECIMAL(p, s)` `AVG` keep scale `s`, and Databricks, Spark, and Trino Catalyst `DECIMAL` `/` (including `DECIMAL / INT` and `INT / DECIMAL`, where Trino types integer literals as `INTEGER`/`BIGINT` and Spark uses literal digit width) and `AVG` preserve exact precision and scale. Targeting DuckDB, fixed-scale `Databricks`, `Spark`, `Trino`, `Snowflake`, and `BigQuery` `/` and `AVG` (plus Snowflake `INT / INT` and `AVG(INT)`) lower to single-evaluation `HUGEINT` long division with half-away-from-zero rounding inside `LIST_TRANSFORM` lambdas instead of `DOUBLE`. | Untyped `AVG` or fixed-scale `/` when source and target disagree, BigQuery `BIGNUMERIC` operands beyond `NUMERIC(38, 9)`, `AVG` over subqueries on DuckDB, exact quotients in DuckDB `DEFAULT`/`CHECK`, Db2 `AVG` (platform-dependent), and Redshift `AVG(...) OVER (...)` fail closed. |
| PostgreSQL `NUMERIC` `/` and `AVG` | Targeting DuckDB, divides on `HUGEINT` at the value-dependent PostgreSQL scale (16 significant digits and never fewer fractional digits than either operand) and rounds half away from zero, because DuckDB divides decimals as `DOUBLE`. The result is `DECIMAL(38, S)`, where the operand types fix `S`: `NUMERIC(10, 2) / NUMERIC(10, 2)` gives `S = 28` and always holds the PostgreSQL value. `AVG` lowers to `SUM` divided by `COUNT` with the same `DISTINCT`, `FILTER`, and `OVER`. `LIST_TRANSFORM` with a `LAMBDA` binds each operand once, so a subquery or window operand runs once (DuckDB `1.3` or later). `SUM` of `BIGINT` and `EXTRACT` count as `NUMERIC`. | Outside PostgreSQL and DuckDB (including Snowflake, Databricks, Spark, BigQuery, and Trino), PostgreSQL `NUMERIC` `/` and integer or `NUMERIC` `AVG` fail closed with `unsupported_construct` (`operator_ambiguous` when untyped, `type_unsupported` for `MONEY`), while proven `DOUBLE PRECISION` division and `AVG` compile cleanly. On DuckDB, a wider type pair that exceeds `DECIMAL(38, S)` raises a runtime DuckDB error rather than rounding; bare `NUMERIC`, `MONEY`, and products past 38 fractional digits fail closed with `type_unsupported`; nested quotients, quotient text, subquery `AVG`, and `DEFAULT`/`CHECK` quotients fail closed with `unsupported_construct`; untyped operands fail closed with `operator_ambiguous`. |
| `DECIMAL` `/` and `AVG` on Trino | Trino gives a decimal quotient the Spark Catalyst scale and keeps the argument scale on `AVG(DECIMAL(p, s))`, rounding half away from zero. DuckDB `/` casts both operands to `DOUBLE` and `AVG` casts decimal or untyped operands to `DOUBLE`. Databricks and Spark `/` casts operands to their Spark decimal types (`INT` is `DECIMAL(10, 0)`, `BIGINT` is `DECIMAL(20, 0)`, and a literal uses its digit count). Snowflake (including `INT / INT` at scale `6`) and BigQuery (`NUMERIC` at scale `9`) cast the dividend to `DECIMAL(38 - s2, target_scale)` so Trino computes the exact `DECIMAL(38, target_scale)` quotient in one rounding step without double-rounding. For `AVG`, Databricks, Spark, Snowflake (including `INT`), BigQuery `NUMERIC`, MySQL `INT`, and Netezza `INT` widen the `AVG` argument to `CAST(x AS DECIMAL(p, target_scale))` (preserving `DISTINCT`, `FILTER`, and `OVER`). Float-dividing expression frontends (`m_query`, `dax`, `datastage`) cast decimal `/` and `AVG` operands to `DOUBLE` on Trino. | PostgreSQL, T-SQL, and other unconfirmed SQL sources fail closed with `unsupported_construct` on decimal `/` and `AVG` targeting Trino. Exact-decimal expression frontends (`ssis`, `informatica`, `atl`, `abap`) fail closed with `unsupported_construct` on decimal `/` targeting Trino and DuckDB unless an operand is cast to `DOUBLE`. Operands without a proven type fail closed with `operator_ambiguous`, and Snowflake, BigQuery, or Catalyst operands whose widened scale cannot fit `DECIMAL(38, s)` fail closed with `type_unsupported`. |
| Float and decimal-to-integer casts | When `cast_to_int_rounds` differs across dialects, float and decimal casts wrap in `TRUNC` (truncating source to rounding target) or `ROUND(x, 0)` (rounding source to truncating target). T-SQL `MONEY` and `SMALLMONEY` follow T-SQL rounding semantics. Ties-to-even `FLOAT`/`DOUBLE` casts from DuckDB or Postgres emit `BROUND(x, 0)` on Databricks and Spark, while ties-away sources (`Snowflake`, `BigQuery`, `Oracle`, `Trino`) emit `ROUND(x, 0)`. | Untyped column casts across differing rounding rules fail closed with `operator_ambiguous` because `TRUNC` is invalid on text. Ties-to-even floats fail closed on targets without `BROUND`. |
| `VARCHAR(n)` and `CHAR(n)` lengths | Truncating sources targeting non-truncating targets (`DuckDb`, `Databricks`, `Spark`, `Snowflake`) lower bounded `VARCHAR(n)` to `LEFT(CAST(x AS VARCHAR), n)` and padding `CHAR(n)` to `RPAD(LEFT(...), n, ' ')`. Bare T-SQL `CHAR`/`VARCHAR` casts default to length `30` while `VARCHAR(MAX)` stays unbounded. Unbounded sources (`DuckDb`, `Databricks`, `Spark`) rewrite bounded `VARCHAR(n)`/`CHAR(n)` casts to unbounded text on other targets so truncating engines keep full strings. | Cross-dialect Snowflake bounded `VARCHAR(n)` or `CHAR(n)` casts fail closed when the text is dynamic or exceeds `n` (Snowflake error 100078 parity). |
| `STRING_AGG` and `LISTAGG` | Models `STRING_AGG([DISTINCT] expr[, sep] [ORDER BY ...])`, `LISTAGG(...) [WITHIN GROUP (ORDER BY ...)]`, and T-SQL `STRING_AGG(...) WITHIN GROUP`. Supplies source default separators (`''` for 1-arg `LISTAGG`, `','` for 1-arg `STRING_AGG`) and materializes `NULLS FIRST`/`NULLS LAST`. Leaving Snowflake wraps in `COALESCE(..., '')`, while targeting Snowflake wraps in `CASE WHEN COUNT(v) = 0 THEN NULL ELSE LISTAGG(...) END` to preserve all-NULL parity. | `DISTINCT` paired with a different `ORDER BY` key on strict targets (or T-SQL without `DISTINCT`) fails closed. |
| `ARRAY_AGG` and `COLLECT_LIST` | Models `ARRAY_AGG` with `DISTINCT`, `IGNORE NULLS`/`RESPECT NULLS`, `ORDER BY`, `WITHIN GROUP`, and Databricks/Spark/Hive `COLLECT_LIST`. Lowers `IGNORE NULLS` to `FILTER (WHERE expr IS NOT NULL)` on DuckDB and Postgres, and wraps Snowflake, Databricks, and Spark `ARRAY_AGG`/`COLLECT_LIST` targeting DuckDB in `COALESCE(ARRAY_AGG(...) FILTER (WHERE expr IS NOT NULL), [])` to match empty-array behavior. | Unprovable NULL preservation, BigQuery default NULL-error behavior, and unsupported target ordering fail closed. |
| `TRY_CAST` fractional string guards | Strict integer-string `TRY_CAST`/`SAFE_CAST` from `Databricks`, `Spark`, `TSql`, `BigQuery`, `Postgres`, and `ClickHouse` over proven strings guards fractional strings with `REGEXP_MATCHES` on DuckDB and `REGEXP_LIKE` on Snowflake so `'2.7'` yields `NULL` instead of a rounded integer. Snowflake `TRY_CAST` rounds directly on DuckDB. | `TRY_CAST` targeting dialects without safe casts (`Postgres`, `MySQL`, `Hive`, `Oracle`, `Db2`, `SapOpenSql`, `SQLite`, `Netezza`) fails closed. |
| Portable regular expressions | Translates literal patterns across Java (`Databricks`, `Spark`, `Hive`), RE2 (`DuckDb`, `BigQuery`, `Trino`), and Snowflake engines for `RLIKE`/`REGEXP`, `REGEXP_REPLACE`, `REGEXP_EXTRACT`, and `REGEXP_EXTRACT_ALL`. Rewrites Java `\s`, dot, and `$`, translates `$1` through `$9` to `\1` through `\9`, appends `'g'` on DuckDB for global-by-default dialects, and wraps Snowflake whole-string `RLIKE` with `^(?:...)\z` elsewhere (`REGEXP_INSTR(x, p) > 0` targeting Snowflake). | Dynamic cross-engine patterns, lookarounds, lazy quantifiers, inline flags, word boundaries, pattern backreferences, ambiguous `REGEXP_REPLACE` patterns (`a|ab`, `a+a`), and unlisted engines fail closed. |
| Temporal shifts and `DATETIMEOFFSET` | Lowers `DATEADD`, `DATEDIFF`, `DATE_ADD`, `DATE_SUB`, `ADD_MONTHS`, `EXTRACT`, `DATE_TRUNC`, `TO_DATE`, `TO_TIMESTAMP`, `DATE_FORMAT`, and `INTERVAL` using target forms while preserving `DATE` vs `TIMESTAMP` result types and boundary-vs-elapsed `DATEDIFF` rules. T-SQL `DATETIMEOFFSET` lowers to `TIMESTAMPTZ` (DuckDB, Postgres), `TIMESTAMP` (Databricks, Spark), and `TIMESTAMP_TZ` (Snowflake). `TIMESTAMPTZ` text on DuckDB attaches a trailing numeric offset and pads a one-digit hour (`'01:00 -2'` becomes `'01:00-02'`). | `EXTRACT`, `DATEPART`, `DATENAME`, `YEAR`, `MONTH`, and `DAY` over `DATETIMEOFFSET` or `TIMESTAMP_TZ` fail closed on every target except T-SQL and Snowflake. Session-dependent `WEEK`/`DAYOFWEEK` units and dynamic date formats fail closed. Trino `YEAR`, `MONTH`, `DAY`, and `EXTRACT` over text fail closed with `function_unsupported` on other targets because Trino rejects them. On the Trino target, a valid ISO date or timestamp literal from Databricks, Spark, Hive, or MySQL is cast to `DATE` or `TIMESTAMP(6)`, because those vendors document text operands. Every other text operand fails closed with `function_unsupported`, which includes DuckDB literals because DuckDB `2.0` rejects them too. |
| `CREATE FUNCTION` and `CREATE MACRO` | Parses pure SQL scalar and `RETURNS TABLE` functions (`Databricks`, `Spark`, `BigQuery`, `Trino`) and `CREATE MACRO` (`DuckDb`) into `StmtNode.CreateFunction`, excludes function parameters (and `func.param` references) from table column lineage, and lowers scalar and untyped table SQL functions to DuckDB `CREATE [OR REPLACE] [TEMP] MACRO`. Lexes dollar-quoted raw strings (`$$...$$` and `$tag$...$tag$`). | 3-part catalog names, `DEFAULT` parameter values, typed `RETURNS TABLE` columns, external or procedural bodies (`LANGUAGE PYTHON`, `USING JAR`), and metric views fail closed. |
| Schema DDL, write DML, and sequential `CatalogEnv` | Models `CREATE TABLE` column definitions and constraints (`PRIMARY KEY`, `UNIQUE`, `CHECK`, `FOREIGN KEY`, `DEFAULT`, `GENERATED` identity/computed columns, `COMMENT`, dialect storage options), `ALTER TABLE` schema evolution (`ADD COLUMN`, `DROP COLUMN`, `RENAME COLUMN`, `ALTER COLUMN` type/nullability/default), `DROP TABLE`, `DROP VIEW`, `TRUNCATE TABLE`, `INSERT INTO` / `INSERT OVERWRITE` (column lists, `VALUES`, `SELECT`), `UPDATE` (including `FROM` / multi-table joins where supported), and `DELETE` (including `USING`). Multi-statement scripts propagate a sequential `CatalogEnv` so downstream queries and DML inherit schemas and column types from earlier `CREATE TABLE`, `CREATE VIEW`, `ALTER TABLE`, and `DROP` statements. | `MERGE` statements, procedural control flow (`DECLARE`, `IF`, `WHILE`, `BEGIN ... END`), privileges (`GRANT`, `REVOKE`), and target engines lacking a modeled DDL constraint or multi-table `UPDATE`/`DELETE` form fail closed. |
| Text collation, `NULL` order, and scalar allowlist | T-SQL and MySQL text comparisons targeting case-sensitive dialects attach a `warning` diagnostic (or fail closed under `strict_collation`). `ORDER BY` materializes `NULLS FIRST`/`NULLS LAST` when default null order differs. Mapped scalar functions (`STARTSWITH`, `ENDSWITH`, `CONTAINS`, `NVL2`, `DAYOFWEEK`, `WEEKOFYEAR`, `SUBSTRING_INDEX`, `GET_JSON_OBJECT`, `ARRAY_COMPACT`, `CONCAT`, `CONCAT_WS`, `GREATEST`, `LEAST`) lower through semantic checks. | Unmapped vendor functions fail closed with `function_unsupported`. Cross-dialect `COLLATE` fails closed outside same-dialect or Databricks-and-Spark pairs. |
| ABAP SQL `utcl_current( )` | [`UTCLONG`](https://eduardocopat.github.io/abap-docs/7.54/abenutclong_current) is a UTC time stamp without a time zone, so the result is a plain timestamp that the session time zone cannot change: `CURRENT_TIMESTAMP AT TIME ZONE 'UTC'` on DuckDB and [PostgreSQL](https://www.postgresql.org/docs/17/functions-datetime.html), the same cast to `TIMESTAMP(6)` on [Trino](https://trino.io/docs/current/functions/datetime.html), [`CONVERT_TIMEZONE`](https://docs.snowflake.com/en/sql-reference/functions/convert_timezone) cast to `TIMESTAMP_NTZ` on Snowflake, [`CURRENT_DATETIME('UTC')`](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/datetime_functions) on BigQuery, and the `TIMESTAMP_NTZ` epoch plus [`UNIX_MICROS`](https://docs.databricks.com/aws/en/sql/language-manual/functions/unix_micros) on Databricks and Spark. | `CONVERT_TIMEZONE` and `TO_UTC_TIMESTAMP` are not used on Databricks and Spark, because they are one hour wrong around a daylight saving change of the session time zone. Every other target fails closed with `unsupported_construct`. |

### Legacy Expression Frontends (Tier 3)

| Frontend | Key Semantic Lowerings | `needs_stage` Triggers | Primary Fail-Closed Boundaries |
|---|---|---|---|
| `datastage` (`ds`) | `Trim` space and tab collapsing (`collapse_tabs`), `Trim(x, char, option)` options (`L`, `T`, `B`, `A`, `R`, `D`, `E`, `F`), one-based `x[start, length]` and `Field`, numeric conditions as `(cond <> 0)`, context-sensitive `#Param#` vs infix `#` (`<>`), binding precedence (`LookupKey > StageVariable > JobParameter > LinkColumn`), and `SECRET('<name>')`. | Lookup references emit `lookup_join` stages paired with `__stage_N()` placeholders. | `x[length]`, `x[delim, occ, count]`, `Ereplace` with more than 3 args, `Field` group count other than `1`, unknown stage functions, and invalid arity. |
| `m_query` (`m`, `powerquery`, `power_query_m`) | 3VL-free `=` and `<>` lowered to `IS NOT DISTINCT FROM` and `IS DISTINCT FROM` (text and a number are never equal unless both are null), ties-to-even `Number.Round` and `Int64.From` (`round_even` on DuckDB, `BROUND` on Databricks and Spark), `Text.Trim*`, `each` row lambdas, scoped scalar `let ... in` expansion charged to `OutputBudget`, `#"Name"` quoted identifiers, and relational `stmt`-mode query folding across `Sql.Database` / `Snowflake.Databases` / `Databricks.*` / `PostgreSQL.Database` / `GoogleBigQuery.Database` / `Parquet.Document` / `Csv.Document` sources (`Table.SelectRows`, `Table.SelectColumns`, `Table.RemoveColumns`, `Table.RenameColumns`, `Table.AddColumn`, `Table.DuplicateColumn`, `Table.TransformColumns`, `Table.TransformColumnTypes`, `Table.ReplaceValue`, `Table.Group`, `Table.NestedJoin` + `Table.ExpandTableColumn`, `Table.Join`, `Table.Combine`, `Table.Distinct`, `Table.Sort`, `Table.FirstN`, `Table.Skip`). | Unnavigated database connector roots emit `lookup_join` stages. | Imperative or non-foldable M connectors (`Web.Contents`, `Json.Document`, `Excel.Workbook`), order-dependent row operations without proven order, `Decimal.From` / `Decimal.Type` (`type_unsupported`), case-colliding SQL output column names (`name_ambiguous`), cyclic `let` bindings (`dependency_cycle`), targets without ties-to-even rounding (`function_unsupported`), and `#(...)` identifier escapes. |
| `atl` (`bods`) | Condition-pair `decode`, zero-index `substr`, `$G_*` global variables and `SECRET('<name>')`, and dotted `YYYY.MM.DD` date normalization in `cast` and ISO `to_date`. | `lookup_ext` emits `bods_lookup_ext` stages with lowered `key_sql` and `default_sql`. | Unmapped BODS builtins and unsupported lookup or procedural constructs. |
| `informatica` (`infa`, `powercenter`) | `DECODE(TRUE, ...)` to searched `CASE`, value `DECODE` using `IS NOT DISTINCT FROM`, typed single-branch `IIF`, and `$$`/`$PM`/`$$PM` parameters and secrets. | `:LKP.<name>(key)` emits `lookup_join` stages. | `INSTR` start or occurrence other than `1`, multi-search `REPLACESTR`, formatted `TO_CHAR`, 1-arg `TO_DATE`, untyped 1-arg `TRUNC`, and fractional `DATE_DIFF`. |
| `ssis` (`dtsx`) | Type-directed `+` and `/` disambiguation using literals, casts, functions, and `column_types`, `cond ? a : b` preserving `NULL` conditions, length-truncating `(DT_WSTR, n)` and `(DT_STR, n, cp)` casts, integer casts truncating toward zero, boundary-counting `DATEDIFF`, and `@[User::Name]` / `@[$Project::Name]` variables and secrets. | None. | Ambiguous `+` or `/` without `column_types` (`operator_ambiguous`), colliding variable names (`name_ambiguous`), unmapped `DT_*` types (`DT_UI8`, `DT_BYTES`), `FINDSTRING` occurrence other than `1`, and `POWER` exponents outside literal `1..8`. |
| `dax` (`powerbi_dax`) | BLANK coercion (`COALESCE(..., 0 \| '' \| FALSE)`) on `=`, `<>`, order operators, `+`, `-`, and `&`, strict `==` to `IS NOT DISTINCT FROM`, safe `DIVIDE`, divisor-signed `MOD`, floor `INT`, space-collapsing `TRIM`, case-insensitive `LOWER` text comparisons, `VAR ... RETURN` expansion, row-context iterators (`SUMX`, `AVERAGEX`, `MINX`, `MAXX`, `COUNTX`, `COUNTAX`, `CONCATENATEX`), hierarchy `PATH*` functions, constant-month `EDATE` / `EOMONTH`, `CONVERT`, and calculation-group placeholders (`SELECTEDMEASURE`, `SELECTEDMEASURENAME`, `ISSELECTEDMEASURE`). | `CALCULATE`, `CALCULATETABLE`, filter modifiers (`ALL*`, `REMOVEFILTERS`, `KEEPFILTERS`, `FILTER`, `VALUES`, `DISTINCT`, `USERELATIONSHIP`, `CROSSFILTER`, `TREATAS`), context inspection (`SELECTEDVALUE`, `HASONEVALUE`, `HASONEFILTER`, `ISFILTERED`, `ISCROSSFILTERED`, `ISINSCOPE`), and time-intelligence shifts (`DATEADD`, `SAMEPERIODLASTYEAR`, `PREVIOUS*`, `NEXT*`, `PARALLELPERIOD`, `TOTAL*`, `DATES*`) emit `filtered_measure` stages; `RELATED`, `RELATEDTABLE`, and single-key `LOOKUPVALUE` emit `lookup_join` stages. | `EVALUATE` queries, multi-key `LOOKUPVALUE` (>4 args), `RANKX`, `TOPN`, `ADDCOLUMNS`, `SUMMARIZE`, `FORMAT`, `IFERROR`, `SEARCH`, `FIND` with start position, `SUBSTITUTE` with instance number, dynamic `EDATE` / `PATHITEM`, `^`, and cyclic `VAR` bindings. |
| `abap` (`bw_abap`, `abap_routine`) | `NULL` treated as ABAP initial value in comparisons, `IS INITIAL`, `CONCATENATE`, and string templates, zero-based `field+offset(length)` to one-based `SUBSTRING`, non-negative `MOD` and floored `DIV`, `CONVERSION_EXIT_ALPHA_INPUT` (requiring `RESULT` width via `DATA` or `column_types`) and `CONVERSION_EXIT_ALPHA_OUTPUT`, and `stmt`-mode whole-unit ABAP analysis splitting periods and chained `:` statements to compile embedded SAP OpenSQL (`SELECT`, `WITH`, `INSERT`, `UPDATE`, `DELETE`, `@lv_var` / `@DATA(...)` host escapes, `INTO TABLE`, `UP TO n ROWS`, `FOR ALL ENTRIES` diagnostics) with rebased line/column spans. | `SELECT SINGLE` in `expr` mode emits `lookup_join` stages. | Non-OpenSQL ABAP procedural statements in `stmt` mode (`unsupported_statement`, while preserving compiled per-statement OpenSQL entries in `statements[]`), `READ TABLE` (`needs_lookup`), `sy-tabix`, `sy-index`, and `STATICS` (`needs_row_order`), integer `/` (`operator_ambiguous`), `LOOP`, structure component assignments, string operators (`CO`, `CA`, `CS`, `CP`), and unsupported conversion exits (`conversion_exit_unsupported`). |

### Power Query M Type Ascription

A type argument of `Table.AddColumn`, `Table.DuplicateColumn`, `Table.TransformColumns`, `Table.Group`, `Table.FromRows`, or `Table.FromList` never changes a value, so `Table.AddColumn(T, "x", each [a] / 2, Int64.Type)` keeps `0.5`. The M specification says that ascribing a table type replaces the column types and that [existing column values are not checked](https://learn.microsoft.com/en-us/powerquery-m/m-spec-types#ascribed-type-of-a-value) against them. [`Table.TransformColumnTypes`](https://learn.microsoft.com/en-us/powerquery-m/table-transformcolumntypes) is the function that converts, because it applies the `.From` function of the type to each value.

The function pages of [`Table.AddColumn`](https://learn.microsoft.com/en-us/powerquery-m/table-addcolumn) and [`Table.TransformColumns`](https://learn.microsoft.com/en-us/powerquery-m/table-transformcolumns) list the type argument and name no conversion.

### Power Query M Decimal Conversion

`Decimal.From` and a `Decimal.Type` conversion in `Table.TransformColumnTypes` fail closed with `type_unsupported` on every target. The M specification gives [decimal precision](https://learn.microsoft.com/en-us/powerquery-m/m-spec-operators) 28 to 29 significant digits and a range from 10^-28 to 7.9 * 10^28, and the scale belongs to each value. A fixed decimal needs 57 digits to hold that range, and DuckDB, Databricks, Spark, Snowflake, and Trino stop at 38. PostgreSQL `NUMERIC` and BigQuery `BIGNUMERIC` can hold the range, but they do not round to 29 significant digits. Another [Microsoft page](https://learn.microsoft.com/en-us/powerquery-m/type-conversion) describes `Decimal.Type` as a 64-bit floating-point number with 15 digits, so the sources do not settle the value of a converted number.

Use `Currency.Type` (`DECIMAL(19, 4)` with ties to even), `Number.From`, or `type number` (`DOUBLE`) when one of them fits the data.

### Text Compared with a Number

An expression that compares proven text with a proven number (`=`, `<>`, an order operator, `IN`, `BETWEEN`, `DECODE`, or `SWITCH`) has the same outcome on every target, because the implicit coercion of each SQL engine differs. DuckDB casts `'5.4'` to the integer `5` and fails on `'abc'`, and PostgreSQL and Trino reject the comparison. The operand types come from literals, casts, function results, and `column_types`. An operand without a known type is not checked.

| Language | Source rule | Outcome |
|---|---|---|
| `m_query` `=` and `<>` | Values of different kinds [are not equal](https://learn.microsoft.com/en-us/powerquery-m/m-spec-operators), and null equals null. | `FALSE` or `TRUE` when one operand is never null, otherwise a test that both operands are null. |
| `m_query` order operators and `List.Contains` | An order operator [raises an error](https://learn.microsoft.com/en-us/powerquery-m/m-spec-operators) for two kinds. | `operator_ambiguous` |
| `informatica` | Operands [must be the same datatype](https://onlinehelp.informatica.com/IICS/prod/CDI/en/qq-cloud-function-reference/Comparison_operators.html), so `123.4 > '123'` is not valid. `DECODE` has [the same rule](https://onlinehelp.informatica.com/ics/r26/en/qq-cloud-function-reference/DECODE.html). | `operator_ambiguous` |
| `ssis` | Operands of a comparison [must have compatible types](https://learn.microsoft.com/en-us/sql/integration-services/expressions/integration-services-data-types-in-expressions), and other types need an explicit cast. | `operator_ambiguous` |
| `dax` | Text is [not converted](https://learn.microsoft.com/en-us/power-bi/connect-data/desktop-data-types) and ranks above every number, but the engine rejects typed columns of the two types. | `operator_ambiguous` |
| `abap` | Text is [converted to the numeric type](https://eduardocopat.github.io/abap-docs/7.54/abenlogexp_numeric), including the trailing sign in `'1-'`, and other text ends the program. No target cast accepts the same text. | `operator_ambiguous` for columns. An integer literal in quotes is read as the integer. |
| `datastage` | The Server engine [compares numerically](https://www.ibm.com/docs/SSZJPZ_9.1.0/com.ibm.swg.im.iis.ds.basic.doc/topics/r_dsbasic_Relational_Operators.html) when both operands can be converted and as text otherwise. The parallel engine rule is not documented. | `operator_ambiguous` |
| `atl` | No public SAP Data Services page states the rule. | `operator_ambiguous` |

Convert one operand explicitly (for example `TO_INTEGER(code) = 5` in Informatica) to compile the expression.
