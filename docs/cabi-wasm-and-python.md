# C, WebAssembly, and Python FFI

For standard Python, Polars, and DuckDB batch workflows using `bloodglot batch --ipc` without `ctypes` or pointer management, see [Polars and DuckDB](polars-and-duckdb.md).

Bloodglot compiles SQL dialects and legacy expression languages through a capability-free compiler pipeline built with Blood `v0.0.26` (`MIT` licensed). Host applications can call the compiler as a C11 shared library (`build/libbloodglot.so`), a WebAssembly module (`build/bloodglot.wasm`), or a streaming subprocess (`bloodglot batch`, alias `batch-eval`). All three surfaces run the same `bloodglot.pipeline` package and return the same JSON and Arrow IPC payloads.

## Architecture

The `bloodglot.cabi` package (`pkg/cabi/package.blood`) declares `caps: []` and `test_caps: []`, with an explicit export allowlist `ffi: Ffi { symbols: ["bloodglot_*"] }` and dependencies restricted to `bloodglot.ir`, `bloodglot.dialect`, and `bloodglot.pipeline`. None of those packages declare host capabilities, so the entire compiled closure performs zero filesystem, network, clock, environment, or OS randomness calls. On Linux, `ldd build/libbloodglot.so` depends solely on `libc.so.6`, and `build/bloodglot.wasm` declares zero WebAssembly imports.

### Determinism

The internal string interner inside `bloodglot.ir` uses `std.SecureMap.with_key(SipKey)` so pure packages never request the `.Random` capability. Pure entrypoints supply deterministic 16-byte keys directly:

- `bloodglot.pipeline.compile` seeds the interner with the 16-byte ASCII key `bloodglot_pipe_1`.
- `bloodglot.pipeline.eval_json_request` (called by `bloodglot_eval_json_into`) seeds the interner with the 16-byte ASCII key `bloodglot_json_1`.
- Host entrypoints such as `bloodglot.cli` (`bloodglot batch`) call `eval_json_request_with_options` with `std.crypto.SipKey.random()`, falling back to `bloodglot_cli_v1` only if the operating system returns an error.

Every native C-ABI call and every WebAssembly call therefore produces byte-for-byte reproducible SQL, column lineage, stage descriptors, and SHA-256 AST fingerprints across runs and platforms.

### Buffers and JSON Protocol

No heap allocation owned by Bloodglot crosses the C11 or WebAssembly ABI boundary. For every `*_into` function, the caller allocates a read-only input slice and a disjoint writable output slice, and Bloodglot writes UTF-8 bytes directly into the caller buffer. When the output buffer is smaller than the serialized result, the call returns `-(needed_bytes + 1000)` without writing past the buffer boundary so the caller can resize to the required byte count and retry once.

The structured JSON entrypoint `bloodglot_eval_json_into` accepts the same JSON request schema and emits the same JSON response schema as `bloodglot batch`:

- **Request fields**: `id`, `mode` (`"stmt"`, `"expr"`, `"datatype"`, `"table"`, `"column"`), `source_lang`, `target_dialect`, `text`, optional `allow_unverified_target` (default `false`), `params`, `secret_params`, `column_types`, `schemas`, `max_depth` (clamped to a hard ceiling of `256`), `rtrim_comparisons`, `collapse_tabs`, and `strict_collation`.
- **Response fields**: `id`, `status` (`"compiled"`, `"needs_stage"`, or `"failed_closed"`), `sql`, `statements` (including per-statement `status`, `reason_code`, `span_start`, `span_end`, `line`, `col`, `sql`, `fingerprint_sha256`, and lineage), `table_functions`, `fingerprint_sha256`, `fingerprint_blake3`, `physical_tables`, `used_columns`, `row_columns`, `row_tables`, `outputs`, `stages` (including `return_sql`, `span_start`, `span_end`), `diagnostics` (including 1-based `line` and `col`), and `reason_code`. Even on `failed_closed`, Bloodglot preserves source lineage, fingerprints, table functions, stages, and per-statement facts while keeping top-level `sql` empty.

Secrets listed in `secret_params` are tracked with `Secrecy.Secret` on their bindings and emitted as `SECRET('<name>')` placeholders so credential literals never leak into emitted SQL or diagnostic messages.

### Embedding Surfaces

| Surface | Artifact | Call Path | Isolation |
|---|---|---|---|
| In-process C11 FFI | `build/libbloodglot.so` + `build/bloodglot.h` | Direct `ctypes` or C call with caller-owned buffers | Shares host process address space with a deterministic `SipKey` and thread-local arenas |
| WebAssembly | `build/bloodglot.wasm` | In-process call with linear memory copy | Wasm linear memory sandbox with no WASI or host imports |
| Subprocess JSONL or IPC Stream | `build/bloodglot batch` | One persistent child process over stdin and stdout | Separate OS process boundary with per-process randomized `SipKey` |

## C Library

### Build

Build `build/libbloodglot.so` and generate `build/bloodglot.h`:

```sh
just cabi
```

That recipe runs the Blood `v0.0.26` compiler directly:

```sh
blood build bloodglot.cabi --emit cdylib --emit-header build/bloodglot.h -o build/libbloodglot.so
```

Check the exported dynamic symbol table with `nm`:

```sh
nm -D build/libbloodglot.so | grep -E 'bloodglot_|blood_'
```

The shared library exports seven `bloodglot_*` compiler functions and five `blood_*` embedding runtime hooks.

### C Signatures

```c
uint32_t bloodglot_abi_version(void);

int64_t bloodglot_eval_json_into(
    const uint8_t *request_json_ptr,
    size_t request_json_len,
    uint8_t *out_ptr,
    size_t out_len
);

int64_t bloodglot_eval_ipc_into(
    const uint8_t *request_ipc_ptr,
    size_t request_ipc_len,
    const uint8_t *default_target_dialect_ptr,
    size_t default_target_dialect_len,
    const uint8_t *table_name_ptr,
    size_t table_name_len,
    uint8_t *out_ptr,
    size_t out_len
);

int64_t bloodglot_transpile_into(
    const uint8_t *source_ptr,
    size_t source_len,
    uint32_t source_dialect_tag,
    uint32_t target_dialect_tag,
    uint8_t *out_ptr,
    size_t out_len
);

int64_t bloodglot_fingerprint_into(
    const uint8_t *source_ptr,
    size_t source_len,
    uint32_t source_dialect_tag,
    uint8_t *out_ptr,
    size_t out_len
);

int32_t bloodglot_transpile_sql(
    const uint8_t *source_ptr,
    size_t source_len,
    uint32_t source_dialect_tag,
    uint32_t target_dialect_tag
);

int32_t bloodglot_fingerprint_len(
    const uint8_t *source_ptr,
    size_t source_len,
    uint32_t source_dialect_tag
);

int32_t blood_thread_enter(void);
void blood_thread_leave(void);
int32_t blood_last_trap_code(void);
const char *blood_last_trap_msg(void);
int32_t blood_cdylib_last_trap(void);
```

### Dialect Tags

The four raw SQL functions (`bloodglot_transpile_into`, `bloodglot_fingerprint_into`, `bloodglot_transpile_sql`, and `bloodglot_fingerprint_len`) identify SQL dialects by integer tag. Legacy expression frontends (`datastage`, `m_query`, `atl`, `informatica`, `ssis`, `dax`, and `abap`) and structured options (`params`, `secret_params`, `column_types`, `schemas`) are invoked through `bloodglot_eval_json_into` or `bloodglot_eval_ipc_into` (`max_depth`, `rtrim_comparisons`, `collapse_tabs`, and `strict_collation` are set through `bloodglot_eval_json_into`).

| Tag | Dialect | Tag | Dialect | Tag | Dialect |
|---:|---|---:|---|---:|---|
| `0` | `duckdb` | `6` | `teradata` | `12` | `db2` |
| `1` | `databricks` | `7` | `sapopensql` | `13` | `mysql` |
| `2` | `spark` | `8` | `postgres` | `14` | `hive` |
| `3` | `snowflake` | `9` | `trino` | `15` | `clickhouse` |
| `4` | `tsql` | `10` | `bigquery` | `16` | `sqlite` |
| `5` | `oracle` | `11` | `redshift` | `17` | `netezza` |

Any tag outside `0..17` returns `-2`. For `bloodglot_transpile_into` and `bloodglot_transpile_sql`, `target_dialect_tag` must be one of the seven verified target dialects (`0..3` and `8..10`: `duckdb`, `databricks`, `spark`, `snowflake`, `postgres`, `trino`, `bigquery`), and passing a source-only target tag (`4..7` or `11..17`) returns `-2`. All source tags `0..17` are accepted by `bloodglot_fingerprint_into`, `bloodglot_fingerprint_len`, and as `source_dialect_tag` in transpilation calls. To emit SQL to a source-only target, call `bloodglot_eval_json_into` with `"allow_unverified_target": true`.

### Return Codes

| Function | Return Value | Meaning |
|---|---|---|
| `bloodglot_abi_version` | `1` | Current C11 and Wasm32 ABI version. |
| `bloodglot_eval_json_into` | `>= 0` | UTF-8 JSON byte count written to `out_ptr` when `blood_last_trap_code() == 0`. Output is not NUL-terminated. |
| `bloodglot_eval_json_into` | `-1` | Input `request_json_ptr` is not valid UTF-8. Malformed JSON or failed compilation returns a positive byte length containing a JSON response with `"status":"failed_closed"`. |
| `bloodglot_eval_json_into` | `< -1000` | Output buffer `out_len` is too small. Compute `needed = (size_t)(-rc - 1000)`, allocate at least `needed` bytes, and retry. |
| `bloodglot_eval_ipc_into` | `>= 0` | Arrow IPC stream byte count written to `out_ptr`. |
| `bloodglot_eval_ipc_into` | `-1` | Input Arrow IPC stream is malformed or missing a `text` or `expression` column, or a dialect or table name slice is invalid UTF-8. |
| `bloodglot_eval_ipc_into` | `-2` | Unrecognized or source-only `default_target_dialect` (must be `databricks`, `duckdb`, `spark`, `snowflake`, `postgres`, `trino`, or `bigquery`) or unknown `table_name` (valid tables: `""` / `"outcomes"`, `"outputs"`, `"statements"`, `"stages"`, `"diagnostics"`). |
| `bloodglot_eval_ipc_into` | `< -1000` | Output buffer `out_len` is too small. Required length is `needed = (size_t)(-rc - 1000)`. |
| `bloodglot_transpile_into` / `bloodglot_fingerprint_into` | `>= 0` | UTF-8 SQL or 64-byte hex SHA-256 digest length written to `out_ptr` when `blood_last_trap_code() == 0`. |
| `bloodglot_transpile_into` / `bloodglot_fingerprint_into` | `-1` | Input slice failed UTF-8 validation or compilation returned `FailedClosed`. |
| `bloodglot_transpile_into` / `bloodglot_fingerprint_into` | `-2` | Unknown `source_dialect_tag`, or unknown or source-only (`4..7` or `11..17`) `target_dialect_tag`. |
| `bloodglot_transpile_into` / `bloodglot_fingerprint_into` | `< -1000` | Output buffer is too small. Required length is `needed = (size_t)(-rc - 1000)`. |
| `bloodglot_transpile_sql` / `bloodglot_fingerprint_len` | `>= 0`, `-1`, `-2` | Byte length of emitted SQL or 64-byte digest without copying into an output buffer, `-1` on invalid UTF-8 or compile failure, or `-2` on invalid dialect tag or source-only `target_dialect_tag` (`4..7` or `11..17`). |

A caller may also pass `(NULL, 0)` as the output buffer to probe the required byte count before allocating. For example, transpiling `SELECT TOP (5) ISNULL(a, 0) FROM t` from tag `4` (`tsql`) to tag `0` (`duckdb`) with `(NULL, 0)` returns `-1036`, indicating that `36` bytes are required.

### Ownership and Threads

- **Buffer ownership and lifetimes**: The caller owns every input and output buffer for the duration of the call. Output slices contain raw UTF-8 bytes without a trailing NUL byte, so callers converting to C strings must reserve one extra byte and write `'\0'` themselves.
- **Disjoint mutable slices**: Every non-null `const uint8_t *` input slice may overlap other read-only slices, while every non-null `uint8_t *` output slice requires exclusive access for the duration of the call. Entry wrappers trap pairwise overlap between input and output buffers without aborting the host process, returning `0` while setting `blood_last_trap_code()` to `9`, `blood_cdylib_last_trap()` to `1`, and `blood_last_trap_msg()` to the diagnostic message. Always check `blood_last_trap_code() == 0` after each FFI call. A subsequent valid call with disjoint buffers clears the trap state back to `0`.
- **UTF-8 validation**: Every input slice is validated with `std.text.from_utf8_slice` before lexing or JSON parsing. Invalid byte sequences return `-1` immediately without modifying the output buffer.
- **Thread and process safety**: Every OS thread that invokes `libbloodglot.so` must call `blood_thread_enter()` once before its first Bloodglot call, check that the return value is `0`, and call `blood_thread_leave()` before thread exit. Each registered thread maintains its own arena and trap record, and `bloodglot.cabi` holds no mutable global state, so multiple registered threads can evaluate requests concurrently without external locking.

### C11 Example

Save the following program as `cabi_example.c` and compile it against `build/bloodglot.h` and `build/libbloodglot.so`:

```c
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "bloodglot.h"

static int eval_json_with_retry(
    const char *request_json,
    char **response_out,
    size_t *response_len_out
) {
    size_t request_len = strlen(request_json);
    size_t capacity = 256;
    uint8_t *buffer = (uint8_t *)malloc(capacity);
    if (buffer == NULL) {
        return -1;
    }

    int64_t written = bloodglot_eval_json_into(
        (const uint8_t *)request_json,
        request_len,
        buffer,
        capacity
    );

    if (written < -1000) {
        size_t needed = (size_t)(-written - 1000);
        uint8_t *resized = (uint8_t *)realloc(buffer, needed + 1);
        if (resized == NULL) {
            free(buffer);
            return -1;
        }
        buffer = resized;
        capacity = needed;
        written = bloodglot_eval_json_into(
            (const uint8_t *)request_json,
            request_len,
            buffer,
            capacity
        );
    }

    if (blood_last_trap_code() != 0) {
        fprintf(stderr, "bloodglot trap %d: %s\n", blood_last_trap_code(), blood_last_trap_msg());
        free(buffer);
        return -1;
    }

    if (written < 0) {
        fprintf(stderr, "bloodglot_eval_json_into error code: %lld\n", (long long)written);
        free(buffer);
        return -1;
    }

    uint8_t *terminated = (uint8_t *)realloc(buffer, (size_t)written + 1);
    if (terminated == NULL) {
        free(buffer);
        return -1;
    }
    terminated[written] = '\0';
    *response_out = (char *)terminated;
    *response_len_out = (size_t)written;
    return 0;
}

int main(void) {
    if (blood_thread_enter() != 0) {
        fprintf(stderr, "blood_thread_enter failed\n");
        return 1;
    }

    printf("ABI version: %u\n", bloodglot_abi_version());

    const char *sql = "SELECT TOP (10) ISNULL(amount, 0) AS net_amount FROM dbo.invoices";
    uint8_t sql_out[256];
    int64_t sql_written = bloodglot_transpile_into(
        (const uint8_t *)sql,
        strlen(sql),
        4,
        0,
        sql_out,
        sizeof(sql_out)
    );
    if (sql_written < 0 || blood_last_trap_code() != 0) {
        fprintf(stderr, "transpile failed: %lld\n", (long long)sql_written);
        blood_thread_leave();
        return 1;
    }
    printf("Transpiled SQL: %.*s\n", (int)sql_written, (const char *)sql_out);

    uint8_t digest[64];
    int64_t digest_len = bloodglot_fingerprint_into(
        (const uint8_t *)sql,
        strlen(sql),
        4,
        digest,
        sizeof(digest)
    );
    if (digest_len != 64 || blood_last_trap_code() != 0) {
        fprintf(stderr, "fingerprint failed: %lld\n", (long long)digest_len);
        blood_thread_leave();
        return 1;
    }
    printf("SHA-256 fingerprint: %.*s\n", (int)digest_len, (const char *)digest);

    const char *request =
        "{\"id\":\"c1\",\"mode\":\"expr\",\"source_lang\":\"atl\","
        "\"target_dialect\":\"duckdb\","
        "\"text\":\"ifthenelse(Query.FLAG = 1, substr(Query.CODE, 0, 3), $G_API_KEY)\","
        "\"secret_params\":[\"G_API_KEY\"]}";

    char *response = NULL;
    size_t response_len = 0;
    if (eval_json_with_retry(request, &response, &response_len) != 0) {
        blood_thread_leave();
        return 1;
    }
    printf("JSON response (%zu bytes): %s\n", response_len, response);

    free(response);
    blood_thread_leave();
    return 0;
}
```

Compile cleanly with either `gcc` or `clang` and run with `LD_LIBRARY_PATH=build`:

```sh
gcc -std=c11 -Wall -Wextra -Werror -Ibuild cabi_example.c -Lbuild -lbloodglot -o cabi_example
LD_LIBRARY_PATH=build ./cabi_example

clang -std=c11 -Wall -Wextra -Werror -Ibuild cabi_example.c -Lbuild -lbloodglot -o cabi_example
LD_LIBRARY_PATH=build ./cabi_example
```

## WebAssembly

### Build

Build `build/bloodglot.wasm` for `wasm32-unknown-unknown`:

```sh
just wasm
```

That recipe runs the Blood `v0.0.26` WebAssembly build directly:

```sh
blood build bloodglot.cabi --target wasm32-unknown-unknown --emit cdylib -o build/bloodglot.wasm
```

Check in Node.js that the compiled module declares no WASI or host imports:

```sh
node -e 'const fs = require("node:fs"); const mod = new WebAssembly.Module(fs.readFileSync("build/bloodglot.wasm")); console.log("imports:", WebAssembly.Module.imports(mod)); console.log("exports:", WebAssembly.Module.exports(mod));'
```

`WebAssembly.Module.imports(mod)` returns `[]`, so the module instantiates with an empty import object `{}` in browsers, Web Workers, Node.js, or edge runtimes.

### Exports

The module exports one linear memory (`17` initial 64 KiB pages, unbounded growth) and 11 functions:

| Export Name | Kind | Wasm Signature | Role |
|---|---|---|---|
| `memory` | `memory` | `min: 17 pages` | Linear memory shared between host and Bloodglot. |
| `__wasm_call_ctors` | `func` | `() -> ()` | Runs module static constructors (call once right after instantiation). |
| `blood_alloc` | `func` | `(size: i32, align: i32) -> i32` | Allocates `size` bytes aligned to `align` inside linear memory. |
| `blood_free` | `func` | `(ptr: i32, size: i32) -> ()` | Releases a buffer previously allocated by `blood_alloc`. |
| `__blood_last_trap_ptr` | `func` | `() -> i32` | Returns the linear memory offset of the trap record (first `i32` holds the trap code). |
| `bloodglot_abi_version` | `func` | `() -> i32` | Returns `1`. |
| `bloodglot_eval_json_into` | `func` | `(req_ptr: i32, req_len: i32, out_ptr: i32, out_len: i32) -> i64` | Evaluates a UTF-8 JSON request into a disjoint linear memory buffer. |
| `bloodglot_eval_ipc_into` | `func` | `(req_ptr: i32, req_len: i32, tgt_ptr: i32, tgt_len: i32, tbl_ptr: i32, tbl_len: i32, out_ptr: i32, out_len: i32) -> i64` | Evaluates an Arrow IPC stream into a flat Arrow IPC output table (`outcomes`, `outputs`, `statements`, `stages`, or `diagnostics`). |
| `bloodglot_transpile_into` | `func` | `(src_ptr: i32, src_len: i32, src_tag: i32, dst_tag: i32, out_ptr: i32, out_len: i32) -> i64` | Transpiles SQL into a caller buffer. |
| `bloodglot_fingerprint_into` | `func` | `(src_ptr: i32, src_len: i32, src_tag: i32, out_ptr: i32, out_len: i32) -> i64` | Writes the 64-byte SHA-256 hex digest into a caller buffer. |
| `bloodglot_transpile_sql` | `func` | `(src_ptr: i32, src_len: i32, src_tag: i32, dst_tag: i32) -> i32` | Returns emitted SQL byte length or negative status code. |
| `bloodglot_fingerprint_len` | `func` | `(src_ptr: i32, src_len: i32, src_tag: i32) -> i32` | Returns `64` or negative status code. |

### Memory Protocol

1. **Initialize once**: Instantiate `build/bloodglot.wasm` with `{}` and call `exports.__wasm_call_ctors()` once before any allocation or evaluation call.
2. **Allocate disjoint buffers**: Allocate an input buffer with `blood_alloc(inputCapacity, 1)` and a separate output buffer with `blood_alloc(outputCapacity, 1)`. Never pass overlapping pointers into any `*_into` function, because aliased pointers trap in WebAssembly with `WebAssembly.RuntimeError: unreachable` and write trap code `9` into the `Int32` word at `__blood_last_trap_ptr()`.
3. **Always construct fresh typed-array views**: Any `blood_alloc` or evaluation call can grow `exports.memory`, which detaches previous `ArrayBuffer` references in JavaScript. Always construct `new Uint8Array(exports.memory.buffer, ptr, len)` immediately before copying input bytes or decoding output bytes.
4. **Handle `BigInt` return codes**: Because `bloodglot_eval_json_into`, `bloodglot_eval_ipc_into`, `bloodglot_transpile_into`, and `bloodglot_fingerprint_into` return `i64`, JavaScript receives a `BigInt`. When `written < -1000n`, compute `const needed = Number(-written - 1000n)`, free the undersized output buffer with `blood_free(outputPtr, outputCapacity)`, allocate `blood_alloc(needed, 1)`, and retry.
5. **Reuse buffers across calls**: Hold persistent input and output buffers on a wrapper object and reallocate only when a request or response exceeds the current capacity. Calling `blood_free` on old buffers before reallocation and on disposal prevents linear memory growth across repeated calls.

### TypeScript Types

```ts
export interface BloodglotWasmExports extends WebAssembly.Exports {
  memory: WebAssembly.Memory;
  __wasm_call_ctors(): void;
  blood_alloc(size: number, align: number): number;
  blood_free(ptr: number, size: number): void;
  __blood_last_trap_ptr(): number;
  bloodglot_abi_version(): number;
  bloodglot_eval_json_into(
    requestPtr: number,
    requestLen: number,
    outPtr: number,
    outLen: number
  ): bigint;
  bloodglot_eval_ipc_into(
    requestIpcPtr: number,
    requestIpcLen: number,
    defaultTargetDialectPtr: number,
    defaultTargetDialectLen: number,
    tableNamePtr: number,
    tableNameLen: number,
    outPtr: number,
    outLen: number
  ): bigint;
  bloodglot_transpile_into(
    sourcePtr: number,
    sourceLen: number,
    sourceDialectTag: number,
    targetDialectTag: number,
    outPtr: number,
    outLen: number
  ): bigint;
  bloodglot_fingerprint_into(
    sourcePtr: number,
    sourceLen: number,
    sourceDialectTag: number,
    outPtr: number,
    outLen: number
  ): bigint;
  bloodglot_transpile_sql(
    sourcePtr: number,
    sourceLen: number,
    sourceDialectTag: number,
    targetDialectTag: number
  ): number;
  bloodglot_fingerprint_len(
    sourcePtr: number,
    sourceLen: number,
    sourceDialectTag: number
  ): number;
}
```

### JavaScript Example

The `BloodglotWasm` class below runs unmodified in Node.js and in browsers. In a browser, pass `await (await fetch("/bloodglot.wasm")).arrayBuffer()` to `BloodglotWasm.fromBytes`, or use `WebAssembly.instantiateStreaming(fetch("/bloodglot.wasm"), {})` directly.

```js
import { readFile } from "node:fs/promises";

const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder("utf-8", { fatal: true });

export class BloodglotWasm {
  constructor(instance, initialInputCapacity = 4096, initialOutputCapacity = 8192) {
    this.exports = instance.exports;
    if (typeof this.exports.__wasm_call_ctors === "function") {
      this.exports.__wasm_call_ctors();
    }
    this.inputCapacity = initialInputCapacity;
    this.outputCapacity = initialOutputCapacity;
    this.inputPtr = this.exports.blood_alloc(this.inputCapacity, 1);
    this.outputPtr = this.exports.blood_alloc(this.outputCapacity, 1);
    this.disposed = false;
  }

  static async fromBytes(wasmBytes) {
    const { instance } = await WebAssembly.instantiate(wasmBytes, {});
    return new BloodglotWasm(instance);
  }

  abiVersion() {
    return this.exports.bloodglot_abi_version();
  }

  lastTrapCode() {
    const trapPtr = this.exports.__blood_last_trap_ptr();
    return new Int32Array(this.exports.memory.buffer, trapPtr, 1)[0];
  }

  ensureInputCapacity(requiredBytes) {
    if (requiredBytes <= this.inputCapacity) {
      return;
    }
    this.exports.blood_free(this.inputPtr, this.inputCapacity);
    this.inputCapacity = requiredBytes;
    this.inputPtr = this.exports.blood_alloc(this.inputCapacity, 1);
  }

  ensureOutputCapacity(requiredBytes) {
    if (requiredBytes <= this.outputCapacity) {
      return;
    }
    this.exports.blood_free(this.outputPtr, this.outputCapacity);
    this.outputCapacity = requiredBytes;
    this.outputPtr = this.exports.blood_alloc(this.outputCapacity, 1);
  }

  evaluate(request) {
    if (this.disposed) {
      throw new Error("BloodglotWasm instance has already been disposed");
    }
    const payloadBytes = TEXT_ENCODER.encode(JSON.stringify(request));
    this.ensureInputCapacity(payloadBytes.length);
    new Uint8Array(
      this.exports.memory.buffer,
      this.inputPtr,
      payloadBytes.length
    ).set(payloadBytes);

    let written = this.exports.bloodglot_eval_json_into(
      this.inputPtr,
      payloadBytes.length,
      this.outputPtr,
      this.outputCapacity
    );

    if (written < -1000n) {
      const needed = Number(-written - 1000n);
      this.ensureOutputCapacity(needed);
      written = this.exports.bloodglot_eval_json_into(
        this.inputPtr,
        payloadBytes.length,
        this.outputPtr,
        this.outputCapacity
      );
    }

    if (written < 0n) {
      throw new Error(`bloodglot_eval_json_into failed with code ${written.toString()}`);
    }

    const resultSlice = new Uint8Array(
      this.exports.memory.buffer,
      this.outputPtr,
      Number(written)
    );
    return JSON.parse(TEXT_DECODER.decode(resultSlice));
  }

  dispose() {
    if (this.disposed) {
      return;
    }
    this.exports.blood_free(this.inputPtr, this.inputCapacity);
    this.exports.blood_free(this.outputPtr, this.outputCapacity);
    this.disposed = true;
  }
}

const wasmBytes = await readFile("build/bloodglot.wasm");
const module = await WebAssembly.compile(wasmBytes);
const imports = WebAssembly.Module.imports(module);
if (imports.length !== 0) {
  throw new Error(`Expected zero Wasm imports, found ${imports.length}`);
}

const client = await BloodglotWasm.fromBytes(wasmBytes);
try {
  const response = client.evaluate({
    id: "wasm_1",
    mode: "stmt",
    source_lang: "tsql",
    target_dialect: "snowflake",
    text: "SELECT TOP (5) ISNULL(region, 'UNKNOWN') AS region FROM sales.orders",
  });
  console.log("ABI version:", client.abiVersion());
  console.log("Status:", response.status);
  console.log("SQL:", response.sql);
  console.log("Physical tables:", response.physical_tables);
  console.log("Fingerprint:", response.fingerprint_sha256);

  const pagesBefore = client.exports.memory.buffer.byteLength / 65536;
  for (let index = 0; index < 100; index += 1) {
    const repeated = client.evaluate({
      id: `repeat_${index}`,
      mode: "expr",
      source_lang: "datastage",
      target_dialect: "duckdb",
      text: "Trim(InLink.CUSTOMER_CODE) : '-' : #API_TOKEN#",
      secret_params: ["API_TOKEN"],
    });
    if (repeated.status !== "compiled") {
      throw new Error(`Unexpected status: ${repeated.status}`);
    }
  }
  const pagesAfter = client.exports.memory.buffer.byteLength / 65536;
  console.log("Pages before/after 100 reused calls:", pagesBefore, pagesAfter);
} finally {
  client.dispose();
}
```

Run the module in Node.js:

```sh
node wasm_example.mjs
```

## Python

Python services can call `build/libbloodglot.so` directly through the standard library `ctypes` module without compiling a C extension, then feed compiled SQL and lineage metadata straight into Polars `DataFrame` pipelines and DuckDB queries over Parquet and Arrow tables.

### `ctypes` Client

The `BloodglotClient` class below registers the calling OS thread via `blood_thread_enter()`, binds `bloodglot_eval_json_into`, `bloodglot_transpile_into`, and `bloodglot_fingerprint_into`, checks `blood_last_trap_code() == 0` after every call, grows its reusable output buffer automatically whenever a call returns `-(needed + 1000)`, and leaves the Blood thread runtime cleanly on `close()` or context-manager exit.

```python
from __future__ import annotations

import ctypes
import json
from pathlib import Path
from typing import Any


class BloodglotTrapError(RuntimeError):
    """Raised when the Blood runtime traps an invalid C-ABI invocation."""


class BloodglotClient:
    """Thread-affine ctypes wrapper around libbloodglot.so with automatic buffer resizing."""

    def __init__(
        self,
        shared_library_path: str | Path,
        initial_output_capacity: int = 4096,
    ) -> None:
        """Loads libbloodglot.so, binds C-ABI symbols, and enters the Blood foreign thread runtime.

        Args:
            shared_library_path: Filesystem path to the compiled libbloodglot.so shared library.
            initial_output_capacity: Starting byte capacity for the reusable output buffer.
        """
        self._library = ctypes.CDLL(str(shared_library_path))
        self._bind_symbols()

        enter_code = int(self._library.blood_thread_enter())
        if enter_code != 0:
            raise BloodglotTrapError(f"blood_thread_enter failed with code {enter_code}")

        self._closed = False
        self._output_capacity = max(initial_output_capacity, 64)
        self._output_buffer = (ctypes.c_uint8 * self._output_capacity)()

    def _bind_symbols(self) -> None:
        """Configures ctypes argument and return types for exported C-ABI symbols."""
        byte_pointer = ctypes.POINTER(ctypes.c_uint8)

        self._library.blood_thread_enter.argtypes = []
        self._library.blood_thread_enter.restype = ctypes.c_int32

        self._library.blood_thread_leave.argtypes = []
        self._library.blood_thread_leave.restype = None

        self._library.blood_last_trap_code.argtypes = []
        self._library.blood_last_trap_code.restype = ctypes.c_int32

        self._library.blood_last_trap_msg.argtypes = []
        self._library.blood_last_trap_msg.restype = ctypes.c_char_p

        self._library.bloodglot_abi_version.argtypes = []
        self._library.bloodglot_abi_version.restype = ctypes.c_uint32

        self._library.bloodglot_eval_json_into.argtypes = [
            byte_pointer,
            ctypes.c_size_t,
            byte_pointer,
            ctypes.c_size_t,
        ]
        self._library.bloodglot_eval_json_into.restype = ctypes.c_int64

        self._library.bloodglot_transpile_into.argtypes = [
            byte_pointer,
            ctypes.c_size_t,
            ctypes.c_uint32,
            ctypes.c_uint32,
            byte_pointer,
            ctypes.c_size_t,
        ]
        self._library.bloodglot_transpile_into.restype = ctypes.c_int64

        self._library.bloodglot_fingerprint_into.argtypes = [
            byte_pointer,
            ctypes.c_size_t,
            ctypes.c_uint32,
            byte_pointer,
            ctypes.c_size_t,
        ]
        self._library.bloodglot_fingerprint_into.restype = ctypes.c_int64

    def _check_trap(self) -> None:
        """Raises BloodglotTrapError when the current thread holds a non-zero trap code."""
        trap_code = int(self._library.blood_last_trap_code())
        if trap_code != 0:
            raw_message = self._library.blood_last_trap_msg()
            message = raw_message.decode("utf-8", errors="replace") if raw_message else ""
            raise BloodglotTrapError(f"bloodglot trap {trap_code}: {message}")

    def _ensure_output_capacity(self, required_bytes: int) -> None:
        """Grows the reusable disjoint output buffer to at least required_bytes.

        Args:
            required_bytes: Minimum byte length needed for the next call.
        """
        if required_bytes > self._output_capacity:
            self._output_capacity = required_bytes
            self._output_buffer = (ctypes.c_uint8 * self._output_capacity)()

    def _as_input_buffer(
        self,
        payload_bytes: bytes,
    ) -> tuple[ctypes.Array[ctypes.c_uint8] | None, Any, int]:
        """Copies input bytes into a ctypes byte array and returns its pointer and length.

        Args:
            payload_bytes: UTF-8 encoded input bytes.
        """
        payload_length = len(payload_bytes)
        if payload_length == 0:
            return None, ctypes.POINTER(ctypes.c_uint8)(), 0

        input_array = (ctypes.c_uint8 * payload_length).from_buffer_copy(payload_bytes)
        input_pointer = ctypes.cast(input_array, ctypes.POINTER(ctypes.c_uint8))
        return input_array, input_pointer, payload_length

    def abi_version(self) -> int:
        """Returns the C-ABI version number reported by libbloodglot.so."""
        version = int(self._library.bloodglot_abi_version())
        self._check_trap()
        return version

    def evaluate(self, request: dict[str, Any]) -> dict[str, Any]:
        """Evaluates one structured JSON compilation request with automatic output buffer resizing.

        Args:
            request: Dictionary matching the Bloodglot JSON request schema.
        """
        if self._closed:
            raise RuntimeError("BloodglotClient is closed")

        encoded_request = json.dumps(request, separators=(",", ":")).encode("utf-8")
        input_array, input_pointer, request_length = self._as_input_buffer(encoded_request)
        output_pointer = ctypes.cast(self._output_buffer, ctypes.POINTER(ctypes.c_uint8))
        written = int(
            self._library.bloodglot_eval_json_into(
                input_pointer,
                request_length,
                output_pointer,
                self._output_capacity,
            )
        )
        self._check_trap()

        if written < -1000:
            needed_bytes = -written - 1000
            self._ensure_output_capacity(needed_bytes)
            output_pointer = ctypes.cast(self._output_buffer, ctypes.POINTER(ctypes.c_uint8))
            written = int(
                self._library.bloodglot_eval_json_into(
                    input_pointer,
                    request_length,
                    output_pointer,
                    self._output_capacity,
                )
            )
            self._check_trap()

        del input_array
        if written < 0:
            raise ValueError(f"bloodglot_eval_json_into failed with code {written}")

        payload_bytes = bytes(self._output_buffer[:written])
        return json.loads(payload_bytes.decode("utf-8"))

    def transpile_sql(
        self,
        source_sql: str,
        source_dialect_tag: int,
        target_dialect_tag: int,
    ) -> str:
        """Transpiles raw SQL between two dialect tags with automatic output buffer resizing.

        Args:
            source_sql: Input SQL statement text.
            source_dialect_tag: Integer tag of the source SQL dialect (0..17).
            target_dialect_tag: Integer tag of a verified target SQL dialect (0..3 or 8..10).
        """
        if self._closed:
            raise RuntimeError("BloodglotClient is closed")

        input_array, input_pointer, source_length = self._as_input_buffer(
            source_sql.encode("utf-8")
        )
        output_pointer = ctypes.cast(self._output_buffer, ctypes.POINTER(ctypes.c_uint8))
        written = int(
            self._library.bloodglot_transpile_into(
                input_pointer,
                source_length,
                source_dialect_tag,
                target_dialect_tag,
                output_pointer,
                self._output_capacity,
            )
        )
        self._check_trap()

        if written < -1000:
            needed_bytes = -written - 1000
            self._ensure_output_capacity(needed_bytes)
            output_pointer = ctypes.cast(self._output_buffer, ctypes.POINTER(ctypes.c_uint8))
            written = int(
                self._library.bloodglot_transpile_into(
                    input_pointer,
                    source_length,
                    source_dialect_tag,
                    target_dialect_tag,
                    output_pointer,
                    self._output_capacity,
                )
            )
            self._check_trap()

        del input_array
        if written == -2:
            raise ValueError("Unknown SQL dialect tag")
        if written < 0:
            raise ValueError(f"SQL transpilation failed closed with code {written}")

        return bytes(self._output_buffer[:written]).decode("utf-8")

    def fingerprint_sql(self, source_sql: str, source_dialect_tag: int) -> str:
        """Computes the 64-character SHA-256 canonical AST digest for raw SQL.

        Args:
            source_sql: Input SQL statement text.
            source_dialect_tag: Integer tag of the source SQL dialect (0..17).
        """
        if self._closed:
            raise RuntimeError("BloodglotClient is closed")

        self._ensure_output_capacity(64)
        input_array, input_pointer, source_length = self._as_input_buffer(
            source_sql.encode("utf-8")
        )
        output_pointer = ctypes.cast(self._output_buffer, ctypes.POINTER(ctypes.c_uint8))
        written = int(
            self._library.bloodglot_fingerprint_into(
                input_pointer,
                source_length,
                source_dialect_tag,
                output_pointer,
                self._output_capacity,
            )
        )
        self._check_trap()
        del input_array

        if written == -2:
            raise ValueError("Unknown SQL dialect tag")
        if written != 64:
            raise ValueError(f"SQL fingerprinting failed with code {written}")

        return bytes(self._output_buffer[:64]).decode("ascii")

    def close(self) -> None:
        """Leaves the Blood foreign thread runtime cleanly."""
        if not self._closed:
            self._library.blood_thread_leave()
            self._closed = True

    def __enter__(self) -> BloodglotClient:
        """Returns this client for use in a context manager block."""
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None:
        """Closes this client when leaving a context manager block.

        Args:
            exc_type: Exception type raised inside the context block, if any.
            exc_value: Exception instance raised inside the context block, if any.
            traceback: Exception traceback raised inside the context block, if any.
        """
        self.close()
```

### Polars and DuckDB Example

The pipeline below evaluates a Polars `DataFrame` of legacy SQL and ETL expressions (T-SQL, DataStage, Power BI DAX, Informatica, and SAP Data Services ATL) targeting `databricks`, `duckdb`, `spark`, and `snowflake`, produces a typed Polars audit `DataFrame` with lineage and AST fingerprints, and executes both compiled DuckDB SQL and a `needs_stage` lookup-stage join against Parquet tables in DuckDB before returning results directly as a Polars `DataFrame` via `connection.sql(...).pl()`.

```python
import json
from pathlib import Path
from typing import Any

import duckdb
import polars as pl


def compile_migration_dataframe(
    client: BloodglotClient,
    source_dataframe: pl.DataFrame,
) -> pl.DataFrame:
    """Compiles a Polars DataFrame of legacy SQL and ETL expressions into a typed audit DataFrame.

    Args:
        client: Active BloodglotClient bound to the current OS thread.
        source_dataframe: Input Polars DataFrame containing request metadata and source code.
    """
    records: list[dict[str, Any]] = []
    for row in source_dataframe.iter_rows(named=True):
        request: dict[str, Any] = {
            "id": row["item_id"],
            "mode": row["mode"],
            "source_lang": row["source_lang"],
            "target_dialect": row["target_dialect"],
            "text": row["source_text"],
        }
        if row["secret_params"]:
            request["secret_params"] = row["secret_params"]
        if row["column_types_json"]:
            request["column_types"] = json.loads(row["column_types_json"])

        response = client.evaluate(request)
        output_lineage = [
            f"{output['name']}<-{','.join(output['inputs'])}"
            for output in response["outputs"]
        ]
        records.append(
            {
                "item_id": response["id"],
                "source_lang": row["source_lang"],
                "target_dialect": row["target_dialect"],
                "status": response["status"],
                "reason_code": response["reason_code"],
                "compiled_sql": response["sql"],
                "fingerprint_sha256": response["fingerprint_sha256"],
                "physical_tables": response["physical_tables"],
                "used_columns": response["used_columns"],
                "output_lineage": output_lineage,
                "stage_count": len(response["stages"]),
                "stages_json": json.dumps(response["stages"]),
            }
        )

    return pl.DataFrame(
        records,
        schema={
            "item_id": pl.String,
            "source_lang": pl.String,
            "target_dialect": pl.String,
            "status": pl.String,
            "reason_code": pl.String,
            "compiled_sql": pl.String,
            "fingerprint_sha256": pl.String,
            "physical_tables": pl.List(pl.String),
            "used_columns": pl.List(pl.String),
            "output_lineage": pl.List(pl.String),
            "stage_count": pl.Int64,
            "stages_json": pl.String,
        },
    )


def execute_duckdb_with_lookup_stage(
    client: BloodglotClient,
    orders_parquet_path: Path,
    customers_parquet_path: Path,
) -> pl.DataFrame:
    """Executes a compiled DuckDB expression and resolves a NeedsStage lookup descriptor into Polars.

    Args:
        client: Active BloodglotClient bound to the current OS thread.
        orders_parquet_path: Path to the orders Parquet table.
        customers_parquet_path: Path to the customer dimension Parquet table.
    """
    margin_response = client.evaluate(
        {
            "id": "margin_expr",
            "mode": "expr",
            "source_lang": "informatica",
            "target_dialect": "duckdb",
            "text": "IIF(ISNULL(discount_amt), gross_amt, gross_amt - discount_amt)",
        }
    )
    if margin_response["status"] != "compiled":
        raise ValueError(f"Margin expression failed: {margin_response['reason_code']}")

    lookup_response = client.evaluate(
        {
            "id": "tier_lookup",
            "mode": "expr",
            "source_lang": "atl",
            "target_dialect": "duckdb",
            "text": (
                "lookup_ext([dim_customer, 'PRE_LOAD_CACHE', 'MAX'], "
                "[customer_tier], ['STANDARD'], [customer_id, '=', orders.customer_id])"
            ),
        }
    )
    if lookup_response["status"] != "needs_stage":
        raise ValueError(f"Expected needs_stage status, got {lookup_response['status']}")

    stage = lookup_response["stages"][0]
    lookup_relation = stage["relation"]
    lookup_key_sql = stage["key_sql"]
    lookup_default_sql = stage["default_sql"]

    connection = duckdb.connect()
    try:
        connection.execute(
            f"CREATE VIEW orders AS SELECT * FROM read_parquet('{orders_parquet_path.as_posix()}')"
        )
        connection.execute(
            f"CREATE VIEW {lookup_relation} AS SELECT * FROM read_parquet('{customers_parquet_path.as_posix()}')"
        )

        query_sql = (
            f"SELECT orders.order_id, "
            f"{margin_response['sql']} AS net_amount, "
            f"COALESCE({lookup_relation}.customer_tier, {lookup_default_sql}) AS customer_tier "
            f"FROM orders "
            f"LEFT JOIN {lookup_relation} "
            f"ON {lookup_relation}.customer_id = {lookup_key_sql} "
            f"ORDER BY orders.order_id"
        )
        return connection.sql(query_sql).pl()
    finally:
        connection.close()


def run_migration_pipeline(
    shared_library_path: Path,
    orders_parquet_path: Path,
    customers_parquet_path: Path,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Runs the batch Polars audit and DuckDB execution pipeline end to end.

    Args:
        shared_library_path: Path to build/libbloodglot.so.
        orders_parquet_path: Path to write and query the sample orders Parquet table.
        customers_parquet_path: Path to write and query the sample customer Parquet table.
    """
    source_dataframe = pl.DataFrame(
        {
            "item_id": [
                "tsql_invoice_query",
                "datastage_customer_key",
                "dax_discount_label",
                "infa_code_position",
                "atl_customer_tier_lookup",
            ],
            "mode": ["stmt", "expr", "expr", "expr", "expr"],
            "source_lang": ["tsql", "datastage", "dax", "informatica", "atl"],
            "target_dialect": ["databricks", "duckdb", "snowflake", "spark", "duckdb"],
            "source_text": [
                "SELECT TOP (10) ISNULL(customer_id, 0) AS customer_id, CAST(amount AS MONEY) AS total_amount FROM sales.invoices",
                "Trim(InLink.ACCOUNT_CODE) : '-' : #API_SECRET#",
                'IF([Qty] = 0, "ZERO", TRIM([Category]) & "-OK")',
                "IIF(ISNULL(CODE), 'NONE', TO_CHAR(INSTR(CODE, '-')))",
                "lookup_ext([dim_customer, 'PRE_LOAD_CACHE', 'MAX'], [customer_tier], ['STANDARD'], [customer_id, '=', orders.customer_id])",
            ],
            "secret_params": [[], ["API_SECRET"], [], [], []],
            "column_types_json": [None, None, '{"Qty": "INTEGER"}', None, None],
        }
    )

    pl.DataFrame(
        {
            "order_id": [101, 102, 103],
            "customer_id": [1, 2, 99],
            "gross_amt": [250.0, 400.0, 120.0],
            "discount_amt": [None, 50.0, 20.0],
        }
    ).write_parquet(orders_parquet_path)

    pl.DataFrame(
        {
            "customer_id": [1, 2],
            "customer_tier": ["GOLD", "SILVER"],
        }
    ).write_parquet(customers_parquet_path)

    with BloodglotClient(shared_library_path, initial_output_capacity=64) as client:
        audit_dataframe = compile_migration_dataframe(client, source_dataframe)
        result_dataframe = execute_duckdb_with_lookup_stage(
            client,
            orders_parquet_path,
            customers_parquet_path,
        )

    return audit_dataframe, result_dataframe
```

Run the combined Python module with `uv` (`pyarrow` is required here only for DuckDB's `.pl()` and `.register(dataframe)` bridge):

```sh
uv run --with duckdb --with polars --with pyarrow python3 migration_pipeline.py
```

DuckDB also queries in-memory Polars `DataFrame` objects through Apache Arrow without writing Parquet files first by calling `connection.register("orders", orders_dataframe)` before running `connection.sql(query_sql).pl()`.

### Arrow IPC

Both `bloodglot_eval_ipc_into` and `bloodglot batch --ipc --to <dialect> --table <name>` (alias `batch-eval --ipc`) accept an Apache Arrow IPC stream in RAM with a required `text` or `expression` column and optional `id` (string or integer), `source_lang` (default `"duckdb"`), `mode` (default `"stmt"`), `target_dialect`, `column_types` (alias `column_types_json`), `schemas` (alias `schemas_json`), `params` (alias `params_json`), and `secret_params` (alias `secret_params_json`) columns. Metadata columns hold UTF-8 JSON strings (`{string: string}` for `column_types`, `{string: string[]}` for `schemas`, and `string[]` for `params` and `secret_params`). Consecutive rows with identical `schemas` or `column_types` JSON reuse the parsed definitions, and malformed per-row JSON metadata cells fail closed on that row with `reason_code = "invalid_request"`. Because the `bloodpbi` `expressions` catalog table already exposes `id`, `source_lang`, `mode`, and `expression`, it streams directly into Bloodglot with zero temporary files and zero column renaming.

Polars includes native Rust Arrow IPC support via `polars.DataFrame.write_ipc_stream` (pass `compat_level=pl.CompatLevel.oldest()` so Polars emits standard `LargeUtf8` instead of `Utf8View`) and `polars.read_ipc_stream`, so Python services exchange Arrow IPC bytes directly with `bloodglot_eval_ipc_into` and `bloodglot batch --ipc` with zero `pyarrow` dependency. `pyarrow` is only needed when calling DuckDB's Python `.pl()` or `.register(dataframe)` bridge.

Select one of five flat Arrow IPC output tables keyed by `id`:

- `outcomes` (default): `id`, `status`, `reason_code`, `sql`, `fingerprint_sha256`, `fingerprint_blake3`, `physical_tables_json`, `used_columns_json`, `row_columns_json`, `row_tables_json`, `statement_count`, `stage_count`, `diagnostic_count`.
- `outputs`: `id`, `output_index`, `name`, `kind`, `inputs_json`, `unresolved_json`, `missing_json`, `excluded_json`.
- `statements`: `id`, `statement_index`, `kind`, `target`, `status`, `reason_code`, `span_start`, `span_end`, `line`, `col`, `sql`, `fingerprint_sha256`, `physical_tables_json`, `used_columns_json`, `row_columns_json`.
- `stages`: `id`, `stage_id`, `kind`, `relation`, `key_sql`, `default_sql`, `return_sql`, `span_start`, `span_end`.
- `diagnostics`: `id`, `diagnostic_index`, `code`, `severity`, `span_start`, `span_end`, `line`, `col`, `message`.

```python
import io
import subprocess

import polars as pl

expressions_dataframe = pl.DataFrame(
    {
        "artifact_name": ["sales.pbix", "sales.pbix"],
        "id": ["m1", "m2"],
        "source_lang": ["dax", "m_query"],
        "mode": ["expr", "expr"],
        "expression": [
            "RELATED(DimProduct[Category])",
            "Number.Round([Price], 2)",
        ],
    }
)
input_stream = io.BytesIO()
expressions_dataframe.write_ipc_stream(
    input_stream, compat_level=pl.CompatLevel.oldest()
)
ipc_payload = input_stream.getvalue()

outcomes_bytes = subprocess.run(
    ["bloodglot", "batch", "--ipc", "--to", "databricks", "--table", "outcomes"],
    input=ipc_payload,
    capture_output=True,
    check=True,
).stdout
stages_bytes = subprocess.run(
    ["bloodglot", "batch", "--ipc", "--to", "databricks", "--table", "stages"],
    input=ipc_payload,
    capture_output=True,
    check=True,
).stdout

outcomes_dataframe = pl.read_ipc_stream(outcomes_bytes)
stages_dataframe = pl.read_ipc_stream(stages_bytes)
report_dataframe = (
    outcomes_dataframe.select("id", "status", "sql")
    .join(
        stages_dataframe.select("id", "relation", "return_sql"),
        on="id",
        how="left",
    )
    .sort("id")
)
```

Run the Polars Arrow IPC example without `pyarrow`:

```sh
uv run --with polars python3 ipc_pipeline.py
```
