set shell := ["bash", "-euo", "pipefail", "-c"]

blood := `if [ -x "$HOME/.blood/bin/blood" ]; then printf "%s" "$HOME/.blood/bin/blood"; elif [ -x "$HOME/.local/blood/blood" ]; then printf "%s" "$HOME/.local/blood/blood"; else command -v blood; fi`
prefix := env("PREFIX", env("HOME") + "/.local")
abaplint_version := "2.120.156"
dylib_ext := if os() == "macos" { "dylib" } else { "so" }

default:
    @just --list

check:
    #!/usr/bin/env bash
    set -euo pipefail
    "{{blood}}" check
    status=0
    report=$("{{blood}}" lint 2>&1) || status=$?
    printf '%s\n' "$report"
    if [ "$status" -ne 0 ] || ! grep -qx "ok: 0 lint findings" <<< "$report"; then
        echo "error: blood lint must report no findings, including advice" >&2
        exit 1
    fi
    dead_status=0
    dead_report=$("{{blood}}" lint --dead 2>&1) || dead_status=$?
    printf '%s\n' "$dead_report"
    if [ "$dead_status" -ne 0 ] || ! grep -qx "dead: none (0 definitions, 0 lines)" <<< "$dead_report"; then
        echo "error: blood lint --dead must report 0 dead definitions" >&2
        exit 1
    fi
    "{{blood}}" test
    just wasm
    just cabi
    just cli
    just corpus-verify
    just coverage-check
    just pytest

wasm:
    mkdir -p build
    "{{blood}}" build bloodglot.cabi --target wasm32-unknown-unknown --emit cdylib -o build/bloodglot.wasm

cabi:
    mkdir -p build
    "{{blood}}" build bloodglot.cabi --emit cdylib --emit-header build/bloodglot.h -o "build/libbloodglot.{{dylib_ext}}"

cli:
    mkdir -p build
    "{{blood}}" build bloodglot.cli.main -o build/bloodglot

release:
    mkdir -p build
    "{{blood}}" build --release --opt 3 --lto thin bloodglot.cli.main -o build/bloodglot
    "{{blood}}" build --release --opt 3 --lto thin bloodglot.cabi --emit cdylib --emit-header build/bloodglot.h -o "build/libbloodglot.{{dylib_ext}}"
    "{{blood}}" build --release --opt 3 --lto thin bloodglot.cabi --target wasm32-unknown-unknown --emit cdylib -o build/bloodglot.wasm

install: release
    mkdir -p "{{prefix}}/bin"
    install -m 755 build/bloodglot "{{prefix}}/bin/bloodglot"

dist target="": release
    #!/usr/bin/env bash
    set -euo pipefail
    export LC_ALL=C COPYFILE_DISABLE=1
    host_target="{{target}}"
    if [ -z "$host_target" ]; then
        case "$(uname -sm)" in
            "Darwin arm64") host_target="macos-arm64" ;;
            "Linux x86_64") host_target="linux-x86_64" ;;
            "Linux aarch64") host_target="linux-arm64" ;;
            *) echo "error: unsupported host $(uname -sm), pass target=<name>" >&2; exit 1 ;;
        esac
    fi
    stage="build/dist/bloodglot-${host_target}"
    rm -rf "$stage"
    mkdir -p "$stage" build/dist
    install -m 755 build/bloodglot "$stage/bloodglot"
    cp "build/libbloodglot.{{dylib_ext}}" build/bloodglot.h build/bloodglot.wasm LICENSE README.md "$stage/"
    if [ "$(uname -s)" = "Darwin" ]; then
        strip -x "$stage/bloodglot" "$stage/libbloodglot.{{dylib_ext}}"
        codesign --force --sign - --timestamp=none "$stage/bloodglot" "$stage/libbloodglot.{{dylib_ext}}"
        codesign --verify --verbose=2 "$stage/bloodglot" "$stage/libbloodglot.{{dylib_ext}}"
        "$stage/bloodglot" --version >/dev/null
        tar --uid 0 --gid 0 --no-xattrs -C "$stage" -czf "build/dist/bloodglot-${host_target}.tar.gz" \
            bloodglot "libbloodglot.{{dylib_ext}}" bloodglot.h bloodglot.wasm LICENSE README.md
    else
        strip "$stage/bloodglot" "$stage/libbloodglot.{{dylib_ext}}"
        "$stage/bloodglot" --version >/dev/null
        tar --owner=0 --group=0 --numeric-owner -C "$stage" -czf "build/dist/bloodglot-${host_target}.tar.gz" \
            bloodglot "libbloodglot.{{dylib_ext}}" bloodglot.h bloodglot.wasm LICENSE README.md
    fi
    rm -rf "$stage"
    printf '%s\n' "build/dist/bloodglot-${host_target}.tar.gz"

bench: release
    #!/usr/bin/env bash
    set -euo pipefail
    if command -v uv >/dev/null 2>&1; then
        uv run --with polars python3 benchmarks/bench_sqlglot.py
    else
        python3 benchmarks/bench_sqlglot.py
    fi

pytest: cli cabi wasm abaplint-oracle
    #!/usr/bin/env bash
    set -euo pipefail
    export ABAPLINT_ORACLE_REQUIRED="{{abaplint_version}}"
    if command -v uv >/dev/null 2>&1; then
        uv run --with pytest --with duckdb --with polars --with "sqlglot[c]" --with wasmtime pytest -v tests/
    else
        python3 -m pytest -v tests/
    fi

pytest-spark: cli
    uv run --with pytest --with duckdb --with "sqlglot[c]" --with pyspark==4.3.0 pytest -v tests/test_spark_parity.py

abaplint-oracle:
    #!/usr/bin/env bash
    set -euo pipefail
    manifest=.cache/abaplint/node_modules/@abaplint/core/package.json
    if [ ! -f "$manifest" ] || [ "$(node -p 'JSON.parse(fs.readFileSync(process.argv[1])).version' "$manifest")" != "{{abaplint_version}}" ]; then
        mkdir -p .cache/abaplint
        npm --prefix .cache/abaplint install --no-save --no-audit --no-fund "@abaplint/core@{{abaplint_version}}"
    fi

pytest-abaplint: cli abaplint-oracle
    ABAPLINT_ORACLE_REQUIRED="{{abaplint_version}}" uv run --with pytest --with duckdb --with polars --with "sqlglot[c]" pytest -v tests/test_abaplint_judges.py

stale-records: cli
    uv run --with pytest --with duckdb --with polars --with "sqlglot[c]" python tests/recorded_evidence.py

record-databricks: cli
    uv run --with pytest --with duckdb --with "sqlglot[c]" python tests/record_databricks_e4.py
    just stale-records

record-snowflake: cli
    uv run --with pytest --with duckdb --with "sqlglot[c]" --with snowflake-connector-python python tests/record_snowflake.py
    just stale-records

record-postgres: cli
    uv run --with pytest --with duckdb --with polars --with "sqlglot[c]" --with "psycopg[binary]" python tests/record_postgres.py

record-trino: cli
    uv run --with pytest --with duckdb --with polars --with "sqlglot[c]" python tests/record_trino.py

record-bigquery: cli
    uv run --with pytest --with duckdb --with polars --with "sqlglot[c]" --with google-auth --with requests python tests/record_bigquery.py
    just stale-records

coverage: cli
    #!/usr/bin/env bash
    set -euo pipefail
    if command -v uv >/dev/null 2>&1; then
        uv run --with pytest --with duckdb --with "sqlglot[c]" python tests/coverage_report.py
    else
        python3 tests/coverage_report.py
    fi

coverage-check: cli
    #!/usr/bin/env bash
    set -euo pipefail
    if command -v uv >/dev/null 2>&1; then
        uv run --with pytest --with duckdb --with "sqlglot[c]" python tests/coverage_report.py --check
    else
        python3 tests/coverage_report.py --check
    fi

corpus-verify:
    python3 corpus/fetch_corpus.py --verify

corpus-rebuild:
    python3 corpus/fetch_corpus.py
