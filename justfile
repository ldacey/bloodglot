set shell := ["bash", "-euo", "pipefail", "-c"]

blood := `if [ -x "$HOME/.blood/bin/blood" ]; then printf "%s" "$HOME/.blood/bin/blood"; elif [ -x "$HOME/.local/blood/blood" ]; then printf "%s" "$HOME/.local/blood/blood"; else command -v blood; fi`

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
    "{{blood}}" build bloodglot.cabi --emit cdylib --emit-header build/bloodglot.h -o build/libbloodglot.so

cli:
    mkdir -p build
    "{{blood}}" build bloodglot.cli.main -o build/bloodglot

release:
    mkdir -p build
    "{{blood}}" build --release --opt 3 --lto thin bloodglot.cli.main -o build/bloodglot
    "{{blood}}" build --release --opt 3 --lto thin bloodglot.cabi --emit cdylib --emit-header build/bloodglot.h -o build/libbloodglot.so
    "{{blood}}" build --release --opt 3 --lto thin bloodglot.cabi --target wasm32-unknown-unknown --emit cdylib -o build/bloodglot.wasm

bench: release
    #!/usr/bin/env bash
    set -euo pipefail
    if command -v uv >/dev/null 2>&1; then
        uv run --with polars python3 benchmarks/bench_sqlglot.py
    else
        python3 benchmarks/bench_sqlglot.py
    fi

pytest: cli cabi
    #!/usr/bin/env bash
    set -euo pipefail
    if command -v uv >/dev/null 2>&1; then
        uv run --with pytest --with duckdb --with polars --with "sqlglot[c]" pytest -v tests/
    else
        python3 -m pytest -v tests/
    fi

pytest-spark: cli
    uv run --with pytest --with duckdb --with "sqlglot[c]" --with pyspark==4.3.0 pytest -v tests/test_spark_parity.py

record-databricks: cli
    uv run --with pytest --with duckdb --with "sqlglot[c]" python tests/record_databricks_e4.py

record-snowflake: cli
    uv run --with pytest --with duckdb --with "sqlglot[c]" --with snowflake-connector-python python tests/record_snowflake.py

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
