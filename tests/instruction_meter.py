"""Counts the WebAssembly instructions of one compilation, which needs no clock."""

from __future__ import annotations

import json
from pathlib import Path
from typing import NamedTuple

import wasmtime

MODULE_PATH = Path(__file__).resolve().parents[1] / "build" / "bloodglot.wasm"
FIXED_INSTRUCTIONS = 40_000_000
INSTRUCTIONS_PER_BYTE = 15_000
UNBOUNDED_INSTRUCTIONS = 20_000_000_000
OUTPUT_CAPACITY = 1 << 20
RESIZE_OFFSET = 1_000


class Measurement(NamedTuple):
    """Instruction count and decoded response of one compilation."""

    instructions: int
    response: dict[str, object]


class InstructionMeter:
    """Runs each request in a fresh WebAssembly instance with a fuel counter."""

    def __init__(self, module_path: Path = MODULE_PATH) -> None:
        """Compiles the WebAssembly module with fuel counting.

        Args:
            module_path: Path of the compiled WebAssembly module.
        """
        assert module_path.is_file(), f"missing {module_path}; run just wasm"
        configuration = wasmtime.Config()
        configuration.consume_fuel = True
        self._engine = wasmtime.Engine(configuration)
        self._module = wasmtime.Module.from_file(self._engine, str(module_path))

    def measure(
        self,
        source_language: str,
        text: str,
        mode: str = "expr",
        limit: int = UNBOUNDED_INSTRUCTIONS,
    ) -> Measurement:
        """Compiles one text to DuckDB SQL and stops it at an instruction limit.

        Args:
            source_language: Source SQL dialect or expression language.
            text: Source text.
            mode: Fragment mode ('expr' or 'stmt').
            limit: Largest number of instructions before the run is stopped.
        """
        request = json.dumps(
            {
                "id": "meter",
                "mode": mode,
                "source_lang": source_language,
                "target_dialect": "duckdb",
                "text": text,
            }
        ).encode()
        capacity = OUTPUT_CAPACITY
        while True:
            instructions, written, output = self._run(request, capacity, limit)
            if written >= -RESIZE_OFFSET:
                break
            capacity = -written - RESIZE_OFFSET

        assert written > 0, written
        return Measurement(instructions, json.loads(output))

    def _run(self, request: bytes, capacity: int, limit: int) -> tuple[int, int, bytes]:
        """Evaluates one JSON request and returns its count, return code and output.

        Args:
            request: Encoded JSON request.
            capacity: Size of the output buffer in bytes.
            limit: Largest number of instructions before the run is stopped.
        """
        store = wasmtime.Store(self._engine)
        store.set_fuel(UNBOUNDED_INSTRUCTIONS)
        exports = wasmtime.Instance(store, self._module, []).exports(store)
        exports["__wasm_call_ctors"](store)
        request_pointer = exports["blood_alloc"](store, len(request), 1)
        output_pointer = exports["blood_alloc"](store, capacity, 1)
        memory = exports["memory"]
        memory.write(store, request, request_pointer)

        store.set_fuel(limit)
        try:
            written = exports["bloodglot_eval_json_into"](
                store, request_pointer, len(request), output_pointer, capacity
            )
        except wasmtime.Trap as trap:
            if trap.trap_code != wasmtime.TrapCode.OUT_OF_FUEL:
                raise
            raise AssertionError(f"compilation exceeds {limit:,} instructions") from trap

        instructions = limit - store.get_fuel()
        output = memory.read(store, output_pointer, output_pointer + max(written, 0))
        return instructions, written, bytes(output)

    def compile_within_budget(
        self, source_language: str, text: str, mode: str = "expr"
    ) -> dict[str, object]:
        """Compiles one text and fails when its work exceeds a linear function of its size.

        Args:
            source_language: Source SQL dialect or expression language.
            text: Source text.
            mode: Fragment mode ('expr' or 'stmt').
        """
        limit = FIXED_INSTRUCTIONS + INSTRUCTIONS_PER_BYTE * len(text.encode())
        return self.measure(source_language, text, mode, limit).response
