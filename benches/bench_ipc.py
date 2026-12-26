"""Benchmark shm-sandbox-wire binary framing vs JSON + base64 IPC encoding."""

from __future__ import annotations

import base64
import json
import time

from shm_sandbox_wire import (
    HAS_RUST_CORE,
    MsgType,
    ShmRing,
    ToolCall,
    ToolOp,
    decode_tool_call,
    encode_tool_call,
)


def bench_shm_wire(payload_size: int, iterations: int) -> tuple[float, float]:
    body = bytes([i & 0xFF for i in range(payload_size)])
    call = ToolCall(op=ToolOp.WRITE_FILE, target="/workspace/chunk.bin", body=body)
    with ShmRing.create(1024 * 1024) as ring:
        t0 = time.perf_counter()
        total_wire_bytes = 0
        for i in range(iterations):
            raw = encode_tool_call(call)
            total_wire_bytes += len(raw) + 24
            ring.try_push(MsgType.REQUEST, raw, request_id=i)
            frame = ring.try_pop()
            _ = decode_tool_call(frame.payload)
        elapsed = time.perf_counter() - t0
    us_per_op = (elapsed / iterations) * 1_000_000.0
    avg_bytes = total_wire_bytes / iterations
    return us_per_op, avg_bytes


def bench_json_base64(payload_size: int, iterations: int) -> tuple[float, float]:
    body = bytes([i & 0xFF for i in range(payload_size)])
    t0 = time.perf_counter()
    total_wire_bytes = 0
    for i in range(iterations):
        raw = json.dumps(
            {
                "id": i,
                "op": "WRITE_FILE",
                "target": "/workspace/chunk.bin",
                "timeout_ms": 30000,
                "body_b64": base64.b64encode(body).decode("ascii"),
            }
        ).encode("utf-8")
        total_wire_bytes += len(raw)
        parsed = json.loads(raw.decode("utf-8"))
        _ = base64.b64decode(parsed["body_b64"])
    elapsed = time.perf_counter() - t0
    us_per_op = (elapsed / iterations) * 1_000_000.0
    avg_bytes = total_wire_bytes / iterations
    return us_per_op, avg_bytes


def main() -> None:
    backend = "rust-pyo3" if HAS_RUST_CORE else "python-stdlib-shm"
    print(f"Backend: {backend}")
    print("| Payload | shm-wire (us/op) | shm-wire bytes | JSON+b64 (us/op) | JSON+b64 bytes | Speedup |")
    print("| :--- | ---: | ---: | ---: | ---: | ---: |")
    for size, iters in ((256, 5000), (4096, 3000), (32768, 1000)):
        w_us, w_bytes = bench_shm_wire(size, iters)
        j_us, j_bytes = bench_json_base64(size, iters)
        print(
            f"| {size} B | {w_us:.2f} | {w_bytes:.0f} | {j_us:.2f} | {j_bytes:.0f} | {j_us / w_us:.2f}x |"
        )


if __name__ == "__main__":
    main()
