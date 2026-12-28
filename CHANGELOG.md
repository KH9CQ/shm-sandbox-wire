# Changelog

## 0.1.0 (unreleased)

### Added
- 192-byte cache-line-aligned control block and 24-byte IEEE CRC32 wire frame specification (`protocol.py`).
- Rust `SpscRing` with 64-byte padded atomic cursors, `PARW` wrap-around sentinels, and PyO3 `ShmRingCore` bindings.
- Pure-Python `multiprocessing.shared_memory` ring backend with safe `memoryview.release()` teardown on Windows/POSIX.
- Dual-ring `SandboxChannel` bidirectional RPC with `request_id` correlation and compact binary `ToolCall` / `ToolResult` codec.
- `benches/bench_ipc.py` comparing binary ring framing against JSON + base64.

### Fixed
- Validate decoded `msg_type` enum bounds (rejecting unknown IDs and `WRAP` with `FRAME_MAGIC` as `FrameCorruptedError`).
- Close already-attached ring handles if the second `ShmRing.attach()` fails in `SandboxChannel.create_pair()`.
