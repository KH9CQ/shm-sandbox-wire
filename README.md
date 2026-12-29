# shm-sandbox-wire

Variable-length shared-memory SPSC ring buffer and binary RPC framing protocol for high-frequency host <-> sandbox agent calls.

Eliminates JSON escaping and base64 payload inflation when passing binary files, stdout/stderr streams, and tool invocations between an orchestrator process and isolated local workers.

## Memory Layout

Every shared-memory segment begins with a 192-byte control block split across three 64-byte cache lines so producer and consumer cursors never share a cache line:

```text
Offset   Size  Field
------   ----  ----------------------------------------------------------------
  0..  8    8  magic      ("SHMWIRE\0")
  8.. 10    2  version    (u16 LE, currently 1)
 10.. 12    2  alignment  (u16 LE, 8)
 12.. 16    4  flags      (u32 LE, reserved)
 16.. 24    8  capacity   (u64 LE, power of two >= 64)
 24.. 64   40  padding    (zeros)
------   ----  ----------------------------------------------------------------
 64.. 72    8  write_pos  (u64 LE monotonic cursor, producer-owned)
 72..128   56  padding    (cache-line isolation)
------   ----  ----------------------------------------------------------------
128..136    8  read_pos   (u64 LE monotonic cursor, consumer-owned)
136..192   56  padding    (cache-line isolation)
------   ----  ----------------------------------------------------------------
192.. N    C   data ring  (8-byte aligned variable-length frames)
```

Each frame inside the data ring is prefixed by a 24-byte header:

```text
 0      4        6       8            12           20     24
 +------+--------+-------+------------+------------+------+
 |magic |msg_type| flags |payload_len | request_id |crc32 |
 | u32  |  u16   |  u16  |    u32     |    u64     | u32  |
 +------+--------+-------+------------+------------+------+
  0x53484D46 ("FMHS")  normal data frame
  0x57524150 ("PARW")  wrap-around padding sentinel to offset 0
```

Frame slot size is `24 + align_up_8(payload_len)`. Tail gaps of 8 or 16 bytes (`< 24`) are skipped implicitly on read without writing a sentinel header; gaps `>= 24` carry an explicit `PARW` sentinel header. Payloads are integrity-checked with IEEE 802.3 CRC32 (matching `zlib.crc32` across Python and Rust).

## Quickstart

Pure-Python runtime requires no third-party dependencies:

```bash
PYTHONPATH=python python -m unittest discover -s tests -v
```

Optional native Rust core build (PyO3 + maturin):

```bash
pip install maturin pytest
maturin develop --release
cargo test --lib
pytest -v
```

Minimal bidirectional RPC over OS shared memory:

```python
from shm_sandbox_wire import (
    SandboxChannel,
    ToolCall,
    ToolOp,
    ToolResult,
    decode_tool_call,
    decode_tool_result,
    encode_tool_call,
    encode_tool_result,
)

host, sandbox = SandboxChannel.create_pair(capacity=64 * 1024)
try:
    rid = host.send(
        msg_type=1,  # MsgType.REQUEST
        payload=encode_tool_call(
            ToolCall(op=ToolOp.WRITE_FILE, target="/workspace/out.bin", body=b"\x00\x01\x02")
        ),
    )
    req = sandbox.recv()
    call = decode_tool_call(req.payload)
    sandbox.reply(req.request_id, encode_tool_result(ToolResult(exit_code=0, stdout=b"ok")))

    resp = host.recv()
    assert resp.request_id == rid
    assert decode_tool_result(resp.payload).stdout == b"ok"
finally:
    host.close()
    sandbox.close()
```

## Benchmarks

Run `PYTHONPATH=python python benches/bench_ipc.py` to compare `ShmRing` + binary `ToolCall` codec round-trips against `json.dumps`/`json.loads` with base64-encoded payloads.

Measured locally with the pure-Python `python-stdlib-shm` backend (no Rust extension loaded):

| Payload | shm-wire (us/op) | shm-wire bytes | JSON+b64 (us/op) | JSON+b64 bytes | Speedup |
| :--- | ---: | ---: | ---: | ---: | ---: |
| 256 B | 9.32 | 309 | 8.44 | 447 | 0.91x |
| 4096 B | 10.76 | 4149 | 40.82 | 5567 | 3.79x |
| 32768 B | 21.20 | 32821 | 272.87 | 43794 | 12.87x |

At 256 B, pure-Python struct packing and framing overhead slightly exceeds C-accelerated `json` serialization; starting at 4 KiB binary payloads, avoiding base64 expansion and UTF-8 escaping yields 3.8x–12.9x lower latency and ~25% smaller frames.

## Current Limitations

- `ShmRing` is strictly single-producer / single-consumer per ring direction; sharing a single ring across multiple producers requires external locking.
- The PyO3 `ShmRingCore` currently owns its in-process backing `Vec<u8>`; cross-process `mmap` / `shm_open` binding lives in the Python `multiprocessing.shared_memory` layer.
- Blocking waits use bounded sleep polling rather than futex / `eventfd` wakeup.

## Operational Notes

- **Docker `/dev/shm` sizing**: default container `/dev/shm` is often 64 MiB. When running many concurrent sandboxes, pass `--shm-size=256m` (or mount a sized `tmpfs`) or segment creation fails with `OSError: [Errno 28] No space left on device`.
- **Stale segments after `SIGKILL`**: Python's `unlink()` only runs on normal `close()` / context-manager exit. On Linux, sweep orphaned segments under `/dev/shm/psm_*` from your orchestrator reaper when a worker dies uncleanly.
- **Windows handle teardown**: always close rings via `with` or `.close()` so the underlying `memoryview` is released before `SharedMemory.close()`, avoiding `BufferError: cannot close exported pointers exist`.
- **Standalone demo**: run `PYTHONPATH=python python examples/echo_sandbox.py` for a quick loopback RTT check over OS shared memory.

## License

MIT
