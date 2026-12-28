"""Standalone host <-> sandbox echo loop over OS shared memory."""

from __future__ import annotations

import threading
import time

from shm_sandbox_wire import (
    MsgType,
    RingEmptyError,
    SandboxChannel,
    ToolCall,
    ToolOp,
    ToolResult,
    decode_tool_call,
    decode_tool_result,
    encode_tool_call,
    encode_tool_result,
)


def sandbox_worker(channel: SandboxChannel, stop: threading.Event) -> None:
    while not stop.is_set():
        try:
            req = channel.recv(timeout=0.05)
        except RingEmptyError:
            continue

        if req.msg_type == MsgType.SHUTDOWN:
            channel.reply(req.request_id, b"ok")
            return
        if req.msg_type == MsgType.PING:
            channel.reply(req.request_id, req.payload, msg_type=MsgType.PONG)
            continue

        call = decode_tool_call(req.payload)
        summary = f"{call.op.name} {call.target} ({len(call.body)} B)".encode("utf-8")
        channel.reply(req.request_id, encode_tool_result(ToolResult(exit_code=0, stdout=summary)))


def main() -> None:
    host, sandbox = SandboxChannel.create_pair(capacity=64 * 1024)
    stop = threading.Event()
    worker = threading.Thread(target=sandbox_worker, args=(sandbox, stop), daemon=True)
    worker.start()

    try:
        t0 = time.perf_counter()
        pong = host.ping(b"heartbeat")
        ping_us = (time.perf_counter() - t0) * 1_000_000.0
        print(f"PING -> {pong.msg_type.name} payload={pong.payload!r} rtt={ping_us:.1f} us")

        payload = encode_tool_call(
            ToolCall(op=ToolOp.WRITE_FILE, target="/tmp/artifact.bin", body=b"\x01" * 4096)
        )
        t1 = time.perf_counter()
        resp = host.call(payload)
        call_us = (time.perf_counter() - t1) * 1_000_000.0
        result = decode_tool_result(resp.payload)
        print(f"CALL -> rc={result.exit_code} out={result.stdout.decode()} rtt={call_us:.1f} us")

        host.call(b"", msg_type=MsgType.SHUTDOWN)
    finally:
        stop.set()
        worker.join(timeout=1.0)
        host.close()
        sandbox.close()


if __name__ == "__main__":
    main()
