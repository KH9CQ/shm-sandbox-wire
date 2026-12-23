"""Compact length-prefixed binary codec for host <-> sandbox tool calls."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
import struct

from shm_sandbox_wire.errors import FrameCorruptedError

_CALL_HDR = struct.Struct("<BII")      # op(u8), timeout_ms(u32), path_len(u32)
_RESULT_HDR = struct.Struct("<iII")    # exit_code(i32), stdout_len(u32), stderr_len(u32)


class ToolOp(IntEnum):
    EXEC = 1
    READ_FILE = 2
    WRITE_FILE = 3
    LIST_DIR = 4


@dataclass(frozen=True, slots=True)
class ToolCall:
    op: ToolOp
    target: str
    body: bytes = b""
    timeout_ms: int = 30_000


@dataclass(frozen=True, slots=True)
class ToolResult:
    exit_code: int
    stdout: bytes = b""
    stderr: bytes = b""


def encode_tool_call(call: ToolCall) -> bytes:
    """Serialize a tool call without JSON escaping or base64 inflation."""
    target_bytes = call.target.encode("utf-8")
    body_bytes = bytes(call.body)
    header = _CALL_HDR.pack(int(call.op), call.timeout_ms, len(target_bytes))
    return header + target_bytes + body_bytes


def decode_tool_call(raw: bytes | bytearray | memoryview) -> ToolCall:
    buf = memoryview(raw)
    if buf.nbytes < _CALL_HDR.size:
        raise FrameCorruptedError("tool call payload shorter than codec header")
    op_raw, timeout_ms, target_len = _CALL_HDR.unpack_from(buf, 0)
    try:
        op = ToolOp(op_raw)
    except ValueError as exc:
        raise FrameCorruptedError(f"unknown tool opcode: {op_raw}") from exc
    target_start = _CALL_HDR.size
    target_end = target_start + target_len
    if target_end > buf.nbytes:
        raise FrameCorruptedError("tool call target length exceeds payload")
    target = buf[target_start:target_end].tobytes().decode("utf-8")
    body = buf[target_end:].tobytes()
    return ToolCall(op=op, target=target, body=body, timeout_ms=timeout_ms)


def encode_tool_result(result: ToolResult) -> bytes:
    stdout_bytes = bytes(result.stdout)
    stderr_bytes = bytes(result.stderr)
    header = _RESULT_HDR.pack(result.exit_code, len(stdout_bytes), len(stderr_bytes))
    return header + stdout_bytes + stderr_bytes


def decode_tool_result(raw: bytes | bytearray | memoryview) -> ToolResult:
    buf = memoryview(raw)
    if buf.nbytes < _RESULT_HDR.size:
        raise FrameCorruptedError("tool result payload shorter than codec header")
    exit_code, stdout_len, stderr_len = _RESULT_HDR.unpack_from(buf, 0)
    expected = _RESULT_HDR.size + stdout_len + stderr_len
    if expected != buf.nbytes:
        raise FrameCorruptedError(
            f"tool result length mismatch: expected {expected} bytes, got {buf.nbytes}"
        )
    out_start = _RESULT_HDR.size
    out_end = out_start + stdout_len
    return ToolResult(
        exit_code=exit_code,
        stdout=buf[out_start:out_end].tobytes(),
        stderr=buf[out_end:].tobytes(),
    )
