"""Wire format specification for shm-sandbox-wire SPSC ring frames.

Control Block Layout (192 bytes, 3 x 64-byte cache lines):
  Line 0 [  0.. 64]: magic(8) | version(u16) | align(u16) | flags(u32) | capacity(u64) | generation(u64) | pad(32)
  Line 1 [ 64..128]: write_pos(u64) | pad(56)
  Line 2 [128..192]: read_pos(u64)  | pad(56)

Frame Header Layout (24 bytes, always 8-byte aligned inside ring data region):
  magic(u32) | msg_type(u16) | flags(u16) | payload_len(u32) | request_id(u64) | crc32(u32)
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum, IntFlag
import struct
import zlib

CONTROL_MAGIC = b"SHMWIRE\x00"
PROTOCOL_VERSION = 1
FRAME_ALIGNMENT = 8
CACHE_LINE_SIZE = 64

CTRL_MAGIC_OFFSET = 0
CTRL_VERSION_OFFSET = 8
CTRL_ALIGN_OFFSET = 10
CTRL_FLAGS_OFFSET = 12
CTRL_CAPACITY_OFFSET = 16
CTRL_GENERATION_OFFSET = 24
CTRL_WRITE_POS_OFFSET = 64
CTRL_READ_POS_OFFSET = 128
CONTROL_BLOCK_SIZE = 192

FRAME_MAGIC = 0x53484D46  # "FMHS" little-endian
WRAP_MAGIC = 0x57524150   # "PARW" little-endian

_META_STRUCT = struct.Struct("<8sHHIQ")
_U64_STRUCT = struct.Struct("<Q")
_FRAME_HDR_STRUCT = struct.Struct("<IHHIQI")
FRAME_HEADER_SIZE = _FRAME_HDR_STRUCT.size  # 24 bytes

DEFAULT_MIN_CAPACITY = 64
DEFAULT_MAX_PAYLOAD = 16 * 1024 * 1024  # 16 MiB safety cap


class MsgType(IntEnum):
    WRAP = 0
    REQUEST = 1
    RESPONSE = 2
    ERROR = 3
    PING = 4
    PONG = 5
    SHUTDOWN = 6


class FrameFlags(IntFlag):
    NONE = 0
    STREAM_END = 1 << 0
    COMPRESSED = 1 << 1
    RAW_BINARY = 1 << 2


@dataclass(frozen=True, slots=True)
class FrameHeader:
    magic: int
    msg_type: int
    flags: int
    payload_len: int
    request_id: int
    crc32: int


@dataclass(frozen=True, slots=True)
class WireFrame:
    msg_type: MsgType
    payload: bytes
    request_id: int = 0
    flags: int = int(FrameFlags.NONE)


def align_up_8(size: int) -> int:
    """Round byte length up to the next 8-byte boundary."""
    if size < 0:
        raise ValueError(f"size must be non-negative, got {size}")
    return (size + 7) & ~7


def is_power_of_two(value: int) -> bool:
    return value > 0 and (value & (value - 1)) == 0


def frame_slot_size(payload_len: int) -> int:
    """Total bytes occupied in the ring (header + 8-byte-aligned payload)."""
    return FRAME_HEADER_SIZE + align_up_8(payload_len)


def compute_crc32(data: bytes | bytearray | memoryview) -> int:
    """IEEE 802.3 CRC32 (matches Rust core implementation)."""
    return zlib.crc32(data) & 0xFFFFFFFF


def pack_control_meta(capacity: int, flags: int = 0) -> bytes:
    if not is_power_of_two(capacity) or capacity < DEFAULT_MIN_CAPACITY:
        raise ValueError(
            f"capacity must be a power of two >= {DEFAULT_MIN_CAPACITY}, got {capacity}"
        )
    return _META_STRUCT.pack(
        CONTROL_MAGIC,
        PROTOCOL_VERSION,
        FRAME_ALIGNMENT,
        flags,
        capacity,
    )


def unpack_control_meta(buf: bytes | bytearray | memoryview) -> tuple[bytes, int, int, int, int]:
    return _META_STRUCT.unpack_from(buf, CTRL_MAGIC_OFFSET)


def pack_u64(value: int) -> bytes:
    return _U64_STRUCT.pack(value)


def unpack_u64(buf: bytes | bytearray | memoryview, offset: int) -> int:
    return _U64_STRUCT.unpack_from(buf, offset)[0]


def write_u64(buf: bytearray | memoryview, offset: int, value: int) -> None:
    _U64_STRUCT.pack_into(buf, offset, value)


def pack_frame_header(
    msg_type: int,
    payload_len: int,
    *,
    request_id: int = 0,
    flags: int = 0,
    crc32: int = 0,
    magic: int = FRAME_MAGIC,
) -> bytes:
    return _FRAME_HDR_STRUCT.pack(magic, msg_type, flags, payload_len, request_id, crc32)


def pack_frame_header_into(
    buf: bytearray | memoryview,
    offset: int,
    msg_type: int,
    payload_len: int,
    *,
    request_id: int = 0,
    flags: int = 0,
    crc32: int = 0,
    magic: int = FRAME_MAGIC,
) -> None:
    _FRAME_HDR_STRUCT.pack_into(buf, offset, magic, msg_type, flags, payload_len, request_id, crc32)


def unpack_frame_header(buf: bytes | bytearray | memoryview, offset: int = 0) -> FrameHeader:
    magic, msg_type, flags, payload_len, request_id, crc32 = _FRAME_HDR_STRUCT.unpack_from(
        buf, offset
    )
    return FrameHeader(
        magic=magic,
        msg_type=msg_type,
        flags=flags,
        payload_len=payload_len,
        request_id=request_id,
        crc32=crc32,
    )
