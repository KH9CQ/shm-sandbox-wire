"""shm-sandbox-wire: Zero-copy shared-memory SPSC IPC protocol for agent sandboxes."""

from shm_sandbox_wire.errors import (
    FrameCorruptedError,
    FrameTooLargeError,
    ProtocolMismatchError,
    RingEmptyError,
    RingFullError,
    RpcTimeoutError,
    WireError,
)
from shm_sandbox_wire.protocol import (
    CONTROL_BLOCK_SIZE,
    FRAME_ALIGNMENT,
    FRAME_HEADER_SIZE,
    PROTOCOL_VERSION,
    FrameFlags,
    FrameHeader,
    MsgType,
    WireFrame,
    compute_crc32,
)

__version__ = "0.1.0"

try:
    from shm_sandbox_wire._core import ShmRingCore  # type: ignore

    HAS_RUST_CORE = True
except ImportError:
    ShmRingCore = None  # type: ignore
    HAS_RUST_CORE = False

__all__ = [
    "__version__",
    "HAS_RUST_CORE",
    "ShmRingCore",
    "CONTROL_BLOCK_SIZE",
    "FRAME_ALIGNMENT",
    "FRAME_HEADER_SIZE",
    "PROTOCOL_VERSION",
    "FrameFlags",
    "FrameHeader",
    "MsgType",
    "WireFrame",
    "compute_crc32",
    "WireError",
    "RingFullError",
    "RingEmptyError",
    "FrameTooLargeError",
    "ProtocolMismatchError",
    "FrameCorruptedError",
    "RpcTimeoutError",
]
