"""Typed exceptions for shm-sandbox-wire ring operations and framing."""


class WireError(Exception):
    """Base exception for all shm-sandbox-wire errors."""


class RingFullError(WireError):
    """Raised when a non-blocking push cannot fit into the remaining ring capacity."""


class RingEmptyError(WireError):
    """Raised when a non-blocking pop finds no complete frame available."""


class FrameTooLargeError(WireError, ValueError):
    """Raised when a payload exceeds the ring capacity or configured maximum."""


class ProtocolMismatchError(WireError):
    """Raised when attaching to a shared-memory control block with invalid magic/version."""


class FrameCorruptedError(WireError):
    """Raised when frame magic, length bounds, or CRC32 checksum validation fails."""


class RpcTimeoutError(WireError, TimeoutError):
    """Raised when an RPC call does not receive a matching response within deadline."""
