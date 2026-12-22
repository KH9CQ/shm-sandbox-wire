"""Bidirectional host <-> sandbox RPC channel built on dual SPSC shared-memory rings."""

from __future__ import annotations

import itertools
import time
from typing import Optional

from shm_sandbox_wire.errors import RingEmptyError, RpcTimeoutError
from shm_sandbox_wire.protocol import FrameFlags, MsgType, WireFrame
from shm_sandbox_wire.ring import ShmRing


class SandboxChannel:
    """Full-duplex IPC channel pairing an outbound ring and an inbound ring."""

    def __init__(self, tx: ShmRing, rx: ShmRing) -> None:
        self.tx = tx
        self.rx = rx
        self._seq = itertools.count(1)
        self._pending: dict[int, WireFrame] = {}

    @classmethod
    def create_pair(cls, capacity: int = 64 * 1024) -> tuple["SandboxChannel", "SandboxChannel"]:
        """Create a paired `(host_channel, sandbox_channel)` over OS shared memory."""
        h2s = ShmRing.create(capacity)
        s2h = ShmRing.create(capacity)
        host_rx: Optional[ShmRing] = None
        sandbox_rx: Optional[ShmRing] = None
        try:
            host_rx = ShmRing.attach(s2h.name or "")
            sandbox_rx = ShmRing.attach(h2s.name or "")
        except Exception:
            if host_rx is not None:
                host_rx.close()
            if sandbox_rx is not None:
                sandbox_rx.close()
            h2s.close()
            s2h.close()
            raise
        host = cls(tx=h2s, rx=host_rx)
        sandbox = cls(tx=s2h, rx=sandbox_rx)
        return host, sandbox

    @classmethod
    def in_memory_pair(cls, capacity: int = 64 * 1024) -> tuple["SandboxChannel", "SandboxChannel"]:
        """Create an in-process channel pair without OS shared-memory handles."""
        h2s = ShmRing.in_memory(capacity)
        s2h = ShmRing.in_memory(capacity)
        return cls(tx=h2s, rx=s2h), cls(tx=s2h, rx=h2s)

    def send(
        self,
        msg_type: MsgType,
        payload: bytes | bytearray | memoryview,
        *,
        request_id: Optional[int] = None,
        flags: int = int(FrameFlags.NONE),
        timeout: float = 1.0,
    ) -> int:
        rid = next(self._seq) if request_id is None else request_id
        self.tx.push_blocking(
            msg_type,
            payload,
            request_id=rid,
            flags=flags,
            timeout=timeout,
        )
        return rid

    def recv(self, *, timeout: float = 1.0) -> WireFrame:
        return self.rx.pop_blocking(timeout=timeout)

    def call(
        self,
        payload: bytes | bytearray | memoryview,
        *,
        msg_type: MsgType = MsgType.REQUEST,
        flags: int = int(FrameFlags.NONE),
        timeout: float = 1.0,
    ) -> WireFrame:
        """Send a request frame and wait for the matching `request_id` response."""
        rid = self.send(msg_type, payload, flags=flags, timeout=timeout)
        deadline = time.monotonic() + timeout
        while True:
            cached = self._pending.pop(rid, None)
            if cached is not None:
                return cached
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RpcTimeoutError(f"timed out waiting for response to request_id={rid}")
            try:
                frame = self.rx.try_pop()
            except RingEmptyError:
                time.sleep(min(0.0005, max(0.00005, remaining)))
                continue
            if frame.request_id == rid:
                return frame
            self._pending[frame.request_id] = frame

    def ping(self, nonce: bytes = b"ping", *, timeout: float = 1.0) -> WireFrame:
        return self.call(nonce, msg_type=MsgType.PING, timeout=timeout)

    def reply(
        self,
        request_id: int,
        payload: bytes | bytearray | memoryview,
        *,
        msg_type: MsgType = MsgType.RESPONSE,
        flags: int = int(FrameFlags.NONE),
        timeout: float = 1.0,
    ) -> None:
        self.send(msg_type, payload, request_id=request_id, flags=flags, timeout=timeout)

    def close(self) -> None:
        self.tx.close()
        self.rx.close()

    def __enter__(self) -> "SandboxChannel":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
