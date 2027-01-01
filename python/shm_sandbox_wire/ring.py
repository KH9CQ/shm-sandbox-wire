"""Zero-copy SPSC ring buffer backed by OS shared memory or an in-memory buffer."""

from __future__ import annotations

from multiprocessing.shared_memory import SharedMemory
import time
from typing import Optional

from shm_sandbox_wire.errors import (
    FrameCorruptedError,
    FrameTooLargeError,
    ProtocolMismatchError,
    RingEmptyError,
    RingFullError,
)
from shm_sandbox_wire.protocol import (
    CONTROL_BLOCK_SIZE,
    CONTROL_MAGIC,
    CTRL_GENERATION_OFFSET,
    CTRL_READ_POS_OFFSET,
    CTRL_WRITE_POS_OFFSET,
    DEFAULT_MAX_PAYLOAD,
    FRAME_ALIGNMENT,
    FRAME_HEADER_SIZE,
    FRAME_MAGIC,
    PROTOCOL_VERSION,
    WRAP_MAGIC,
    FrameFlags,
    MsgType,
    WireFrame,
    align_up_8,
    compute_crc32,
    frame_slot_size,
    is_power_of_two,
    pack_control_meta,
    pack_frame_header_into,
    unpack_control_meta,
    unpack_frame_header,
    unpack_u64,
    write_u64,
)

_U64_MASK = 0xFFFFFFFFFFFFFFFF


class ShmRing:
    """Variable-length SPSC ring over a 192-byte cache-line-aligned control block."""

    def __init__(
        self,
        raw_buffer: bytearray | memoryview,
        capacity: int,
        *,
        shm: Optional[SharedMemory] = None,
        owner: bool = False,
        max_payload: int = DEFAULT_MAX_PAYLOAD,
    ) -> None:
        self._shm = shm
        self._owner = owner
        self._closed = False
        self._max_payload = max_payload
        self.capacity = capacity
        self._mask = capacity - 1
        self._view = memoryview(raw_buffer)
        self._data_offset = CONTROL_BLOCK_SIZE

    @classmethod
    def create(
        cls,
        capacity: int,
        *,
        name: Optional[str] = None,
        generation: int = 0,
        max_payload: int = DEFAULT_MAX_PAYLOAD,
    ) -> "ShmRing":
        """Create and initialize a new OS shared-memory ring segment."""
        if generation < 0 or generation > _U64_MASK:
            raise ValueError(f"generation must fit in u64, got {generation}")
        meta = pack_control_meta(capacity)
        total_size = CONTROL_BLOCK_SIZE + capacity
        shm = SharedMemory(name=name, create=True, size=total_size)
        buf = shm.buf
        if buf is None:
            shm.close()
            shm.unlink()
            raise RuntimeError("SharedMemory returned no writable buffer")
        buf[0 : len(meta)] = meta
        buf[len(meta) : CONTROL_BLOCK_SIZE] = b"\x00" * (CONTROL_BLOCK_SIZE - len(meta))
        write_u64(buf, CTRL_GENERATION_OFFSET, generation)
        write_u64(buf, CTRL_WRITE_POS_OFFSET, 0)
        write_u64(buf, CTRL_READ_POS_OFFSET, 0)
        return cls(buf, capacity, shm=shm, owner=True, max_payload=max_payload)

    @classmethod
    def attach(
        cls,
        name: str,
        *,
        expected_generation: Optional[int] = None,
        max_payload: int = DEFAULT_MAX_PAYLOAD,
    ) -> "ShmRing":
        """Attach to an existing OS shared-memory ring and validate its ABI header."""
        shm = SharedMemory(name=name, create=False)
        buf = shm.buf
        if buf is None or len(buf) < CONTROL_BLOCK_SIZE:
            shm.close()
            raise ProtocolMismatchError("shared-memory segment smaller than control block")
        magic, version, alignment, _flags, capacity = unpack_control_meta(buf)
        if magic != CONTROL_MAGIC or version != PROTOCOL_VERSION or alignment != FRAME_ALIGNMENT:
            shm.close()
            raise ProtocolMismatchError(
                f"incompatible control block header: magic={magic!r} v={version} align={alignment}"
            )
        if not is_power_of_two(capacity) or len(buf) < CONTROL_BLOCK_SIZE + capacity:
            shm.close()
            raise ProtocolMismatchError(f"invalid ring capacity {capacity} for segment size {len(buf)}")
        if expected_generation is not None:
            actual_gen = unpack_u64(buf, CTRL_GENERATION_OFFSET)
            if actual_gen != expected_generation:
                shm.close()
                raise ProtocolMismatchError(
                    f"generation mismatch: expected {expected_generation}, got {actual_gen}"
                )
        return cls(buf, capacity, shm=shm, owner=False, max_payload=max_payload)

    @classmethod
    def in_memory(
        cls,
        capacity: int,
        *,
        max_payload: int = DEFAULT_MAX_PAYLOAD,
    ) -> "ShmRing":
        """Allocate an in-process bytearray-backed ring (no OS shared-memory handle)."""
        meta = pack_control_meta(capacity)
        raw = bytearray(CONTROL_BLOCK_SIZE + capacity)
        raw[0 : len(meta)] = meta
        return cls(raw, capacity, shm=None, owner=True, max_payload=max_payload)

    @property
    def name(self) -> Optional[str]:
        return self._shm.name if self._shm is not None else None

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def generation(self) -> int:
        self._ensure_open()
        return unpack_u64(self._view, CTRL_GENERATION_OFFSET)

    def bump_generation(self) -> int:
        """Advance the session generation epoch to invalidate stale sandbox peers."""
        self._ensure_open()
        next_gen = (unpack_u64(self._view, CTRL_GENERATION_OFFSET) + 1) & _U64_MASK
        write_u64(self._view, CTRL_GENERATION_OFFSET, next_gen)
        return next_gen

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("ShmRing is already closed")

    def used_bytes(self) -> int:
        self._ensure_open()
        w = unpack_u64(self._view, CTRL_WRITE_POS_OFFSET)
        r = unpack_u64(self._view, CTRL_READ_POS_OFFSET)
        return (w - r) & _U64_MASK

    def free_bytes(self) -> int:
        return max(0, self.capacity - self.used_bytes())

    def is_empty(self) -> bool:
        return self.used_bytes() == 0

    def try_push(
        self,
        msg_type: MsgType | int,
        payload: bytes | bytearray | memoryview,
        *,
        request_id: int = 0,
        flags: int = int(FrameFlags.NONE),
    ) -> None:
        """Write one frame non-blockingly into the ring buffer."""
        self._ensure_open()
        payload_view = memoryview(payload)
        payload_len = payload_view.nbytes
        if payload_len > self._max_payload:
            raise FrameTooLargeError(f"payload {payload_len} exceeds max_payload {self._max_payload}")
        slot = frame_slot_size(payload_len)
        if slot > self.capacity:
            raise FrameTooLargeError(f"frame slot {slot} exceeds ring capacity {self.capacity}")

        w = unpack_u64(self._view, CTRL_WRITE_POS_OFFSET)
        r = unpack_u64(self._view, CTRL_READ_POS_OFFSET)
        used = (w - r) & _U64_MASK
        free = self.capacity - used

        offset = w & self._mask
        tail_space = self.capacity - offset
        advance = slot

        if slot > tail_space:
            if free < tail_space + slot:
                raise RingFullError("not enough contiguous space after wrap-around")
            if tail_space >= FRAME_HEADER_SIZE:
                pack_frame_header_into(
                    self._view,
                    self._data_offset + offset,
                    int(MsgType.WRAP),
                    tail_space - FRAME_HEADER_SIZE,
                    request_id=0,
                    flags=0,
                    crc32=0,
                    magic=WRAP_MAGIC,
                )
            offset = 0
            advance = tail_space + slot
        elif free < slot:
            raise RingFullError("ring buffer is full")

        abs_offset = self._data_offset + offset
        crc = compute_crc32(payload_view)
        pack_frame_header_into(
            self._view,
            abs_offset,
            int(msg_type),
            payload_len,
            request_id=request_id,
            flags=int(flags),
            crc32=crc,
            magic=FRAME_MAGIC,
        )

        data_start = abs_offset + FRAME_HEADER_SIZE
        data_end = data_start + payload_len
        if payload_len > 0:
            self._view[data_start:data_end] = payload_view

        pad_len = align_up_8(payload_len) - payload_len
        if pad_len > 0:
            self._view[data_end : data_end + pad_len] = b"\x00" * pad_len

        write_u64(self._view, CTRL_WRITE_POS_OFFSET, (w + advance) & _U64_MASK)

    def try_pop(self) -> WireFrame:
        """Read and verify the next complete frame non-blockingly."""
        self._ensure_open()
        r = unpack_u64(self._view, CTRL_READ_POS_OFFSET)
        w = unpack_u64(self._view, CTRL_WRITE_POS_OFFSET)

        while True:
            avail = (w - r) & _U64_MASK
            if avail == 0:
                raise RingEmptyError("ring buffer is empty")

            offset = r & self._mask
            tail_space = self.capacity - offset

            if tail_space < FRAME_HEADER_SIZE:
                if avail < tail_space:
                    raise FrameCorruptedError("truncated tail alignment gap")
                r = (r + tail_space) & _U64_MASK
                write_u64(self._view, CTRL_READ_POS_OFFSET, r)
                continue

            abs_offset = self._data_offset + offset
            hdr = unpack_frame_header(self._view, abs_offset)

            if hdr.magic == WRAP_MAGIC:
                if avail < tail_space:
                    raise FrameCorruptedError("truncated wrap sentinel")
                r = (r + tail_space) & _U64_MASK
                write_u64(self._view, CTRL_READ_POS_OFFSET, r)
                continue

            if hdr.magic != FRAME_MAGIC:
                raise FrameCorruptedError(f"invalid frame magic: {hdr.magic:#x}")

            slot = frame_slot_size(hdr.payload_len)
            if slot > tail_space or slot > avail:
                raise FrameCorruptedError(
                    f"frame length {hdr.payload_len} (slot {slot}) exceeds bounds "
                    f"(tail={tail_space}, avail={avail})"
                )

            data_start = abs_offset + FRAME_HEADER_SIZE
            payload = self._view[data_start : data_start + hdr.payload_len].tobytes()
            actual_crc = compute_crc32(payload)
            if actual_crc != hdr.crc32:
                raise FrameCorruptedError(
                    f"crc32 mismatch: expected {hdr.crc32:#x}, got {actual_crc:#x}"
                )

            try:
                msg_type = MsgType(hdr.msg_type)
            except ValueError as exc:
                raise FrameCorruptedError(f"unknown msg_type: {hdr.msg_type}") from exc
            if msg_type == MsgType.WRAP:
                raise FrameCorruptedError("WRAP msg_type cannot use FRAME_MAGIC")

            r = (r + slot) & _U64_MASK
            write_u64(self._view, CTRL_READ_POS_OFFSET, r)
            return WireFrame(
                msg_type=msg_type,
                payload=payload,
                request_id=hdr.request_id,
                flags=hdr.flags,
            )

    def push_blocking(
        self,
        msg_type: MsgType | int,
        payload: bytes | bytearray | memoryview,
        *,
        request_id: int = 0,
        flags: int = int(FrameFlags.NONE),
        timeout: float = 1.0,
        poll_interval: float = 0.0005,
        spin_iters: int = 200,
    ) -> None:
        if spin_iters < 0:
            raise ValueError(f"spin_iters must be non-negative, got {spin_iters}")
        deadline = time.monotonic() + timeout
        attempts = 0
        sleep_step = min(poll_interval, 0.00005)
        while True:
            try:
                self.try_push(msg_type, payload, request_id=request_id, flags=flags)
                return
            except RingFullError:
                if time.monotonic() >= deadline:
                    raise
                if attempts < spin_iters:
                    attempts += 1
                    continue
                time.sleep(sleep_step)
                if sleep_step < poll_interval:
                    sleep_step = min(poll_interval, sleep_step * 2.0)

    def pop_blocking(
        self,
        *,
        timeout: float = 1.0,
        poll_interval: float = 0.0005,
        spin_iters: int = 200,
    ) -> WireFrame:
        if spin_iters < 0:
            raise ValueError(f"spin_iters must be non-negative, got {spin_iters}")
        deadline = time.monotonic() + timeout
        attempts = 0
        sleep_step = min(poll_interval, 0.00005)
        while True:
            try:
                return self.try_pop()
            except RingEmptyError:
                if time.monotonic() >= deadline:
                    raise
                if attempts < spin_iters:
                    attempts += 1
                    continue
                time.sleep(sleep_step)
                if sleep_step < poll_interval:
                    sleep_step = min(poll_interval, sleep_step * 2.0)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._view.release()
        if self._shm is not None:
            self._shm.close()
            if self._owner:
                try:
                    self._shm.unlink()
                except FileNotFoundError:
                    pass

    def __enter__(self) -> "ShmRing":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
