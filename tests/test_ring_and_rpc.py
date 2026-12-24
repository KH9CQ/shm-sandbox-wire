import threading
import unittest

from shm_sandbox_wire import (
    CONTROL_BLOCK_SIZE,
    FRAME_HEADER_SIZE,
    FrameCorruptedError,
    FrameFlags,
    FrameTooLargeError,
    MsgType,
    ProtocolMismatchError,
    RingEmptyError,
    RingFullError,
    SandboxChannel,
    ShmRing,
    ToolCall,
    ToolOp,
    ToolResult,
    decode_tool_call,
    decode_tool_result,
    encode_tool_call,
    encode_tool_result,
)
from shm_sandbox_wire.protocol import CTRL_WRITE_POS_OFFSET, write_u64


class TestRingAndRpc(unittest.TestCase):
    def test_wrap_around_with_tail_gap_smaller_than_header(self):
        with ShmRing.in_memory(64) as ring:
            # 24 + align8(17) = 48 bytes -> leaves 16-byte gap (< 24-byte header)
            p1 = b"a" * 17
            ring.try_push(MsgType.REQUEST, p1, request_id=1)
            f1 = ring.try_pop()
            self.assertEqual(f1.payload, p1)
            self.assertEqual(f1.request_id, 1)

            # Next frame wraps over the 16-byte gap back to offset 0
            p2 = b"hello world!"
            ring.try_push(MsgType.RESPONSE, p2, request_id=2, flags=int(FrameFlags.STREAM_END))
            f2 = ring.try_pop()
            self.assertEqual(f2.msg_type, MsgType.RESPONSE)
            self.assertEqual(f2.flags, int(FrameFlags.STREAM_END))
            self.assertEqual(f2.payload, p2)
            self.assertTrue(ring.is_empty())

    def test_wrap_around_with_explicit_sentinel(self):
        with ShmRing.in_memory(128) as ring:
            # 24 + align8(64) = 88 bytes -> leaves 40-byte tail (>= 24 header)
            ring.try_push(MsgType.REQUEST, b"x" * 64, request_id=1)
            ring.try_pop()
            # 24 + align8(32) = 56 bytes -> exceeds 40-byte tail, emits WRAP sentinel
            p2 = b"y" * 32
            ring.try_push(MsgType.REQUEST, p2, request_id=2)
            self.assertEqual(ring.try_pop().payload, p2)

    def test_full_empty_and_too_large_errors(self):
        with ShmRing.in_memory(64) as ring:
            with self.assertRaises(RingEmptyError):
                ring.try_pop()
            ring.try_push(MsgType.REQUEST, b"z" * 40)
            with self.assertRaises(RingFullError):
                ring.try_push(MsgType.REQUEST, b"1")
            with self.assertRaises(FrameTooLargeError):
                ring.try_push(MsgType.REQUEST, b"z" * 41)

    def test_crc_and_msg_type_corruption_detection(self):
        with ShmRing.in_memory(128) as ring:
            ring.try_push(MsgType.REQUEST, b"audit-payload", request_id=7)
            # Flip one byte inside the payload
            ring._view[CONTROL_BLOCK_SIZE + FRAME_HEADER_SIZE] ^= 0xFF
            with self.assertRaises(FrameCorruptedError):
                ring.try_pop()

        with ShmRing.in_memory(128) as ring:
            # Corrupt msg_type to invalid enum value 99 while keeping valid CRC
            ring.try_push(MsgType.REQUEST, b"ok", request_id=1)
            ring._view[CONTROL_BLOCK_SIZE + 4] = 99
            ring._view[CONTROL_BLOCK_SIZE + 5] = 0
            with self.assertRaises(FrameCorruptedError):
                ring.try_pop()

        with ShmRing.in_memory(128) as ring:
            # Simulated torn write header with invalid magic
            write_u64(ring._view, CTRL_WRITE_POS_OFFSET, 32)
            with self.assertRaises(FrameCorruptedError):
                ring.try_pop()

    def test_os_shared_memory_attach_and_protocol_mismatch(self):
        with ShmRing.create(4096) as producer:
            assert producer.name is not None
            with ShmRing.attach(producer.name) as consumer:
                producer.try_push(MsgType.PING, b"nonce-1", request_id=99)
                frame = consumer.try_pop()
                self.assertEqual(frame.msg_type, MsgType.PING)
                self.assertEqual(frame.request_id, 99)
                self.assertEqual(frame.payload, b"nonce-1")

                # Corrupt control block version -> new attach must fail
                producer._view[8] = 99
                with self.assertRaises(ProtocolMismatchError):
                    ShmRing.attach(producer.name)

    def test_bidirectional_rpc_channel_multiplexing(self):
        host, sandbox = SandboxChannel.create_pair(capacity=16 * 1024)
        stop = threading.Event()

        def worker():
            while not stop.is_set():
                try:
                    req = sandbox.recv(timeout=0.05)
                except RingEmptyError:
                    continue
                if req.msg_type == MsgType.SHUTDOWN:
                    sandbox.reply(req.request_id, b"bye")
                    return
                if req.msg_type == MsgType.PING:
                    sandbox.reply(req.request_id, req.payload, msg_type=MsgType.PONG)
                    continue
                call = decode_tool_call(req.payload)
                res = ToolResult(exit_code=0, stdout=f"{call.op.name}:{call.target}".encode())
                sandbox.reply(req.request_id, encode_tool_result(res))

        t = threading.Thread(target=worker, daemon=True)
        t.start()
        try:
            pong = host.ping(b"abc123")
            self.assertEqual(pong.msg_type, MsgType.PONG)
            self.assertEqual(pong.payload, b"abc123")

            raw_call = encode_tool_call(ToolCall(op=ToolOp.READ_FILE, target="/tmp/a.txt"))
            resp = host.call(raw_call)
            decoded = decode_tool_result(resp.payload)
            self.assertEqual(decoded.exit_code, 0)
            self.assertEqual(decoded.stdout, b"READ_FILE:/tmp/a.txt")

            bye = host.call(b"", msg_type=MsgType.SHUTDOWN)
            self.assertEqual(bye.payload, b"bye")
        finally:
            stop.set()
            t.join(timeout=1.0)
            host.close()
            sandbox.close()


if __name__ == "__main__":
    unittest.main()
