import unittest

from shm_sandbox_wire import (
    CONTROL_BLOCK_SIZE,
    FRAME_HEADER_SIZE,
    FrameCorruptedError,
    MsgType,
    ToolCall,
    ToolOp,
    ToolResult,
    compute_crc32,
    decode_tool_call,
    decode_tool_result,
    encode_tool_call,
    encode_tool_result,
)
from shm_sandbox_wire.protocol import (
    FRAME_MAGIC,
    align_up_8,
    frame_slot_size,
    is_power_of_two,
    pack_control_meta,
    pack_frame_header,
    unpack_control_meta,
    unpack_frame_header,
)


class TestProtocol(unittest.TestCase):
    def test_constants_and_alignment(self):
        self.assertEqual(CONTROL_BLOCK_SIZE, 192)
        self.assertEqual(FRAME_HEADER_SIZE, 24)
        self.assertEqual(align_up_8(0), 0)
        self.assertEqual(align_up_8(1), 8)
        self.assertEqual(align_up_8(8), 8)
        self.assertEqual(align_up_8(17), 24)
        self.assertEqual(frame_slot_size(17), 48)
        self.assertTrue(is_power_of_two(64))
        self.assertFalse(is_power_of_two(100))

    def test_ieee_crc32_vector(self):
        self.assertEqual(compute_crc32(b"123456789"), 0xCBF43926)
        self.assertEqual(compute_crc32(b""), 0)

    def test_control_and_frame_header_roundtrip(self):
        meta = pack_control_meta(4096)
        magic, version, align, flags, capacity = unpack_control_meta(meta)
        self.assertEqual(magic, b"SHMWIRE\x00")
        self.assertEqual(version, 1)
        self.assertEqual(align, 8)
        self.assertEqual(flags, 0)
        self.assertEqual(capacity, 4096)

        with self.assertRaises(ValueError):
            pack_control_meta(1000)

        raw = pack_frame_header(
            int(MsgType.REQUEST),
            128,
            request_id=42,
            flags=5,
            crc32=0xDEADBEEF,
        )
        hdr = unpack_frame_header(raw)
        self.assertEqual(hdr.magic, FRAME_MAGIC)
        self.assertEqual(hdr.msg_type, int(MsgType.REQUEST))
        self.assertEqual(hdr.payload_len, 128)
        self.assertEqual(hdr.request_id, 42)
        self.assertEqual(hdr.flags, 5)
        self.assertEqual(hdr.crc32, 0xDEADBEEF)

    def test_binary_tool_call_codec(self):
        call = ToolCall(
            op=ToolOp.WRITE_FILE,
            target="/workspace/data.bin",
            body=bytes(range(256)),
            timeout_ms=5000,
        )
        encoded = encode_tool_call(call)
        decoded = decode_tool_call(encoded)
        self.assertEqual(decoded, call)

        res = ToolResult(exit_code=0, stdout=b"ok\n", stderr=b"")
        self.assertEqual(decode_tool_result(encode_tool_result(res)), res)

        with self.assertRaises(FrameCorruptedError):
            decode_tool_call(b"\x01\x02")
        with self.assertRaises(FrameCorruptedError):
            decode_tool_result(encode_tool_result(res) + b"x")


if __name__ == "__main__":
    unittest.main()
