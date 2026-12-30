//! Cache-line-aligned control block metadata and 24-byte wire frame header.

use std::sync::atomic::AtomicU64;

pub const CONTROL_MAGIC: [u8; 8] = *b"SHMWIRE\0";
pub const PROTOCOL_VERSION: u16 = 1;
pub const FRAME_ALIGNMENT: u16 = 8;
pub const CACHE_LINE_SIZE: usize = 64;
pub const CONTROL_BLOCK_SIZE: usize = 192;
pub const CTRL_GENERATION_OFFSET: usize = 24;

pub const FRAME_MAGIC: u32 = 0x5348_4D46; // "FMHS" little-endian
pub const WRAP_MAGIC: u32 = 0x5752_4150;  // "PARW" little-endian
pub const FRAME_HEADER_SIZE: usize = 24;
pub const MIN_RING_CAPACITY: usize = 64;

pub const MSG_WRAP: u16 = 0;

/// 64-byte aligned atomic cursor to avoid false sharing between producer and consumer cores.
#[repr(C, align(64))]
pub struct CachePaddedU64 {
    pub value: AtomicU64,
}

impl CachePaddedU64 {
    pub const fn new(v: u64) -> Self {
        Self {
            value: AtomicU64::new(v),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    pub magic: u32,
    pub msg_type: u16,
    pub flags: u16,
    pub payload_len: u32,
    pub request_id: u64,
    pub crc32: u32,
}

impl FrameHeader {
    #[inline]
    pub fn encode(&self) -> [u8; FRAME_HEADER_SIZE] {
        let mut out = [0u8; FRAME_HEADER_SIZE];
        out[0..4].copy_from_slice(&self.magic.to_le_bytes());
        out[4..6].copy_from_slice(&self.msg_type.to_le_bytes());
        out[6..8].copy_from_slice(&self.flags.to_le_bytes());
        out[8..12].copy_from_slice(&self.payload_len.to_le_bytes());
        out[12..20].copy_from_slice(&self.request_id.to_le_bytes());
        out[20..24].copy_from_slice(&self.crc32.to_le_bytes());
        out
    }

    #[inline]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < FRAME_HEADER_SIZE {
            return None;
        }
        Some(Self {
            magic: u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]),
            msg_type: u16::from_le_bytes([bytes[4], bytes[5]]),
            flags: u16::from_le_bytes([bytes[6], bytes[7]]),
            payload_len: u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
            request_id: u64::from_le_bytes([
                bytes[12], bytes[13], bytes[14], bytes[15], bytes[16], bytes[17], bytes[18],
                bytes[19],
            ]),
            crc32: u32::from_le_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]),
        })
    }
}

#[inline]
pub fn align_up_8(size: usize) -> usize {
    (size + 7) & !7
}

#[inline]
pub fn frame_slot_size(payload_len: usize) -> usize {
    FRAME_HEADER_SIZE + align_up_8(payload_len)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_frame_header_roundtrip() {
        let hdr = FrameHeader {
            magic: FRAME_MAGIC,
            msg_type: 1,
            flags: 4,
            payload_len: 1337,
            request_id: 0x0123_4567_89AB_CDEF,
            crc32: 0xDEAD_BEEF,
        };
        let encoded = hdr.encode();
        assert_eq!(encoded.len(), FRAME_HEADER_SIZE);
        assert_eq!(FrameHeader::decode(&encoded), Some(hdr));
    }

    #[test]
    fn test_cache_line_alignment() {
        assert_eq!(std::mem::align_of::<CachePaddedU64>(), CACHE_LINE_SIZE);
        assert_eq!(std::mem::size_of::<CachePaddedU64>(), CACHE_LINE_SIZE);
    }
}
