//! Cache-line-padded variable-length SPSC ring buffer with wrap-around sentinels.

use std::sync::atomic::Ordering;

use crate::crc::crc32;
use crate::header::{
    align_up_8, frame_slot_size, CachePaddedU64, FrameHeader, FRAME_HEADER_SIZE, FRAME_MAGIC,
    MIN_RING_CAPACITY, MSG_WRAP, WRAP_MAGIC,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RingError {
    Full,
    Empty,
    FrameTooLarge,
    InvalidCapacity,
    Corrupted(&'static str),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedFrame {
    pub msg_type: u16,
    pub flags: u16,
    pub request_id: u64,
    pub payload: Vec<u8>,
}

pub struct SpscRing {
    capacity: usize,
    mask: usize,
    write_pos: CachePaddedU64,
    read_pos: CachePaddedU64,
    buf: Vec<u8>,
}

impl SpscRing {
    pub fn new(capacity: usize) -> Result<Self, RingError> {
        if !capacity.is_power_of_two() || capacity < MIN_RING_CAPACITY {
            return Err(RingError::InvalidCapacity);
        }
        Ok(Self {
            capacity,
            mask: capacity - 1,
            write_pos: CachePaddedU64::new(0),
            read_pos: CachePaddedU64::new(0),
            buf: vec![0u8; capacity],
        })
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[inline]
    pub fn len_bytes(&self) -> usize {
        let w = self.write_pos.value.load(Ordering::Acquire);
        let r = self.read_pos.value.load(Ordering::Acquire);
        w.wrapping_sub(r) as usize
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len_bytes() == 0
    }

    #[inline]
    pub fn free_bytes(&self) -> usize {
        self.capacity.saturating_sub(self.len_bytes())
    }

    pub fn try_push(
        &mut self,
        msg_type: u16,
        flags: u16,
        request_id: u64,
        payload: &[u8],
    ) -> Result<(), RingError> {
        let payload_len = payload.len();
        let slot = frame_slot_size(payload_len);
        if slot > self.capacity {
            return Err(RingError::FrameTooLarge);
        }

        let w = self.write_pos.value.load(Ordering::Relaxed);
        let r = self.read_pos.value.load(Ordering::Acquire);
        let used = w.wrapping_sub(r) as usize;
        let free = self.capacity.saturating_sub(used);

        let mut offset = (w as usize) & self.mask;
        let tail_space = self.capacity - offset;
        let mut advance = slot;

        if slot > tail_space {
            if free < tail_space + slot {
                return Err(RingError::Full);
            }
            if tail_space >= FRAME_HEADER_SIZE {
                let wrap = FrameHeader {
                    magic: WRAP_MAGIC,
                    msg_type: MSG_WRAP,
                    flags: 0,
                    payload_len: (tail_space - FRAME_HEADER_SIZE) as u32,
                    request_id: 0,
                    crc32: 0,
                };
                let encoded = wrap.encode();
                self.buf[offset..offset + FRAME_HEADER_SIZE].copy_from_slice(&encoded);
            }
            offset = 0;
            advance = tail_space + slot;
        } else if free < slot {
            return Err(RingError::Full);
        }

        let hdr = FrameHeader {
            magic: FRAME_MAGIC,
            msg_type,
            flags,
            payload_len: payload_len as u32,
            request_id,
            crc32: crc32(payload),
        };
        self.buf[offset..offset + FRAME_HEADER_SIZE].copy_from_slice(&hdr.encode());

        let data_start = offset + FRAME_HEADER_SIZE;
        let data_end = data_start + payload_len;
        self.buf[data_start..data_end].copy_from_slice(payload);

        let pad_len = align_up_8(payload_len) - payload_len;
        if pad_len > 0 {
            self.buf[data_end..data_end + pad_len].fill(0);
        }

        self.write_pos
            .value
            .store(w.wrapping_add(advance as u64), Ordering::Release);
        Ok(())
    }

    pub fn try_pop(&mut self) -> Result<DecodedFrame, RingError> {
        let mut r = self.read_pos.value.load(Ordering::Relaxed);
        let w = self.write_pos.value.load(Ordering::Acquire);

        loop {
            let avail = w.wrapping_sub(r) as usize;
            if avail == 0 {
                return Err(RingError::Empty);
            }

            let offset = (r as usize) & self.mask;
            let tail_space = self.capacity - offset;

            if tail_space < FRAME_HEADER_SIZE {
                if avail < tail_space {
                    return Err(RingError::Corrupted("truncated tail alignment gap"));
                }
                r = r.wrapping_add(tail_space as u64);
                self.read_pos.value.store(r, Ordering::Release);
                continue;
            }

            let hdr = FrameHeader::decode(&self.buf[offset..offset + FRAME_HEADER_SIZE])
                .ok_or(RingError::Corrupted("header decode failed"))?;

            if hdr.magic == WRAP_MAGIC {
                if avail < tail_space {
                    return Err(RingError::Corrupted("truncated wrap sentinel"));
                }
                r = r.wrapping_add(tail_space as u64);
                self.read_pos.value.store(r, Ordering::Release);
                continue;
            }

            if hdr.magic != FRAME_MAGIC {
                return Err(RingError::Corrupted("invalid frame magic"));
            }

            let payload_len = hdr.payload_len as usize;
            let slot = frame_slot_size(payload_len);
            if slot > tail_space || slot > avail {
                return Err(RingError::Corrupted("frame length exceeds ring bounds"));
            }

            let data_start = offset + FRAME_HEADER_SIZE;
            let payload = self.buf[data_start..data_start + payload_len].to_vec();
            if crc32(&payload) != hdr.crc32 {
                return Err(RingError::Corrupted("crc32 checksum mismatch"));
            }

            r = r.wrapping_add(slot as u64);
            self.read_pos.value.store(r, Ordering::Release);
            return Ok(DecodedFrame {
                msg_type: hdr.msg_type,
                flags: hdr.flags,
                request_id: hdr.request_id,
                payload,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_push_pop_and_wrap_around_with_small_tail_gap() {
        let mut ring = SpscRing::new(64).unwrap();
        // First frame: 24 + align8(17) = 48 bytes -> leaves 16-byte tail gap (< 24 header)
        let first = vec![b'a'; 17];
        ring.try_push(1, 0, 10, &first).unwrap();
        let out1 = ring.try_pop().unwrap();
        assert_eq!(out1.request_id, 10);
        assert_eq!(out1.payload, first);

        // Second frame: 24 + align8(12) = 40 bytes -> must skip 16-byte gap and wrap to 0
        let second = b"hello world!".to_vec();
        ring.try_push(2, 4, 11, &second).unwrap();
        let out2 = ring.try_pop().unwrap();
        assert_eq!(out2.msg_type, 2);
        assert_eq!(out2.flags, 4);
        assert_eq!(out2.request_id, 11);
        assert_eq!(out2.payload, second);
        assert!(ring.is_empty());
    }

    #[test]
    fn test_capacity_and_full_checks() {
        assert_eq!(SpscRing::new(100).err(), Some(RingError::InvalidCapacity));
        let mut ring = SpscRing::new(64).unwrap();
        let payload = vec![0u8; 40]; // slot = 64 bytes
        ring.try_push(1, 0, 1, &payload).unwrap();
        assert_eq!(ring.try_push(1, 0, 2, b"x"), Err(RingError::Full));
        assert_eq!(ring.try_push(1, 0, 3, &[0u8; 41]), Err(RingError::FrameTooLarge));
    }
}
