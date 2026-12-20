pub mod crc;
pub mod header;
pub mod ring;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crc::crc32;
use ring::{RingError, SpscRing};

fn map_ring_err(err: RingError) -> PyErr {
    match err {
        RingError::InvalidCapacity => {
            PyValueError::new_err("capacity must be a power of two >= 64")
        }
        RingError::FrameTooLarge => {
            PyValueError::new_err("frame slot size exceeds ring capacity")
        }
        RingError::Full => PyRuntimeError::new_err("ring buffer is full"),
        RingError::Empty => PyRuntimeError::new_err("ring buffer is empty"),
        RingError::Corrupted(reason) => {
            PyRuntimeError::new_err(format!("corrupted wire frame: {reason}"))
        }
    }
}

#[pyclass(name = "ShmRingCore")]
pub struct PyShmRingCore {
    inner: SpscRing,
}

#[pymethods]
impl PyShmRingCore {
    #[new]
    pub fn new(capacity: usize) -> PyResult<Self> {
        let inner = SpscRing::new(capacity).map_err(map_ring_err)?;
        Ok(Self { inner })
    }

    pub fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    pub fn len_bytes(&self) -> usize {
        self.inner.len_bytes()
    }

    pub fn free_bytes(&self) -> usize {
        self.inner.free_bytes()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// Push a frame onto the ring. Returns `True` on success, `False` if full.
    #[pyo3(signature = (msg_type, payload, request_id=0, flags=0))]
    pub fn try_push(
        &mut self,
        msg_type: u16,
        payload: &[u8],
        request_id: u64,
        flags: u16,
    ) -> PyResult<bool> {
        match self.inner.try_push(msg_type, flags, request_id, payload) {
            Ok(()) => Ok(true),
            Err(RingError::Full) => Ok(false),
            Err(err) => Err(map_ring_err(err)),
        }
    }

    /// Pop the next frame as `(msg_type, flags, request_id, payload_bytes)`, or `None` if empty.
    pub fn try_pop<'py>(
        &mut self,
        py: Python<'py>,
    ) -> PyResult<Option<(u16, u16, u64, Bound<'py, PyBytes>)>> {
        match self.inner.try_pop() {
            Ok(frame) => Ok(Some((
                frame.msg_type,
                frame.flags,
                frame.request_id,
                PyBytes::new_bound(py, &frame.payload),
            ))),
            Err(RingError::Empty) => Ok(None),
            Err(err) => Err(map_ring_err(err)),
        }
    }
}

#[pyfunction]
fn crc32_ieee(data: &[u8]) -> u32 {
    crc32(data)
}

#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyShmRingCore>()?;
    m.add_function(wrap_pyfunction!(crc32_ieee, m)?)?;
    Ok(())
}
