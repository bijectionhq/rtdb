use std::{io::{self, Write}, sync::Arc};
use arrow_buffer::Buffer;
use bytes::Bytes;
use rtdb_budget::{memory::MemoryBudget, paid::PaidVec};

/// Fragment IPC and the reservation for the bytes it retains.
pub struct FragmentBytes { bytes: PaidVec<u8> }

impl FragmentBytes {
    pub fn new(memory: &Arc<MemoryBudget>) -> Self { Self { bytes: PaidVec::new(memory) } }

    pub fn as_slice(&self) -> &[u8] { &self.bytes }
    pub fn as_mut_slice(&mut self) -> &mut [u8] { &mut self.bytes }
    pub fn truncate(&mut self, length: usize) { self.bytes.truncate(length); }
    pub fn capacity(&self) -> usize { self.bytes.capacity() }
    pub fn room_for(&mut self, more: usize) -> rtdb_value::error::Result<()> { self.bytes.room_for(more) }
    pub fn into_ipc_buffer(self) -> Buffer { Buffer::from(Bytes::from_owner(self)) }
}

impl std::fmt::Debug for FragmentBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "FragmentBytes({} bytes)", self.bytes.len()) }
}

impl AsRef<[u8]> for FragmentBytes {
    fn as_ref(&self) -> &[u8] { self.as_slice() }
}

impl Write for FragmentBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        crate::write_step::fragment_write_result(self.bytes.append(bytes), bytes)
            .map_err(io::Error::other)
    }

    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}
