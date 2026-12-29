//! Byte ownership and the reservation that backs it.

use std::sync::Arc;

use bytes::Bytes;
use rtdb_budget::{allocation::allocation_overflow, memory::{MemoryBudget, MemoryReservation}};
use rtdb_value::error::{Anomaly, Result};

use crate::funded_step as step;

/// The grant of work that has not shared it yet. Bytes that are charged twice, or not at all, would break the budget, so a
/// shared grant refuses the work.
pub fn sole_grant(grant: &mut Arc<MemoryReservation>) -> Result<&mut MemoryReservation> {
    Arc::get_mut(grant).ok_or_else(|| Anomaly::from_code(crate::errors::BYTE_RESERVATION, "The grant of unfinished work is shared"))
}

#[derive(Clone, Debug)]
pub struct RetainedBytes { data: Bytes, _reservation: Arc<MemoryReservation> }

impl RetainedBytes {
    /// Adopts an existing allocation; producers of large payloads must reserve before allocating.
    pub fn new(data: Vec<u8>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(step::owned_bytes(data.capacity()).ok_or_else(allocation_overflow)?)?;
        Self::with_reservation(data, reservation)
    }
    pub fn as_slice(&self) -> &[u8] { &self.data }
    pub fn reservation_bytes(&self) -> usize { self._reservation.bytes() }
    pub fn into_parts(self) -> (Bytes, Arc<MemoryReservation>) {
        (self.data, self._reservation)
    }
    pub fn into_bytes(self) -> Bytes { Bytes::from_owner(self) }
    pub fn with_reservation(data: Vec<u8>, reservation: Arc<MemoryReservation>) -> Result<Self> {
        Self::with_reserved_suffix(data, 0, reservation)
    }
    pub fn with_reserved_suffix(data: Vec<u8>, start: usize, reservation: Arc<MemoryReservation>) -> Result<Self> {
        if !step::covers(reservation.bytes(), data.capacity()) { return Err(Anomaly::from_code(crate::errors::BYTE_RESERVATION, "Encoded payload exceeds its reservation")); }
        Ok(Self { data: Bytes::from(data).slice(start..), _reservation: reservation })
    }
    pub fn from_retained(data: Bytes, reservation: Arc<MemoryReservation>) -> Result<Self> {
        if !step::covers(reservation.bytes(), data.len()) { return Err(Anomaly::from_code(crate::errors::BYTE_RESERVATION, "Encoded payload exceeds its reservation")); }
        Ok(Self { data, _reservation: reservation })
    }
}

impl AsRef<[u8]> for RetainedBytes { fn as_ref(&self) -> &[u8] { self.as_slice() } }
