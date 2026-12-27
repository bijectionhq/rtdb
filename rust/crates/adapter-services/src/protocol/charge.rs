//! The memory that a call holds for its request.

use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use tonic::Status;

use super::status::{RefusalEffect, status_from_anomaly};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod size_step;

/// Charges a request's bytes, `expansion` times over, to the call's memory scope for as long as the reservation lives.
pub(crate) fn charge(memory: &Arc<MemoryBudget>, bytes: usize, expansion: usize) -> Result<Arc<MemoryReservation>, Status> {
    memory.reserve(size_step::request_charge(bytes, expansion)).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))
}
