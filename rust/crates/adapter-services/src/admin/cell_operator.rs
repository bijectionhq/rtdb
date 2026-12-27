//! What the operator services of Control share: the control plane, the recovery port and the words of a refusal.

use std::sync::Arc;

use rtdb_cell::control::ControlPlane;
use rtdb_cell::lifecycle::region_recovery::OperatorRecovery;
use rtdb_value::error::Anomaly;
use tonic::Status;

use crate::protocol::{RefusalEffect, status::{WriteStatus, status_from_anomaly}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod order_step;

#[derive(Clone)]
pub(super) struct CellOperatorService {
    pub plane: Arc<ControlPlane>,
    pub recovery: OperatorRecovery,
}

pub(super) fn not_applied(error: Anomaly) -> Status {
    status_from_anomaly(error, RefusalEffect::NotApplied)
}

/// What an edit reads of its request before anything is handed on.
pub(super) fn told<T>(read: impl FnOnce() -> Result<T, Status>) -> Result<T, WriteStatus> { read().map_err(WriteStatus::refused) }
