//! What a recovery point is told of each object that it reaches.

use crate::key::ObjectKey;
use rtdb_value::error::Anomaly;

#[path = "recovery_point_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_point_step;
pub use recovery_point_step::{Recorded, digest_or, is_full, kind_of};

/// A stored object that a root reaches, with what the object that names it records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reached {
    pub key: ObjectKey,
    pub recorded: Recorded,
}

/// What became of one object of a recovery point.
#[derive(Debug)]
#[must_use]
pub enum Shipment {
    /// The recovery history holds the recorded bytes.
    Held,
    /// It does not, and sending again changes nothing. The point that needs the object is incomplete.
    Missing(Anomaly),
}
