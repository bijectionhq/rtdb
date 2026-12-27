//! What a stored receipt says of the request that looks it up.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod status;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_status_w41_step;

use rtdb_value::error::Result;

use crate::receipt::Receipt;

/// Project a status response onto the selected history. A missing row
/// leaves an earlier send unresolved and permits only a same-key retry.
pub fn optional_receipt<T>(result: Result<T>) -> Result<Option<T>> {
    status::optional(result, |error| (error.code == crate::errors::UNKNOWN_TRANSACTION, error.prior_use_unknown()))
}

impl Receipt {
    /// Compare the durable decision before projection. Replay and request-local
    /// reservation guards are observations; the admission the row holds is compared apart.
    pub fn same_recorded_decision(&self, other: &Self) -> bool {
        receipt_status_w41_step::same_decision(
            self.key == other.key && self.basis == other.basis && self.system_time == other.system_time,
            self.outcome == other.outcome && self.adapter == other.adapter,
            self.erasure == other.erasure,
            self.cancelled_deadlines == other.cancelled_deadlines,
            self.decision == other.decision,
        )
    }
}
