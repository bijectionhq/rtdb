//! The admission of one read's memory, which the operators of a read charge and its owner implements.

use rtdb_value::error::{Anomaly, Result};

use crate::errors::SPECULATION_ALLOWANCE;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_w41_step;

/// A read's memory admission. Every charge precedes the allocation it covers.
pub trait Admission: Send {
    /// Admits `bytes` more against the read's own budget, refusing with nothing charged.
    fn admit(&mut self, bytes: u64) -> Result<()>;
    /// Bytes charged and not released.
    fn charged(&self) -> u64;
    /// Returns `bytes` whose holds the read has dropped, at most what is charged.
    fn release(&mut self, bytes: u64);
    /// A temporary cap on [`Admission::charged`], set only by a speculative step.
    fn ceiling(&mut self) -> &mut Option<u64>;

    /// Bytes still admissible against this account's active limits, when bounded and known.
    /// A subsequent [`Self::charge`] still checks every ceiling and shared parent limit.
    fn headroom(&self) -> Option<u64> { None }

    /// Charges `bytes`, refusing with nothing charged past the ceiling or the read's own budget.
    fn charge(&mut self, bytes: u64) -> Result<()> {
        let charged = self.charged();
        if !admission_w41_step::is_within(charged, bytes, *self.ceiling()) {
            return Err(over_allowance());
        }
        self.admit(bytes)
    }
}

/// The refusal a capped admission returns, with nothing charged.
pub fn over_allowance() -> Anomaly {
    Anomaly::from_code(SPECULATION_ALLOWANCE, "Costing an alternative exceeds the speculative allowance")
}
