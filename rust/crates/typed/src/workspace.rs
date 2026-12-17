//! The bytes a request's operators hold at once.
//!
//! An operator charges its state to the request's one [`Admission`] before it allocates it: group keys, accumulators,
//! extrema, hits and scratch. A native read passes its own read budget. A caller that runs passive operators over rows
//! it already admitted passes a [`Workspace`], and gives every operator of one request the same one, so their
//! concurrent state adds up.
//!
//! Only admitted, disclosed inputs are charged, so neither a refusal nor [`Workspace::peak`] says anything about a row
//! the reader may not see. The result bound and the logical work are separate quantities with their own refusals.

use std::collections::BTreeMap;

use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};

use crate::{model::Value, read::Admission};

/// The state one request's operators may hold together.
pub const OPERATOR_STATE_BYTES: u64 = 64 << 20;

/// An in-memory [`Admission`] for operators that run outside a native read.
#[derive(Debug)]
pub struct Workspace {
    limit: u64,
    held: u64,
    peak: u64,
    ceiling: Option<u64>,
}

impl Workspace {
    pub fn new(limit: u64) -> Self { Self { limit, held: 0, peak: 0, ceiling: None } }

    /// An account that measures and never refuses, for a replay at ordering: its inputs are already held, and its verdict
    /// may not depend on capacity.
    pub fn unlimited() -> Self { Self::new(u64::MAX) }

    /// The most bytes held at once so far. Operator telemetry only.
    pub fn peak(&self) -> u64 { self.peak }
}

impl Default for Workspace {
    fn default() -> Self { Self::new(OPERATOR_STATE_BYTES) }
}

impl Admission for Workspace {
    fn admit(&mut self, bytes: u64) -> Result<()> {
        let held = self.held.checked_add(bytes).filter(|held| *held <= self.limit).ok_or_else(|| {
            let kind = Kind::Busy(BusyKind::ResourceExhausted);
            Anomaly::from_code(kind.code(), "The operators of this request exceed its state budget")
        })?;
        self.held = held;
        self.peak = self.peak.max(held);
        Ok(())
    }

    fn charged(&self) -> u64 { self.held }

    fn release(&mut self, bytes: u64) { self.held = self.held.saturating_sub(bytes); }

    fn ceiling(&mut self) -> &mut Option<u64> { &mut self.ceiling }
}

/// An upper bound on the bytes one `BTreeMap` entry occupies beyond its heap payload. Every node but the root is at
/// least 5/11 full, which costs under 2.7 slots an entry with the interior nodes and their edges included.
pub const fn entry_bytes<K, V>() -> usize { 3 * size_of::<(K, V)>() }

/// The bytes a lowered row holds: its entries, field names and values.
pub fn fields_bytes(fields: &BTreeMap<String, Value>) -> usize {
    fields.iter().fold(0, |bytes, (name, value)| bytes.saturating_add(field_bytes(name, value)))
}

/// The bytes one named field holds in a row.
pub fn field_bytes(name: &str, value: &Value) -> usize {
    entry_bytes::<String, Value>().saturating_add(name.len()).saturating_add(value.heap_bytes())
}

/// Runs `step` with `bytes` of scratch charged and returns them when it ends, refused or not. Whatever else the step
/// charged stays charged.
pub fn with_scratch<B: Admission, T>(budget: &mut B, bytes: usize, step: impl FnOnce(&mut B) -> Result<T>) -> Result<T> {
    budget.charge(bytes as u64)?;
    let answer = step(budget);
    budget.release(bytes as u64);
    answer
}

#[cfg(test)]
mod tests {
    use super::{Workspace, with_scratch};
    use crate::read::Admission;
    use rtdb_value::error::{BusyKind, Kind};

    #[test]
    fn a_refused_charge_holds_nothing_and_the_exact_limit_is_admitted() {
        let mut state = Workspace::new(1024);
        state.charge(1024).unwrap();
        let refused = state.charge(1).unwrap_err();
        assert!(refused.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        assert_eq!((state.charged(), state.peak()), (1024, 1024));
        assert!(state.charge(u64::MAX).is_err());
        state.release(1024);
        assert_eq!((state.charged(), state.peak()), (0, 1024));
    }

    #[test]
    fn scratch_counts_toward_the_peak_and_is_returned_on_refusal() {
        let mut state = Workspace::new(100);
        state.charge(40).unwrap();
        let refused = with_scratch(&mut state, 50, |state| state.charge(11));
        assert!(refused.is_err());
        assert_eq!((state.charged(), state.peak()), (40, 90));
        with_scratch(&mut state, 50, |state| state.charge(10)).unwrap();
        assert_eq!((state.charged(), state.peak()), (50, 100));
    }
}
