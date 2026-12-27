use std::collections::BTreeMap;

use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};

use crate::model::Value;
use rtdb_budget::admission::Admission;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod meter;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod workspace_step;

use meter::{Charge, Meter};

/// The state one request's operators may hold together.
pub const OPERATOR_STATE_BYTES: u64 = 64 << 20;

pub fn exhausted() -> Anomaly {
    let kind = Kind::Busy(BusyKind::ResourceExhausted);
    Anomaly::from_code(kind.code(), "The operators of this request exceed its state budget")
}

pub fn admitted(charge: Charge) -> Result<()> { meter::settled(charge, rtdb_budget::admission::over_allowance, exhausted) }

/// An in-memory [`Admission`] for operators that run outside a native read.
#[derive(Debug)]
pub struct Workspace {
    meter: Meter,
    pub ceiling: Option<u64>,
}

impl Workspace {
    pub fn new(limit: u64) -> Self { Self { meter: Meter::new(limit), ceiling: None } }

    /// An account that measures and never refuses, for a replay at ordering: its inputs are already held, and its verdict
    /// may not depend on capacity.
    pub fn unlimited() -> Self { Self::new(u64::MAX) }

    /// The maximum bytes this account may hold at once.
    pub fn limit(&self) -> u64 { self.meter.limit() }

    /// The bytes still admissible before hitting [`Self::limit`].
    pub fn remaining(&self) -> u64 { self.meter.room() }

    /// The most bytes held at once so far. Operator telemetry only.
    pub fn peak(&self) -> u64 { self.meter.peak() }
}

impl Default for Workspace {
    fn default() -> Self { Self::new(OPERATOR_STATE_BYTES) }
}

impl Admission for Workspace {
    fn admit(&mut self, bytes: u64) -> Result<()> {
        admitted(self.meter.judge(bytes, None))?;
        self.meter.hold(bytes);
        Ok(())
    }

    fn charged(&self) -> u64 { self.meter.held() }

    fn release(&mut self, bytes: u64) { self.meter.release(bytes); }

    fn ceiling(&mut self) -> &mut Option<u64> { &mut self.ceiling }

    fn headroom(&self) -> Option<u64> {
        Some(meter::capped(self.remaining(), self.ceiling, self.charged()))
    }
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

/// Checked addition of byte counts, refusing [`BusyKind::ResourceExhausted`] on overflow.
pub fn checked_add_bytes(a: u64, b: u64) -> Result<u64> {
    workspace_step::checked_add_u64(a, b).ok_or_else(exhausted)
}

#[cfg(test)]
mod tests {
    use super::Workspace;
    use rtdb_budget::admission::Admission;
    use rtdb_value::error::{BusyKind, Kind};

    #[test]
    fn a_refused_charge_holds_nothing_and_the_exact_limit_is_admitted() {
        let mut state = Workspace::new(1024);
        assert_eq!((state.limit(), state.remaining(), state.headroom()), (1024, 1024, Some(1024)));
        state.charge(1024).unwrap();
        assert_eq!((state.remaining(), state.headroom()), (0, Some(0)));
        let refused = state.charge(1).unwrap_err();
        assert!(refused.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        assert_eq!((state.charged(), state.peak()), (1024, 1024));
        assert!(state.charge(u64::MAX).is_err());
        state.release(1024);
        assert_eq!((state.charged(), state.peak(), state.remaining()), (0, 1024, 1024));
    }
}
