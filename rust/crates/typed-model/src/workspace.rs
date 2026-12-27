//! Memory accounting for typed rows and the operators that hold them.
use std::collections::BTreeMap;
use rtdb_value::error::Result;
use crate::model::Value;

pub use rtdb_budget::{admission::Admission, workspace::{
    Account, Hold, HoldAdmission, OPERATOR_STATE_BYTES, RetainedBudget, RetainedEntry, Workspace,
    checked_add_bytes, checked_mul_bytes, checked_sum_bytes, exhausted, with_scratch,
}};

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

/// Checked bytes one named field holds in a row, refusing on overflow.
pub fn checked_field_bytes(name: &str, value: &Value) -> Result<u64> {
    let base = u64::try_from(entry_bytes::<String, Value>()).map_err(|_| exhausted())?;
    let name_len = u64::try_from(name.len()).map_err(|_| exhausted())?;
    let heap = u64::try_from(value.heap_bytes()).map_err(|_| exhausted())?;
    checked_add_bytes(checked_add_bytes(base, name_len)?, heap)
}

/// Checked bytes a lowered row holds across all fields, refusing on overflow.
pub fn checked_fields_bytes(fields: &BTreeMap<String, Value>) -> Result<u64> {
    fields.iter().try_fold(0u64, |acc, (name, value)| {
        checked_add_bytes(acc, checked_field_bytes(name, value)?)
    })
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
