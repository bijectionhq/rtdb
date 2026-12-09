//! The erased-unit rule (R5, `spec/erasure.allium` `ErasedUnitsStayClosed`): a write that lands a row whose units
//! include a unit an erase at or before the write's position closed is refused `Erased{unit}`
//! ([`rtdb_value::error::ConflictKind::Erased`]), so no later write resurrects an erased unit.
//!
//! The rule is one pure check, [`check_units`], over a narrow port, [`ErasedUnits`], that answers whether one unit is
//! closed. Each writer evaluates it against the erases ordered before the decision: the bounded writer's decision
//! against its speculative head (the [`marker_table`] rows the head holds, read as one point read per unit, which the
//! group-commit snapshot path re-reads whenever a later staged decision writes them), the typed submit's judge against
//! the predecessor it resolves at, and a shard writer against its own ledger at the version before its batch.
//! The check is per decision: a refused write refuses only itself, never its batch-mates.
//!
//! An erase by unit closes each of its units by putting its marker, a row of [`marker_table`] keyed by the unit's
//! [`marker_id`], in the erase's own decision. The marker names the unit by a domain-separated SHA-256 digest, so the
//! store keeps no plaintext unit once the erase is purged. Only an erase by unit writes the table: it lies in the
//! reserved `xt` schema, which no transaction writes.

use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, list_value::ListValue, value::Value};
use sha2::{Digest as _, Sha256};

/// The port the erased-unit rule reads: whether an erase ordered at or before the decision closed `unit`. A port that
/// cannot answer for `unit` (a read beyond what it holds) fails, and the decision fails with it.
pub trait ErasedUnits {
    fn is_erased(&self, unit: &[u8]) -> Result<bool>;
}

/// Refuses `Erased{unit}` for the first of `units` that `ledger` names closed; a port failure passes through.
pub fn check_units<'u, L: ErasedUnits + ?Sized>(ledger: &L, units: impl IntoIterator<Item = &'u [u8]>) -> Result<()> {
    for unit in units {
        if ledger.is_erased(unit)? {
            return Err(Anomaly::erased(unit.to_vec()));
        }
    }
    Ok(())
}

/// The table of erased-unit markers: one row per unit an erase by unit closed, written by that erase's decision.
pub fn marker_table() -> TableRef { TableRef::new("xt", "erased_units") }

/// The marker row id of `unit`: the SHA-256 of the unit under its domain tag.
pub fn marker_id(unit: &[u8]) -> EntityId {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.erased-unit.v1\0");
    digest.update(unit);
    EntityId::Binary(digest.finalize().to_vec())
}

/// The units a stored row's `_units` cell names: each binary entry of its list. A row with no such cell carries none.
pub fn row_units(units: Option<&Value>) -> Vec<Vec<u8>> {
    match units {
        Some(Value::List(list)) => list_units(list),
        _ => Vec::new(),
    }
}

fn list_units(list: &ListValue) -> Vec<Vec<u8>> {
    list.iter().filter_map(|unit| match unit.into_owned() {
        Value::Binary(unit) => Some(unit),
        _ => None,
    }).collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    struct Closed(BTreeSet<Vec<u8>>);

    impl ErasedUnits for Closed {
        fn is_erased(&self, unit: &[u8]) -> Result<bool> { Ok(self.0.contains(unit)) }
    }

    fn closed(units: &[&[u8]]) -> Closed { Closed(units.iter().map(|unit| unit.to_vec()).collect()) }

    #[test]
    fn a_row_carrying_an_erased_unit_is_refused_naming_that_unit() {
        let refused = check_units(&closed(&[b"gone"]), [&b"kept"[..], b"gone"]).unwrap_err();
        assert_eq!(refused.erased_unit(), Some(&b"gone"[..]));
        assert_eq!(refused.code, rtdb_value::error::ERASED_UNIT);
    }

    #[test]
    fn a_row_of_unrelated_units_or_none_passes() {
        check_units(&closed(&[b"gone"]), [&b"kept"[..], b"other"]).unwrap();
        check_units(&closed(&[b"gone"]), std::iter::empty()).unwrap();
    }

    #[test]
    fn a_port_that_cannot_answer_fails_the_check_without_naming_a_unit() {
        struct Unread;
        impl ErasedUnits for Unread {
            fn is_erased(&self, _: &[u8]) -> Result<bool> {
                Err(Anomaly::from_code(crate::errors::NEED_READS, "unread"))
            }
        }
        assert_eq!(check_units(&Unread, [&b"u"[..]]).unwrap_err().erased_unit(), None);
    }

    #[test]
    fn a_marker_names_its_unit_by_digest_alone() {
        let EntityId::Binary(id) = marker_id(b"subject") else { panic!("a binary marker id") };
        assert_eq!(id.len(), 32);
        assert!(!id.windows(7).any(|window| window == b"subject"));
        assert_ne!(marker_id(b"subject"), marker_id(b"other"));
        assert_eq!(marker_id(b"subject"), marker_id(b"subject"));
    }

    #[test]
    fn a_rows_units_are_the_binary_entries_of_its_units_cell() {
        let cell = Value::List(ListValue::try_from_cells([Ok(Value::Binary(b"a".to_vec())), Ok(Value::Binary(b"b".to_vec()))]).unwrap());
        assert_eq!(row_units(Some(&cell)), vec![b"a".to_vec(), b"b".to_vec()]);
        assert!(row_units(None).is_empty());
        assert!(row_units(Some(&Value::Utf8("a".into()))).is_empty());
    }
}
