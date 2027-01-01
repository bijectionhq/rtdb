//! The erased-unit rule (R5, `spec/erasure.allium` `ErasedUnitsStayClosed`): a write that lands a row whose units
//! include a unit an erase at or before the write's position closed is refused `Erased{unit}`
//! ([`rtdb_value::error::ConflictKind::Erased`]), so no later write resurrects an erased unit.
//!
//! The rule is one pure check, `rtdb_query::erase::check_units`, over a narrow port,
//! `rtdb_query::erase::ErasedUnits`, that answers whether one unit is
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

use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};
use rtdb_storage_encoding::key_id::{KeyId, attached};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod posting;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod marker_step;

/// The table of erased-unit markers: one row per unit an erase by unit closed, written by that erase's decision.
pub fn marker_table() -> TableRef { TableRef::new("xt", "erased_units") }

/// Static cached reference to [`marker_table`], avoiding per-call `TableRef` string allocations.
pub fn marker_table_ref() -> &'static TableRef {
    static TABLE: std::sync::OnceLock<TableRef> = std::sync::OnceLock::new();
    TABLE.get_or_init(marker_table)
}

/// Whether `table` is [`marker_table`].
pub fn is_marker_table(table: &TableRef) -> bool {
    marker_step::is_marker(table.schema.as_bytes(), table.table.as_bytes())
}

/// The marker row id of `unit`: its [`KeyId`].
pub fn marker_id(unit: &[u8]) -> EntityId { EntityId::Binary(KeyId::of(unit).0.to_vec()) }

/// The units that the `_units` cell of a row in a record names. No record is appended with a cell of another form
/// (`units_are_posted`), so a cell that lists no binaries names none here. A caller that decides by "no unit" asks
/// [`names_no_unit`].
pub fn row_units(units: Option<&Value>) -> Vec<Vec<u8>> { marker_step::listed_units(attached(units, <[u8]>::to_vec)) }

/// Whether a `_units` cell says that its row carries no unit. A cell that is not a list of binaries does not say it.
pub fn names_no_unit(units: Option<&Value>) -> bool {
    posting::no_units(attached(units, |_| ()).map(|listed| listed.len()))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_query::erase::{check_units, ErasedUnits};
    use rtdb_value::error::{Anomaly, Result};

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
        assert_eq!(refused.code.name, rtdb_value::error::ERASED_UNIT);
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
    fn only_the_marker_table_is_the_marker_table() {
        assert!(is_marker_table(&marker_table()));
        assert!(!is_marker_table(&TableRef::new("public", "erased_units")));
        assert!(!is_marker_table(&TableRef::new("xt", "erased")));
    }

    #[test]
    fn a_digest_is_the_marker_id_of_its_unit() {
        assert_eq!(marker_id(b"u"), EntityId::Binary(KeyId::of(b"u").0.to_vec()));
        assert_eq!(KeyId::of_marker_id(&marker_id(b"u")), Some(KeyId::of(b"u")));
        assert_eq!(KeyId::of_marker_id(&EntityId::Binary(vec![1, 2])), None);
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
        let cell = Value::list(vec![Value::Binary(b"a".to_vec()), Value::Binary(b"b".to_vec())]);
        assert_eq!(row_units(Some(&cell)), vec![b"a".to_vec(), b"b".to_vec()]);
        assert!(row_units(None).is_empty());
        assert!(row_units(Some(&Value::Utf8("a".into()))).is_empty());
        for none in [None, Some(&Value::Null), Some(&Value::list(Vec::new()))] { assert!(names_no_unit(none)); }
        for named in [&cell, &Value::Utf8("a".into()), &Value::list(vec![Value::I64(1)])] { assert!(!names_no_unit(Some(named))); }
    }
}
