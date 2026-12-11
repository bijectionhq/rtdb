//! The erased-unit rule (R5, `spec/erasure.allium` `ErasedUnitsStayClosed`): a write that lands a row whose units
//! include a unit an erase at or before the write's position closed is refused `Erased{unit}`
//! ([`rtdb_value::error::ConflictKind::Erased`]), so no later write resurrects an erased unit.
//!
//! The rule is one pure check, [`rtdb_typed::erase::check_units`], over a narrow port,
//! [`rtdb_typed::erase::ErasedUnits`], that answers whether one unit is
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

use rtdb_value::{id::{EntityId, TableRef}, list_value::ListValue, value::Value};
use rtdb_value::unit_digest::UnitDigest;

/// The table of erased-unit markers: one row per unit an erase by unit closed, written by that erase's decision.
pub fn marker_table() -> TableRef { TableRef::new("xt", "erased_units") }

/// The marker row id of `unit`: its [`UnitDigest`].
pub fn marker_id(unit: &[u8]) -> EntityId { EntityId::Binary(UnitDigest::of(unit).0.to_vec()) }

/// The unit digests closed by marker puts or named by a member's `Effect::FamilyErase`.
/// The single-log fold uses these digests when recording an erase ledger entry.
/// A scoped Xact carries its closure independently in `Effect::Closure` (R56 K6).
pub fn closed_by(effects: &[crate::transact::db_writer::Effect]) -> Vec<UnitDigest> {
    use crate::transact::db_writer::Effect;
    let table = marker_table();
    effects.iter().flat_map(|effect| -> Vec<UnitDigest> {
        match effect {
            Effect::Put { table: put, .. } if *put == table => {
                effect.row_key().and_then(|(_, id)| UnitDigest::of_marker_id(&id)).into_iter().collect()
            }
            Effect::FamilyErase { units, .. } => units.iter().map(|unit| UnitDigest(*unit)).collect(),
            _ => Vec::new(),
        }
    }).collect()
}

/// The units a put of `table` lands, its cells read by `cell`, by the one selector the erase judge, the index and the family mask
/// use ([`rtdb_typed::erase::erasure_units`], R75): a held copy's are its hold's unit and every exact generation unit of its
/// canonical image, never a subject unit and never a `_units` cell it does not have, so no subject erase refuses, registers or
/// reaches it; every other row's are its `_units` cell's. A held copy whose hold or image is
/// absent or malformed lands none: its write is refused where its cells are checked.
pub fn put_units<'a>(table: &TableRef, cell: impl Fn(&str) -> Option<&'a Value>) -> Vec<Vec<u8>> {
    if rtdb_typed::erase::is_held_row(table) {
        let binary = |value: Option<&'a Value>| match value {
            Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => Some(bytes.as_slice()),
            _ => None,
        };
        return match (binary(cell(rtdb_typed::erase::HOLD_ID)), binary(cell(rtdb_typed::erase::HELD_IMAGE))) {
            (Some(hold), Some(image)) => rtdb_typed::erase::held_erasure_units(hold, image).map(|units| units.into_iter().collect()).unwrap_or_default(),
            _ => Vec::new(),
        };
    }
    row_units(cell(rtdb_typed::model::UNITS))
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

    use rtdb_typed::erase::{ErasedUnits, check_units};
    use rtdb_value::error::{Anomaly, Result};

    use super::*;

    struct Closed(BTreeSet<Vec<u8>>);

    impl ErasedUnits for Closed {
        fn is_erased(&self, unit: &[u8]) -> Result<bool> { Ok(self.0.contains(unit)) }
    }

    fn closed(units: &[&[u8]]) -> Closed { Closed(units.iter().map(|unit| unit.to_vec()).collect()) }

    /// er-held (R75) over SHARD-v2 §5.1 K3: a held copy lands its hold's unit and its image's generation units, by the shared
    /// selector, never a `_units` cell; every other row lands its `_units`. GUESSED: the canonical image is `{"units": [...]}`
    /// with each unit an array of bytes, as `held_erasure_units` decodes it.
    #[test]
    fn a_held_copy_lands_its_hold_and_generation_units_and_a_row_its_units_cell() {
        let generation = rtdb_value::unit_digest::GenerationUnit { protection: [7; 32], generation: 2 }.to_unit();
        let image = serde_json::to_vec(&serde_json::json!({ "units": [b"plain".to_vec(), generation.clone()] })).unwrap();
        let held = TableRef::new("sys", "held");
        let cells = std::collections::BTreeMap::from([
            (rtdb_typed::erase::HOLD_ID, Value::Binary(b"hold-1".to_vec())),
            (rtdb_typed::erase::HELD_IMAGE, Value::Binary(image)),
            (rtdb_typed::model::UNITS, Value::List(vec![Value::Binary(b"ignored".to_vec())].into())),
        ]);
        let landed: BTreeSet<Vec<u8>> = put_units(&held, |column| cells.get(column)).into_iter().collect();
        assert_eq!(landed, BTreeSet::from([rtdb_typed::erase::hold_unit(b"hold-1"), generation]),
            "the hold's unit and the image's generation units, not a plain image unit nor a `_units` cell");
        let plain = TableRef::new("app", "notes");
        assert_eq!(put_units(&plain, |column| cells.get(column)), vec![b"ignored".to_vec()]);
        assert!(put_units(&held, |_| None).is_empty(), "a held copy with no hold or image lands nothing");
    }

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
    fn a_family_resolution_closes_every_digest_it_names() {
        use crate::transact::db_writer::Effect;
        let resolution = [Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![UnitDigest::of(b"a").0, UnitDigest::of(b"b").0] }];
        assert_eq!(closed_by(&resolution), vec![UnitDigest::of(b"a"), UnitDigest::of(b"b")]);
        assert!(closed_by(&[]).is_empty());
    }

    #[test]
    fn a_digest_is_the_marker_id_of_its_unit() {
        assert_eq!(marker_id(b"u"), EntityId::Binary(UnitDigest::of(b"u").0.to_vec()));
        assert_eq!(UnitDigest::of_marker_id(&marker_id(b"u")), Some(UnitDigest::of(b"u")));
        assert_eq!(UnitDigest::of_marker_id(&EntityId::Binary(vec![1, 2])), None);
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
        let cell = Value::List(ListValue::try_from_cells([Ok(Value::Binary(b"a".to_vec())), Ok(Value::Binary(b"b".to_vec()))].into_iter()).unwrap());
        assert_eq!(row_units(Some(&cell)), vec![b"a".to_vec(), b"b".to_vec()]);
        assert!(row_units(None).is_empty());
        assert!(row_units(Some(&Value::Utf8("a".into()))).is_empty());
    }
}
