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

/// The domain-separated SHA-256 of an erased unit: what the marker row, the erase's global record and every shard's
/// ledger name a closed unit by, so no store keeps a plaintext unit once the erase is purged. One shape for every
/// carrier of an erased-unit list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnitDigest(pub [u8; 32]);

impl UnitDigest {
    /// The digest of `unit`.
    pub fn of(unit: &[u8]) -> Self {
        let mut digest = Sha256::new();
        digest.update(b"rtdb.erased-unit.v1\0");
        digest.update(unit);
        Self(digest.finalize().into())
    }

    /// The digest a marker row id names, `None` for an id that is no digest.
    pub fn of_marker_id(id: &EntityId) -> Option<Self> {
        match id {
            EntityId::Binary(bytes) => <[u8; 32]>::try_from(bytes.as_slice()).ok().map(Self),
            _ => None,
        }
    }
}

/// The marker row id of `unit`: its [`UnitDigest`].
pub fn marker_id(unit: &[u8]) -> EntityId { EntityId::Binary(UnitDigest::of(unit).0.to_vec()) }

/// The units a decision's effects close (SHARD-v2 A13, §5 V6'): each row an effect puts into [`marker_table`], by the
/// digest of its id, and each unit a fork family member's resolution names (`Effect::FamilyErase`), which the member's
/// own log closes at the resolution's position: a write ordered after it is refused `Erased{unit}`, one before it is
/// erased by it (SHARD-v2 §5, R5c). An erase by unit or a resolution is a global record of the visible class exactly
/// when this is non-empty.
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

/// The units a decision's effects resolve for the fork family (`Effect::FamilyErase`): the resolution a member's home
/// owns and every shard folds at the resolution's version.
pub fn resolved_by(effects: &[crate::transact::db_writer::Effect]) -> Vec<UnitDigest> {
    effects.iter().filter_map(|effect| match effect {
        crate::transact::db_writer::Effect::FamilyErase { units, .. } => Some(units.iter().map(|unit| UnitDigest(*unit))),
        _ => None,
    }).flatten().collect()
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
    fn a_family_resolution_closes_and_resolves_the_units_it_names() {
        use crate::transact::db_writer::Effect;
        let resolution = [Effect::FamilyErase { issuer: [7; 16], position: 3, units: vec![UnitDigest::of(b"a").0, UnitDigest::of(b"b").0] }];
        assert_eq!(closed_by(&resolution), vec![UnitDigest::of(b"a"), UnitDigest::of(b"b")]);
        assert_eq!(resolved_by(&resolution), closed_by(&resolution));
        assert!(resolved_by(&[]).is_empty());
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
