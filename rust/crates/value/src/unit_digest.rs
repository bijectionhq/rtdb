use std::collections::{BTreeMap, BTreeSet};

use crate::{cell::Cell, error::{Anomaly, IncorrectKind, Kind, Result}, id::EntityId};
#[cfg(feature = "arrow")]
use crate::value::Value;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The stored column that carries a row's erasure attachments.
pub const UNITS: &str = "_units";

/// The units that an attachment cell lists, each through `of`: none for a cell that is absent or null. `None` for any other
/// cell that is not a list of binaries. Its row may carry a unit that nobody can read, so it is not a row without units.
#[cfg(feature = "arrow")]
pub fn attached<T>(cell: Option<&Value>, mut of: impl FnMut(&[u8]) -> T) -> Option<Vec<T>> {
    let absent = matches!(cell, None | Some(Value::Null | Value::Undefined));
    let listed = if let Some(Value::List(units)) = cell { Some(units) } else { None };
    match unit_digest_step::carried(absent, listed.is_some()) {
        unit_digest_step::Carried::Nothing => Some(Vec::new()),
        unit_digest_step::Carried::Listed => listed?.iter().map(|unit| match unit.as_ref() {
            Value::Binary(unit) => Some(of(unit)),
            _ => None,
        }).collect(),
        unit_digest_step::Carried::Unreadable => None,
    }
}

/// Checks a column name from application DDL against the stored attachment name.
pub fn require_application_column(name: &str) -> Result<()> {
    if name == UNITS {
        return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::ReservedColumn).code(),
            "The column _units is reserved for erasure attachments")
            .with_context("column", UNITS.into()));
    }
    Ok(())
}

/// The refusal of an untyped write of a row that would store an erasure unit. An `UPDATE` or `PATCH` copies the unit of a row
/// that an earlier build stored, and never names the column itself, so the text says what does work.
pub fn untyped_row_keeps_units() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::ReservedColumn).code(),
        "This write would store erasure units in the column _units, and only a typed submission attaches units. \
         To change a row that already carries units, delete it and put its content again through a typed submission")
        .with_context("column", UNITS.into())
}

/// The unit prefix that routes an R97 anchor to Home in every database.
pub const HOME_UNIT_PREFIX: u64 = 0xFFFF_FFFF_FFFF_FFFF;

/// R97 routes an erasure unit by the first eight bytes of its identifier, in R57 cell order.
pub fn unit_anchor_cell(unit: &[u8]) -> Result<Cell> {
    Ok(match unit_prefix_number(unit)? {
        HOME_UNIT_PREFIX => Cell::Home,
        cell => Cell::At(cell),
    })
}

fn unit_prefix_number(unit: &[u8]) -> Result<u64> {
    let prefix = unit.first_chunk::<8>().ok_or_else(unit_id_too_short)?;
    Ok(u64::from_be_bytes(*prefix))
}

pub fn unit_id_too_short() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::UnitIdTooShort).code(),
        "An erasure unit id must contain at least eight bytes")
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod generation;
pub use generation::GenerationUnit;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod generation_name;
#[cfg(verus_keep_ghost)]
pub use generation_name::{names, one_name};

#[allow(clippy::indexing_slicing, reason = "Verus proves the slice in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_form;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_digest_step;

const HELD_UNIT: &[u8] = b"rtdb.held-unit.v1\0";

/// The unit that a copy under a legal hold carries for the unit `unit` of its image. An erase that names `unit` alone
/// leaves the copy to its hold, and an erase that names this unit as well takes the copy too. It keeps the first eight
/// bytes of `unit`, so both have one anchor.
pub fn held_unit(unit: &[u8]) -> Vec<u8> {
    let digest = Sha256::new_with_prefix(HELD_UNIT).chain_update(unit).finalize();
    unit_digest_step::anchored(unit, HELD_UNIT, digest.as_slice())
}

/// Whether `unit` has the form of a [`held_unit`]. Only a copy under a hold carries one.
pub fn is_held_unit(unit: &[u8]) -> bool { held_form::is_anchored(HELD_UNIT, unit) }

const HELD_PREPARATION: &[u8] = b"rtdb.held-preparation.v1\0";

/// The unit that every copy of one preparation carries: the copies that an erase under a hold writes in records of their
/// own before the one that closes its units. `preparation` differs for each attempt, so no attempt finds copies of another.
pub fn held_preparation(preparation: &[u8; 32]) -> Vec<u8> { unit_digest_step::tagged(HELD_PREPARATION, preparation) }

/// Whether `unit` has the form of a [`held_preparation`]. Only the writer's own copies carry one, and no erase names one.
pub fn is_held_preparation(unit: &[u8]) -> bool { crate::format_tag::body(HELD_PREPARATION, unit).is_some() }

const HELD_SOURCE: &[u8] = b"rtdb.held-source.v1\0";

/// The unit that every copy of the record `source_id` carries under every hold, whatever its table and place. Its postings
/// answer which copies of one record stand, at all places at once. It stands for no person: no erase names one.
pub fn held_source(source_id: &[u8]) -> Vec<u8> {
    unit_digest_step::tagged(HELD_SOURCE, Sha256::new_with_prefix(HELD_SOURCE).chain_update(source_id).finalize().as_slice())
}

/// Whether `unit` has the form of a [`held_source`]. Only a copy under a hold carries one.
pub fn is_held_source(unit: &[u8]) -> bool { held_form::is_tagged(HELD_SOURCE, unit) }

/// The prefix of the entries that a receipt row keeps beside raw units (`rtdb_fold_core::erasure::dependency`).
pub const RECEIPT_DEPENDENCY: &[u8] = b"rtdb.receipt-dependency.v1\0";

/// Whether `unit` spells an entry that only a receipt row carries. No request names one: a closed unit stays closed, so
/// an erase of such an entry would redact the receipts of other callers, later ones included.
pub fn names_receipt_dependency(unit: &[u8]) -> bool { unit.starts_with(RECEIPT_DEPENDENCY) }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
pub use stored::UnitDigest;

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

/// The opaque R97 address of a unit's anchor together with its exact closure identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UnitAnchorKey {
    cell: u64,
    digest: UnitDigest,
}

impl UnitAnchorKey {
    pub fn of(unit: &[u8]) -> Result<Self> {
        Ok(Self::from_parts(unit_prefix_number(unit)?, UnitDigest::of(unit)))
    }

    /// Restores a binding carried by a durable record or the authenticated owner port.
    pub fn from_parts(cell: u64, digest: UnitDigest) -> Self { Self { cell, digest } }

    /// The raw unit prefix carried in durable records and owner messages.
    pub fn cell_number(self) -> u64 { self.cell }

    pub fn cell(self) -> Cell {
        match self.cell {
            HOME_UNIT_PREFIX => Cell::Home,
            cell => Cell::At(cell),
        }
    }

    pub fn digest(self) -> UnitDigest { self.digest }
}

/// The highest purged generation of each protection, named by its digest in the erase ledger.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PurgedGenerations(BTreeMap<UnitDigest, u64>);

impl PurgedGenerations {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// Of how many protections a generation was purged.
    pub fn len(&self) -> usize { self.0.len() }

    pub fn get(&self, protection: &[u8; 32]) -> Option<u64> {
        if !unit_digest_step::can_answer(self.len()) { return None; }
        self.0.get(&UnitDigest::of(protection)).copied()
    }

    fn record(&mut self, protection: UnitDigest, generation: u64) {
        let closed = self.0.entry(protection).or_insert(generation);
        *closed = (*closed).max(generation);
    }

    pub fn join(&mut self, other: &Self) {
        for (&protection, &generation) in &other.0 { self.record(protection, generation); }
    }
}

impl FromIterator<GenerationUnit> for PurgedGenerations {
    fn from_iter<I: IntoIterator<Item = GenerationUnit>>(units: I) -> Self {
        let mut purged = Self::default();
        for unit in units { purged.record(UnitDigest::of(&unit.protection), unit.generation); }
        purged
    }
}

/// The units a protected staged payload carries: never empty, so a custody record of such a payload cannot be constructed
/// without naming at least one unit (SHARD-v2 R53, R37). An erase's purge receipt holds only on payloads whose units
/// intersect the erase's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtectedUnits(BTreeSet<UnitDigest>);

impl ProtectedUnits {
    /// `units` as protected units, `None` for the empty set.
    pub fn new(units: BTreeSet<UnitDigest>) -> Option<Self> {
        if units.is_empty() { None } else { Some(Self(units)) }
    }

    pub fn units(&self) -> &BTreeSet<UnitDigest> { &self.0 }

    /// Whether any of these units is in `closed`.
    pub fn intersects(&self, closed: &BTreeSet<UnitDigest>) -> bool { !self.0.is_disjoint(closed) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_generation_unit_has_one_form_and_every_other_is_refused() {
        let unit = GenerationUnit { protection: [7; 32], generation: 0x0102_0304_0506_0708 };
        let bytes = unit.to_unit();
        assert_eq!(bytes, [&b"rtdb.generation-unit.v1\0"[..], &[7; 32], &[1, 2, 3, 4, 5, 6, 7, 8]].concat());
        assert_eq!(GenerationUnit::from_unit(&bytes), Some(unit));
        for end in 0..bytes.len() { assert_eq!(GenerationUnit::from_unit(&bytes[..end]), None, "{end}"); }
        assert_eq!(GenerationUnit::from_unit(&[&bytes[..], &[0]].concat()), None);
    }

    #[test]
    fn home_unit_prefix_decodes_to_home_and_others_stay_numeric() {
        let prefix = [0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0];
        let another = [prefix.as_slice(), b"independent suffix"].concat();
        let anchor = Cell::At(0x1234_5678_9abc_def0);
        assert_eq!(unit_anchor_cell(&prefix).unwrap(), anchor);
        assert_eq!(unit_anchor_cell(&another).unwrap(), anchor);
        assert_ne!(UnitDigest::of(&prefix), UnitDigest::of(&another));
        assert_eq!(HOME_UNIT_PREFIX, u64::MAX);
        let home = [b"\xff\xff\xff\xff\xff\xff\xff\xff".as_slice(), b"suffix"].concat();
        for (unit, cell) in [(&home[..], Cell::Home), (&[0; 8], Cell::At(0)), (&prefix, anchor)] {
            assert_eq!(unit_anchor_cell(unit).unwrap(), cell);
            let key = UnitAnchorKey::of(unit).unwrap();
            assert_eq!(key.cell(), cell);
            assert_eq!(key.cell_number().to_be_bytes(), *unit.first_chunk::<8>().unwrap());
            assert_eq!(UnitAnchorKey::from_parts(key.cell_number(), key.digest()).cell(), cell);
        }
        assert_eq!(crate::id::Place::At([0; 4]).anchor_cell().unit_prefix(), 0);
        assert_ne!(crate::id::Place::At([0xff; 4]).anchor_cell().unit_prefix(), HOME_UNIT_PREFIX);
        for size in 0..8 {
            assert!(unit_anchor_cell(&prefix[..size]).unwrap_err().is(&Kind::Incorrect(IncorrectKind::UnitIdTooShort)));
        }
    }

    #[test]
    fn a_generation_unit_keeps_the_protection_identity_and_generation_distinct() {
        let old = GenerationUnit { protection: [9; 32], generation: 1 };
        let successor = GenerationUnit { generation: 2, ..old };
        let different_protection = GenerationUnit { protection: [8; 32], ..old };
        assert_eq!(GenerationUnit::from_unit(&old.to_unit()), Some(old));
        assert_ne!(old.to_unit(), successor.to_unit());
        assert_ne!(old.to_unit(), different_protection.to_unit());
        assert_eq!(GenerationUnit::from_unit(&old.to_unit()[..40]), None);
    }

    #[test]
    fn a_held_unit_keeps_the_anchor_of_its_unit_and_is_no_unit_of_an_image() {
        let (ada, bob) = (b"\0\0\0\0\0\0\0\x07ada".as_slice(), b"\0\0\0\0\0\0\0\x07bob".as_slice());
        assert!(is_held_unit(&held_unit(ada)));
        assert_ne!(held_unit(ada), held_unit(bob));
        assert_eq!(unit_anchor_cell(&held_unit(ada)).unwrap(), unit_anchor_cell(ada).unwrap());
        for other in [ada.to_vec(), GenerationUnit { protection: [9; 32], generation: 1 }.to_unit(), held_unit(ada)[..40].to_vec()] {
            assert!(!is_held_unit(&other));
            assert!(!is_held_preparation(&other));
            assert!(!is_held_source(&other));
        }
        let mark = held_preparation(&[7; 32]);
        assert!(is_held_preparation(&mark) && !is_held_unit(&mark) && !names_receipt_dependency(&mark));
        assert!(GenerationUnit::from_unit(&mark).is_none());
    }

    #[test]
    fn a_held_source_names_one_record_and_is_no_other_form() {
        let source = held_source(b"a");
        assert!(is_held_source(&source) && !is_held_unit(&source) && !is_held_preparation(&source) && !names_receipt_dependency(&source));
        assert!(GenerationUnit::from_unit(&source).is_none());
        assert_ne!(source, held_source(b"b"));
        assert_eq!(held_source(&[7; 4096]).len(), source.len(), "a long id gives no long unit");
        assert!(!is_held_source(&source[..40]));
        assert!(unit_anchor_cell(&source).is_ok());
    }

    #[test]
    fn protected_units_are_never_empty_and_intersect_only_their_own() {
        assert!(ProtectedUnits::new(BTreeSet::new()).is_none(), "custody without units cannot be constructed");
        let carried = ProtectedUnits::new(BTreeSet::from([UnitDigest::of(b"a")])).unwrap();
        assert!(carried.intersects(&BTreeSet::from([UnitDigest::of(b"a"), UnitDigest::of(b"b")])));
        assert!(!carried.intersects(&BTreeSet::from([UnitDigest::of(b"b")])));
    }
}
