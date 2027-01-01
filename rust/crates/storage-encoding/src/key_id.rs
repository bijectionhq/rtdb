use rtdb_value::error::public;
use std::collections::BTreeSet;

use {rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result}, crate::id::EntityId};
#[cfg(feature = "owned")]
use crate::value::Value;
use sha2::{Digest, Sha256};

/// The stored column that carries a row's erasure attachments.
pub const UNITS: &str = "_units";

/// The units that an attachment cell lists, each through `of`: none for a cell that is absent or null. `None` for any other
/// cell that is not a list of binaries. Its row may carry a unit that nobody can read, so it is not a row without units.
#[cfg(feature = "owned")]
pub fn attached<T>(cell: Option<&Value>, mut of: impl FnMut(&[u8]) -> T) -> Option<Vec<T>> {
    let absent = matches!(cell, None | Some(Value::Null | Value::Undefined));
    let listed = if let Some(Value::List(units)) = cell { Some(units) } else { None };
    match key_id_step::carried(absent, listed.is_some()) {
        key_id_step::Carried::Nothing => Some(Vec::new()),
        key_id_step::Carried::Listed => listed?.iter().map(|unit| match unit.as_ref() {
            Value::Binary(unit) => Some(of(unit)),
            _ => None,
        }).collect(),
        key_id_step::Carried::Unreadable => None,
    }
}

/// Checks a column name from application DDL against the stored attachment name.
pub fn require_application_column(name: &str) -> Result<()> {
    if name == UNITS {
        return Err(Anomaly::from_code(public::RESERVED_COLUMN.code(),
            "The column _units is reserved for erasure attachments")
            .with_context("column", UNITS.into()));
    }
    Ok(())
}

/// The refusal of an untyped write of a row that would store an erasure unit. An `UPDATE` or `PATCH` copies the unit of a row
/// that an earlier build stored, and never names the column itself, so the text says what does work.
pub fn untyped_row_keeps_units() -> Anomaly {
    Anomaly::from_code(public::RESERVED_COLUMN.code(),
        "This write would store erasure units in the column _units, and only a typed submission attaches units. \
         To change a row that already carries units, delete it and put its content again through a typed submission")
        .with_context("column", UNITS.into())
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_id_step;

/// The prefix of the entries that a receipt row keeps beside raw units (`rtdb_fold_core::erasure::dependency`).
pub const RECEIPT_DEPENDENCY: &[u8] = b"rtdb.receipt-dependency.v1\0";

/// Whether `unit` spells an entry that only a receipt row carries. No request names one: a closed unit stays closed, so
/// an erase of such an entry would redact the receipts of other callers, later ones included.
pub fn names_receipt_dependency(unit: &[u8]) -> bool { unit.starts_with(RECEIPT_DEPENDENCY) }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
pub use stored::KeyId;

const KEY_ID_DOMAIN: &[u8] = b"rtdb.erased-unit.v1\0";
const KEY_ID_CACHE_MAX_LEN: usize = 64;
const KEY_ID_CACHE_SLOTS: usize = 128;

#[derive(Clone, Copy)]
struct KeyIdCacheEntry {
    /// Stored as `len + 1` so `0` marks an empty slot (allowing zero-length keys too).
    len_plus_one: u8,
    bytes: [u8; KEY_ID_CACHE_MAX_LEN],
    digest: [u8; 32],
}

impl KeyIdCacheEntry {
    const EMPTY: Self = Self {
        len_plus_one: 0,
        bytes: [0u8; KEY_ID_CACHE_MAX_LEN],
        digest: [0u8; 32],
    };
}

struct KeyIdCache {
    entries: [KeyIdCacheEntry; KEY_ID_CACHE_SLOTS],
}

impl KeyIdCache {
    const fn new() -> Self {
        Self {
            entries: [KeyIdCacheEntry::EMPTY; KEY_ID_CACHE_SLOTS],
        }
    }

    #[inline]
    fn slot(unit: &[u8]) -> usize {
        let mut h: u64 = 0xcbf29ce484222325 ^ (unit.len() as u64);
        let mut i = 0usize;
        while i + 8 <= unit.len() {
            let word = u64::from_ne_bytes([
                unit[i], unit[i + 1], unit[i + 2], unit[i + 3],
                unit[i + 4], unit[i + 5], unit[i + 6], unit[i + 7],
            ]);
            h = (h ^ word).wrapping_mul(0x100000001b3);
            i += 8;
        }
        while i < unit.len() {
            h = (h ^ u64::from(unit[i])).wrapping_mul(0x100000001b3);
            i += 1;
        }
        ((h ^ (h >> 32)) as usize) & (KEY_ID_CACHE_SLOTS - 1)
    }

    #[inline]
    fn lookup_or_insert(&mut self, unit: &[u8]) -> [u8; 32] {
        let unit_len = unit.len();
        let wanted_tag = (unit_len as u8) + 1;
        let idx = Self::slot(unit);
        let slot = &mut self.entries[idx];
        if slot.len_plus_one == wanted_tag && &slot.bytes[..unit_len] == unit {
            return slot.digest;
        }
        let mut buf = [0u8; KEY_ID_DOMAIN.len() + KEY_ID_CACHE_MAX_LEN];
        let total = KEY_ID_DOMAIN.len() + unit_len;
        buf[..KEY_ID_DOMAIN.len()].copy_from_slice(KEY_ID_DOMAIN);
        buf[KEY_ID_DOMAIN.len()..total].copy_from_slice(unit);
        let digest: [u8; 32] = Sha256::digest(&buf[..total]).into();
        slot.len_plus_one = wanted_tag;
        slot.bytes[..unit_len].copy_from_slice(unit);
        slot.digest = digest;
        digest
    }
}

thread_local! {
    static KEY_ID_TLS: std::cell::RefCell<KeyIdCache> = const { std::cell::RefCell::new(KeyIdCache::new()) };
}

impl KeyId {
    /// The digest of `unit`.
    pub fn of(unit: &[u8]) -> Self {
        if unit.len() <= KEY_ID_CACHE_MAX_LEN {
            return Self(KEY_ID_TLS.with(|cache| cache.borrow_mut().lookup_or_insert(unit)));
        }
        let mut digest = Sha256::new();
        digest.update(KEY_ID_DOMAIN);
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

/// The units a protected staged payload carries: never empty, so a publication record of such a payload cannot be constructed
/// without naming at least one unit (SHARD-v2 R53, R37). An erase's purge receipt holds only on payloads whose units
/// intersect the erase's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtectedUnits(BTreeSet<KeyId>);

impl ProtectedUnits {
    /// `units` as protected units, `None` for the empty set.
    pub fn new(units: BTreeSet<KeyId>) -> Option<Self> {
        key_id_step::protected(units).map(Self)
    }

    pub fn units(&self) -> &BTreeSet<KeyId> { &self.0 }

    /// Whether any of these units is in `closed`.
    pub fn intersects(&self, closed: &BTreeSet<KeyId>) -> bool { !self.0.is_disjoint(closed) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "owned")]
    #[test]
    fn attachments_require_a_list_of_binaries() {
        let listed = Value::list(vec![Value::Binary(vec![1])]);
        let malformed = Value::list(vec![Value::Binary(vec![1]), Value::Null]);
        assert_eq!(attached(Some(&listed), KeyId::of), Some(vec![KeyId::of(&[1])]));
        assert_eq!(attached(Some(&malformed), KeyId::of), None);
        assert_eq!(attached(None, KeyId::of), Some(Vec::new()));
    }

    #[test]
    fn protected_units_are_never_empty_and_intersect_only_their_own() {
        assert!(ProtectedUnits::new(BTreeSet::new()).is_none(), "a protected payload without units cannot be constructed");
        let carried = ProtectedUnits::new(BTreeSet::from([KeyId::of(b"a")])).unwrap();
        assert!(carried.intersects(&BTreeSet::from([KeyId::of(b"a"), KeyId::of(b"b")])));
        assert!(!carried.intersects(&BTreeSet::from([KeyId::of(b"b")])));
    }
}
