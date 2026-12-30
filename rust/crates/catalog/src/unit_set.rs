//! The exact set of unit fingerprints a file holds (SHARD-v2 §5.1 K11).
//!
//! Each data file carries, beside its Bloom filter over the digests of the units its rows are attached to
//! ([`super::SegmentUnits`]), the exact, ordered set of their 64-bit fingerprints, stored as one sealed sidecar object that
//! only a Bloom hit reads. A fingerprint is the first eight bytes, little endian, of a unit's domain-separated digest
//! ([`rtdb_storage_encoding::key_id::KeyId`]), which is already a uniform hash, so a fingerprint collision only widens the set of files a removal pass
//! rewrites: the set is an exact superset of the units the file holds, never a subset.
//!
//! A derived file (an index section, a witness file) is built over the base rows of its trie and carries the set of its
//! trie's data file, the units of every entry's base row. Aggregate state (statistics, partials) holds contributions
//! rather than row content and carries no set.
//!
//! Wire form, `rtdb.unit-set.v1`: the four bytes `RUS1`, the count as a LEB128 varint, then the first fingerprint as a LEB128
//! varint and each next as the LEB128 varint of its distance above the one before, minus one.

use std::sync::Arc;

use bytes::Bytes;
use rtdb_unit_contract::{error::Error as StorageError, key::ObjectKey};
use rtdb_budget::memory::MemoryBudget;
use rtdb_storage_encoding::page_layout::FIXED;
use rtdb_store::ObjectRead;
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::object::PhysicalObjectName;
use {rtdb_value::{canonical::is_encoding, error::{Anomaly, Result}}, rtdb_storage_encoding::stated::Stated, rtdb_scalar::varint};
#[cfg(any(test, feature = "test-support"))]
use rtdb_storage_encoding::key_id::KeyId;

use super::{Admission, PublishedObject, proto::publication};

#[path = "unit_set_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_set_step;

pub use unit_set_step::fingerprint;
use unit_set_step::{ascends, distance, expected_bytes, fingerprint_at, is_committed, needs_sidecar};

const MAGIC: &[u8; 4] = b"RUS1";

fn corrupt(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::UNIT_SET, format!("A unit set is malformed: {message}"))
}

/// The exact, ordered, duplicate-free set of unit fingerprints one file holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UnitSet(Vec<u64>);

impl UnitSet {
    /// The set of `fingerprints`, sorted and deduplicated.
    pub fn of(fingerprints: impl IntoIterator<Item = u64>) -> Self {
        let mut fingerprints: Vec<u64> = fingerprints.into_iter().collect();
        fingerprints.sort_unstable();
        fingerprints.dedup();
        Self(fingerprints)
    }

    /// The set of the units whose digests are `units`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn of_units(units: impl IntoIterator<Item = KeyId>) -> Self { Self::of(units.into_iter().map(|unit| fingerprint(&unit.0))) }

    pub fn len(&self) -> usize { self.0.len() }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// The fingerprints, ascending.
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ { self.0.iter().copied() }

    pub fn contains(&self, fingerprint: u64) -> bool { self.0.binary_search(&fingerprint).is_ok() }

    /// Whether the file truly holds any of the units whose fingerprints are `closed`: the exact answer a Bloom hit is checked
    /// against.
    pub fn holds_any(&self, closed: impl IntoIterator<Item = u64>) -> bool { closed.into_iter().any(|unit| self.contains(unit)) }

    /// The wire form.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(expected_bytes(self.0.len()));
        bytes.extend_from_slice(MAGIC);
        varint::append(&mut bytes, self.0.len() as u64);
        let mut previous = None::<u64>;
        for &fingerprint in &self.0 {
            debug_assert!(ascends(previous, fingerprint), "a unit set is ascending");
            varint::append(&mut bytes, distance(previous, fingerprint));
            previous = Some(fingerprint);
        }
        bytes
    }

    /// The set `bytes` encodes. Refuses [`crate::errors::UNIT_SET`] for a wrong magic, a count the bytes do not carry, a
    /// distance that overflows, or bytes that are not exactly the encoding of the set they decode to (a trailing byte, for
    /// one): one set has one encoding ([`is_encoding`]).
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes.strip_prefix(MAGIC.as_slice()).ok_or_else(|| corrupt("it does not begin with its magic"))?;
        let count = varint::read(&mut rest, corrupt)?;
        let count = Stated::new(count).items(rest.len(), 1).map_err(|_| corrupt("its count exceeds its bytes"))?;
        let mut fingerprints = Vec::with_capacity(count);
        let mut previous = None::<u64>;
        for _ in 0..count {
            let above = varint::read(&mut rest, corrupt)?;
            let fingerprint = fingerprint_at(previous, above).ok_or_else(|| corrupt("a distance overflows"))?;
            fingerprints.push(fingerprint);
            previous = Some(fingerprint);
        }
        let set = Self(fingerprints);
        if !is_encoding(bytes, &set.encode()) { return Err(corrupt("it is not the encoding of the set it decodes to")); }
        Ok(set)
    }
}

/// Writes `set` as a sealed object under `name` and returns its physical object, or `None` for an
/// empty set: the Bloom filter beside the file is then exact, and a pass needs no object to read. This is the one writer of the
/// sidecar: a flush or a compaction calls it with the file it writes.
pub async fn put_unit_set(store: &UnitStore, name: PhysicalObjectName, set: &UnitSet) -> Result<Option<publication::PhysicalObject>> {
    if !needs_sidecar(set.len()) { return Ok(None); }
    let unit = ObjectKey::new(name.to_string()).and_then(UnitName::new).map_err(|error| corrupt(&error.to_string()))?;
    let stored = store.put_unit(&unit, &FIXED, Bytes::from(set.encode())).await?;
    let object = publication::PhysicalObject {
        sealed: super::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
        name: Some(name.history_name().into()),
        sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length),
        version: None,
    };
    Ok(Some(object))
}

/// A file's exact unit-set object and the number of fingerprints its descriptor commits to.
#[derive(Clone, Debug, PartialEq)]
pub struct PublishedUnitSet {
    pub(crate) object: PublishedObject,
    pub(crate) count: u64,
}

/// The set that `bytes` encode, `None` where they encode none or one of another size than the descriptor commits to.
fn committed_set(bytes: &[u8], count: u64) -> Option<UnitSet> {
    UnitSet::decode(bytes).ok().filter(|decoded| is_committed(decoded.len(), count))
}

/// The set `object` holds, `None` where the object is missing or damaged: a file whose set cannot be read has none, and is a
/// candidate a removal pass rewrites.
pub async fn read_unit_set(store: &UnitStore, set: &PublishedUnitSet, memory: &Arc<MemoryBudget>) -> Result<Option<UnitSet>> {
    let object = &set.object;
    let read = object.expected.as_ref().map_or(ObjectRead::Whole, ObjectRead::Sealed);
    let mut admission = Admission::read(memory)?;
    if let Some(size) = object.expected.as_ref().and_then(|expected| expected.length) { admission.charge(size)?; }
    match store.read_object(&object.key, read).await {
        Ok(bytes) => Ok(committed_set(&bytes, set.count)),
        Err(StorageError::MissingObject(_) | StorageError::CorruptUnit { .. } | StorageError::InvalidRange { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(seed: u8) -> KeyId { KeyId::of(&[seed]) }

    #[test]
    fn a_set_is_sorted_deduplicated_and_round_trips() {
        let set = UnitSet::of([9, 3, 3, u64::MAX, 0, 300]);
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![0, 3, 9, 300, u64::MAX]);
        assert_eq!(UnitSet::decode(&set.encode()).unwrap(), set);
        assert_eq!(UnitSet::decode(&UnitSet::default().encode()).unwrap(), UnitSet::default());
    }

    #[test]
    fn only_a_nonempty_set_needs_a_sidecar() {
        assert!(!needs_sidecar(UnitSet::default().len()));
        assert!(needs_sidecar(UnitSet::of([0, 0]).len()));
    }

    #[test]
    fn a_fingerprint_is_the_first_eight_digest_bytes_and_membership_is_exact() {
        let units = [digest(1), digest(2), digest(3)];
        let set = UnitSet::of_units(units);
        assert_eq!(fingerprint(&units[0].0), u64::from_le_bytes(units[0].0[..8].try_into().unwrap()));
        assert!(set.holds_any([fingerprint(&units[1].0)]));
        assert!(!set.holds_any([fingerprint(&digest(4).0)]), "a unit the file does not hold is no hit");
        assert!(!set.holds_any([]));
    }

    #[test]
    fn a_malformed_set_is_refused() {
        let good = UnitSet::of([1, 2, 3]).encode();
        assert_eq!(UnitSet::decode(b"RUS").unwrap_err().code, crate::errors::UNIT_SET);
        assert_eq!(UnitSet::decode(&[b"XXXX".as_slice(), &good[4..]].concat()).unwrap_err().code, crate::errors::UNIT_SET);
        assert!(UnitSet::decode(&good[..good.len() - 1]).is_err(), "a count the bytes do not carry");
        assert!(UnitSet::decode(&[good.as_slice(), &[0]].concat()).is_err(), "a trailing byte");
        assert!(UnitSet::decode(&[MAGIC.as_slice(), &[1, 0x80, 0x00]].concat()).is_err(), "a number that is not minimal");
        let overflow = [MAGIC.as_slice(), &[2], &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01], &[0]].concat();
        assert!(UnitSet::decode(&overflow).is_err(), "a distance past u64::MAX");
    }

    #[test]
    fn the_wire_form_is_delta_encoded() {
        assert_eq!(UnitSet::of([5, 6, 8]).encode(), [b"RUS1".as_slice(), &[3, 5, 0, 1]].concat());
    }
}
