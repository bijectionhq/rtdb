//! The exact set of unit fingerprints a file holds (SHARD-v2 §5.1 K11).
//!
//! Each data file carries, beside its Bloom filter over the digests of the units its rows are attached to
//! ([`super::SegmentUnits`]), the exact, ordered set of their 64-bit fingerprints, stored as one sealed sidecar object that
//! only a Bloom hit reads. A fingerprint is the first eight bytes, little endian, of a unit's domain-separated digest
//! ([`UnitDigest`]), which is already a uniform hash, so a fingerprint collision only widens the set of files a removal pass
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
use rtdb_blob::{error::Error as StorageError, key::ObjectKey};
use rtdb_budget::memory::MemoryBudget;
use rtdb_seal::layout::FIXED;
use rtdb_store::ObjectRead;
use rtdb_unit_store::{unit_name::UnitName, unit_store::UnitStore};
use rtdb_value::{error::{Anomaly, Result}, object::PhysicalObjectName, unit_digest::UnitDigest};

use super::{Admission, PublishedObject, proto::publication};

const MAGIC: &[u8; 4] = b"RUS1";

/// The kind of the derived-file record that names a file's unit set, which no reader of derived files interprets.
pub const UNIT_SET_KIND: &str = "unit.set";

/// The encoding of that record: the wire form above.
pub const UNIT_SET_ENCODING: &str = "fingerprints-v1";

/// The fingerprint of the unit whose digest is `digest`.
pub fn fingerprint(digest: &[u8; 32]) -> u64 {
    u64::from_le_bytes(*digest.first_chunk::<8>().expect("a unit digest has 32 bytes"))
}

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
    pub fn of_units(units: impl IntoIterator<Item = UnitDigest>) -> Self { Self::of(units.into_iter().map(|unit| fingerprint(&unit.0))) }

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
        let mut bytes = Vec::with_capacity(MAGIC.len() + 2 + self.0.len() * 2);
        bytes.extend_from_slice(MAGIC);
        varint(&mut bytes, self.0.len() as u64);
        let mut previous = None::<u64>;
        for &fingerprint in &self.0 {
            varint(&mut bytes, match previous { None => fingerprint, Some(previous) => fingerprint - previous - 1 });
            previous = Some(fingerprint);
        }
        bytes
    }

    /// The set `bytes` encodes. Refuses [`crate::errors::UNIT_SET`] for a wrong magic, a count the bytes do not carry, a
    /// distance that overflows or any trailing byte: the form is canonical, so one set has one encoding.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes.strip_prefix(MAGIC.as_slice()).ok_or_else(|| corrupt("it does not begin with its magic"))?;
        let count = read_varint(&mut rest)?;
        let mut fingerprints = Vec::with_capacity(usize::try_from(count).unwrap_or(0).min(rest.len()));
        let mut previous = None::<u64>;
        for _ in 0..count {
            let value = read_varint(&mut rest)?;
            let fingerprint = match previous {
                None => value,
                Some(previous) => previous.checked_add(1).and_then(|next| next.checked_add(value)).ok_or_else(|| corrupt("a distance overflows"))?,
            };
            fingerprints.push(fingerprint);
            previous = Some(fingerprint);
        }
        if !rest.is_empty() { return Err(corrupt("bytes follow its last fingerprint")); }
        Ok(Self(fingerprints))
    }
}

/// Writes `set` as a sealed object under `name` and describes it as the derived file naming a trie's unit set, or `None` for an
/// empty set: the Bloom filter beside the file is then exact, and a pass needs no object to read. This is the one writer of the
/// sidecar: a flush or a compaction calls it with the file it writes, and the switch-over scan with a file that predates it.
pub async fn put_unit_set(store: &UnitStore, name: PhysicalObjectName, set: &UnitSet) -> Result<Option<publication::DerivedFile>> {
    if set.is_empty() { return Ok(None); }
    let unit = ObjectKey::new(name.to_string()).and_then(UnitName::new).map_err(|error| corrupt(&error.to_string()))?;
    let stored = store.put_unit(&unit, &FIXED, Bytes::from(set.encode())).await?;
    let object = publication::PhysicalObject {
        sealed: super::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
        name: Some(name.history_name().into()),
        sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length),
        version: None,
    };
    publication::DerivedFile::unit_set(object, set.len() as u64).map(Some)
}

/// The derived publication adding the unit set `units` to the live trie whose data object is `trie`, planned against the catalog
/// at `base`: the sidecar the switch-over scan (SHARD-v2 §6 step 2) writes for a file that predates the sets, from the units it
/// observed in the file's rows. `None` for an empty set, which the file's Bloom filter already answers exactly.
/// The writer that appends it marks it planned ([`super::PublishRecord::planned_under`]) as it does every derived file, and the
/// catalog admits it even over a file an erase has reached, as the set it records holds those rows' units still: a superset.
pub async fn unit_set_sidecar(
    store: &UnitStore, table_oid: u32, base: rtdb_value::coord::Version, trie: rtdb_value::object::ObjectName, name: PhysicalObjectName,
    units: &UnitSet,
) -> Result<Option<super::PublishRecord>> {
    let Some(file) = put_unit_set(store, name, units).await? else { return Ok(None) };
    super::derived_publication(table_oid, base, vec![(trie, vec![file])]).map(Some)
}

/// The set `object` holds, `None` where the object is missing or damaged: a file whose set cannot be read has none, and is a
/// candidate a removal pass rewrites.
pub async fn read_unit_set(store: &UnitStore, object: &PublishedObject, memory: &Arc<MemoryBudget>) -> Result<Option<UnitSet>> {
    let read = object.expected.as_ref().map_or(ObjectRead::Whole, ObjectRead::Sealed);
    let mut admission = Admission::read(memory)?;
    if let Some(size) = object.expected.as_ref().and_then(|expected| expected.length) { admission.charge(size)?; }
    match store.read_object(&object.key, read).await {
        Ok(bytes) => Ok(UnitSet::decode(&bytes).ok()),
        Err(StorageError::MissingObject(_) | StorageError::CorruptUnit { .. } | StorageError::InvalidRange { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn varint(bytes: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        bytes.push((value & 0x7f) as u8 | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

fn read_varint(rest: &mut &[u8]) -> Result<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, tail) = rest.split_first().ok_or_else(|| corrupt("it ends inside a number"))?;
        *rest = tail;
        let bits = u64::from(byte & 0x7f);
        if shift == 63 && bits > 1 { return Err(corrupt("a number exceeds 64 bits")); }
        value |= bits << shift;
        if byte & 0x80 == 0 {
            if bits == 0 && shift > 0 { return Err(corrupt("a number is not minimal")); }
            return Ok(value);
        }
    }
    Err(corrupt("a number exceeds 64 bits"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(seed: u8) -> UnitDigest { UnitDigest::of(&[seed]) }

    #[test]
    fn a_set_is_sorted_deduplicated_and_round_trips() {
        let set = UnitSet::of([9, 3, 3, u64::MAX, 0, 300]);
        assert_eq!(set.iter().collect::<Vec<_>>(), vec![0, 3, 9, 300, u64::MAX]);
        assert_eq!(UnitSet::decode(&set.encode()).unwrap(), set);
        assert_eq!(UnitSet::decode(&UnitSet::default().encode()).unwrap(), UnitSet::default());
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
