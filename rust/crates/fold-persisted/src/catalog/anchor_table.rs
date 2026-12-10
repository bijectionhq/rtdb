//! The anchor table's file (SHARD-v2 §5.1 §2, K11, R56): the rows of a shard's anchor table, `a(U)` by `UnitDigest`, sealed as
//! one object that carries, like every data file K11 removes closed units from, a Bloom filter and the exact set of 64-bit
//! fingerprints of the units it names, keyed by each anchored unit's digest.
//!
//! A root snapshot is bound to its digest and is never rewritten in place, so the anchor rows a retained version holds are not
//! compacted where it holds them. They are compacted the way K11 removes a closed unit from a data file: once a unit's purge
//! receipt landed, the removal pass reads each anchor-table file's Bloom filter against the purged units, reads the exact set
//! only on a hit, and rewrites a true hit ([`AnchorTable::compacted`]) into a NEW file that keeps, of each purged unit, only its
//! tombstone `{digest, closed, plan history}` and drops every older place list, parent link, child list and freeze. The catalog
//! moves to the new file through the derived-publication path, and a retained root reaches the compacted file through the
//! catalog, as it reaches a rewritten data file.
//!
//! The anchor table keeps its other exemptions here: no `EraseMask` applies to it (a rewrite maps a purged unit's row to its
//! tombstone, it never removes the row), and a tombstone is never purged (a rewrite over a tombstone writes the same tombstone,
//! so a file of tombstones alone is never a hit again).
//!
//! Wire form, `rtdb.anchor-table.v1`: the four bytes `RAT1`, the row count as a LEB128 varint, then each row in ascending digest
//! order: the 32-byte digest, a flag byte (bit 0 closed, bit 1 compacted, bit 2 parent, bit 3 erasing; no other bit), the
//! closing version as a varint where closed, the places as a varint count then each as `0` (home) or `1` and its four-byte
//! prefix in ascending order, the parent's 32 bytes where present, the children as a varint count then 32 bytes each in
//! ascending order, the freeze's 32-byte plan and its time as eight big-endian bytes where erasing, and the plans as a varint
//! count then 32 bytes each in their order. The form is canonical: one table has one encoding.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_seal::layout::FIXED;
use rtdb_store::ObjectRead;
use rtdb_unit_store::{unit_name::UnitName, unit_store::UnitStore};
use rtdb_value::{error::{Anomaly, Result}, id::Place, object::PhysicalObjectName, unit_digest::UnitDigest};

use super::{Admission, PublishedObject, SegmentUnits, UnitSet, proto::publication, unit_filter::may_contain_units};
use crate::history::{Erasing, UnitAnchor};

const MAGIC: &[u8; 4] = b"RAT1";

/// The kind of the derived-file record that names a shard's anchor-table file.
pub const ANCHOR_TABLE_KIND: &str = "anchor.table";

/// The encoding of that record: the wire form above.
pub const ANCHOR_TABLE_ENCODING: &str = "anchor-rows-v1";

const CLOSED: u8 = 1;
const COMPACTED: u8 = 2;
const PARENT: u8 = 4;
const ERASING: u8 = 8;

fn malformed(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::ANCHOR_TABLE, format!("An anchor-table file is malformed: {message}"))
}

/// The rows of one shard's anchor table, by the digest of the unit each anchors.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AnchorTable(BTreeMap<[u8; 32], UnitAnchor>);

impl AnchorTable {
    /// The table of `rows`. Refuses [`crate::errors::ANCHOR_TABLE`] a compacted row that is not the tombstone of a closed unit.
    pub fn new(rows: BTreeMap<[u8; 32], UnitAnchor>) -> Result<Self> {
        if rows.values().any(|row| row.compacted && !is_tombstone(row)) {
            return Err(malformed("a compacted row is not the tombstone of a closed unit"));
        }
        Ok(Self(rows))
    }

    pub fn rows(&self) -> &BTreeMap<[u8; 32], UnitAnchor> { &self.0 }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// The exact set of the file, keyed by each anchored unit's digest: what a Bloom hit is checked against.
    pub fn units(&self) -> UnitSet { UnitSet::of_units(self.0.keys().map(|unit| UnitDigest(*unit))) }

    /// The units whose rows a K11 rewrite would still change: those of `purged` the table holds by a row that is not yet the
    /// tombstone. A tombstone is never purged, so a table of tombstones is no hit.
    pub fn compactable<'a>(&'a self, purged: &'a BTreeMap<[u8; 32], UnitAnchor>) -> impl Iterator<Item = &'a [u8; 32]> + 'a {
        purged.iter().filter(|(unit, tombstone)| self.0.get(*unit).is_some_and(|row| row != *tombstone)).map(|(unit, _)| unit)
    }

    /// This table as K11's rewrite leaves it once the units `tombstones` names were purged (SHARD-v2 §5.1 §2): each such row,
    /// open, frozen, closed or already compacted, becomes its tombstone `{digest, closed, plan history}`, so no place list,
    /// parent, child or freeze of a purged unit remains; every other row stays as it is. `None` where no row changes: the file
    /// is no true hit and is not rewritten. A rewrite folded twice changes nothing.
    pub fn compacted(&self, tombstones: &BTreeMap<[u8; 32], UnitAnchor>) -> Option<Self> {
        if self.compactable(tombstones).next().is_none() {
            return None;
        }
        let mut next = self.0.clone();
        for (unit, tombstone) in tombstones {
            if let Some(row) = next.get_mut(unit) {
                *row = tombstone.clone();
            }
        }
        Some(Self(next))
    }

    /// The wire form.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(MAGIC.len() + 2 + self.0.len() * 48);
        bytes.extend_from_slice(MAGIC);
        varint(&mut bytes, self.0.len() as u64);
        for (unit, row) in &self.0 {
            bytes.extend_from_slice(unit);
            let flags = (if row.closed.is_some() { CLOSED } else { 0 }) | (if row.compacted { COMPACTED } else { 0 })
                | (if row.parent.is_some() { PARENT } else { 0 }) | (if row.erasing.is_some() { ERASING } else { 0 });
            bytes.push(flags);
            if let Some(closed) = row.closed {
                varint(&mut bytes, closed);
            }
            varint(&mut bytes, row.places.len() as u64);
            for place in &row.places {
                match place {
                    Place::Home => bytes.push(0),
                    Place::At(prefix) => {
                        bytes.push(1);
                        bytes.extend_from_slice(prefix);
                    }
                }
            }
            if let Some(parent) = row.parent {
                bytes.extend_from_slice(&parent);
            }
            varint(&mut bytes, row.children.len() as u64);
            for child in &row.children {
                bytes.extend_from_slice(child);
            }
            if let Some(erasing) = row.erasing {
                bytes.extend_from_slice(&erasing.plan);
                bytes.extend_from_slice(&erasing.since_micros.to_be_bytes());
            }
            varint(&mut bytes, row.plans.len() as u64);
            for plan in &row.plans {
                bytes.extend_from_slice(plan);
            }
        }
        bytes
    }

    /// The table `bytes` encodes. Refuses [`crate::errors::ANCHOR_TABLE`] a wrong magic, rows out of digest order, an unknown
    /// flag, places or children out of order, a count the bytes do not carry, a compacted row that is no tombstone, or any
    /// trailing byte.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes.strip_prefix(MAGIC.as_slice()).ok_or_else(|| malformed("it does not begin with its magic"))?;
        let count = read_varint(&mut rest)?;
        let mut rows = BTreeMap::new();
        let mut previous: Option<[u8; 32]> = None;
        for _ in 0..count {
            let unit = take32(&mut rest)?;
            if previous.is_some_and(|previous| previous >= unit) {
                return Err(malformed("its rows are not in ascending digest order"));
            }
            previous = Some(unit);
            let flags = take(&mut rest, 1)?[0];
            if flags & !(CLOSED | COMPACTED | PARENT | ERASING) != 0 {
                return Err(malformed("a row carries an unknown flag"));
            }
            let closed = if flags & CLOSED != 0 { Some(read_varint(&mut rest)?) } else { None };
            let mut places = BTreeSet::new();
            let mut last_place: Option<Place> = None;
            for _ in 0..read_varint(&mut rest)? {
                let place = match take(&mut rest, 1)?[0] {
                    0 => Place::Home,
                    1 => Place::At(take(&mut rest, 4)?.try_into().expect("four bytes")),
                    _ => return Err(malformed("a place is neither home nor a prefix")),
                };
                if last_place.is_some_and(|last| last >= place) {
                    return Err(malformed("its places are not in ascending order"));
                }
                last_place = Some(place);
                places.insert(place);
            }
            let parent = if flags & PARENT != 0 { Some(take32(&mut rest)?) } else { None };
            let mut children = BTreeSet::new();
            for _ in 0..read_varint(&mut rest)? {
                let child = take32(&mut rest)?;
                if children.last().is_some_and(|last| *last >= child) {
                    return Err(malformed("its children are not in ascending order"));
                }
                children.insert(child);
            }
            let erasing = if flags & ERASING != 0 {
                let plan = take32(&mut rest)?;
                let since_micros = i64::from_be_bytes(take(&mut rest, 8)?.try_into().expect("eight bytes"));
                Some(Erasing { plan, since_micros })
            } else {
                None
            };
            let mut plans = Vec::new();
            for _ in 0..read_varint(&mut rest)? {
                plans.push(take32(&mut rest)?);
            }
            rows.insert(unit, UnitAnchor { places, parent, children, erasing, closed, plans, compacted: flags & COMPACTED != 0 });
        }
        if !rest.is_empty() {
            return Err(malformed("bytes follow its last row"));
        }
        Self::new(rows)
    }
}

/// Whether `row` is the tombstone of a closed unit: closed, compacted, and naming no place, parent, child or freeze.
fn is_tombstone(row: &UnitAnchor) -> bool {
    row.closed.is_some() && row.compacted && row.places.is_empty() && row.parent.is_none() && row.children.is_empty() && row.erasing.is_none()
}

/// One anchor-table file as a catalog names it: its sealed object, the Bloom filter over its anchored digests, and the derived
/// file of its exact set, `None` for a table that anchors no unit.
#[derive(Clone, Debug, PartialEq)]
pub struct AnchorTableFile {
    pub object: publication::PhysicalObject,
    pub unit_filter: Vec<u8>,
    pub unit_set: Option<publication::DerivedFile>,
}

impl AnchorTableFile {
    /// False only where the file's Bloom filter rules out every unit of `units`.
    pub fn may_hold(&self, units: impl IntoIterator<Item = UnitDigest>) -> Result<bool> { may_contain_units(Some(&self.unit_filter), units) }
}

/// Writes `table` as a sealed object under `name`, its exact set under `set_name`, and describes the file with its Bloom filter
/// (SHARD-v2 §5.1 §2, K11): the one writer of an anchor-table file, which a root's write and K11's rewrite both call.
pub async fn put_anchor_table(
    store: &UnitStore, name: PhysicalObjectName, set_name: PhysicalObjectName, table: &AnchorTable, memory: &Arc<MemoryBudget>,
) -> Result<AnchorTableFile> {
    let mut units = SegmentUnits::default();
    for unit in table.rows().keys() {
        units.observe_unit(UnitDigest(*unit), memory)?;
    }
    let evidence = units.finish()?;
    let object = put_object(store, name, table.encode()).await?;
    let unit_set = super::put_unit_set(store, set_name, &evidence.set).await?;
    Ok(AnchorTableFile { object, unit_filter: evidence.filter, unit_set })
}

/// The table `file` holds, read whole and charged to `memory` while it is held.
pub async fn read_anchor_table(store: &UnitStore, file: &AnchorTableFile, memory: &Arc<MemoryBudget>) -> Result<AnchorTable> {
    let object = PublishedObject::of(&Some(file.object.clone()), "anchor table")?;
    let read = object.expected.as_ref().map_or(ObjectRead::Whole, ObjectRead::Sealed);
    let mut admission = Admission::read(memory)?;
    if let Some(size) = object.expected.as_ref().and_then(|expected| expected.length) { admission.charge(size)?; }
    let bytes = store.read_object(&object.key, read).await?;
    AnchorTable::decode(&bytes)
}

/// K11's rewrite of one anchor-table file once the units `tombstones` names were purged (SHARD-v2 §5.1 §2): the Bloom filter
/// first, the exact set only on a hit, and the table only where the set confirms one (a file whose set cannot be read is a
/// candidate). A true hit is written as a NEW file under `name` and `set_name` that keeps only each purged unit's tombstone;
/// `None` where the file holds no row the rewrite would change. The caller publishes the new file through the derived-publication
/// path, by which the catalog, and every retained root that reaches the table through it, moves off the old one.
pub async fn rewrite_anchor_table(
    store: &UnitStore, file: &AnchorTableFile, tombstones: &BTreeMap<[u8; 32], UnitAnchor>, name: PhysicalObjectName,
    set_name: PhysicalObjectName, memory: &Arc<MemoryBudget>,
) -> Result<Option<AnchorTableFile>> {
    if tombstones.is_empty() || !file.may_hold(tombstones.keys().map(|unit| UnitDigest(*unit)))? {
        return Ok(None);
    }
    if let Some(set) = &file.unit_set {
        let object = PublishedObject::of(&set.object, "anchor unit set")?;
        if let Some(set) = super::read_unit_set(store, &object, memory).await?
            && !set.holds_any(tombstones.keys().map(super::unit_fingerprint))
        {
            return Ok(None);
        }
    }
    let table = read_anchor_table(store, file, memory).await?;
    let Some(rewritten) = table.compacted(tombstones) else { return Ok(None) };
    put_anchor_table(store, name, set_name, &rewritten, memory).await.map(Some)
}

async fn put_object(store: &UnitStore, name: PhysicalObjectName, bytes: Vec<u8>) -> Result<publication::PhysicalObject> {
    let unit = ObjectKey::new(name.to_string()).and_then(UnitName::new).map_err(|error| malformed(&error.to_string()))?;
    let stored = store.put_unit(&unit, &FIXED, Bytes::from(bytes)).await?;
    Ok(publication::PhysicalObject {
        sealed: super::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
        name: Some(name.history_name().into()),
        sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length),
        version: None,
    })
}

fn take<'a>(rest: &mut &'a [u8], count: usize) -> Result<&'a [u8]> {
    if rest.len() < count { return Err(malformed("it ends inside a row")); }
    let (head, tail) = rest.split_at(count);
    *rest = tail;
    Ok(head)
}

fn take32(rest: &mut &[u8]) -> Result<[u8; 32]> { Ok(take(rest, 32)?.try_into().expect("thirty-two bytes")) }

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
        let (&byte, tail) = rest.split_first().ok_or_else(|| malformed("it ends inside a number"))?;
        *rest = tail;
        let bits = u64::from(byte & 0x7f);
        if shift == 63 && bits > 1 { return Err(malformed("a number exceeds 64 bits")); }
        value |= bits << shift;
        if byte & 0x80 == 0 {
            if bits == 0 && shift > 0 { return Err(malformed("a number is not minimal")); }
            return Ok(value);
        }
    }
    Err(malformed("a number exceeds 64 bits"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::{AnchorChange, UnitScopes};

    fn unit(byte: u8) -> [u8; 32] { [byte; 32] }

    fn place(byte: u8) -> Place { Place::At([byte, 0, 0, 0]) }

    /// A table whose unit 1 is registered at two places with a child, then frozen, closed and (in the live row) compacted, and
    /// whose unit 2 stays open: the retained version, the live tombstones, and the open row.
    fn versions() -> (AnchorTable, BTreeMap<[u8; 32], UnitAnchor>) {
        let open = UnitScopes::default()
            .fold_anchor(&unit(1), &AnchorChange::Register { place: place(7) }).unwrap()
            .fold_anchor(&unit(1), &AnchorChange::Register { place: Place::Home }).unwrap()
            .fold_anchor(&unit(1), &AnchorChange::Child { child: unit(3), present: true }).unwrap()
            .fold_anchor(&unit(2), &AnchorChange::Register { place: place(8) }).unwrap();
        let live = open.fold_anchor(&unit(1), &AnchorChange::Erasing { plan: [9; 32], since_micros: 1 }).unwrap()
            .fold_anchor(&unit(1), &AnchorChange::Close { plan: [9; 32], at: 4 }).unwrap()
            .fold_anchor(&unit(1), &AnchorChange::Compact).unwrap();
        (AnchorTable::new(open.anchors().clone()).unwrap(), live.tombstones())
    }

    #[test]
    fn an_anchor_table_round_trips_canonically() {
        let (retained, tombstones) = versions();
        assert_eq!(AnchorTable::decode(&retained.encode()).unwrap(), retained);
        let frozen = AnchorTable::new(BTreeMap::from([(unit(5), UnitAnchor {
            parent: Some(unit(6)), erasing: Some(Erasing { plan: [2; 32], since_micros: -3 }), plans: vec![[2; 32]], ..UnitAnchor::default()
        })])).unwrap();
        assert_eq!(AnchorTable::decode(&frozen.encode()).unwrap(), frozen);
        let compacted = retained.compacted(&tombstones).unwrap();
        assert_eq!(AnchorTable::decode(&compacted.encode()).unwrap(), compacted);
        assert_eq!(AnchorTable::decode(&AnchorTable::default().encode()).unwrap(), AnchorTable::default());
    }

    #[test]
    fn a_malformed_anchor_table_is_refused() {
        let (retained, _) = versions();
        let good = retained.encode();
        assert_eq!(AnchorTable::decode(b"RAT").unwrap_err().code, crate::errors::ANCHOR_TABLE);
        assert!(AnchorTable::decode(&[b"XXXX".as_slice(), &good[4..]].concat()).is_err(), "a wrong magic");
        assert!(AnchorTable::decode(&good[..good.len() - 1]).is_err(), "a row the bytes do not carry");
        assert!(AnchorTable::decode(&[good.as_slice(), &[0]].concat()).is_err(), "a trailing byte");
        let flagged = [MAGIC.as_slice(), &[1], &[0; 32], &[0x10], &[0, 0, 0]].concat();
        assert!(AnchorTable::decode(&flagged).is_err(), "an unknown flag");
        let false_tombstone = [MAGIC.as_slice(), &[1], &[0; 32], &[COMPACTED], &[0, 0, 0]].concat();
        assert!(AnchorTable::decode(&false_tombstone).is_err(), "a compacted row of an open unit");
    }

    /// SHARD-v2 §5.1 §2, K11: the rewrite of a retained version keeps only the purged unit's tombstone `{digest, closed, plan
    /// history}`, drops its places and child, leaves the open row as it was, and is no hit a second time: the tombstone is never
    /// purged, and no `EraseMask` removes the row.
    #[test]
    fn k11_rewrites_a_retained_anchor_to_its_tombstone_and_keeps_no_place_list() {
        let (retained, tombstones) = versions();
        assert_eq!(retained.compactable(&tombstones).copied().collect::<Vec<_>>(), vec![unit(1)]);
        let compacted = retained.compacted(&tombstones).expect("the retained version holds the purged unit's places");
        let row = &compacted.rows()[&unit(1)];
        assert!(row.places.is_empty() && row.children.is_empty() && row.parent.is_none() && row.erasing.is_none(), "{row:?}");
        assert_eq!((row.closed, row.plans.clone(), row.compacted), (Some(4), vec![[9; 32]], true));
        assert_eq!(compacted.rows()[&unit(2)], retained.rows()[&unit(2)], "an open unit's row stays");
        assert!(compacted.rows().contains_key(&unit(1)), "the tombstone is kept, never purged");
        assert_eq!(compacted.compacted(&tombstones), None, "a table of tombstones is no hit again");
        assert_eq!(retained.compacted(&BTreeMap::new()), None);
        let others = BTreeMap::from([(unit(4), tombstones[&unit(1)].clone())]);
        assert_eq!(retained.compacted(&others), None, "a unit the table does not anchor is no hit");
    }

    /// The set is keyed by each anchored unit's digest: a purged unit the table anchors is in it, any other is not.
    #[test]
    fn the_unit_set_of_an_anchor_table_is_keyed_by_the_anchored_digests() {
        let (retained, _) = versions();
        let set = retained.units();
        assert!(set.holds_any([super::super::unit_fingerprint(&unit(1))]));
        assert!(set.holds_any([super::super::unit_fingerprint(&unit(2))]));
        assert!(!set.holds_any([super::super::unit_fingerprint(&unit(3))]), "a child is anchored at its own digest, not here");
    }
}
