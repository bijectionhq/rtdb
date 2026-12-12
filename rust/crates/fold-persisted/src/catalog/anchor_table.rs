//! The anchor table's page (SHARD-v2 §5.1 §2, R56): the rows of a shard's anchor table, `a(U)` by `UnitDigest`, sealed as one
//! catalog page that the catalog's top page names, as it names its schema and stats pages. The rows live in memory as the
//! head's [`crate::history::UnitScopes`]; a root writes them here, never into its placement snapshot, and an install reads
//! them back into the head it restores.
//!
//! A root names a new page only when the head's rows changed since the page its catalog names, so every root names the
//! table as it stood at its cut, and a table that anchors no unit names none: a database never placed writes no page. Each
//! page is named by the counter and digested by its bytes like every other catalog page, so every replica that folds the same
//! heads names the same page, and the page is collected with the roots that reach it.
//!
//! The post-purge compaction (§2) reduces a purged unit's live row to its tombstone `{digest, closed, plan history}`; the
//! owner's next root then writes a page that holds only the tombstone, and the pages older roots name retire with them, as
//! a rewritten data file's predecessor does. [`AnchorTable::compactable`] is how an owner tells that the root it last wrote
//! still holds a purged unit's older row. The anchor table keeps its exemptions: no `EraseMask` applies to it (a purged
//! unit's row becomes its tombstone, it is never removed), and a tombstone is never purged.
//!
//! Wire form, `rtdb.anchor-table.v1`: the four bytes `RAT1`, a varint row count and rows in key order.
//! Each R97 row records its digest, flags and eight-byte big-endian cell before its state.
//! Parent and child links also carry each digest and cell.
//! Counts and closed versions are LEB128 varints.


use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::{error::{Anomaly, Result}, id::Place, unit_digest::{UnitAnchorKey, UnitDigest}};

use crate::history::{Erasing, UnitAnchor};
use rtdb_format::log_record::shard::FreezeAttempt;
use rtdb_format::log_record::shard::ShardId;

const MAGIC: &[u8; 4] = b"RAT1";

const CLOSED: u8 = 1;
const COMPACTED: u8 = 2;
const PARENT: u8 = 4;
const ERASING: u8 = 8;
const R97: u8 = 16;
const FREEZE_ATTEMPT: u8 = 32;

fn malformed(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::ANCHOR_TABLE, format!("An anchor-table page is malformed: {message}"))
}

/// The rows of one shard's anchor table, by the bound cell and digest of each unit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AnchorTable(BTreeMap<UnitAnchorKey, UnitAnchor>);

impl AnchorTable {
    /// The table of `rows`. Refuses [`crate::errors::ANCHOR_TABLE`] a compacted row that is not the tombstone of a closed unit.
    pub fn new(rows: BTreeMap<UnitAnchorKey, UnitAnchor>) -> Result<Self> {
        if rows.values().any(|row| row.compacted && !is_tombstone(row)) {
            return Err(malformed("a compacted row is not the tombstone of a closed unit"));
        }
        Ok(Self(rows))
    }

    pub fn rows(&self) -> &BTreeMap<UnitAnchorKey, UnitAnchor> { &self.0 }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// The anchor rows that follow the Home image into a fork or a loss successor.
    pub(crate) fn for_birth(&self) -> Self {
        Self(self.0.iter().filter(|(unit, _)| unit.cell().is_home()).map(|(&unit, row)| (unit, row.clone())).collect())
    }

    /// The units of `purged`, each by its tombstone, whose rows this table still holds other than as the tombstone: an older row
    /// that a root naming this table keeps until the owner's next root writes the tombstone (§2). A tombstone is never purged,
    /// so a table of tombstones holds none.
    pub fn compactable<'a>(&'a self, purged: &'a BTreeMap<UnitAnchorKey, UnitAnchor>) -> impl Iterator<Item = &'a UnitAnchorKey> + 'a {
        purged.iter().filter(|(unit, tombstone)| self.0.get(*unit).is_some_and(|row| row != *tombstone)).map(|(unit, _)| unit)
    }

    /// The wire form.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(MAGIC.len() + 2 + self.0.len() * 48);
        bytes.extend_from_slice(MAGIC);
        varint(&mut bytes, self.0.len() as u64);
        for (unit, row) in &self.0 {
            bytes.extend_from_slice(&unit.digest().0);
            let flags = R97 | (if row.closed.is_some() { CLOSED } else { 0 }) | (if row.compacted { COMPACTED } else { 0 })
                | (if row.parent.is_some() { PARENT } else { 0 }) | (if row.erasing.is_some() { ERASING } else { 0 })
                | (if row.erasing.is_some_and(|freeze| freeze.attempt.is_some()) { FREEZE_ATTEMPT } else { 0 });
            bytes.push(flags);
            bytes.extend_from_slice(&unit.cell_number().to_be_bytes());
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
                write_key(&mut bytes, parent);
            }
            varint(&mut bytes, row.children.len() as u64);
            for child in &row.children {
                write_key(&mut bytes, *child);
            }
            if let Some(erasing) = row.erasing {
                bytes.extend_from_slice(&erasing.plan);
                bytes.extend_from_slice(&erasing.since_micros.to_be_bytes());
                if let Some(attempt) = erasing.attempt {
                    bytes.extend_from_slice(&attempt.coordinator.0.to_be_bytes());
                    bytes.extend_from_slice(&attempt.epoch.to_be_bytes());
                    bytes.extend_from_slice(&attempt.h.to_be_bytes());
                }
            }
            varint(&mut bytes, row.plans.len() as u64);
            for plan in &row.plans {
                bytes.extend_from_slice(plan);
            }
        }
        bytes
    }

    /// The table `bytes` encodes. Refuses [`crate::errors::ANCHOR_TABLE`] a wrong magic, rows out of anchor order, an unknown
    /// flag, places or children out of order, a count the bytes do not carry, a compacted row that is no tombstone, or any
    /// trailing byte.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let mut rest = bytes.strip_prefix(MAGIC.as_slice()).ok_or_else(|| malformed("it does not begin with its magic"))?;
        let count = read_varint(&mut rest)?;
        let mut rows = BTreeMap::new();
        let mut previous = None;
        for _ in 0..count {
            let digest = UnitDigest(take32(&mut rest)?);
            let flags = take(&mut rest, 1)?[0];
            if flags & !(CLOSED | COMPACTED | PARENT | ERASING | R97 | FREEZE_ATTEMPT) != 0 {
                return Err(malformed("a row carries an unknown flag"));
            }
            if flags & FREEZE_ATTEMPT != 0 && flags & ERASING == 0 {
                return Err(malformed("an attempt requires a freeze"));
            }
            if flags & R97 == 0 {
                return Err(malformed("a row has no durable R97 anchor cell"));
            }
            let unit = UnitAnchorKey::from_parts(read_cell(&mut rest)?, digest);
            if previous.is_some_and(|previous| previous >= unit) {
                return Err(malformed("its rows are not in ascending anchor order"));
            }
            previous = Some(unit);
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
            let parent = if flags & PARENT != 0 { Some(read_key(&mut rest)?) } else { None };
            let mut children = BTreeSet::new();
            for _ in 0..read_varint(&mut rest)? {
                let child = read_key(&mut rest)?;
                if children.last().is_some_and(|last| *last >= child) {
                    return Err(malformed("its children are not in ascending order"));
                }
                children.insert(child);
            }
            let erasing = if flags & ERASING != 0 {
                let plan = take32(&mut rest)?;
                let since_micros = i64::from_be_bytes(take(&mut rest, 8)?.try_into().expect("eight bytes"));
                let attempt = if flags & FREEZE_ATTEMPT != 0 {
                    let coordinator = ShardId(u32::from_be_bytes(take(&mut rest, 4)?.try_into().expect("four bytes")));
                    Some(FreezeAttempt { coordinator, epoch: read_cell(&mut rest)?, h: read_cell(&mut rest)? })
                } else {
                    None
                };
                Some(Erasing { plan, since_micros, attempt })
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

fn take<'a>(rest: &mut &'a [u8], count: usize) -> Result<&'a [u8]> {
    if rest.len() < count { return Err(malformed("it ends inside a row")); }
    let (head, tail) = rest.split_at(count);
    *rest = tail;
    Ok(head)
}

fn take32(rest: &mut &[u8]) -> Result<[u8; 32]> { Ok(take(rest, 32)?.try_into().expect("thirty-two bytes")) }

fn write_key(bytes: &mut Vec<u8>, unit: UnitAnchorKey) {
    bytes.extend_from_slice(&unit.digest().0);
    bytes.extend_from_slice(&unit.cell_number().to_be_bytes());
}

fn read_cell(rest: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(take(rest, 8)?.try_into().expect("eight bytes")))
}

fn read_key(rest: &mut &[u8]) -> Result<UnitAnchorKey> {
    let digest = UnitDigest(take32(rest)?);
    Ok(UnitAnchorKey::from_parts(read_cell(rest)?, digest))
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

    fn unit(byte: u8) -> UnitAnchorKey { UnitAnchorKey::of(&[byte; 8]).unwrap() }

    fn place(byte: u8) -> Place { Place::At([byte, 0, 0, 0]) }

    /// A table whose unit 1 is registered at two places with a child, then frozen, closed and (in the live row) compacted, and
    /// whose unit 2 stays open: the table an older root names, and the live rows the owner's next root writes.
    fn versions() -> (AnchorTable, UnitScopes) {
        let open = UnitScopes::default()
            .fold_anchor(&unit(1), &AnchorChange::Register { place: place(7) }).unwrap()
            .fold_anchor(&unit(1), &AnchorChange::Register { place: Place::Home }).unwrap()
            .fold_anchor(&unit(1), &AnchorChange::Child { child: unit(3), present: true }).unwrap()
            .fold_anchor(&unit(2), &AnchorChange::Register { place: place(8) }).unwrap();
        let live = open.fold_anchor(&unit(1), &AnchorChange::Erasing { plan: [9; 32], since_micros: 1, attempt: crate::history::AnchorAttempt::Unqualified }).unwrap()
            .fold_anchor(&unit(1), &AnchorChange::Close { plan: [9; 32], at: 4, attempt: crate::history::AnchorAttempt::Unqualified }).unwrap()
            .fold_anchor(&unit(1), &AnchorChange::Compact).unwrap();
        (AnchorTable::new(open.anchors().clone()).unwrap(), live)
    }

    #[test]
    fn an_anchor_table_round_trips_canonically() {
        let (retained, live) = versions();
        assert_eq!(AnchorTable::decode(&retained.encode()).unwrap(), retained);
        let frozen = AnchorTable::new(BTreeMap::from([(unit(5), UnitAnchor {
            parent: Some(unit(6)), erasing: Some(Erasing { plan: [2; 32], since_micros: -3, attempt: Some(FreezeAttempt { coordinator: ShardId(2), epoch: 3, h: 4 }) }), plans: vec![[2; 32]], ..UnitAnchor::default()
        })])).unwrap();
        assert_eq!(AnchorTable::decode(&frozen.encode()).unwrap(), frozen);
        let compacted = AnchorTable::new(live.anchors().clone()).unwrap();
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
        let flagged = [MAGIC.as_slice(), &[1], &[0; 32], &[0x80], &[0, 0, 0]].concat();
        assert!(AnchorTable::decode(&flagged).is_err(), "an unknown flag");
        let false_tombstone = [MAGIC.as_slice(), &[1], &[0; 32], &[R97 | COMPACTED], &[0; 8], &[0, 0, 0]].concat();
        assert!(AnchorTable::decode(&false_tombstone).is_err(), "a compacted row of an open unit");
    }

    /// SHARD-v2 §5.1 §2: a table an older root names still holds the purged unit's places and child, so it is compactable by the
    /// unit's tombstone; the table the owner's next root writes from the compacted live rows holds only the tombstone `{digest,
    /// closed, plan history}`, keeps the open row, and is no longer compactable: a tombstone is never purged.
    #[test]
    fn a_table_is_compactable_only_while_it_holds_a_purged_unit_s_older_row() {
        let (retained, live) = versions();
        let tombstones = live.tombstones();
        assert_eq!(retained.compactable(&tombstones).copied().collect::<Vec<_>>(), vec![unit(1)]);
        let next = AnchorTable::new(live.anchors().clone()).unwrap();
        let row = &next.rows()[&unit(1)];
        assert!(row.places.is_empty() && row.children.is_empty() && row.parent.is_none() && row.erasing.is_none(), "{row:?}");
        assert_eq!((row.closed, row.plans.clone(), row.compacted), (Some(4), vec![[9; 32]], true));
        assert_eq!(next.rows()[&unit(2)], retained.rows()[&unit(2)], "an open unit's row stays");
        assert_eq!(next.compactable(&tombstones).count(), 0, "a table of tombstones holds no older row");
        assert_eq!(retained.compactable(&BTreeMap::new()).count(), 0);
        let others = BTreeMap::from([(unit(4), tombstones[&unit(1)].clone())]);
        assert_eq!(retained.compactable(&others).count(), 0, "a unit the table does not anchor is no hit");
    }
}
