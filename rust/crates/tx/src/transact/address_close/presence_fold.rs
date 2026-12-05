use std::collections::{BTreeMap, BTreeSet};

use ::store::{Stamp, keys, layout::{Place, ROOT_WORLD}, order::prefix_successor, segment};
use rtdb_types::store::read::{KeyRange, Projection, StoreEntry, StoreRead};
use rtdb_types::store::append::StoreWrite;
use rtdb_fold_persisted::store::{StoreStamp, StoreView, closure_fence::PRESENCE_FOLD_HEAD, closure_fence::PRESENCE_FOLD_MEMBER, closure_fence::PRESENCE_FOLD_REQUEST};
use rtdb_format::protected_row::written_basis;
use rtdb_value::{error::{Anomaly, Result}, id::EntityId, position::WireBasis as Basis};
use sha2::{Digest, Sha256};

use crate::transact::StoreAppend;

use super::{STORE_FAMILY, marker::{original_value, store_row}};

type ByteWrite = (Vec<u8>, Option<Vec<u8>>);

const BASE: &[u8] = b"owned.presence-base\x00\x01";
const DELTA: &[u8] = b"owned.presence-delta\x00\x01";

struct Path {
    place: Place,
    relation: String,
    field: String,
    delta: Vec<u8>,
    base: Vec<u8>,
}

impl Path {
    fn open<'a>(key: &'a [u8], namespace: &[u8]) -> Option<(Self, &'a [u8])> {
        let (partition, rest) = key.strip_prefix(&[0, 16])?.split_at_checked(16)?;
        let root = segment::segment(&ROOT_WORLD);
        let path = rest.strip_prefix(&[STORE_FAMILY])?.strip_prefix(root.as_slice())?.strip_prefix(namespace)?;
        let segment_frame = [b"\x00".as_slice(), path].concat();
        let (fields, remaining) = segment::decode_prefix(&segment_frame, 2)?;
        let [relation, field]: [Vec<u8>; 2] = fields.try_into().ok()?;
        let relation = std::str::from_utf8(&relation).ok().filter(|text| !text.is_empty())?;
        let field = std::str::from_utf8(&field).ok().filter(|text| !text.is_empty())?;
        let place = Place { partition: partition.try_into().ok()?, world: ROOT_WORLD };
        let delta = keys::presence_delta_key_prefix(place, relation, field);
        let base = keys::presence_bases(place, relation, field).start;
        let prefix = if namespace == BASE { &base } else { &delta };
        let suffix = key.strip_prefix(prefix.as_slice())?;
        (suffix.len() == remaining.len()).then_some((Self { place, relation: relation.to_owned(), field: field.to_owned(), delta, base }, suffix))
    }

    fn base_key(&self, through: &[u8; 16]) -> Vec<u8> {
        [self.base.as_slice(), through].concat()
    }

    fn head_key(&self) -> Vec<u8> {
        let digest: [u8; 32] = Sha256::digest(&self.base).into();
        [PRESENCE_FOLD_HEAD, &digest].concat()
    }
}

fn member_key(delta: &[u8]) -> Vec<u8> {
    let digest: [u8; 32] = Sha256::digest(delta).into();
    [PRESENCE_FOLD_MEMBER, &digest].concat()
}

fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.store/presence-fold", "A native presence fold requires the exact base and signed deltas at its deciding predecessor")
}

pub(in crate::transact) fn requested(append: &StoreAppend) -> bool {
    append.writes.first().is_some_and(|write| write.key == PRESENCE_FOLD_REQUEST)
}

pub(in crate::transact) struct Fold {
    path: Path,
    through: [u8; 16],
}

impl Fold {
    pub(in crate::transact) fn open(write: &StoreWrite) -> Result<Self> {
        if write.key != PRESENCE_FOLD_REQUEST || write.key_stamp.is_some() || write.value_stamp.is_some() {
            return Err(invalid());
        }
        let (path, through) = write.value.as_deref().and_then(|key| Path::open(key, BASE)).ok_or_else(invalid)?;
        let through = through.try_into().map_err(|_| invalid())?;
        Ok(Self { path, through })
    }

    /// Recompute the caller's entire fold. The request names only the
    /// target base. Neither the membership nor its signed total is trusted.
    pub(in crate::transact) fn stage(&self, view: &StoreView<'_>, stamp: StoreStamp, writes: &[ByteWrite]) -> Result<Vec<ByteWrite>> {
        let basis = view.cut().basis;
        let through = Stamp::decode(&self.through).map_err(|_| invalid())?;
        if through.version.0 > basis.position() || self.through >= stamp.encode() {
            return Err(invalid());
        }
        let stamped_log = keys::place_journal_at(self.path.place, Stamp { micros: stamp.micros, version: ::store::Version(stamp.version) });
        let base_key = self.path.base_key(&self.through);
        let mut actual = BTreeMap::new();
        for (key, value) in writes {
            if actual.insert(key.as_slice(), value.as_deref()).is_some() { return Err(invalid()); }
        }
        if actual.remove(stamped_log.as_slice()) != Some(Some(&[][..])) { return Err(invalid()); }
        let proposed = actual.remove(base_key.as_slice()).flatten().ok_or_else(invalid)?;
        let proposed = decode_count(proposed)?;
        let mut expected = BTreeSet::new();
        let bases = view.store_page(&read(KeyRange { start: self.path.base.clone(), end: prefix_successor(&self.path.base) }, None, 2))?;
        let (mut total, previous_through, first) = match bases.entries.as_slice() {
            [] if view.store_value(&self.path.head_key())?.is_none() => (0i128, None, stamp.version),
            [base] => {
                let current: [u8; 16] = base.key.strip_prefix(self.path.base.as_slice())
                    .and_then(|suffix| suffix.try_into().ok()).ok_or_else(invalid)?;
                if current > self.through { return Err(invalid()); }
                if base.key != base_key { expected.insert(base.key.clone()); }
                let head = read_head(view, &self.path)?;
                let first = match head {
                    Some(head) if head.through == current && head.written == base.written.position()
                        && base.written.database_id() == basis.database_id() => head.first,
                    Some(_) => return Err(invalid()),
                    None => stamp.version,
                };
                (i128::from(decode_count(base.value.as_deref().ok_or_else(invalid)?)?), Some(current), first)
            },
            _ => return Err(invalid()),
        };
        let range = KeyRange { start: self.path.delta.clone(),
            end: prefix_successor(&[self.path.delta.as_slice(), &self.through].concat()) };
        let mut after = None;
        let mut members = Vec::new();
        loop {
            let page = view.store_page(&read(range.clone(), after, actual.len().saturating_sub(members.len()).saturating_add(1)))?;
            for entry in page.entries {
                let unit = exact_input(&entry, &self.path, previous_through, basis.database_id())?;
                if actual.get(entry.key.as_slice()) != Some(&None) || !expected.insert(entry.key.clone()) { return Err(invalid()); }
                total += i128::from(unit);
                let membership = member_key(&entry.key);
                if view.store_value(&membership)?.is_some() { return Err(invalid()); }
                members.push((membership, Some([
                    &basis.database_id()[..], &entry.written.position().to_be_bytes(), &unit.to_be_bytes(),
                    &first.to_be_bytes(),
                ].concat())));
            }
            let Some(resume) = page.resume else { break; };
            after = Some(resume);
        }
        if !exact_fold(members.len(), actual.len(), expected.len(), actual.values().all(Option::is_none), total, proposed)
            || !expected.iter().all(|key| actual.contains_key(key.as_slice()))
        {
            return Err(invalid());
        }
        members.push((self.path.head_key(), Some(head_value(first, &self.through))));
        Ok(members)
    }
}

fn read(range: KeyRange, after: Option<Vec<u8>>, limit: usize) -> StoreRead {
    StoreRead { range, after, limit, projection: Projection::Values, filter: None, reverse: false }
}

fn exact_input(entry: &StoreEntry, path: &Path, previous: Option<[u8; 16]>, original: [u8; 16]) -> Result<i64> {
    let order: &[u8; 24] = entry.key.strip_prefix(path.delta.as_slice()).and_then(|bytes| bytes.try_into().ok()).ok_or_else(invalid)?;
    let stamp: [u8; 16] = order[..16].try_into().map_err(|_| invalid())?;
    if previous.is_some_and(|previous| stamp <= previous)
        || entry.written.database_id() != original
        || Stamp::decode(&stamp).map_err(|_| invalid())?.version.0 != entry.written.position()
    {
        return Err(invalid());
    }
    let unit = decode_count(entry.value.as_deref().ok_or_else(invalid)?)?;
    if unit != 1 && unit != -1 { return Err(invalid()); }
    Ok(unit)
}

fn decode_count(bytes: &[u8]) -> Result<i64> {
    Ok(i64::from_be_bytes(bytes.try_into().map_err(|_| invalid())?))
}

struct FoldHead {
    first: u64,
    through: [u8; 16],
    written: u64,
}

fn head_value(first: u64, through: &[u8; 16]) -> Vec<u8> {
    [&first.to_be_bytes()[..], through].concat()
}

fn read_head(view: &StoreView<'_>, path: &Path) -> Result<Option<FoldHead>> {
    let row = EntityId::Binary(path.head_key());
    let Some(event) = store_row(view, &row)? else {
        return Ok(None);
    };
    let written = written_basis(event).filter(|written| written.database_id() == view.cut().basis.database_id()).ok_or_else(invalid)?;
    let bytes = original_value(event, written).ok_or_else(invalid)?;
    let (birth, through) = bytes.split_first_chunk::<8>().ok_or_else(invalid)?;
    let first = u64::from_be_bytes(*birth);
    if first == 0 || first > written.position() { return Err(invalid()); }
    Ok(Some(FoldHead { first, through: through.try_into().map_err(|_| invalid())?, written: written.position() }))
}

pub(super) struct FoldedRemoval {
    base: Vec<u8>,
    count: i64,
    head: Vec<u8>,
    head_value: Vec<u8>,
    unit: i64,
}

/// Only an immutable fold membership at the same Original can replace a
/// missing live delta. The live base and its head must share one write basis.
pub(super) fn folded_removal(view: &StoreView<'_>, delta: &[u8], original: Basis, unit: i64) -> Result<Option<FoldedRemoval>> {
    let (path, order) = Path::open(delta, DELTA).ok_or_else(invalid)?;
    let order: &[u8; 24] = order.try_into().map_err(|_| invalid())?;
    let Some(member) = store_row(view, &EntityId::Binary(member_key(delta)))? else { return Ok(None); };
    let Some(fold) = written_basis(member) else { return Ok(None); };
    let Some(head) = read_head(view, &path)? else { return Ok(None); };
    let expected = [
        &original.database_id()[..], &original.position().to_be_bytes(), &unit.to_be_bytes(), &head.first.to_be_bytes(),
    ].concat();
    let base = path.base_key(&head.through);
    let Some(event) = store_row(view, &EntityId::Binary(base.clone()))? else { return Ok(None); };
    let base_basis = Basis::new(original.database_id(), head.written);
    let value = original_value(event, base_basis);
    let bases = view.presence_fold_bases(path.place, &path.relation, &path.field)?;
    let sole_base = matches!(bases.as_slice(), [live] if live.key == base && live.written == base_basis);
    if !admits_folded_delta(FoldedDeltaAdmission {
        original: fold.database_id() == original.database_id(),
        exact_membership: original_value(member, fold) == Some(expected.as_slice()),
        folded_through: order[..16] <= head.through[..],
        exact_base: sole_base && value.is_some(),
        publication: original.position(),
        first: head.first,
        folded: fold.position(),
        base: head.written,
    }) {
        return Ok(None);
    }
    let count = decode_count(value.ok_or_else(invalid)?)?;
    Ok(Some(FoldedRemoval { base, count, head: path.head_key(), head_value: head_value(head.first, &head.through), unit }))
}

#[derive(Default)]
pub(super) struct Corrections {
    bases: BTreeMap<Vec<u8>, (i64, i128, Vec<u8>, Vec<u8>)>,
}

impl Corrections {
    pub(super) fn remove(&mut self, removal: FoldedRemoval) -> Result<()> {
        let FoldedRemoval { base, count, head, head_value, unit } = removal;
        let (actual, sum, actual_head, actual_value) = self.bases.entry(base)
            .or_insert_with(|| (count, 0, head.clone(), head_value.clone()));
        if *actual != count || *actual_head != head || *actual_value != head_value { return Err(invalid()); }
        *sum += i128::from(unit);
        Ok(())
    }

    pub(super) fn writes(self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut writes = Vec::new();
        for (base, (count, removed, head, value)) in self.bases {
            let count = corrected_count(count, removed).ok_or_else(invalid)?;
            writes.push((base, count.to_be_bytes().to_vec()));
            writes.push((head, value));
        }
        Ok(writes)
    }
}

mod admission;
use admission::{FoldedDeltaAdmission, admits_folded_delta, corrected_count, exact_fold};
