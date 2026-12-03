use std::collections::BTreeMap;

use ::store::derive::{self, Applied, Derive, DeriveMode, EntryKind, Manifest};
use rtdb_index::branches::{BranchEvent, BranchView, store::{StoreStamp, StoreWrite, VALUE_COLUMN, closure_fence::{CONTRIBUTION, FACT_CONTRIBUTION, MARKER_PUBLICATION, is_contribution_key}, store_table}};
use rtdb_types::{EntityId, Result, Timestamp, Value, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{ADDRESS_CLOSE_ORDINAL_BASE, CLOSE_SOURCE_BYTES, ClosureRoute, EPOCH_INPUT_BYTES, FACT_INPUT_BYTES,
    LogicalFactId, ROOT, STORE_FAMILY, segment};
use crate::transact::{encoding, invalid_record};

const FACT_FAMILY: u8 = 16;
const INDEX_FAMILY: u8 = 17;
const EVENTS: u8 = 2;
const DERIVED: u8 = 4;
const MAX_CARRIER_BYTES: usize = 4096;
mod emission;
use emission::{MAX_EMITTED_MARKERS, admits_marker_emission, native_marker_value};

const MAX_MARKER_KEY_BYTES: usize = 4096;
const MAX_MANIFEST_BYTES: usize = (MAX_EMITTED_MARKERS + 1) * MAX_MARKER_KEY_BYTES;
type OrderedPosition = [u8; 24];
type ByteWrite = (Vec<u8>, Option<Vec<u8>>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::transact) enum ContributionKind { Epoch, Fact }

impl ContributionKind {
    pub(in crate::transact) fn from_input(input: &[u8]) -> Option<Self> {
        if input.get(16..32)? != ROOT.as_slice() { return None; }
        match input.len() {
            EPOCH_INPUT_BYTES => Some(Self::Epoch),
            FACT_INPUT_BYTES if LogicalFactId::canonical(&input[CLOSE_SOURCE_BYTES..]) => Some(Self::Fact),
            _ => None,
        }
    }

    pub(in crate::transact) fn namespace(self) -> &'static [u8] {
        match self { Self::Epoch => CONTRIBUTION, Self::Fact => FACT_CONTRIBUTION }
    }
}

pub(in crate::transact) struct ContributionKey<'a> {
    kind: ContributionKind,
    route: ClosureRoute,
    input: &'a [u8],
    position: OrderedPosition,
}

impl<'a> ContributionKey<'a> {
    pub(in crate::transact) fn open(key: &'a [u8]) -> Option<Self> {
        let (partition, rest) = key.strip_prefix(&[0, 16])?.split_at_checked(16)?;
        let rest = rest.strip_prefix(&[STORE_FAMILY])?;
        let (world, rest) = id_segment(rest)?;
        let (kind, rest) = if let Some(rest) = rest.strip_prefix(CONTRIBUTION) {
            (ContributionKind::Epoch, rest)
        } else {
            (ContributionKind::Fact, rest.strip_prefix(FACT_CONTRIBUTION)?)
        };
        let rest = rest.strip_prefix(&[0, 1])?;
        let (relation, rest) = id_segment(rest)?;
        let input_len = match kind { ContributionKind::Epoch => EPOCH_INPUT_BYTES, ContributionKind::Fact => FACT_INPUT_BYTES };
        let (input, position) = rest.split_at_checked(input_len)?;
        let position: OrderedPosition = position.try_into().ok()?;
        if ContributionKind::from_input(input) != Some(kind) || ordinal(&position) >= ADDRESS_CLOSE_ORDINAL_BASE { return None; }
        let route = ClosureRoute { partition: partition.try_into().ok()?, world, relation };
        if kind == ContributionKind::Fact && &input[..CLOSE_SOURCE_BYTES] != route.queue_source().as_slice() { return None; }
        Some(Self { kind, route, input, position })
    }

    pub(in crate::transact) fn carrier<'v>(&self, value: &'v [u8]) -> Option<&'v [u8]> {
        let carrier = if let Some(capsule) = value.strip_prefix(&[3]) {
            let (generation, id) = capsule.split_first_chunk::<32>()?;
            if *generation == [0; 32] || self.kind != ContributionKind::Epoch || self.route.world != ROOT
                || self.input[..32] != self.route.queue_source()[..32]
            {
                return None;
            }
            id
        } else {
            value
        };
        let admissible = match self.kind {
            ContributionKind::Fact => carrier.strip_prefix(&[1]) == Some(&self.input[CLOSE_SOURCE_BYTES..]),
            ContributionKind::Epoch => carrier.len() <= MAX_CARRIER_BYTES && match carrier.split_first() {
                Some((1, text)) => std::str::from_utf8(text).is_ok(),
                Some((2, _)) => true,
                _ => false,
            },
        };
        admissible.then_some(carrier)
    }

    fn marker_key(&self, stamp: StoreStamp) -> Vec<u8> {
        [self.route.namespace_at_relation(MARKER_PUBLICATION).as_slice(), self.input,
            &stamp.encode(), &self.position[16..]].concat()
    }

    fn original_marker_key(&self) -> Vec<u8> {
        [self.route.namespace_at_relation(MARKER_PUBLICATION).as_slice(), self.input, &self.position].concat()
    }

    fn fact(&self, carrier: &[u8]) -> Vec<u8> {
        let mut row = self.route.place_prefix(FACT_FAMILY);
        segment(&mut row, &self.route.relation);
        segment(&mut row, carrier);
        row
    }

    /// Read only the original manifest named by the receiver's certificate.
    /// Different current occupants and missing original metadata leave the
    /// route pending. The source fact's event and bytes are never opened.
    pub(in crate::transact) fn retireable_markers(&self, carrier: &[u8], view: &BranchView<'_>, written: Basis)
        -> Result<Option<Vec<Vec<u8>>>>
    {
        let certificate_id = EntityId::Binary(self.original_marker_key());
        let table = store_table();
        let at = view.cut().system_time;
        let Some(certificate) = view.row(&table, &certificate_id, at) else { return Ok(None); };
        let evidence: MarkerPublication = encoding::decode(original_value(certificate, written).ok_or_else(invalid_record)?)
            .map_err(|_| invalid_record())?;
        if self.route.world != ROOT || usize::from(evidence.count) > MAX_EMITTED_MARKERS {
            return Err(invalid_record());
        }
        let stamp: [u8; 16] = self.position[..16].try_into().map_err(|_| invalid_record())?;
        let manifest_prefix = [self.fact(carrier).as_slice(), &[DERIVED]].concat();
        let manifest_id = EntityId::Binary(derive::stamped_key(&manifest_prefix, &stamp, evidence.manifest_ordinal));
        let Some(entry) = view.row(&table, &manifest_id, at) else { return Ok(None); };
        let Some(value) = original_value(entry, written) else { return Ok(None); };
        if value.len() > MAX_MANIFEST_BYTES { return Err(invalid_record()); }
        let manifest = Manifest::decode(value).map_err(|_| invalid_record())?;
        let keys = manifest.written_keys;
        if manifest.closed || keys.len() != usize::from(evidence.count) || key_digest(&keys) != Some(evidence.emitted_keys) {
            return Err(invalid_record());
        }
        let mut carrier_segment = Vec::new();
        segment(&mut carrier_segment, carrier);
        let place = self.route.place_prefix(INDEX_FAMILY);
        let mut retire = Vec::new();
        for key in keys {
            if !emitted_marker(&key, &place, &carrier_segment, &stamp, evidence.manifest_ordinal) {
                return Err(invalid_record());
            }
            let id = EntityId::Binary(key);
            let Some(current) = view.row(&table, &id, at) else { continue; };
            if !native_marker_value(original_value(current, written)) {
                return Ok(None);
            }
            let EntityId::Binary(key) = id else { unreachable!("The marker key is Binary"); };
            retire.push(key);
        }
        Ok(Some(retire))
    }
}

fn original_value(event: &BranchEvent, written: Basis) -> Option<&[u8]> {
    let image = event.image.as_ref()?;
    if event.written_basis() != Some(written) || event.valid.lower() != event.cut.system_time
        || event.valid.upper() != Timestamp::MAX || image.expires_at.is_some() || image.custody_group.is_some()
        || image.custody_payload.is_some() || image.cells.len() != 2
    {
        return None;
    }
    match image.cells.get(VALUE_COLUMN)? {
        Value::Binary(value) => Some(value),
        _ => None,
    }
}

fn id_segment(mut raw: &[u8]) -> Option<([u8; 16], &[u8])> {
    let mut id = [0; 16];
    for byte in &mut id {
        let (&first, tail) = raw.split_first()?;
        *byte = first;
        raw = if first == 0 { tail.strip_prefix(&[0xff])? } else { tail };
    }
    Some((id, raw.strip_prefix(&[0, 1])?))
}

fn ordinal(position: &OrderedPosition) -> u64 {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&position[16..]);
    u64::from_be_bytes(bytes)
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct MarkerPublication {
    manifest_ordinal: u64,
    count: u8,
    emitted_keys: [u8; 32],
}

struct Recorded {
    manifest: Vec<u8>,
    writes: Vec<derive::EmittedWrite>,
    evidence: MarkerPublication,
}

struct Line<'a> {
    event_prefix: Vec<u8>,
    index: Vec<u8>,
    carrier_segment: Vec<u8>,
    pointers: Vec<ContributionKey<'a>>,
    recording: Option<Recorded>,
}

/// A passive collector invoked at the ordinary Store derive's actual emission.
/// It retains physical keys only until the publication selects and binds them.
#[derive(Default)]
pub(in crate::transact) struct MarkerPublications<'a> {
    lines: BTreeMap<Vec<u8>, Line<'a>>,
}

impl<'a> MarkerPublications<'a> {
    pub(in crate::transact) fn prepare(writes: &'a [StoreWrite], derives: &[Derive]) -> Self {
        let mut lines = BTreeMap::<_, Line<'a>>::new();
        for write in writes.iter().filter(|write| is_contribution_key(&write.key)) {
            let Some(pointer) = ContributionKey::open(&write.key) else { continue; };
            let Some(id) = write.value.as_deref().and_then(|value| pointer.carrier(value)) else { continue; };
            if pointer.route.world != ROOT { continue; }
            let row = pointer.fact(id);
            let manifest = [row.as_slice(), &[DERIVED]].concat();
            let line = lines.entry(manifest).or_insert_with(|| {
                let mut carrier_segment = Vec::new();
                segment(&mut carrier_segment, id);
                Line { event_prefix: [row.as_slice(), &[EVENTS]].concat(), index: pointer.route.place_prefix(INDEX_FAMILY),
                    carrier_segment, pointers: Vec::new(), recording: None }
            });
            line.pointers.push(pointer);
        }
        let mut planned = BTreeMap::<&[u8], usize>::new();
        for derive in derives.iter().filter(|derive| lines.contains_key(&derive.manifest_prefix)) {
            *planned.entry(&derive.manifest_prefix).or_default() += 1;
        }
        lines.retain(|manifest, line| {
            planned.get(manifest.as_slice()) == Some(&1)
                && line.pointers.iter().all(|pointer| pointer.position == line.pointers[0].position)
        });
        Self { lines }
    }

    pub(in crate::transact) fn capture(&mut self, derive: &Derive, previous: &Manifest, manifest_ordinal: u64, applied: &Applied, stamp: StoreStamp) {
        let Some(line) = self.lines.get_mut(&derive.manifest_prefix) else { return; };
        let DeriveMode::Replace { entries, .. } = &derive.mode else { return; };
        if !matches!(derive.levels.as_slice(), [level] if level.prefix == derive.manifest_prefix && level.through.is_none())
            || previous.closed || applied.manifest.closed
            || !admits_marker_emission(entries.len(), applied.writes.len(), applied.manifest.written_keys.len())
            || applied.manifest.encoded_len() > MAX_MANIFEST_BYTES
        {
            return;
        }
        let encoded_stamp = stamp.encode();
        let simple = entries.iter().all(|entry| {
            entry.kind == EntryKind::Marker && entry.enter_value.as_slice() == [1] && entry.leave_value.is_empty()
                && entry.key_stamp.is_none() && entry.key_instants.is_empty() && entry.value_instants.is_empty()
                && marker_identity(&entry.identity, &line.index, &line.carrier_segment)
        });
        let exact = applied.writes.iter().zip(&applied.manifest.written_keys).all(|(write, key)| {
            native_marker_value(write.value.as_deref()) && write.key == *key
                && emitted_marker(key, &line.index, &line.carrier_segment, &encoded_stamp, manifest_ordinal)
        });
        if !simple || !exact { return; }
        let keys = &applied.manifest.written_keys;
        let Some(digest) = key_digest(keys) else { return; };
        let manifest = derive::stamped_key(&derive.manifest_prefix, &encoded_stamp, manifest_ordinal);
        let evidence = MarkerPublication { manifest_ordinal, count: keys.len() as u8, emitted_keys: digest };
        line.recording = Some(Recorded { manifest, writes: applied.writes.clone(), evidence });
    }

    pub(in crate::transact) fn writes(self, derived: &[ByteWrite], plain: &[ByteWrite], bounds: &BTreeMap<Vec<u8>, i64>, stamp: StoreStamp)
        -> Result<Vec<ByteWrite>>
    {
        if self.lines.values().all(|line| line.recording.is_none()) { return Ok(Vec::new()); }
        let mut occurrences = BTreeMap::new();
        for (key, value) in derived.iter().chain(plain) {
            let updates = occurrences.entry(key.as_slice()).or_insert((0usize, None));
            updates.0 += 1;
            updates.1 = value.as_deref();
        }
        let mut events = BTreeMap::new();
        for (key, _) in plain {
            if let Some(prefix) = key.len().checked_sub(24).and_then(|end| key.get(..end)) {
                *events.entry(prefix).or_insert(0usize) += 1;
            }
        }
        let mut out = Vec::new();
        for line in self.lines.into_values() {
            let Some(actual) = line.recording else { continue; };
            let event = [line.event_prefix.as_slice(), &stamp.encode(), &line.pointers[0].position[16..]].concat();
            let one_put = |key: &[u8]| matches!(occurrences.get(key), Some((1, Some(_))));
            if events.get(line.event_prefix.as_slice()) != Some(&1) || !one_put(&event)
                || !one_put(&actual.manifest) || bounds.contains_key(&actual.manifest)
                || actual.writes.iter().any(|write| {
                    occurrences.get(write.key.as_slice()).copied() != Some((1, write.value.as_deref()))
                        || bounds.contains_key(&write.key)
                }) {
                continue;
            }
            let raw = encoding::encode(&actual.evidence).map_err(|_| invalid_record())?;
            out.extend(line.pointers.iter().map(|pointer| (pointer.marker_key(stamp), Some(raw.clone()))));
        }
        Ok(out)
    }
}

fn marker_identity(key: &[u8], place: &[u8], carrier: &[u8]) -> bool {
    let Some(rest) = key.strip_prefix(place) else { return false; };
    let Some((_, rest)) = id_segment(rest) else { return false; };
    let Some(values) = derive::segment_end(rest, 0) else { return false; };
    &rest[values..] == carrier
}

fn emitted_marker(key: &[u8], place: &[u8], carrier: &[u8], stamp: &[u8; 16], manifest: u64) -> bool {
    let Some((identity, position)) = key.len().checked_sub(24).and_then(|end| key.split_at_checked(end)) else { return false; };
    let position: &OrderedPosition = position.try_into().expect("Fixed marker position width");
    let emitted = ordinal(position);
    key.len() <= MAX_MARKER_KEY_BYTES && marker_identity(identity, place, carrier)
        && position[..16] == *stamp && derive::DERIVE_ORDINAL_BASE <= emitted && emitted < manifest
}

fn key_digest(keys: &[Vec<u8>]) -> Option<[u8; 32]> {
    let canonical = encoding::encode(keys).ok()?;
    let mut hash = Sha256::new();
    hash.update(b"rtdb.store/closure-marker-emission/v1\0");
    hash.update(canonical);
    Some(hash.finalize().into())
}
