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
use emission::{INVENTORY_FIELD_BYTES, MAX_EMITTED_MARKERS, MAX_MARKER_KEY_BYTES,
    admits_marker_emission, marker_inventory_start, marker_key_frame, native_marker_value};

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
        if self.route.world != ROOT || evidence.manifest_ordinal < derive::DERIVE_ORDINAL_BASE {
            return Err(invalid_record());
        }
        let stamp: [u8; 16] = self.position[..16].try_into().map_err(|_| invalid_record())?;
        let manifest_prefix = [self.fact(carrier).as_slice(), &[DERIVED]].concat();
        let manifest_id = EntityId::Binary(derive::stamped_key(&manifest_prefix, &stamp, evidence.manifest_ordinal));
        let Some(entry) = view.row(&table, &manifest_id, at) else { return Ok(None); };
        let Some(value) = original_value(entry, written) else { return Ok(None); };
        let inventory = MarkerInventory::open(value, evidence.inventory_bytes as usize, evidence.count).ok_or_else(invalid_record)?;
        if inventory.commitment() != evidence.inventory_sha256 {
            return Err(invalid_record());
        }
        let mut carrier_segment = Vec::new();
        segment(&mut carrier_segment, carrier);
        let place = self.route.place_prefix(INDEX_FAMILY);
        let mut retire = Vec::new();
        for key in inventory.keys {
            if !emitted_marker(key, &place, &carrier_segment, &stamp, evidence.manifest_ordinal) {
                return Err(invalid_record());
            }
            let id = EntityId::Binary(key.to_vec());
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
    inventory_bytes: u32,
    count: u8,
    inventory_sha256: [u8; 32],
}

struct Recorded {
    manifest: Vec<u8>,
    writes: Vec<derive::EmittedWrite>,
    ordinal: u64,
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
pub(in crate::transact) struct MarkerPublications<'a> {
    lines: BTreeMap<Vec<u8>, Line<'a>>,
}

impl<'a> MarkerPublications<'a> {
    pub(in crate::transact) fn prepare(writes: &'a [StoreWrite], derives: &[Derive]) -> Self {
        let mut lines = BTreeMap::<_, Line<'a>>::new();
        if derives.is_empty() { return Self { lines }; }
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
        let manifest = derive::stamped_key(&derive.manifest_prefix, &encoded_stamp, manifest_ordinal);
        line.recording = Some(Recorded { manifest, writes: applied.writes.clone(), ordinal: manifest_ordinal });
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
            let Some((1, Some(manifest))) = occurrences.get(actual.manifest.as_slice()).copied() else { continue; };
            if events.get(line.event_prefix.as_slice()) != Some(&1) || !matches!(occurrences.get(event.as_slice()), Some((1, Some(_))))
                || bounds.contains_key(&actual.manifest)
                || actual.writes.iter().any(|write| {
                    occurrences.get(write.key.as_slice()).copied() != Some((1, write.value.as_deref()))
                        || bounds.contains_key(&write.key)
                }) {
                continue;
            }
            let inventory_bytes = INVENTORY_FIELD_BYTES + actual.writes.iter().map(|write| INVENTORY_FIELD_BYTES + write.key.len()).sum::<usize>();
            let count = u8::try_from(actual.writes.len()).map_err(|_| invalid_record())?;
            let Some(inventory) = MarkerInventory::open(manifest, inventory_bytes, count) else { continue; };
            if !inventory.keys.iter().copied().eq(actual.writes.iter().map(|write| write.key.as_slice())) { continue; }
            let evidence = MarkerPublication {
                manifest_ordinal: actual.ordinal,
                inventory_bytes: u32::try_from(inventory_bytes).map_err(|_| invalid_record())?,
                count,
                inventory_sha256: inventory.commitment(),
            };
            let raw = encoding::encode(&evidence).map_err(|_| invalid_record())?;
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

struct MarkerInventory<'a> {
    encoded: &'a [u8],
    keys: Vec<&'a [u8]>,
}

impl<'a> MarkerInventory<'a> {
    fn open(manifest: &'a [u8], inventory_bytes: usize, count: u8) -> Option<Self> {
        let start = marker_inventory_start(manifest.len(), inventory_bytes)?;
        if !manifest.starts_with(&[2, 0]) || usize::from(count) > MAX_EMITTED_MARKERS {
            return None;
        }
        let encoded = &manifest[start..];
        let (frame_count, mut rest) = encoded.split_first_chunk::<INVENTORY_FIELD_BYTES>()?;
        if u32::from_be_bytes(*frame_count) != u32::from(count) {
            return None;
        }
        let mut keys = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let (length, tail) = rest.split_first_chunk::<INVENTORY_FIELD_BYTES>()?;
            let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
            if !marker_key_frame(length, tail.len()) { return None; }
            let (key, tail) = tail.split_at(length);
            keys.push(key);
            rest = tail;
        }
        rest.is_empty().then_some(Self { encoded, keys })
    }

    fn commitment(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.store/closure-marker-inventory/v2\0");
        hash.update(self.encoded);
        hash.finalize().into()
    }
}

#[test]
fn marker_inventory_uses_only_the_exact_suffix_of_a_long_manifest() {
    let keys = vec![b"old posting".to_vec(), b"new posting".to_vec()];
    let segment = derive::Segment {
        from: 0, to: 1, kind: EntryKind::Marker, identity: vec![7; MAX_MARKER_KEY_BYTES],
        enter_value: vec![1], leave_value: vec![], live_key: vec![],
    };
    let manifest = Manifest { segments: vec![segment; 128], horizon: 1, written_keys: keys.clone(), closed: false };
    let bytes = manifest.encode();
    let suffix = INVENTORY_FIELD_BYTES + keys.iter().map(|key| INVENTORY_FIELD_BYTES + key.len()).sum::<usize>();
    assert!(bytes.len() > emission::MAX_MARKER_INVENTORY_BYTES);
    let opened = MarkerInventory::open(&bytes, suffix, 2).unwrap();
    assert!(opened.keys.iter().copied().eq(keys.iter().map(Vec::as_slice)));
    assert_eq!(opened.encoded.len(), suffix);
    assert!(MarkerInventory::open(&bytes, suffix - 1, 2).is_none());
    assert!(MarkerInventory::open(&bytes, suffix, 1).is_none());
    let expected = opened.commitment();

    let mut changed = bytes;
    *changed.last_mut().unwrap() ^= 1;
    assert_ne!(MarkerInventory::open(&changed, suffix, 2).unwrap().commitment(), expected);
    changed.push(0);
    assert!(MarkerInventory::open(&changed, suffix + 1, 2).is_none());

    let closed = Manifest { closed: true, ..manifest }.encode();
    assert!(MarkerInventory::open(&closed, suffix, 2).is_none());
}
