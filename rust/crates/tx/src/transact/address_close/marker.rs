use std::collections::BTreeMap;

use ::store::{derive::{self, Applied, Derive, DeriveEntry, DeriveMode, EntryKind, KeyStamp, Manifest}, event::ordered_i64, keys};
use rtdb_format::data::StoredEvent;
use rtdb_format::{protected_row::cells, protected_row::written_basis};
use rtdb_format::custody_group;
use rtdb_types::store::append::StoreWrite;
use rtdb_fold_persisted::store::{StoreView, BACKFILL_CARRIER, BACKFILL_ORDINAL_BASE, EpochOwner, StoreStamp, VALUE_COLUMN, closure_fence::CONTRIBUTION, closure_fence::FACT_CONTRIBUTION, closure_fence::MARKER_PUBLICATION, closure_fence::PRESENCE_RETIRED, closure_fence::epoch_presence_owner_key, closure_fence::is_contribution_key, closure_fence::original_epoch_event_key, compact_epoch_owner_key, epoch_claim::epoch_claim_value};
use rtdb_value::{id::EntityId, error::Result, timestamp::Timestamp, value::Value, position::WireBasis as Basis};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{ADDRESS_CLOSE_ORDINAL_BASE, CLOSE_SOURCE_BYTES, ClosureRoute, EPOCH_INPUT_BYTES, FACT_INPUT_BYTES,
    LogicalFactId, ROOT, STORE_FAMILY, presence_fold::{FoldedRemoval, folded_removal}, segment};
use crate::transact::{encoding, invalid_record};

const FACT_FAMILY: u8 = 16;
const INDEX_FAMILY: u8 = 17;
const EVENTS: u8 = 2;
const DERIVED: u8 = 4;
const MAX_CARRIER_BYTES: usize = 4096;
mod emission;
use emission::{INVENTORY_FIELD_BYTES, MAX_EMITTED_MARKERS, MAX_MARKER_KEY_BYTES,
    EpochCompactDisposition, admits_marker_emission, admits_native_claim_delta, admits_original_event, epoch_compact_disposition,
    marker_inventory_start, marker_key_frame, native_marker_value, presence_disposition, PresenceDisposition, retires_compact_marker};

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

#[derive(Default)]
pub(in crate::transact) struct Retirements {
    pub(crate) markers: Vec<Vec<u8>>,
    pub(crate) presence_receipts: Vec<(Vec<u8>, Vec<u8>)>,
    pub(super) folded_presence: Vec<FoldedRemoval>,
}

pub(in crate::transact) struct Carrier<'a> {
    id: &'a [u8],
    compact_paths: &'a [[u8; 16]],
    presence: bool,
    event_owner: bool,
    backfill: Option<BackfillMarker<'a>>,
}

struct BackfillMarker<'a> {
    key: &'a [u8],
    kind: u8,
}

impl<'a> Carrier<'a> {
    pub(in crate::transact) fn backfill_effect(&self) -> Option<(&'a [u8], &'static [u8])> {
        self.backfill.as_ref().map(|marker| (marker.key, if marker.kind == 1 { &[][..] } else { &[1][..] }))
    }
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

    pub(in crate::transact) fn carrier<'v>(&self, value: &'v [u8]) -> Option<Carrier<'v>> {
        if value.starts_with(&[BACKFILL_CARRIER]) {
            if self.kind != ContributionKind::Epoch || self.input[..CLOSE_SOURCE_BYTES] != self.route.queue_source()
                || ordinal(&self.position) < BACKFILL_ORDINAL_BASE
            {
                return None;
            }
            let (&kind, rest) = value.get(1..)?.split_first()?;
            if kind > 2 { return None; }
            let (width, rest) = rest.split_first_chunk::<2>()?;
            let (id, rest) = rest.split_at_checked(usize::from(u16::from_be_bytes(*width)))?;
            if id.len() > MAX_CARRIER_BYTES || !matches!(id.first(), Some(1 | 2)) { return None; }
            let (prior, key) = if kind == 1 { rest.split_at_checked(24)? } else { (&[][..], rest) };
            let tail = if kind == 2 { key } else {
                let (identity, order) = key.split_at_checked(key.len().checked_sub(24)?)?;
                if order[..16] > self.position[..16]
                    || (kind == 1 && (prior >= order || order[..16] == self.position[..16]))
                {
                    return None;
                }
                identity
            };
            let layout = CarrierLayout::new(self.route, id);
            if key.len() > MAX_MARKER_KEY_BYTES || !marker_identity(tail, &layout.index, &layout.carrier_segment) {
                return None;
            }
            return Some(Carrier { id, compact_paths: &[], presence: false, event_owner: false,
                backfill: Some(BackfillMarker { key, kind }) });
        }
        let event_owner = value.starts_with(&[8]);
        let presence = matches!(value.first(), Some(6 | 7 | 8));
        let (carrier, compact_paths) = if let Some((tag @ (&5 | &7 | &8), indexed)) = value.split_first() {
            let (width, rest) = indexed.split_first_chunk::<2>()?;
            let (id, rest) = rest.split_at_checked(usize::from(u16::from_be_bytes(*width)))?;
            if self.kind != ContributionKind::Epoch || self.input[..32] != self.route.queue_source()[..32]
                || (*tag != 5 && (self.route.world != ROOT || self.input[..CLOSE_SOURCE_BYTES] != self.route.queue_source()))
            {
                return None;
            }
            (id, indexed_paths(rest)?)
        } else if let Some((4 | 6, indexed)) = value.split_first() {
            let (id, rest) = indexed.split_at_checked(1 + LogicalFactId::WIDTH)?;
            if self.kind != ContributionKind::Fact {
                return None;
            }
            (id, if presence && rest.is_empty() { &[][..] } else { indexed_paths(rest)? })
        } else if let Some(capsule) = value.strip_prefix(&[3]) {
            let (generation, id) = capsule.split_first_chunk::<32>()?;
            if *generation == [0; 32] || self.kind != ContributionKind::Epoch || self.route.world != ROOT
                || self.input[..32] != self.route.queue_source()[..32]
            {
                return None;
            }
            (id, &[][..])
        } else {
            (value, &[][..])
        };
        let admissible = match self.kind {
            ContributionKind::Fact => carrier.strip_prefix(&[1]) == Some(&self.input[CLOSE_SOURCE_BYTES..]),
            ContributionKind::Epoch => carrier.len() <= MAX_CARRIER_BYTES && match carrier.split_first() {
                Some((1, text)) => std::str::from_utf8(text).is_ok(),
                Some((2, _)) => true,
                _ => false,
            },
        };
        admissible.then_some(Carrier { id: carrier, compact_paths, presence, event_owner, backfill: None })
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
    pub(in crate::transact) fn retireable_markers(&self, carrier: Carrier<'_>, view: &StoreView<'_>, written: Basis, closing: Basis)
        -> Result<Option<Retirements>>
    {
        if let Some(marker) = &carrier.backfill {
            return self.retire_backfill_marker(marker, view, written, closing, carrier.id);
        }
        let certificate_id = EntityId::Binary(self.original_marker_key());
        let Some(certificate) = store_row(view, &certificate_id)? else { return Ok(None); };
        let evidence: MarkerPublication = encoding::decode(original_value(certificate, written).ok_or_else(invalid_record)?)
            .map_err(|_| invalid_record())?;
        if self.route.world != ROOT || evidence.manifest_ordinal < derive::DERIVE_ORDINAL_BASE {
            return Err(invalid_record());
        }
        let stamp: [u8; 16] = self.position[..16].try_into().map_err(|_| invalid_record())?;
        let manifest_prefix = [self.fact(carrier.id).as_slice(), &[DERIVED]].concat();
        let manifest_id = EntityId::Binary(derive::stamped_key(&manifest_prefix, &stamp, evidence.manifest_ordinal));
        let Some(entry) = store_row(view, &manifest_id)? else { return Ok(None); };
        let Some(value) = original_value(entry, written) else { return Ok(None); };
        let count = u8::try_from(evidence.emissions.len()).map_err(|_| invalid_record())?;
        let inventory = MarkerInventory::open(value, evidence.inventory_bytes as usize, count).ok_or_else(invalid_record)?;
        if inventory.commitment(&evidence.emissions) != evidence.inventory_sha256 {
            return Err(invalid_record());
        }
        let layout = CarrierLayout::new(self.route, carrier.id);
        let mut retire = Retirements::default();
        for (key, emission) in inventory.keys.into_iter().zip(evidence.emissions) {
            let exact = match emission {
                Emission::Compact => layout.compact_marker(key, carrier.compact_paths),
                _ => layout.emitted_key(emission, key, &stamp, evidence.manifest_ordinal),
            };
            if !exact {
                return Err(invalid_record());
            }
            let id = EntityId::Binary(key.to_vec());
            let current = store_row(view, &id)?;
            if emission.is_presence() {
                if !carrier.presence { return Err(invalid_record()); }
                let receipt_id = EntityId::Binary(layout.presence_receipt_key(key, written));
                let receipt = store_row(view, &receipt_id)?;
                let mut receipt_value = written.position().to_be_bytes().to_vec();
                receipt_value.extend_from_slice(emission.value(carrier.id));
                let exact_live = current.and_then(|event| original_value(event, written)) == Some(emission.value(carrier.id));
                let exact_receipt = receipt.is_some_and(|event| written_basis(event).is_some_and(|basis| {
                    basis.database_id() == written.database_id() && basis.position() > written.position()
                        && original_value(event, basis) == Some(receipt_value.as_slice())
                }));
                match presence_disposition(current.is_some(), exact_live, receipt.is_some(), exact_receipt) {
                    PresenceDisposition::Retire => {
                        let EntityId::Binary(receipt_key) = receipt_id else { unreachable!("Binary receipt key"); };
                        retire.markers.push(key.to_vec());
                        retire.presence_receipts.push((receipt_key, receipt_value));
                    },
                    PresenceDisposition::Settled => (),
                    PresenceDisposition::Pending if current.is_none() && receipt.is_none() => {
                        let unit = if emission == Emission::PresenceEnter { 1 } else { -1 };
                        let Some(folded) = folded_removal(view, key, written, unit)? else { return Ok(None); };
                        let EntityId::Binary(receipt_key) = receipt_id else { unreachable!("Binary receipt key"); };
                        retire.folded_presence.push(folded);
                        retire.presence_receipts.push((receipt_key, receipt_value));
                    },
                    PresenceDisposition::Pending => return Ok(None),
                }
                continue;
            }
            let Some(current) = current else { continue; };
            if emission == Emission::Compact && self.kind == ContributionKind::Epoch {
                let Some(current_written) = written_basis(current) else { return Ok(None); };
                let owner_key = EntityId::Binary(layout.compact_owner_key(key));
                let owner = store_row(view, &owner_key)?.and_then(|owner| original_value(owner, current_written));
                let owns_closed = owner.and_then(|owner| epoch_owner_contains(owner, self.route, self.input));
                match epoch_compact_disposition(current_written.database_id() == closing.database_id(),
                    original_value(current, current_written) == Some(emission.value(carrier.id)), owns_closed,
                    written.position(), current_written.position(), closing.position())
                {
                    EpochCompactDisposition::Retire => {},
                    EpochCompactDisposition::Keep => continue,
                    EpochCompactDisposition::Pending => return Ok(None),
                }
            } else if emission == Emission::Compact {
                let Some(current_written) = written_basis(current) else { return Ok(None); };
                if !retires_compact_marker(self.kind == ContributionKind::Fact, current_written.database_id() == closing.database_id(),
                    original_value(current, current_written) == Some(emission.value(carrier.id)),
                    written.position(), current_written.position(), closing.position())
                {
                    return Ok(None);
                }
            } else {
                let value = original_value(current, written);
                let matches = match emission {
                    Emission::EpochClaimEnter | Emission::EpochClaimLeave => {
                        let delta = if emission == Emission::EpochClaimEnter { 1 } else { -1 };
                        value.and_then(|value| epoch_claim_value(value, delta)).is_some_and(|input| match self.kind {
                            ContributionKind::Epoch => input.as_slice() == self.input,
                            ContributionKind::Fact => input[..48] == self.route.queue_source(),
                        })
                    },
                    _ => value == Some(emission.value(carrier.id)),
                };
                if !matches { return Ok(None); }
            }
            let EntityId::Binary(key) = id else { unreachable!("The emitted key is Binary"); };
            retire.markers.push(key);
        }
        Ok(Some(retire))
    }

    fn retire_backfill_marker(&self, marker: &BackfillMarker<'_>, view: &StoreView<'_>, written: Basis, closing: Basis, carrier: &[u8])
        -> Result<Option<Retirements>>
    {
        let mut retired = Retirements::default();
        let Some(current) = store_row(view, &EntityId::Binary(marker.key.to_vec()))? else { return Ok(Some(retired)); };
        if marker.kind == 2 {
            let Some(seen) = written_basis(current) else { return Ok(None); };
            let layout = CarrierLayout::new(self.route, carrier);
            let owner = store_row(view, &EntityId::Binary(layout.compact_owner_key(marker.key)))?
                .and_then(|owner| original_value(owner, seen));
            let owns_closed = owner.and_then(|owner| epoch_owner_contains(owner, self.route, self.input));
            match epoch_compact_disposition(seen.database_id() == closing.database_id(),
                original_value(current, seen) == Some(&[1][..]), owns_closed,
                written.position(), seen.position(), closing.position())
            {
                EpochCompactDisposition::Retire => (),
                EpochCompactDisposition::Keep => return Ok(Some(retired)),
                EpochCompactDisposition::Pending => return Ok(None),
            }
        } else {
            let expected = if marker.kind == 1 { &[][..] } else { &[1][..] };
            if original_value(current, written) != Some(expected) { return Ok(None); }
        }
        retired.markers.push(marker.key.to_vec());
        Ok(Some(retired))
    }
}

fn indexed_paths(bytes: &[u8]) -> Option<&[[u8; 16]]> {
    let (paths, trailing) = bytes.as_chunks::<16>();
    (!paths.is_empty() && trailing.is_empty() && paths.windows(2).all(|pair| pair[0] < pair[1])).then_some(paths)
}

fn epoch_owner_contains(owner: &[u8], route: ClosureRoute, input: &[u8]) -> Option<bool> {
    let (epochs, trailing) = owner.as_chunks::<EPOCH_INPUT_BYTES>();
    let place = route.queue_source();
    if epochs.is_empty() || !trailing.is_empty() || !epochs.windows(2).all(|pair| pair[0] < pair[1])
        || !epochs.iter().all(|epoch| epoch[..32] == place[..32] && ContributionKind::from_input(epoch) == Some(ContributionKind::Epoch))
    {
        return None;
    }
    Some(epochs.binary_search(input.try_into().ok()?).is_ok())
}

/// A store row's value, if `event` is exactly the unexpiring, unprotected put `written` made.
/// The row's cells are `_id`, the value and the written basis.
pub(super) fn original_value(event: &StoredEvent, written: Basis) -> Option<&[u8]> {
    let cells = cells(event)?;
    if written_basis(event) != Some(written) || event.valid_time.lower() != event.system_from
        || event.valid_time.upper() != Timestamp::MAX || custody_group(event).is_some() || cells.len() != 3
    {
        return None;
    }
    match cells.get(VALUE_COLUMN)? {
        Value::Binary(value) => Some(value),
        _ => None,
    }
}

/// The live store row `id` at the view's cut.
pub(super) fn store_row<'a>(view: &StoreView<'a>, id: &EntityId) -> Result<Option<&'a StoredEvent>> {
    match id {
        EntityId::Binary(key) => view.row(key),
        _ => Ok(None),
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
#[repr(u8)]
enum Emission {
    MarkerEnter = 0,
    MarkerLeave = 1,
    ClaimEnter = 2,
    ClaimLeave = 3,
    Expiry = 4,
    Compact = 5,
    EpochClaimEnter = 6,
    EpochClaimLeave = 7,
    PresenceEnter = 8,
    PresenceLeave = 9,
}

impl Emission {
    fn is_presence(self) -> bool {
        matches!(self, Self::PresenceEnter | Self::PresenceLeave)
    }

    fn value(self, carrier: &[u8]) -> &[u8] {
        static ENTER: [u8; 8] = 1i64.to_be_bytes();
        static LEAVE: [u8; 8] = (-1i64).to_be_bytes();
        match self {
            Self::MarkerEnter | Self::Compact => &[1],
            Self::MarkerLeave => &[],
            Self::ClaimEnter | Self::EpochClaimEnter | Self::PresenceEnter => &ENTER,
            Self::ClaimLeave | Self::EpochClaimLeave | Self::PresenceLeave => &LEAVE,
            Self::Expiry => carrier,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct MarkerPublication {
    manifest_ordinal: u64,
    inventory_bytes: u32,
    emissions: Vec<Emission>,
    inventory_sha256: [u8; 32],
}

struct Recorded {
    manifest: Vec<u8>,
    writes: Vec<derive::EmittedWrite>,
    emissions: Vec<Emission>,
    ordinal: u64,
    requires_compact_enrollment: bool,
    epoch_owner: Vec<u8>,
}

struct Line<'a> {
    event_prefix: Vec<u8>,
    layout: CarrierLayout<'a>,
    pointers: Vec<(ContributionKey<'a>, Carrier<'a>)>,
    recording: Option<Recorded>,
}

/// A passive collector invoked at the ordinary Store derive's actual emission.
/// It retains physical keys only until the publication selects and binds them.
pub(in crate::transact) fn is_epoch_presence(write: &StoreWrite) -> bool {
    is_contribution_key(&write.key) && write.value.as_deref().is_some_and(|value| matches!(value.first(), Some(7 | 8)))
}

pub(in crate::transact) struct MarkerPublications<'a> {
    lines: BTreeMap<Vec<u8>, Line<'a>>,
}

impl<'a> MarkerPublications<'a> {
    pub(in crate::transact) fn prepare(writes: &'a [StoreWrite], derives: &[Derive]) -> Self {
        let mut lines = BTreeMap::<_, Line<'a>>::new();
        if derives.is_empty() { return Self { lines }; }
        for write in writes.iter().filter(|write| is_contribution_key(&write.key)) {
            let Some(pointer) = ContributionKey::open(&write.key) else { continue; };
            let Some(carrier) = write.value.as_deref().and_then(|value| pointer.carrier(value)) else { continue; };
            if pointer.route.world != ROOT { continue; }
            let id = carrier.id;
            let row = pointer.fact(id);
            let manifest = [row.as_slice(), &[DERIVED]].concat();
            let line = lines.entry(manifest).or_insert_with(|| {
                Line { event_prefix: [row.as_slice(), &[EVENTS]].concat(), layout: CarrierLayout::new(pointer.route, id),
                    pointers: Vec::new(), recording: None }
            });
            line.pointers.push((pointer, carrier));
        }
        let mut planned = BTreeMap::<&[u8], usize>::new();
        for derive in derives.iter().filter(|derive| lines.contains_key(&derive.manifest_prefix)) {
            *planned.entry(&derive.manifest_prefix).or_default() += 1;
        }
        lines.retain(|manifest, line| {
            planned.get(manifest.as_slice()) == Some(&1)
                && line.pointers.iter().all(|(pointer, _)| pointer.position == line.pointers[0].0.position)
        });
        Self { lines }
    }

    pub(in crate::transact) fn epoch_presence_owners(
        &self, writes: &[StoreWrite], derives: &[Derive],
    ) -> Result<BTreeMap<Vec<u8>, EpochOwner>> {
        let expected = writes.iter().filter(|write| is_epoch_presence(write)).count();
        let mut owners = BTreeMap::new();
        if expected == 0 { return Ok(owners); }
        for derive in derives {
            let Some(line) = self.lines.get(&derive.manifest_prefix) else { continue; };
            if let [(pointer, carrier)] = line.pointers.as_slice()
                && pointer.kind == ContributionKind::Epoch && carrier.presence
            {
                if !matches!(derive.mode, DeriveMode::Replace { .. }) { return Err(invalid_record()); }
                let owner = pointer.input.try_into().map_err(|_| invalid_record())?;
                owners.insert(derive.manifest_prefix.clone(), owner);
            }
        }
        if owners.len() != expected { return Err(invalid_record()); }
        Ok(owners)
    }

    pub(in crate::transact) fn capture(&mut self, derive: &Derive, previous: &Manifest, manifest_ordinal: u64, applied: &Applied, stamp: StoreStamp) {
        let Some(line) = self.lines.get_mut(&derive.manifest_prefix) else { return; };
        let DeriveMode::Replace { entries, .. } = &derive.mode else { return; };
        let listed = applied.writes.iter().filter(|write| write.value.is_some());
        if !matches!(derive.levels.as_slice(), [level] if level.prefix == derive.manifest_prefix && level.through.is_none())
            || previous.closed || applied.manifest.closed
            || applied.writes.len() > MAX_EMITTED_MARKERS
            || !admits_marker_emission(entries.len(), listed.clone().count(), applied.manifest.written_keys.len())
            || !listed.clone().map(|write| &write.key).eq(applied.manifest.written_keys.iter())
        {
            return;
        }
        let is_expired = |write: &derive::EmittedWrite| {
            line.layout.expiry_time(&write.key).is_some_and(|(_, created)| created <= ordered_i64(stamp.micros))
        };
        let removed = applied.writes.iter().filter(|write| write.value.is_none());
        let presence = matches!(line.pointers.as_slice(), [(_, carrier)] if carrier.presence);
        let admits_entry = |entry| line.layout.admits_entry(entry, stamp.micros, &[])
            || (presence && line.layout.admits_presence(entry));
        let legacy = entries.iter().all(admits_entry) && removed.clone().all(is_expired);
        let compact_paths = line.pointers.iter().find_map(|(_, carrier)| {
            (!carrier.compact_paths.is_empty()).then_some(carrier.compact_paths)
        }).unwrap_or_default();
        let mut epoch_owner = Vec::new();
        let mut epoch_tag = Vec::new();
        let epochs = line.pointers.iter().filter(|(pointer, _)| pointer.kind == ContributionKind::Epoch);
        if !compact_paths.is_empty() && epochs.clone().all(|(_, carrier)| carrier.compact_paths == compact_paths) {
            let inputs: std::collections::BTreeSet<_> = epochs.map(|(pointer, _)| pointer.input).collect();
            epoch_owner.extend(inputs.into_iter().flatten().copied());
            if !epoch_owner.is_empty() {
                let mut digest = Sha256::new();
                digest.update(b"bijection.owned.epoch-index-cohort.v1\0");
                digest.update(&epoch_owner);
                epoch_tag.extend_from_slice(&digest.finalize());
            }
        }
        if (!legacy || !epoch_tag.is_empty()) && (compact_paths.is_empty()
            || !entries.iter().all(|entry| {
                if entry.kind == EntryKind::Claim && !epoch_tag.is_empty() {
                    line.layout.admits_epoch_claim(entry, &epoch_owner)
                } else {
                    line.layout.admits_entry(entry, stamp.micros, &epoch_tag)
                        || line.layout.admits_compact_entry(entry, compact_paths, &epoch_tag)
                        || (presence && line.layout.admits_presence(entry))
                }
            })
            || !removed.clone().all(|write| is_expired(write) || line.layout.compact_marker(&write.key, compact_paths)))
        {
            return;
        }
        let encoded_stamp = stamp.encode();
        let Some(emissions) = listed.map(|write| {
            line.layout.emission(write, &encoded_stamp, manifest_ordinal, &epoch_owner, presence).or_else(|| {
                ((!legacy || !epoch_tag.is_empty()) && line.layout.compact_marker(&write.key, compact_paths)
                    && write.value.as_deref() == Some(&[1][..]))
                    .then_some(Emission::Compact)
            })
        }).collect::<Option<Vec<_>>>() else { return; };
        let manifest = derive::stamped_key(&derive.manifest_prefix, &encoded_stamp, manifest_ordinal);
        line.recording = Some(Recorded { manifest, writes: applied.writes.clone(), emissions,
            ordinal: manifest_ordinal, requires_compact_enrollment: !legacy || !epoch_tag.is_empty(), epoch_owner });
    }

    pub(in crate::transact) fn writes(self, derived: &[ByteWrite], plain: &[ByteWrite], bounds: &BTreeMap<Vec<u8>, i64>,
        stamp: StoreStamp, original: [u8; 16],
    )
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
            let event = [line.event_prefix.as_slice(), &stamp.encode(), &line.pointers[0].0.position[16..]].concat();
            let Some((1, Some(manifest))) = occurrences.get(actual.manifest.as_slice()).copied() else { continue; };
            let paths = line.pointers.iter().find_map(|(_, carrier)| {
                (!carrier.compact_paths.is_empty()).then_some(carrier.compact_paths)
            }).unwrap_or_default();
            let mut effects = BTreeMap::new();
            let event_occurrences = events.get(line.event_prefix.as_slice()).copied().unwrap_or_default();
            if !admits_original_event(event_occurrences, matches!(occurrences.get(event.as_slice()), Some((1, Some(_)))))
                || bounds.contains_key(&actual.manifest)
                || !actual.writes.iter().all(|write| {
                    let key = write.key.as_slice();
                    if bounds.contains_key(key) { return false; }
                    let last = (1, write.value.as_deref());
                    if let Some((count, prior)) = effects.insert(key, last) {
                        if actual.epoch_owner.is_empty() || count != 1 || prior.is_some()
                            || last.1 != Some(&[1][..]) || !line.layout.compact_marker(key, paths)
                        {
                            return false;
                        }
                        effects.insert(key, (2, last.1));
                    }
                    true
                }) || !effects.into_iter().all(|(key, effect)| occurrences.get(key).copied() == Some(effect))
            {
                continue;
            }
            let listed = actual.writes.iter().filter(|write| write.value.is_some());
            let inventory_bytes = INVENTORY_FIELD_BYTES + listed.clone().map(|write| INVENTORY_FIELD_BYTES + write.key.len()).sum::<usize>();
            let count = u8::try_from(actual.emissions.len()).map_err(|_| invalid_record())?;
            let Some(inventory) = MarkerInventory::open(manifest, inventory_bytes, count) else { continue; };
            if !inventory.keys.iter().copied().eq(listed.map(|write| write.key.as_slice())) { continue; }
            let evidence = MarkerPublication {
                manifest_ordinal: actual.ordinal,
                inventory_bytes: u32::try_from(inventory_bytes).map_err(|_| invalid_record())?,
                inventory_sha256: inventory.commitment(&actual.emissions),
                emissions: actual.emissions,
            };
            let raw = encoding::encode(&evidence).map_err(|_| invalid_record())?;
            if let [(pointer, carrier)] = line.pointers.as_slice() && carrier.event_owner {
                let key = original_epoch_event_key(&event);
                let value = [original.as_slice(), pointer.input, &actual.ordinal.to_be_bytes()].concat();
                out.push((key, Some(value)));
            }
            if !actual.epoch_owner.is_empty() {
                out.extend(inventory.keys.iter().zip(&evidence.emissions).filter_map(|(key, emission)| {
                    (*emission == Emission::Compact).then(|| (line.layout.compact_owner_key(key), Some(actual.epoch_owner.clone())))
                }));
            }
            out.extend(line.pointers.iter()
                .filter(|(pointer, carrier)| {
                    !actual.requires_compact_enrollment
                        || (!carrier.compact_paths.is_empty() && (pointer.kind == ContributionKind::Fact || !actual.epoch_owner.is_empty()))
                })
                .map(|(pointer, _)| (pointer.marker_key(stamp), Some(raw.clone()))));
        }
        Ok(out)
    }
}

/// Discard the event's host-only provenance when the deciding physical
/// purge also deletes its exact derived owner. A content-only rewrite of
/// another epoch cannot remove this Original's event witness.
pub(in crate::transact) fn retire_event_owners(
    view: &StoreView<'_>, plain: &[ByteWrite], native: &[ByteWrite],
) -> Result<Vec<ByteWrite>> {
    let retired: std::collections::BTreeSet<_> = native.iter()
        .filter_map(|(key, value)| value.is_none().then_some(key.as_slice())).collect();
    if retired.is_empty() { return Ok(Vec::new()); }
    let original = view.cut().basis.database_id();
    let mut keys = std::collections::BTreeSet::new();
    for (event, value) in plain {
        if value.is_some() { continue; }
        let Some((fact, order)) = event.split_at_checked(event.len().saturating_sub(24)) else { continue; };
        let Some(fact) = fact.strip_suffix(&[EVENTS]) else { continue; };
        let order: &OrderedPosition = order.try_into().map_err(|_| invalid_record())?;
        let key = original_epoch_event_key(event);
        let Some(witness) = store_row(view, &EntityId::Binary(key.clone()))? else { continue; };
        let written = Basis::new(original, u64::from_be_bytes(order[8..16].try_into().expect("fixed stamp")));
        let Some(value) = original_value(witness, written) else { return Err(invalid_record()); };
        let Some((owner, suffix)) = value.strip_prefix(&original).and_then(|bytes| bytes.split_first_chunk::<EPOCH_INPUT_BYTES>()) else {
            return Err(invalid_record());
        };
        let manifest_ordinal = u64::from_be_bytes(suffix.try_into().map_err(|_| invalid_record())?);
        let route = ClosureRoute {
            partition: owner[..16].try_into().expect("fixed partition"),
            world: owner[16..32].try_into().expect("fixed world"),
            relation: owner[32..48].try_into().expect("fixed relation"),
        };
        let row_prefix = [route.place_prefix(FACT_FAMILY), ::store::segment::segment(&route.relation)].concat();
        if route.world != ROOT || manifest_ordinal < derive::DERIVE_ORDINAL_BASE
            || !fact.strip_prefix(row_prefix.as_slice()).is_some_and(|id| derive::segment_end(id, 0) == Some(id.len()))
        {
            return Err(invalid_record());
        }
        let manifest = derive::stamped_key(&[fact, &[DERIVED]].concat(), &order[..16], manifest_ordinal);
        if retired.contains(epoch_presence_owner_key(&manifest).as_slice()) { keys.insert(key); }
    }
    Ok(keys.into_iter().map(|key| (key, None)).collect())
}

fn marker_identity(key: &[u8], place: &[u8], carrier: &[u8]) -> bool {
    marker_path(key, place, carrier).is_some()
}

fn marker_path(key: &[u8], place: &[u8], carrier: &[u8]) -> Option<[u8; 16]> {
    let (path, rest) = id_segment(key.strip_prefix(place)?)?;
    let values = derive::segment_end(rest, 0)?;
    (&rest[values..] == carrier).then_some(path)
}

fn emitted_identity<'a>(key: &'a [u8], stamp: &[u8; 16], manifest: u64) -> Option<&'a [u8]> {
    let (identity, position) = key.split_at_checked(key.len().checked_sub(24)?)?;
    let position: &OrderedPosition = position.try_into().expect("Fixed marker position width");
    let emitted = ordinal(position);
    (key.len() <= MAX_MARKER_KEY_BYTES && position[..16] == *stamp
        && derive::DERIVE_ORDINAL_BASE <= emitted && emitted < manifest).then_some(identity)
}

/// Key shapes tied to the exact Original route and carrier. The claim
/// group names a relation and local ordered path instead of a carrier ID.
struct CarrierLayout<'a> {
    route: ClosureRoute,
    index: Vec<u8>,
    store: Vec<u8>,
    carrier: &'a [u8],
    carrier_segment: Vec<u8>,
}

impl<'a> CarrierLayout<'a> {
    fn new(route: ClosureRoute, carrier: &'a [u8]) -> Self {
        let mut carrier_segment = Vec::new();
        segment(&mut carrier_segment, carrier);
        Self { route, index: route.place_prefix(INDEX_FAMILY), store: route.place_prefix(STORE_FAMILY), carrier, carrier_segment }
    }

    fn catalog_tail<'k>(&self, key: &'k [u8], namespace: &[u8]) -> Option<&'k [u8]> {
        let tail = key.strip_prefix(self.store.as_slice())?.strip_prefix(namespace)?;
        let end = derive::segment_end(tail, 0)?;
        let relation = std::str::from_utf8(tail.get(..end.checked_sub(2)?)?).ok()?;
        if relation.is_empty() || relation.as_bytes().contains(&0) || keys::relation_id(relation) != self.route.relation {
            return None;
        }
        Some(&tail[end..])
    }

    fn compact_marker(&self, key: &[u8], paths: &[[u8; 16]]) -> bool {
        key.len() <= MAX_MARKER_KEY_BYTES
            && marker_path(key, &self.index, &self.carrier_segment).is_some_and(|path| paths.binary_search(&path).is_ok())
    }

    fn compact_owner_key(&self, marker: &[u8]) -> Vec<u8> {
        compact_epoch_owner_key(&self.route.queue_source(), marker)
    }

    fn admits_compact_entry(&self, entry: &DeriveEntry, paths: &[[u8; 16]], marker_leave: &[u8]) -> bool {
        entry.kind == (EntryKind::Single { stamped: false }) && entry.key_stamp.is_none()
            && entry.key_instants.is_empty() && entry.value_instants.is_empty()
            && entry.enter_value.as_slice() == [1] && entry.leave_value.as_slice() == marker_leave
            && self.compact_marker(&entry.identity, paths)
    }

    fn admits_epoch_claim(&self, entry: &DeriveEntry, owner: &[u8]) -> bool {
        entry.key_stamp.is_none() && entry.key_instants.is_empty() && entry.value_instants.is_empty()
            && self.claim_identity(&entry.identity)
            && epoch_claim_value(&entry.enter_value, 1).is_some_and(|input| input.as_slice() == owner)
            && epoch_claim_value(&entry.leave_value, -1).is_some_and(|input| input.as_slice() == owner)
    }

    fn presence_identity(&self, key: &[u8]) -> bool {
        let Some(path) = self.catalog_tail(key, b"owned.presence-delta\x00\x01") else { return false; };
        path.len() > 2 && derive::segment_end(path, 0) == Some(path.len())
    }

    fn admits_presence(&self, entry: &DeriveEntry) -> bool {
        entry.kind == EntryKind::Boundary && entry.key_stamp.is_none()
            && entry.key_instants.is_empty() && entry.value_instants.is_empty()
            && entry.enter_value.as_slice() == Emission::PresenceEnter.value(self.carrier)
            && entry.leave_value.as_slice() == Emission::PresenceLeave.value(self.carrier)
            && self.presence_identity(&entry.identity)
    }

    fn presence_receipt_key(&self, delta: &[u8], written: Basis) -> Vec<u8> {
        let mut key = self.route.scan_key(PRESENCE_RETIRED);
        key.extend_from_slice(&written.database_id());
        key.extend_from_slice(&Sha256::digest(delta));
        key
    }

    fn claim_identity(&self, key: &[u8]) -> bool {
        let Some(tail) = self.catalog_tail(key, b"owned.claim\x00\x01") else { return false; };
        let Some(path_end) = derive::segment_end(tail, 0) else { return false; };
        path_end > 2 && derive::segment_end(tail, path_end) == Some(tail.len())
    }

    fn expiry_time(&self, key: &[u8]) -> Option<(usize, [u8; 8])> {
        if key.len() > MAX_MARKER_KEY_BYTES { return None; }
        let tail = self.catalog_tail(key, b"owned.expiry-created\x00\x01")?;
        let (created, carrier) = tail.split_first_chunk::<8>()?;
        (carrier == self.carrier).then_some((key.len() - tail.len(), *created))
    }

    fn admits_entry(&self, entry: &DeriveEntry, micros: i64, marker_leave: &[u8]) -> bool {
        if !entry.key_instants.is_empty() || !entry.value_instants.is_empty() { return false; }
        match entry.kind {
            EntryKind::Marker => entry.key_stamp.is_none() && entry.enter_value.as_slice() == [1]
                && entry.leave_value.as_slice() == marker_leave && marker_identity(&entry.identity, &self.index, &self.carrier_segment),
            EntryKind::Claim => entry.key_stamp.is_none() && self.claim_identity(&entry.identity)
                && entry.enter_value.as_slice() == Emission::ClaimEnter.value(self.carrier)
                && entry.leave_value.as_slice() == Emission::ClaimLeave.value(self.carrier),
            EntryKind::Single { stamped: false } => entry.enter_value.as_slice() == self.carrier && entry.leave_value.is_empty()
                && self.expiry_time(&entry.identity).is_some_and(|(offset, created)| match entry.key_stamp {
                    None => created == ordered_i64(micros),
                    Some(KeyStamp::Micros(slot)) => slot as usize == offset && created == [0; 8],
                    Some(_) => false,
                }),
            EntryKind::Single { stamped: true } | EntryKind::Boundary | EntryKind::Present | EntryKind::Edged { .. } => false,
        }
    }

    fn emitted_key(&self, emission: Emission, key: &[u8], stamp: &[u8; 16], manifest: u64) -> bool {
        match emission {
            Emission::MarkerEnter | Emission::MarkerLeave => emitted_identity(key, stamp, manifest)
                .is_some_and(|identity| marker_identity(identity, &self.index, &self.carrier_segment)),
            Emission::ClaimEnter | Emission::ClaimLeave | Emission::EpochClaimEnter | Emission::EpochClaimLeave => emitted_identity(key, stamp, manifest)
                .and_then(|edge| edge.get(..edge.len().checked_sub(derive::INSTANT_BYTES)?))
                .is_some_and(|identity| self.claim_identity(identity)),
            Emission::PresenceEnter | Emission::PresenceLeave => emitted_identity(key, stamp, manifest)
                .is_some_and(|identity| self.presence_identity(identity)),
            Emission::Expiry => self.expiry_time(key).is_some_and(|(_, created)| created == ordered_i64(derive::stamp_micros(stamp))),
            Emission::Compact => false,
        }
    }

    fn emission(&self, write: &derive::EmittedWrite, stamp: &[u8; 16], manifest: u64, epoch_owner: &[u8], presence: bool) -> Option<Emission> {
        let value = write.value.as_deref()?;
        let key = write.key.as_slice();
        if self.emitted_key(Emission::Expiry, key, stamp, manifest) {
            return (value == self.carrier).then_some(Emission::Expiry);
        }
        if presence && self.emitted_key(Emission::PresenceEnter, key, stamp, manifest) {
            let delta = i64::from_be_bytes(value.try_into().ok()?);
            return admits_native_claim_delta(delta).then_some(if delta > 0 { Emission::PresenceEnter } else { Emission::PresenceLeave });
        }
        if self.emitted_key(Emission::ClaimEnter, key, stamp, manifest) {
            let delta = i64::from_be_bytes(value.get(..8)?.try_into().ok()?);
            if !admits_native_claim_delta(delta) { return None; }
            if !epoch_owner.is_empty() {
                let input = epoch_claim_value(value, delta)?;
                return (input.as_slice() == epoch_owner).then_some(if delta > 0 { Emission::EpochClaimEnter } else { Emission::EpochClaimLeave });
            }
            if value.len() != 8 { return None; }
            return Some(if delta > 0 { Emission::ClaimEnter } else { Emission::ClaimLeave });
        }
        if self.emitted_key(Emission::MarkerEnter, key, stamp, manifest) && native_marker_value(Some(value)) {
            return Some(if value.is_empty() { Emission::MarkerLeave } else { Emission::MarkerEnter });
        }
        None
    }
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

    fn commitment(&self, emissions: &[Emission]) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.store/closure-marker-inventory/v3\0");
        hash.update(self.encoded);
        for &emission in emissions { hash.update([emission as u8]); }
        hash.finalize().into()
    }
}

#[test]
fn lease_emissions_cannot_name_another_relation_or_creation() {
    let place = ::store::layout::Place { partition: *b"bijection.public", world: ROOT };
    let route = ClosureRoute { partition: place.partition, world: place.world, relation: keys::relation_id("lease") };
    let carrier = keys::FactId::Binary(vec![1]);
    let encoded = carrier.encode();
    let layout = CarrierLayout::new(route, &encoded);
    let stamp = StoreStamp { micros: 20, version: 2 }.encode();
    let ordinal = derive::DERIVE_ORDINAL_BASE;
    let edge = |relation| derive::EmittedWrite {
        key: derive::edged_key(&keys::claim_group(place, relation, "by_slot", b"token"), 20, &stamp, ordinal),
        value: Some((-1i64).to_be_bytes().to_vec()),
    };
    assert!(matches!(layout.emission(&edge("lease"), &stamp, ordinal + 1, &[], false), Some(Emission::ClaimLeave)));
    assert!(layout.emission(&edge("other"), &stamp, ordinal + 1, &[], false).is_none());
    let old_expiry = derive::EmittedWrite {
        key: keys::expiry_entry(place, "lease", 19, &carrier), value: Some(encoded.clone()),
    };
    assert!(layout.emission(&old_expiry, &stamp, ordinal + 1, &[], false).is_none());
}

#[test]
fn presence_retirement_accepts_only_an_enrolled_local_signed_delta() {
    let place = ::store::layout::Place { partition: *b"bijection.public", world: ROOT };
    let route = ClosureRoute { partition: place.partition, world: place.world, relation: keys::relation_id("rows") };
    let carrier = keys::FactId::Binary(vec![1]).encode();
    let layout = CarrierLayout::new(route, &carrier);
    let stamp = StoreStamp { micros: 20, version: 2 }.encode();
    let ordinal = derive::DERIVE_ORDINAL_BASE;
    let delta = |relation, signed: i64| derive::EmittedWrite {
        key: derive::stamped_key(&keys::presence_delta_key_prefix(place, relation, "rows"), &stamp, ordinal),
        value: Some(signed.to_be_bytes().to_vec()),
    };
    assert!(matches!(layout.emission(&delta("rows", 1), &stamp, ordinal + 1, &[], true), Some(Emission::PresenceEnter)));
    assert!(matches!(layout.emission(&delta("rows", -1), &stamp, ordinal + 1, &[], true), Some(Emission::PresenceLeave)));
    assert!(layout.emission(&delta("rows", 0), &stamp, ordinal + 1, &[], true).is_none());
    assert!(layout.emission(&delta("rows", 1), &stamp, ordinal + 1, &[], false).is_none());
    assert!(layout.emission(&delta("another_relation", 1), &stamp, ordinal + 1, &[], true).is_none());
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
    let emissions = [Emission::MarkerLeave, Emission::MarkerEnter];
    let expected = opened.commitment(&emissions);
    assert_ne!(opened.commitment(&[Emission::MarkerEnter, Emission::MarkerEnter]), expected);

    let mut changed = bytes;
    *changed.last_mut().unwrap() ^= 1;
    assert_ne!(MarkerInventory::open(&changed, suffix, 2).unwrap().commitment(&emissions), expected);
    changed.push(0);
    assert!(MarkerInventory::open(&changed, suffix + 1, 2).is_none());

    let closed = Manifest { closed: true, ..manifest }.encode();
    assert!(MarkerInventory::open(&closed, suffix, 2).is_none());
}
