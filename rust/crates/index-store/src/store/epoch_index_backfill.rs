use ::store::{
    derive::{self, Applied, Derive, DeriveEntry, DeriveMode, EntryKind, Manifest},
    layout::{self, Family, Place, ROOT_WORLD},
    segment,
};
use rtdb_types::{Anomaly, Result};
use sha2::{Digest, Sha256};

use rtdb_format::protected_row::written_basis;
use super::{
    DeriveWorkBudget, StoreView, EpochOwner, KeyRange, StoreStamp,
    closure_fence::{COMPACT_OWNER, CONTRIBUTION, original_epoch_event_key},
    epoch_claim::{matches_carrier, ordered_epoch}, latest_in_range, value_of,
};

type ByteWrite = (Vec<u8>, Option<Vec<u8>>);
type Order = [u8; 24];

pub const BACKFILL_ORDINAL_BASE: u64 = 1 << 62;
pub const BACKFILL_CARRIER: u8 = 9;

/// The path the ordered catalog append installs. No other path may gain or
/// change entries under that authority.
#[derive(Clone, Copy)]
pub struct EpochIndexPath {
    pub relation: [u8; 16],
    pub historical: [u8; 16],
    pub compact: [u8; 16],
}

pub fn compact_epoch_owner_key(source: &[u8], marker: &[u8]) -> Vec<u8> {
    let digest: [u8; 32] = Sha256::digest(marker).into();
    [COMPACT_OWNER, source, &digest].concat()
}

struct Carrier<'a> {
    owner: &'a EpochOwner,
    fact: &'a [u8],
    id: Vec<u8>,
    place: Place,
    index: Vec<u8>,
}

impl<'a> Carrier<'a> {
    fn new(manifest: &'a [u8], owner: &'a EpochOwner, path: EpochIndexPath) -> Result<Self> {
        if owner[16..32] != ROOT_WORLD || owner[32..48] != path.relation || !matches_carrier(owner, manifest) {
            return Err(invalid());
        }
        let place = Place { partition: owner[..16].try_into().expect("fixed partition"), world: ROOT_WORLD };
        let row_prefix = layout::stored(place, Family::Fact as u8, &segment::segment(&path.relation));
        let fact = manifest.strip_suffix(&[4]).ok_or_else(invalid)?;
        let encoded = fact.strip_prefix(row_prefix.as_slice()).ok_or_else(invalid)?;
        let framed = [&[0][..], encoded].concat();
        let (fields, suffix) = segment::decode_prefix(&framed, 1).ok_or_else(invalid)?;
        let [id]: [Vec<u8>; 1] = fields.try_into().map_err(|_| invalid())?;
        if !suffix.is_empty() || id.len() > 4096 { return Err(invalid()); }
        let index = layout::stored(place, Family::Index as u8, &[]);
        Ok(Self { owner, fact, id, place, index })
    }

    fn tuple_on_path<'k>(&self, identity: &'k [u8], path: &[u8; 16]) -> Option<&'k [u8]> {
        let tail = identity.strip_prefix(self.index.as_slice())?;
        let tail = tail.strip_prefix(segment::segment(path).as_slice())?;
        let end = derive::segment_end(tail, 0)?;
        (tail.get(end..)? == segment::segment(&self.id).as_slice()).then_some(&tail[..end])
    }

    fn require_event(&self, view: &StoreView<'_>, work: &mut DeriveWorkBudget, event_key: &[u8]) -> Result<()> {
        let order: &Order = event_key.strip_prefix([self.fact, &[2]].concat().as_slice())
            .and_then(|bytes| bytes.try_into().ok()).ok_or_else(invalid)?;
        let publication = u64::from_be_bytes(order[8..16].try_into().expect("fixed event stamp"));
        let cut = view.cut();
        let expected = rtdb_types::rtdb_v1::Basis::new(cut.basis.database_id(), publication);
        let witness_key = original_epoch_event_key(event_key);
        let witness = view.row(&witness_key)?.ok_or_else(invalid)?;
        let (original, rest) = value_of(witness)?.split_first_chunk::<16>().ok_or_else(invalid)?;
        let (owner, manifest) = rest.split_first_chunk::<88>().ok_or_else(invalid)?;
        let manifest = u64::from_be_bytes(manifest.try_into().map_err(|_| invalid())?);
        work.record_entry(&witness_key, 16 + 88 + 8)?;
        let event = view.row(event_key)?.ok_or_else(invalid)?;
        if *original != cut.basis.database_id() || owner != self.owner || publication == 0
            || written_basis(witness) != Some(expected) || written_basis(event) != Some(expected)
            || manifest < derive::DERIVE_ORDINAL_BASE
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn require_new_marker(&self, view: &StoreView<'_>, work: &mut DeriveWorkBudget, marker: &[u8]) -> Result<()> {
        let value = view.store_value(marker)?;
        work.record_entry(marker, value.map_or(0, <[u8]>::len))?;
        if value.is_some() || marker.len() > 4096 { return Err(invalid()); }
        Ok(())
    }
}

enum Emission {
    Enter,
    Leave(Order),
    Compact,
}

/// One installed-path backfill of a live Root line: the derive applied over the line's `previous` manifest, the epoch
/// `owner` and `path` that authorise it, and the `stamp` and `ordinal` it is stored at.
pub(super) struct Backfill<'a> {
    pub(super) derive: &'a Derive,
    pub(super) previous: &'a Manifest,
    pub(super) owner: &'a EpochOwner,
    pub(super) path: EpochIndexPath,
    pub(super) stamp: StoreStamp,
    pub(super) ordinal: u64,
}

/// One validated installed path on an already authenticated live Root line.
/// Register each effect independently so history length does not control the
/// size of an individual closure inventory item.
pub(super) fn apply(
    view: &StoreView<'_>, work: &mut DeriveWorkBudget, backfill: Backfill<'_>, next_inventory: &mut u64, native: &mut Vec<ByteWrite>,
) -> Result<Applied> {
    let Backfill { derive, previous, owner, path, stamp, ordinal } = backfill;
    let carrier = Carrier::new(&derive.manifest_prefix, owner, path)?;
    view.require_closure_ready_for_key(&derive.manifest_prefix)?;
    if ordered_epoch(view, work, owner)? != u64::from_be_bytes(owner[80..].try_into().expect("fixed epoch"))
        || !matches!(derive.levels.as_slice(), [level] if level.prefix == derive.manifest_prefix && level.through.is_none())
    {
        return Err(invalid());
    }
    let mut effects = Vec::new();
    let applied = match &derive.mode {
        DeriveMode::Backfill { writes } => {
            for (key, value) in writes {
                if key.len() > 4096 { return Err(invalid()); }
                let (identity, order) = key.split_at_checked(key.len().saturating_sub(24)).ok_or_else(invalid)?;
                let order: &Order = order.try_into().map_err(|_| invalid())?;
                if carrier.tuple_on_path(identity, &path.historical).is_none() { return Err(invalid()); }
                let historical_version = u64::from_be_bytes(order[8..16].try_into().expect("fixed event stamp"));
                let event_prefix = [carrier.fact, &[2]].concat();
                let event_key = [event_prefix.as_slice(), order].concat();
                carrier.require_event(view, work, &event_key)?;
                let departure = value.is_empty();
                let prior = if departure {
                    let range = KeyRange { start: event_prefix.clone(), end: Some(event_key) };
                    let (key, raw) = latest_in_range(view, &range, work)?.ok_or_else(invalid)?;
                    carrier.require_event(view, work, key)?;
                    if raw.first() != Some(&1) { return Err(invalid()); }
                    Some(key.strip_prefix(event_prefix.as_slice()).and_then(|order| order.try_into().ok()).ok_or_else(invalid)?)
                } else { None };
                if !admission::admits_historical_marker(historical_version, stamp.version, departure, prior.is_some())
                    || (!departure && value.as_slice() != [1])
                {
                    return Err(invalid());
                }
                effects.push((key.clone(), prior.map_or(Emission::Enter, Emission::Leave)));
            }
            derive::backfill(&derive.manifest_prefix, previous, writes, ordinal)
        },
        DeriveMode::Replace { interval, entries } => {
            if previous.segments.iter().any(|segment| carrier.tuple_on_path(&segment.identity, &path.historical).is_some()
                || carrier.tuple_on_path(&segment.identity, &path.compact).is_some())
            {
                return Err(invalid());
            }
            let mut selected = Vec::new();
            for entry in entries {
                let historical = carrier.tuple_on_path(&entry.identity, &path.historical);
                let compact = carrier.tuple_on_path(&entry.identity, &path.compact);
                if historical.is_none() && compact.is_none() { continue; }
                let expected = if historical.is_some() { EntryKind::Marker } else { EntryKind::Single { stamped: false } };
                if entry.kind != expected || entry.key_stamp.is_some() || !entry.key_instants.is_empty()
                    || !entry.value_instants.is_empty() || entry.enter_value.as_slice() != [1] || !entry.leave_value.is_empty()
                {
                    return Err(invalid());
                }
                let mut entry: DeriveEntry = entry.clone();
                let mut hash = Sha256::new();
                hash.update(b"bijection.owned.epoch-index-cohort.v1\0");
                hash.update(owner);
                entry.leave_value = hash.finalize().to_vec();
                selected.push(entry);
            }
            let historics: Vec<_> = selected.iter().filter_map(|entry| carrier.tuple_on_path(&entry.identity, &path.historical)).collect();
            let compacts: Vec<_> = selected.iter().filter_map(|entry| carrier.tuple_on_path(&entry.identity, &path.compact)).collect();
            if !matches!((historics.as_slice(), compacts.as_slice()), ([history], [compact]) if history == compact) {
                return Err(invalid());
            }
            let valid = derive::resolve_interval(*interval, stamp.micros);
            if valid.to != previous.horizon || valid.from >= valid.to { return Err(invalid()); }
            let mut applied = derive::apply(&derive.manifest_prefix, &Manifest::empty(), valid, &selected, stamp.encode(), ordinal);
            for write in &applied.writes {
                let emission = if carrier.tuple_on_path(&write.key, &path.compact).is_some() { Emission::Compact } else { Emission::Enter };
                effects.push((write.key.clone(), emission));
            }
            applied.manifest.segments.splice(0..0, previous.segments.iter().cloned());
            applied
        },
        _ => return Err(invalid()),
    };
    if !applied.writes.iter().map(|write| &write.key).eq(effects.iter().map(|(key, _)| key)) { return Err(invalid()); }

    let mut prefix = segment::segment(CONTRIBUTION);
    segment::append_segment(&mut prefix, &path.relation);
    let prefix = [layout::stored(carrier.place, Family::Store as u8, &prefix).as_slice(), owner].concat();
    for (marker, emission) in effects {
        carrier.require_new_marker(view, work, &marker)?;
        let sequence = *next_inventory;
        *next_inventory = sequence.checked_add(1).filter(|next| *next < 1 << 63).ok_or_else(invalid)?;
        let contribution = derive::stamped_key(&prefix, &stamp.encode(), sequence);
        let (mode, predecessor) = match emission {
            Emission::Enter => (0, None),
            Emission::Leave(order) => (1, Some(order)),
            Emission::Compact => (2, None),
        };
        let mut value = vec![BACKFILL_CARRIER, mode];
        value.extend_from_slice(&u16::try_from(carrier.id.len()).map_err(|_| invalid())?.to_be_bytes());
        value.extend_from_slice(&carrier.id);
        if let Some(prior) = predecessor { value.extend_from_slice(&prior); }
        value.extend_from_slice(&marker);
        work.record_entry(&contribution, value.len())?;
        native.push((contribution, Some(value)));
        if mode == 2 {
            let key = compact_epoch_owner_key(&owner[..48], &marker);
            work.record_entry(&key, owner.len())?;
            native.push((key, Some(owner.to_vec())));
        }
    }
    Ok(applied)
}

pub(super) fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.store/epoch-index-backfill", "A historical index key needs its installed path and exact live Original epoch")
}

#[path = "../../../index/src/store/epoch_index_backfill/admission.rs"]
mod admission;
