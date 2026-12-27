//! Transaction blocks live inside the sealed head. Rebuild a replacement off to the
//! side so a failed decode or encode never installs a prefix of a rewrite.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sample_retention_step;

use super::{AdmittedCut, InstantSeriesKey, InstantSeriesManifest, PersistedTimeSeriesBlock, SlotEnd, held_by_the_head, invalid};
use rtdb_format::timeseries::{RoaringBitmap, VersionedRetractions};
use rtdb_typed_model::{changes::{EditSeen, EraseMarks}, instant::{Edit, Op, Sample}};
use rtdb_value::{coord::Version, error::Result, key_id::KeyId};
use std::collections::{BTreeMap, BTreeSet};

#[allow(clippy::unwrap_used, clippy::indexing_slicing, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settled_run;
use settled_run::{Load, Place, Run};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod displaced;
pub use displaced::Displaced;
use displaced::{Ended, Found, absorbs};

/// One block of decode scratch per read, even for interleaved valid-time ranges.
pub(super) struct Cursor<'a> {
    store: &'a super::PersistedTimeSeriesStore,
    cut: AdmittedCut,
    zones: &'a super::ZoneMapQuery,
    decoded: Option<(usize, super::TimeSeriesBlock, Option<RoaringBitmap>)>,
    sample: Option<Sample>,
}

impl<'a> Cursor<'a> {
    pub(super) fn new(store: &'a super::PersistedTimeSeriesStore, cut: AdmittedCut, zones: &'a super::ZoneMapQuery) -> Self {
        Self { store, cut, zones, decoded: None, sample: None }
    }
}

impl rtdb_typed_model::read::series::Seek for Cursor<'_> {
    fn index(&self) -> Option<&rtdb_typed_model::read::series::range::Index> {
        self.store.evidence.as_ref().filter(|view| sample_retention_step::index_available(self.cut.version().0, view.since.0)).map(|view| &view.index)
    }

    fn seek<'a>(&'a mut self, overlay: &'a rtdb_typed_model::instant::Reduction<&Sample>, lo: i64, hi: i64, reverse: bool,
        scratch: &mut u64, budget: &mut impl rtdb_budget::admission::Admission)
        -> Result<Option<(Version, &'a Sample)>>
    {
        self.sample = None;
        let store = self.store;
        for (instant, chain) in overlay.unmasked(&store.slots, lo, hi, reverse) {
            let hidden = |(index, slot): (usize, u32)| match &self.decoded {
                Some((held, _, Some(mask))) if sample_retention_step::same_block(*held, index) => mask.contains(slot),
                _ => self.store.block(index).retractions.at(self.cut).hides(slot),
            };
            let created = |index: usize| self.store.block(index).created_at;
            let Some((index, slot)) = super::standing(chain, created, hidden, self.cut.version()) else { continue };
            let Some((decoded, created_at)) = self.open_sample_block(index, lo, hi, reverse, scratch, budget)? else { continue };
            let (origin, sample) = PersistedTimeSeriesBlock::versioned_at(decoded, slot as usize, created_at)?;
            let (origin, sample) = sample_retention_step::checked_slot(instant, sample.at_micros, origin, sample)
                .ok_or_else(|| invalid("Invalid transaction slot"))?;
            return Ok(Some((origin, self.sample.insert(sample))));
        }
        Ok(None)
    }
}

impl Cursor<'_> {
    fn open_sample_block(
        &mut self, index: usize, lo: i64, hi: i64, reverse: bool,
        scratch: &mut u64, budget: &mut impl rtdb_budget::admission::Admission,
    ) -> Result<Option<(&super::TimeSeriesBlock, Version)>> {
        let block = self.store.block(index);
        let opened = match self.decoded.take() {
            Some(opened) if sample_retention_step::same_block(opened.0, index) => opened,
            other => {
                if !block.overlaps(lo, hi, self.zones) {
                    self.decoded = other;
                    return Ok(None);
                }
                drop(other);
                let extent = self.store.inline.get(&block.created_at).ok_or_else(|| invalid("Missing inline block extent"))?.decode_bytes;
                let decoded = block.sample_block(|need| {
                    if let Some((additional, peak)) = sample_retention_step::grow_scratch(*scratch, extent, need as u64) {
                        budget.charge(additional)?;
                        *scratch = peak;
                    }
                    Ok(())
                })?;
                let mask = sample_retention_step::cache_mask(reverse, lo, hi).then(|| block.retractions.at(self.cut).all());
                (index, decoded, mask)
            }
        };
        let (_, decoded, _) = self.decoded.insert(opened);
        Ok(Some((decoded, block.created_at)))
    }
}

/// The displaced samples of one manifest. A block is decoded at most once for all the edits of a page.
pub struct DisplacedSamples<'a> {
    manifest: &'a InstantSeriesManifest,
    erased: BTreeMap<(InstantSeriesKey, usize), RoaringBitmap>,
}

impl DisplacedSamples<'_> {
    /// What `edit` of the commit `at` displaced, or can have displaced. `closed` is absent where no unit is closed, and then no block
    /// is decoded.
    pub fn of(
        &mut self, at: Version, edit: &rtdb_typed_model::instant::Edit, closed: Option<impl Fn(&KeyId) -> bool>,
        admission: &mut impl rtdb_budget::admission::Admission,
    ) -> Result<Displaced> {
        let Some((first, last)) = edit.op.extent() else { return Ok(Displaced::Nothing) };
        let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
        let manifest = self.manifest;
        let Some(store) = manifest.series_store(&key) else { return Ok(Displaced::Nothing) };
        let folded = absorbs(manifest.retained_floor(), at);
        let mut found = Found::none();
        for (index, block) in store.blocks().iter().enumerate() {
            let extent = store.inline.get(&block.created_at).ok_or_else(|| invalid("Missing inline block extent"))?;
            let mut slots = ended_slots(block, extent, at, folded, first, last).peekable();
            if slots.peek().is_none() { continue; }
            let held = (key.clone(), index);
            let erased = self.erased_slots(&held, block, extent, closed.as_ref(), admission)?;
            for (slot, surely) in slots {
                found = found.with(Ended { surely, erased: erased.is_some_and(|erased| erased.contains(slot)) });
            }
            if found.stands { break; }
        }
        Ok(found.answer())
    }

    fn erased_slots(
        &mut self, held: &(InstantSeriesKey, usize), block: &PersistedTimeSeriesBlock, extent: &super::InlineExtent,
        closed: Option<&impl Fn(&KeyId) -> bool>, admission: &mut impl rtdb_budget::admission::Admission,
    ) -> Result<Option<&RoaringBitmap>> {
        if let Some(closed) = closed && !self.erased.contains_key(held) {
            let samples = block.versioned_samples(|need| admission.charge(sample_retention_step::decode_charge(extent.decode_bytes, need as u64)))?;
            let erased = samples.iter().zip(0u32..).filter(|((_, sample), _)| sample.is_erased(closed)).map(|(_, slot)| slot).collect();
            self.erased.insert(held.clone(), erased);
        }
        Ok(self.erased.get(held))
    }
}

fn ended_slots<'a>(
    block: &'a PersistedTimeSeriesBlock, extent: &'a super::InlineExtent, at: Version, folded: bool, first: i64, last: i64,
) -> impl Iterator<Item = (u32, bool)> + 'a {
    let ended = block.retractions.deltas().iter().find(|(version, _)| *version == at).map(|(_, mask)| (mask, true));
    let hidden = folded.then(|| (block.retractions.base(), false));
    ended.into_iter().chain(hidden).flat_map(|(mask, surely)| mask.iter().map(move |slot| (slot, surely)))
        .filter(move |(slot, _)| extent.slots.get(*slot as usize).is_some_and(|image| sample_retention_step::in_extent(first, last, image.start)))
}

/// What a closure took from readers. The places go to the interests that select them and are not kept in the history.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LostSamples {
    pub places: BTreeSet<(rtdb_value::id::TableRef, Vec<u8>)>,
    pub labels: BTreeSet<Vec<u8>>,
}

type Held = (Version, InstantSeriesKey, u64, Sample);

fn held_address(row: &Held) -> (&InstantSeriesKey, Version, i64) {
    (&row.1, row.0, row.3.at_micros)
}

/// The samples that stand and that a commit ended, by that commit and the instant: when each began, and its label.
type EndedSamples = BTreeMap<(Version, i64), (Version, Vec<u8>)>;

fn address(edit: &Edit) -> InstantSeriesKey {
    InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone())
}

impl InstantSeriesManifest {
    pub fn displaced_samples(&self) -> DisplacedSamples<'_> { DisplacedSamples { manifest: self, erased: BTreeMap::new() } }

    /// The caller admits the cut and applies row labels before predecessor or horizon selection.
    /// A page summary never establishes that an individual attachment is closed.
    #[cfg(test)]
    fn live_samples(
        &self, key: &InstantSeriesKey, at: Version, closed: impl Fn(&KeyId) -> bool,
    ) -> Result<BTreeMap<i64, (Version, Sample)>> {
        let cut = super::admit_cut(self.retained_floor, at)?;
        let mut live = BTreeMap::new();
        let Some(store) = self.series_store(key) else { return Ok(live) };
        for block in store.blocks().iter().filter(|block| block.created_at <= at) {
            for (slot, (origin, sample)) in block.versioned_samples(held_by_the_head)?.into_iter().enumerate() {
                if block.retractions.at(cut).hides(slot as u32) || sample.is_erased(&closed) {
                    continue;
                }
                if live.insert(sample.at_micros, (origin, sample)).is_some() {
                    return Err(invalid("Two live samples share an instant in one series"));
                }
            }
        }
        Ok(live)
    }

    /// Retention holds read retained history, including masked starts (but
    /// never already erased data). A block outlives its feed interval.
    pub fn retained_samples(
        &self, units: &BTreeSet<Vec<u8>>, closed: impl Fn(&KeyId) -> bool, admission: &mut rtdb_catalog::Admission,
    ) -> Result<Vec<(Version, InstantSeriesKey, u64, Sample)>> {
        let selected = |sample: &Sample| !sample.units.is_disjoint(units) && !sample.is_erased(&closed);
        let mut found = self.held_blocks(&selected, admission)?;
        // The judge emits held copies in capture order. A run sorts by
        // valid time across commits, so recover occurrence order first.
        let compare = |a: &Held, b: &Held| held_address(a).cmp(&held_address(b));
        found.sort_unstable_by(compare);
        if !found.is_sorted_by(|left, right| !compare(left, right).is_eq()) {
            return Err(invalid("Duplicate retained series start at one version"));
        }
        let block_count = found.len();
        let mut matched = vec![false; block_count];
        // Only the last Put of a surviving start is represented by its
        // block. Earlier identical Puts still have distinct edit identities.
        for (&version, edits) in self.events.iter() {
            for (ordinal, edit) in edits.iter().rev() {
                let Op::Put(sample) = &edit.op else { continue };
                if !selected(sample) { continue; }
                Self::hold_event(&mut found, &mut matched, version, *ordinal, edit, sample, admission)?;
            }
        }
        Ok(found)
    }

    fn held_blocks(
        &self, selected: &impl Fn(&Sample) -> bool, admission: &mut rtdb_catalog::Admission,
    ) -> Result<Vec<Held>> {
        let mut found = Vec::new();
        for (key, store) in self.series.iter() {
            for block in store.blocks().iter() {
                let extent = store.inline.get(&block.created_at).ok_or_else(|| invalid("Missing inline block extent"))?.decode_bytes;
                let samples = block.versioned_samples(|need| admission.charge(sample_retention_step::decode_charge(extent, need as u64)))?;
                for (origin, sample) in samples.into_iter().filter(|(_, row)| selected(row)) {
                    admission.charge(2 * (128 + key.place.len() + key.series_id.len()) as u64)?;
                    found.push((origin, key.clone(), 0, sample));
                }
            }
        }
        Ok(found)
    }

    fn hold_event(
        found: &mut Vec<Held>, matched: &mut [bool], version: Version, ordinal: u64,
        edit: &Edit, sample: &Sample, admission: &mut rtdb_catalog::Admission,
    ) -> Result<()> {
        let bytes = sample.units.iter().fold(256 + edit.place.len() + edit.series_id.len()
            + sample.value.len() + sample.label.len(), |sum, unit| sample_retention_step::unit_charge(sum, 64 + unit.len()));
        admission.charge(bytes as u64)?;
        let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
        let target = (&key, version, sample.at_micros);
        if let Ok(index) = found.split_at(matched.len()).0.binary_search_by(|row| held_address(row).cmp(&target))
            && let Some(matched) = matched.get_mut(index)
            && !*matched
        {
            *matched = true;
            if found.get(index).is_none_or(|(.., held)| held != sample) {
                return Err(invalid("Retained series event disagrees with its block"));
            }
            return Ok(());
        }
        let ordinal = sample_retention_step::event_ordinal(ordinal).ok_or_else(|| invalid("Series hold ordinal overflow"))?;
        found.push((version, key, ordinal, sample.clone()));
        Ok(())
    }

    /// Apply exact marker and family closures after the transaction's series edits. Each table that loses a sample here is
    /// marked with `version`, where the feed of a reader who may hold the sample ends. A sample that a later edit displaced
    /// counts too: a reader at the cap of a restore below that edit holds it again. So does an edit that loses its key.
    pub fn close_at(&self, version: Version, closed: &BTreeSet<KeyId>) -> Result<(Self, LostSamples)> {
        self.require_transaction_version(version)?;
        let mut lost = LostSamples::default();
        let mut next = self.excluding(closed, |key, label| {
            lost.places.insert((key.table.clone(), key.place.clone()));
            if !lost.labels.contains(label) { lost.labels.insert(label.to_vec()); }
        })?;
        for table in lost.places.iter().map(|(table, _)| table).collect::<BTreeSet<_>>() {
            let marks = next.erased.get(table).map_or_else(|| EraseMarks::of(version.0), |marks| marks.recorded(version.0));
            next.erased.insert(table.clone(), marks);
        }
        Ok((next, lost))
    }

    /// The history without the closed samples and without a mark, for an image that no reader followed yet or that is only
    /// compared.
    pub fn rewrite_excluding(&self, closed: &BTreeSet<KeyId>) -> Result<Self> {
        self.excluding(closed, |_, _| {})
    }

    fn excluding(&self, closed: &BTreeSet<KeyId>, mut lost: impl FnMut(&InstantSeriesKey, &[u8])) -> Result<Self> {
        if closed.is_empty() { return Ok(self.clone()); }
        let is_closed = |sample: &Sample| sample.is_erased(|unit| closed.contains(unit));
        let mut gone = BTreeMap::<InstantSeriesKey, BTreeSet<i64>>::new();
        let floor = Version(self.retained_floor);
        let mut ended = BTreeMap::<InstantSeriesKey, EndedSamples>::new();
        let mut next = self.retain_samples(|key, origin, sample, end| {
            let erased = is_closed(sample);
            if erased {
                if !end.is_sealed() { lost(key, &sample.label); }
                gone.entry(key.clone()).or_default().insert(sample.at_micros);
            } else if let Some(at) = end.told(floor) {
                // An edit ends the newest sample of an instant, and those before it ended earlier.
                let newest = ended.entry(key.clone()).or_default().entry((at, sample.at_micros)).or_default();
                if sample_retention_step::newest(origin.0, newest.0.0) { *newest = (origin, sample.label.clone()); }
            }
            !erased
        })?;
        next.forget_edits(gone, &ended, is_closed, lost);
        next.recount_feed();
        Ok(next)
    }

    /// Takes each erased sample out of the retained edits: out of its put, and out of every edit that removed it. An edit keeps
    /// its position in its commit and its table. It keeps an address only where it is the end of a sample that stands, or
    /// removed one that its own commit had put. The place, the series, the extent and the label are then those of the samples
    /// that stand, and the key is gone.
    /// A removal that hit no sample, such as a repeated delete, loses its address too where the erase took any sample of its
    /// series. It says of the person what the other edits said.
    /// `gone` holds the erased samples of the blocks by series and instant, and `ended` the label of each standing one by the
    /// commit that ended it. A put that a later edit of its commit replaced has no slot there and is found here.
    /// `lost` is told of each such edit, because the feed can no longer say it.
    fn forget_edits(
        &mut self, mut gone: BTreeMap<InstantSeriesKey, BTreeSet<i64>>,
        ended: &BTreeMap<InstantSeriesKey, EndedSamples>, is_closed: impl Fn(&Sample) -> bool,
        mut lost: impl FnMut(&InstantSeriesKey, &[u8]),
    ) {
        for edit in self.events.values().flat_map(|batch| batch.values()) {
            if let Op::Put(sample) = &edit.op && is_closed(sample) {
                gone.entry(address(edit)).or_default().insert(sample.at_micros);
            }
        }
        if gone.is_empty() { return; }
        for (&version, old) in self.events.clone().iter() {
            let mut edits = old.clone();
            Self::forget_commit(version, &mut edits, &gone, ended, &is_closed, &mut lost);
            if edits != *old { self.events.insert(version, edits); }
        }
    }

    fn forget_commit(
        version: Version, edits: &mut super::Revisions<u64, Edit>, gone: &BTreeMap<InstantSeriesKey, BTreeSet<i64>>,
        ended: &BTreeMap<InstantSeriesKey, EndedSamples>, is_closed: &impl Fn(&Sample) -> bool,
        lost: &mut impl FnMut(&InstantSeriesKey, &[u8]),
    ) {
        let mut put = BTreeMap::<InstantSeriesKey, BTreeMap<i64, Vec<u8>>>::new();
        for (&ordinal, edit) in edits.clone().iter() {
            if let Op::Put(sample) = &edit.op && !is_closed(sample) {
                put.entry(address(edit)).or_default().insert(sample.at_micros, sample.label.clone());
                continue;
            }
            let Some((first, last)) = edit.op.extent() else { continue };
            let key = address(edit);
            let Some(instants) = gone.get(&key) else { continue };
            let standing = ended.get(&key).into_iter()
                .flat_map(|ends| ends.range((version, first)..=(version, last))).map(|((_, at), (_, label))| (*at, label.as_slice()))
                .chain(put.get(&key).into_iter().flat_map(|puts| puts.range(first..=last)).map(|(at, label)| (*at, label.as_slice())))
                .collect::<BTreeMap<_, _>>();
            if sample_retention_step::preserve_edit(!standing.is_empty(), instants.range(first..=last).next().is_some()) { continue; }
            lost(&key, &edit.label);
            // The blocks and the retained puts hold every sample that an edit of this history removed.
            let mut replacement = edit.clone();
            replacement.forget(EditSeen { reached: true, unseen: false, stands: !standing.is_empty() }, &standing);
            if replacement != *edit { edits.insert(ordinal, replacement); }
        }
    }

    /// The history of the samples up to `limit`, for a fork. A removal stays only where it ended a sample that the fork holds.
    /// Of any other its place and its series would name a sample that no cut of the fork shows and that no later erase finds here.
    pub(crate) fn capped_valid_time(&self, limit: i64) -> Result<Self> {
        let floor = Version(self.retained_floor);
        let mut ended = BTreeMap::<InstantSeriesKey, BTreeSet<(Version, i64)>>::new();
        let mut next = self.retain_samples(|key, _, sample, end| {
            if !sample_retention_step::within_cap(sample.at_micros, limit) { return false; }
            if let Some(at) = end.told(floor) { ended.entry(key.clone()).or_default().insert((at, sample.at_micros)); }
            true
        })?;
        for (&version, old) in self.events.iter() {
            let mut edits = old.clone();
            let mut put = BTreeMap::<InstantSeriesKey, BTreeSet<i64>>::new();
            for (&ordinal, edit) in old.iter() {
                let mut candidate = edit.clone();
                if !Self::keep_capped_edit(&mut candidate, version, limit, &mut put, &ended) {
                    edits.remove(&ordinal);
                } else if candidate != *edit { edits.insert(ordinal, candidate); }
            }
            if edits.is_empty() { next.events.remove(&version); }
            else if edits != *old { next.events.insert(version, edits); }
        }
        next.recount_feed();
        Ok(next)
    }

    fn keep_capped_edit(
        edit: &mut Edit, version: Version, limit: i64, put: &mut BTreeMap<InstantSeriesKey, BTreeSet<i64>>,
        ended: &BTreeMap<InstantSeriesKey, BTreeSet<(Version, i64)>>,
    ) -> bool {
        if edit.names_no_series() { return true; }
        let key = address(edit);
        let clipped = match &mut edit.op {
            Op::Put(sample) => {
                let kept = sample_retention_step::within_cap(sample.at_micros, limit);
                if kept { put.entry(key).or_default().insert(sample.at_micros); }
                return kept;
            }
            Op::Point(at) => displaced::capped_point(*at, limit),
            Op::Span { from, to } => {
                *to = displaced::capped_end(*to, limit);
                (*from, displaced::last_instant(*to))
            }
        };
        let (first, last) = clipped;
        Self::removes_kept_start(ended.get(&key), put.get(&key), version, first, last)
    }

    fn removes_kept_start(
        ended: Option<&BTreeSet<(Version, i64)>>, put: Option<&BTreeSet<i64>>, version: Version, first: i64, last: i64,
    ) -> bool {
        if !sample_retention_step::nonempty(first, last) { return false; }
        ended.is_some_and(|ends| ends.range((version, first)..=(version, last)).next().is_some())
            || put.is_some_and(|puts| puts.range(first..=last).next().is_some())
    }

    fn retain_samples(&self, mut keep: impl FnMut(&InstantSeriesKey, Version, &Sample, SlotEnd) -> bool) -> Result<Self> {
        let mut next = self.clone();
        for (key, store) in self.series.iter() {
            let mut retained = Vec::with_capacity(store.blocks.len());
            for block in store.blocks.iter() {
                let mut slots = block.transaction_slots()?;
                slots.retain(|(origin, row, end)| keep(key, *origin, row, *end));
                if slots.is_empty() { continue; }
                retained.push(if sample_retention_step::unchanged(slots.len(), block.row_count) {
                    block.clone()
                } else {
                    PersistedTimeSeriesBlock::from_slots(block.created_at, self.retained_floor(), slots)?
                });
            }
            if retained.iter().eq(store.blocks.iter()) { continue; }
            let mut replacement = super::PersistedTimeSeriesStore::default();
            for block in retained { replacement.append_registered(block, Version(0), self.block_cut())?; }
            replacement.reuse_blocks(store);
            next.series.insert(key.clone(), replacement);
        }
        next.series.retain(|_, store| !store.is_empty());
        Ok(next)
    }
}

impl PersistedTimeSeriesBlock {
    fn transaction_slots(&self) -> Result<Vec<(Version, Sample, SlotEnd)>> {
        self.validate()?;
        let decoded = self.sample_block(held_by_the_head)?;
        self.slot_ends().into_slots().into_iter().enumerate().map(|(slot, end)| {
            let (origin, row) = Self::versioned_at(&decoded, slot, self.created_at)?;
            Ok((origin, row, end))
        }).collect()
    }

    // Sorting and filtering move whole slots. The masks are made only after
    // the final order is known, from the ends in that order.
    fn from_slots(created: Version, floor: Version, slots: impl IntoIterator<Item = (Version, Sample, SlotEnd)>) -> Result<Self> {
        let mut samples = Vec::new();
        let mut origins = Vec::new();
        let mut ends = Vec::new();
        for (origin, row, end) in slots {
            samples.push(row);
            origins.push(origin.0 as i64);
            ends.push(end);
        }
        let masks = super::slot_end::masks(&ends, floor)
            .ok_or_else(|| invalid("A transaction block has more samples than a mask can name"))?;
        let mut suffix = BTreeMap::<Version, RoaringBitmap>::new();
        for (at, slot) in masks.later { suffix.entry(at).or_default().insert(slot); }
        let mut block = Self::from_versioned_samples(created, &samples, origins)?;
        block.retractions = VersionedRetractions::new(masks.sealed.into_iter().collect()).into();
        for (at, bits) in suffix { block.retractions.record_delta(at, bits); }
        Ok(block)
    }

    /// Every sample of the block with the version that created it, masked ones included, once `charge` accepts the memory
    /// that decoding takes.
    pub fn versioned_samples(&self, charge: impl FnOnce(usize) -> Result<()>) -> Result<Vec<(Version, Sample)>> {
        self.validate()?;
        let decoded = self.sample_block(charge)?;
        (0..decoded.len()).map(|slot| Self::versioned_at(&decoded, slot, self.created_at)).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{InstantSeriesKey, InstantSeriesManifest, PersistedTimeSeriesBlock, Sample, KeyId, Version};
    use crate::{history::DbHead, persisted::timeseries_store::InstantSeriesDelta};
    use rtdb_typed_model::{instant::{Edit, Op}, model::TableName};
    use rtdb_value::{coord::{Cut, TimedCut}, error::Result, schema::Schema, timestamp::Timestamp};

    fn put(at: i64, byte: u8) -> Edit {
        let label = vec![byte];
        Edit {
            table: TableName::new("app", "samples").unwrap(), place: vec![1], series_id: vec![2],
            key_payload: vec![2], label: label.clone(),
            op: Op::Put(Sample {
                at_micros: at, value: vec![byte; 20], label,
                accepted_micros: Some(1), expires_micros: None, expires_after_micros: None,
                units: [vec![byte; 8], vec![99; 8]].into(),
            }),
        }
    }

    #[test]
    fn primary_instant_winners_agree_on_memory_and_reopened_blocks() -> Result<()> {
        use rtdb_typed_model::{
            filter::{Predicate, ValidSelect}, instant::Reduction, query::{Query, Shape},
            read::series::{self, IndexedTimeline, Purpose}, workspace::Workspace,
        };
        use rtdb_domain::scope::RowAccess;
        let old = put(10, 1);
        let mut replacement = old.clone();
        let Op::Put(row) = &mut replacement.op else { unreachable!() };
        row.value = vec![7; 20];
        row.accepted_micros = Some(2);
        let mut manifest = InstantSeriesManifest::new();
        let mut memory = IndexedTimeline::default();
        let mut snapshots = Vec::new();
        for (version, edits) in [(Version(1), vec![old.clone(), put(20, 2)]), (Version(2), vec![replacement])] {
            let mut delta = Reduction::default();
            for edit in &edits { delta.push(&edit.op); }
            memory.apply(version, &delta);
            snapshots.push((version, memory.clone()));
            manifest.apply_delta(&InstantSeriesDelta {
                version, registrations: vec![old.table.table_ref()], edits,
            })?;
        }
        let reopened = InstantSeriesManifest::decode_standalone(&manifest.encode_standalone()?)?;
        let address = (old.place.clone(), old.series_id.clone());
        let mut query = Query {
            predicate: Predicate { table: old.table.clone(), places: [old.place.clone()].into(),
                families: Default::default(), valid: ValidSelect::All, filter: None },
            shape: Shape::InstantSeries { reduction: None, direction: rtdb_typed_model::query::SeriesDirection::Ascending, ids: [old.series_id.clone()].into(), prefix: None, limit: 1, after: None },
            staged: Default::default(), section_after: None,
        };
        let mut staged = old.clone();
        let Op::Put(row) = &mut staged.op else { unreachable!() };
        row.accepted_micros = None;
        row.value = vec![9; 20];
        let delete = Edit { op: Op::Point(10), ..old };
        let labels = [vec![1]].into();
        for overlay in [vec![], vec![delete.clone()], vec![delete.clone(), staged.clone()], vec![staged, delete]] {
            query.staged.instant_series = overlay;
            for (cut, live) in &snapshots {
                for valid in [ValidSelect::At(9), ValidSelect::At(10), ValidSelect::Present(20), ValidSelect::All] {
                    query.predicate.valid = valid;
                    for access in [RowAccess::All, RowAccess::Labels(&labels)] {
                        let expected = series::select(&query, |lower| (lower <= &address).then(|| (address.clone(), live)),
                            Timestamp(3), access, Some("label"), |_| false, &mut Workspace::unlimited(), Purpose::Record)?;
                        let actual = reopened.select_samples(&query, *cut, Timestamp(3), access, Some("label"),
                            |_| false, &mut Workspace::unlimited(), Purpose::Record)?;
                        assert_eq!(actual, expected);
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn held_series_history_unifies_blocks_with_events_and_keeps_each_distinct_put() -> Result<()> {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_typed_model::{judge::held_copy, submit::{HeldUnit, Hold, HoldAt}};
        use rtdb_value::coord::DatabaseId;

        let first = put(1, 1);
        let mut history = InstantSeriesManifest::replay(&[
            InstantSeriesDelta {
                version: Version(1), registrations: vec![first.table.table_ref()],
                edits: vec![first.clone(), first.clone(), put(2, 1), put(3, 2)],
            },
            InstantSeriesDelta {
                version: Version(2), registrations: vec![], edits: vec![put(1, 3)],
            },
        ])?;
        let mut admission = rtdb_catalog::Admission::read(&MemoryBudget::new(1 << 20))?;
        let units = [vec![99; 8]].into();
        let held = history.retained_samples(&units, |unit| *unit == KeyId::of(&[2; 8]), &mut admission)?;
        assert_eq!(held.len(), 4);
        let hold = Hold { id: vec![4], at: HoldAt::Source, on: [(b"unit".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() };
        let mut ids = std::collections::BTreeSet::new();
        for (version, key, ordinal, sample) in held {
            let item = sample.hold_version(&first.table, &key.place, &key.series_id, version.0, ordinal,
                DatabaseId([7; 16]), Some("label".into())).unwrap();
            let row = item.source.row.as_ref().unwrap();
            assert_eq!(row.valid.from, sample.at_micros);
            assert_eq!(row.units, sample.units);
            let copy = held_copy(&hold, &item.source, row, &units, Some(item.database));
            assert!(ids.insert(copy.id));
        }
        // The feed may forget the earlier same-turn Put. The retracted
        // block at version one still belongs to this retained history.
        history.compact_through(Version(2))?;
        let retained = history.retained_samples(&[vec![1; 8]].into(), |_| false, &mut admission)?;
        assert_eq!(retained.len(), 2);
        let mut corrupt = history;
        let key = corrupt.series.keys().next().unwrap().clone();
        corrupt.series.get_mut(&key).unwrap().blocks[0].row_count += 1;
        assert!(corrupt.retained_samples(&units, |_| false, &mut admission).is_err());
        Ok(())
    }

    #[test]
    fn repeated_run_splits_keep_capture_order_and_guard_dependencies() -> Result<()> {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_typed_model::{
            filter::{Predicate, ValidSelect}, judge::held_copy, query::{Query, Shape}, read::series::Purpose,
            submit::{Hold, HoldAt}, workspace::Workspace,
        };
        use {rtdb_value::coord::DatabaseId, rtdb_domain::scope::RowAccess};

        let first = put(20, 1);
        let key = InstantSeriesKey::new(first.table.table_ref(), first.place.clone(), first.series_id.clone());
        let tx = |v, edits| InstantSeriesDelta {
            version: Version(v), registrations: vec![key.table.clone()], edits,
        };
        let source = InstantSeriesManifest::replay(&[
            tx(1, vec![first.clone(), put(40, 2)]),
            tx(2, vec![put(-10, 3)]),
            tx(3, vec![first.clone(), first.clone(), put(30, 4)]),
            tx(4, vec![Edit { op: Op::Point(40), ..first.clone() }, put(5, 5)]),
        ])?;
        let capture = |image: &InstantSeriesManifest| -> Result<_> {
            let units = [vec![99; 8]].into();
            let mut admission = rtdb_catalog::Admission::read(&MemoryBudget::new(1 << 20))?;
            let hold = Hold { id: vec![4], at: HoldAt::Source, on: [(b"unit".to_vec(), HeldUnit::MayBeGone)].into(), rows: [].into() };
            let mut copies = Vec::new();
            for (origin, series, ordinal, row) in image.retained_samples(&units, |_| false, &mut admission)? {
                let item = row.hold_version(&first.table, &series.place, &series.series_id,
                    origin.0, ordinal, DatabaseId([7; 16]), None).unwrap();
                let copy = held_copy(&hold, &item.source, item.source.row.as_ref().unwrap(), &units, Some(item.database));
                copies.push((origin.0, row.at_micros, ordinal, copy));
            }
            Ok(copies)
        };
        let expected = capture(&source)?;
        assert_eq!(expected.iter().map(|(v, t, n, _)| (*v, *t, *n)).collect::<Vec<_>>(),
            [(1, 20, 0), (1, 40, 0), (2, -10, 0), (3, 20, 0), (3, 30, 0), (4, 5, 0), (3, 20, 1)]);
        assert_ne!(expected[0].3.id, expected[3].3.id);
        assert_ne!(expected[3].3.id, expected[6].3.id);
        let query = Query {
            predicate: Predicate { table: first.table.clone(), places: [vec![1]].into(), families: Default::default(),
                valid: ValidSelect::All, filter: None },
            shape: Shape::InstantSeries { reduction: None, direction: rtdb_typed_model::query::SeriesDirection::Ascending, ids: [vec![2]].into(), prefix: None, limit: 1, after: None },
            staged: Default::default(), section_after: None,
        };
        let read = |image: &InstantSeriesManifest, at, purpose| image.select_samples(
            &query, Version(at), Timestamp(5), RowAccess::All, None, |_| false, &mut Workspace::unlimited(), purpose);
        let mut packed = source.clone();
        for floor in [2, 3, 3] {
            packed.compact_through(Version(floor))?;
            packed = InstantSeriesManifest::decode_standalone(&packed.encode_standalone()?)?;
            packed.require_history(Version(4), floor, std::iter::empty())?;
            assert_eq!(capture(&packed)?, expected);
            for at in floor..=4 {
                let issued = read(&source, at, Purpose::Record)?;
                assert_eq!(read(&packed, at, Purpose::Record)?, issued);
                let replay = read(&packed, at, Purpose::Replay)?;
                assert_eq!(replay.digest, issued.digest);
                assert_eq!(replay.erasure, issued.erasure);
            }
        }
        let blocks = packed.series[&key].blocks();
        assert_eq!(blocks.len(), 3);
        assert!(blocks[0].retractions.base().contains(1));
        assert!(blocks[0].retractions.at(packed.check_retained_version(Version(4))?).hides(2));
        let mut weaker = source.through(Version(2))?;
        weaker.apply_delta(&tx(3, vec![first.clone(), put(30, 4)]))?;
        weaker.apply_delta(&tx(4, vec![Edit { op: Op::Point(40), ..first.clone() }, put(5, 5)]))?;
        weaker.compact_through(Version(3))?;
        weaker.require_history(Version(4), 3, std::iter::empty())?;
        assert_eq!(read(&weaker, 4, Purpose::Record)?, read(&packed, 4, Purpose::Record)?);
        assert_ne!(capture(&weaker)?, expected);

        let late = tx(5, vec![put(20, 6), put(-20, 7)]);
        let mut reference = source.through(Version(3))?;
        let mut child = packed.through(Version(3))?;
        let closed = [KeyId::of(&[6; 8])].into();
        reference.apply_delta(&late)?;
        child.apply_delta(&late)?;
        child.compact_through(Version(5))?;
        let mut clean = child.rewrite_excluding(&closed)?;
        clean.compact_through(Version(5))?;
        let clean = InstantSeriesManifest::decode_standalone(&clean.encode_standalone()?)?;
        clean.require_history(Version(5), 5, std::iter::empty())?;
        assert_eq!(clean.events[&Version(5)][&0].op, Op::Point(20));
        let live = clean.live_samples(&key, Version(5), |_| false)?;
        assert!(!live.contains_key(&20));
        assert_eq!(live[&40].0, Version(1));
        assert_eq!(live[&-20].0, Version(5));
        let mut reference = reference.rewrite_excluding(&closed)?;
        reference.events.retain(|v, _| *v >= Version(5));
        assert_eq!(capture(&clean)?, capture(&reference)?);
        assert_eq!(read(&clean, 5, Purpose::Replay)?.digest, read(&reference, 5, Purpose::Record)?.digest);
        Ok(())
    }

    #[test]
    fn checkpoint_index_skips_masked_slots_without_losing_hold_occurrences() -> Result<()> {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_typed_model::{
            filter::{Predicate, ValidSelect}, query::{Query, Shape}, read::series::Purpose, workspace::Workspace,
        };
        use rtdb_domain::scope::RowAccess;

        let old = put(-8, 1);
        let key = InstantSeriesKey::new(old.table.table_ref(), old.place.clone(), old.series_id.clone());
        let mut expiring = put(7, 3);
        let Op::Put(row) = &mut expiring.op else { unreachable!() };
        row.expires_micros = Some(10);
        let tx = |v, edits| InstantSeriesDelta {
            version: Version(v), registrations: vec![key.table.clone()], edits,
        };
        let latest = put(-8, 2);
        let source = InstantSeriesManifest::replay(&[
            tx(1, vec![old.clone(), put(20, 4)]),
            tx(2, vec![latest.clone(), latest, expiring]),
            tx(3, vec![Edit { op: Op::Point(-8), ..old.clone() }]),
        ])?;
        let head = DbHead::genesis([1; 16]).advance(TimedCut {
            basis: Cut::new([1; 16], 3), system_time: Timestamp(3),
        })?.with_instant_series(source.clone());
        let raise = crate::history::control_section(&crate::sections::HistoryFloorRaised { position: Version(2), time: 2 });
        let packed = head.fold_control(&raise, 4)?;
        let reopened = DbHead::restore(&packed.snapshots()?, &crate::catalog::roots::base_inventory())?;
        let image = reopened.instant_series();
        let capture = |manifest: &InstantSeriesManifest| {
            let mut admission = rtdb_catalog::Admission::read(&MemoryBudget::new(1 << 20))?;
            manifest.retained_samples(&[vec![99; 8]].into(), |_| false, &mut admission)
        };
        let held = capture(image)?;
        assert_eq!(held, capture(&source)?);
        assert_eq!(held.iter().filter(|(_, _, _, row)| row.at_micros == -8)
            .map(|(v, _, n, _)| (v.0, *n)).collect::<Vec<_>>(), [(1, 0), (2, 0), (2, 1)]);

        let mut query = Query {
            predicate: Predicate { table: old.table.clone(), places: [vec![1]].into(), families: Default::default(),
                valid: ValidSelect::All, filter: None },
            shape: Shape::InstantSeries { reduction: None, direction: rtdb_typed_model::query::SeriesDirection::Ascending, ids: [vec![2]].into(), prefix: None, limit: 1, after: None },
            staged: Default::default(), section_after: None,
        };
        let branch = image.through(Version(2))?;
        let mut purged = branch.rewrite_excluding(&[KeyId::of(&[2; 8])].into())?;
        purged.compact_through(Version(2))?;
        let purged = InstantSeriesManifest::decode_standalone(&purged.encode_standalone()?)?;
        purged.require_history(Version(2), 2, std::iter::empty())?;
        assert_eq!(capture(&purged)?.len(), 3);
        for (manifest, version, replacement) in [(image, 3, false), (&branch, 2, true), (&purged, 2, false)] {
            let cut = Version(version);
            let store = &manifest.series[&key];
            assert!(store.evidence.as_ref().is_some_and(|view| view.since <= cut));
            let live = manifest.live_samples(&key, cut, |_| false)?;
            assert_eq!(live.get(&-8).map(|(v, _)| *v), replacement.then_some(Version(2)));
            let mut scan = manifest.clone();
            scan.series.get_mut(&key).unwrap().evidence = None;
            for staged in [vec![], vec![put(20, 5), Edit { op: Op::Point(20), ..old.clone() }, put(0, 6)]] {
                query.staged.instant_series = staged;
                let read = |m: &InstantSeriesManifest, time, purpose| m.select_samples(&query, cut, Timestamp(time),
                    RowAccess::All, None, |_| false, &mut Workspace::unlimited(), purpose);
                for time in [9, 10] {
                    let expected = read(&scan, time, Purpose::Record)?;
                    let actual = read(manifest, time, Purpose::Replay)?;
                    assert_eq!(actual.digest, expected.digest);
                    assert_eq!(actual.erasure, expected.erasure);
                    let depends = |byte| actual.erasure.intersects(|u| *u == KeyId::of(&[byte; 8]), |_, _| false);
                    assert!(!depends(1));
                    assert_eq!(depends(2), replacement);
                    assert_eq!(depends(3), time < 10);
                    assert_eq!(depends(4), query.staged.instant_series.is_empty());
                    assert_eq!(depends(5), !query.staged.instant_series.is_empty());
                }
            }
        }
        Ok(())
    }

    /// (Unrun.) The floor folds in the end that its own commit made, and the edits of that commit are still told.
    #[test]
    fn an_erased_sample_behind_an_edit_of_the_floor_commit_is_not_passed_over() -> Result<()> {
        let removal = Edit { op: Op::Point(1), ..put(1, 1) };
        let log = [(1, vec![put(1, 1), put(3, 3)]), (2, vec![put(4, 4), removal.clone()])].map(|(version, edits)| {
            InstantSeriesDelta { version: Version(version), registrations: vec![removal.table.table_ref()], edits }
        });
        let before = InstantSeriesManifest::replay(&log)?;
        let mut settled = before.clone();
        settled.compact_through(Version(2))?;
        assert!(settled.events.contains_key(&Version(2)));
        let displaced = |manifest: &InstantSeriesManifest, edit: &Edit, unit: Option<u8>| manifest.displaced_samples().of(
            Version(2), edit, unit.map(|unit| move |closed: &KeyId| *closed == KeyId::of(&[unit; 8])),
            &mut rtdb_typed_model::workspace::Workspace::unlimited());
        for (unit, known, folded) in [
            (None, super::Displaced::Standing, super::Displaced::Folded), (Some(3), super::Displaced::Standing, super::Displaced::Folded),
            (Some(1), super::Displaced::Erased, super::Displaced::Erased),
        ] {
            assert_eq!((displaced(&before, &removal, unit)?, displaced(&settled, &removal, unit)?), (known, folded));
        }
        let elsewhere = Edit { op: Op::Point(3), ..removal };
        assert_eq!(displaced(&settled, &elsewhere, Some(3))?, super::Displaced::Nothing);
        Ok(())
    }

    #[test]
    fn erased_replacement_keeps_its_point_retraction_across_checkpoint_and_fork() -> Result<()> {
        let a = put(1, 1);
        let key = InstantSeriesKey::new(a.table.table_ref(), a.place.clone(), a.series_id.clone());
        let closed = [KeyId::of(&[4; 8])].into();
        let log = [
            InstantSeriesDelta {
                version: Version(1), registrations: vec![key.table.clone()],
                edits: vec![a, put(2, 2), put(3, 3)],
            },
            InstantSeriesDelta {
                version: Version(2), registrations: vec![], edits: vec![put(2, 4)],
            },
        ];
        let mut before = InstantSeriesManifest::replay(&log[..1])?;
        before.apply_delta(&InstantSeriesDelta::try_decode(&log[1].encode()?)?)?;
        assert_eq!(before, InstantSeriesManifest::replay(&log)?);
        let visible = before.live_samples(&key, Version(2), |unit| *unit == KeyId::of(&[4; 8]))?;
        assert_eq!(visible.range(..=2).next_back().unwrap().0, &1);
        assert_eq!(visible[&3].1.label, vec![3]);
        let reopened = InstantSeriesManifest::decode_standalone(&before.encode_standalone()?)?;
        let (replica, lost) = reopened.close_at(Version(3), &closed)?;
        assert_eq!(lost.places, [(key.table.clone(), key.place.clone())].into());
        let marked = |manifest: &InstantSeriesManifest| manifest.erased_at(&key.table);
        let mark = Some(Version(3));
        assert_eq!(marked(&replica), mark);
        // The put of the erased sample displaced one that stands, until an erase reaches that one too.
        let replacement = put(2, 4);
        let displaced = |manifest: &InstantSeriesManifest, unit: Option<u8>| manifest.displaced_samples().of(
            Version(2), &replacement, unit.map(|unit| move |closed: &KeyId| *closed == KeyId::of(&[unit; 8])),
            &mut rtdb_typed_model::workspace::Workspace::unlimited());
        assert_eq!(displaced(&replica, None)?, super::Displaced::Standing);
        assert_eq!(displaced(&replica, Some(3))?, super::Displaced::Standing, "the closed unit is of another sample");
        assert_eq!(displaced(&replica, Some(2))?, super::Displaced::Erased);
        let (both, _) = replica.close_at(Version(3), &[KeyId::of(&[2; 8])].into())?;
        assert_eq!(displaced(&both, None)?, super::Displaced::Nothing);
        assert_eq!(InstantSeriesManifest::decode_standalone(&replica.encode_standalone()?)?, replica);
        assert_eq!(InstantSeriesManifest { erased: Default::default(), ..replica.clone() }, before.rewrite_excluding(&closed)?);
        // A second pass over the clean image finds nothing, and a closure that reaches no sample marks no table.
        assert_eq!(replica.close_at(Version(4), &closed)?, (replica.clone(), Default::default()));
        assert_eq!(marked(&before.close_at(Version(3), &[KeyId::of(&[77; 8])].into())?.0), None);
        // The restore keeps the mark above its cap, a fork below it has none, and a floor above its version ends it.
        let mut undone = replica.clone();
        undone.rewind(Version(2))?;
        assert_eq!(marked(&undone), mark);
        assert_eq!(marked(&replica.through(Version(2))?), None);
        let mut raised = replica.clone();
        raised.compact_through(Version(3))?;
        assert_eq!(marked(&raised), mark);
        raised.compact_through(Version(4))?;
        assert_eq!(marked(&raised), None);
        // A second erase leaves the first mark in place, also over a checkpoint, a restore and a fork. (Unrun.)
        let (twice, _) = replica.close_at(Version(6), &[KeyId::of(&[2; 8])].into())?;
        let within = |manifest: &InstantSeriesManifest, after, through| manifest.erased.get(&key.table)
            .and_then(|marks| marks.newest_within(after, false, through));
        let again = InstantSeriesManifest::decode_standalone(&twice.encode_standalone()?)?;
        assert_eq!(again, twice);
        let mut restored = twice.clone();
        restored.rewind(Version(2))?;
        for manifest in [&twice, &restored] {
            assert_eq!((within(manifest, 2, 5), within(manifest, 3, 5), within(manifest, 3, 6)), (Some(3), None, Some(6)));
        }
        assert_eq!(within(&twice.through(Version(4))?, 2, 9), Some(3));
        let mut raised = twice.clone();
        raised.compact_through(Version(4))?;
        assert_eq!((within(&raised, 0, 5), within(&raised, 4, 9)), (None, Some(6)));
        // The displaced sample of instant 2 is what a reader at 1 holds, also after a restore below its displacement.
        assert_eq!(marked(&before.close_at(Version(3), &[KeyId::of(&[2; 8])].into())?.0), mark);
        assert_eq!(replica.live_samples(&key, Version(1), |_| false)?[&2].1.label, vec![2]);
        let head = DbHead::genesis([1; 16]).advance(TimedCut {
            basis: Cut::new([1; 16], 3), system_time: Timestamp(3),
        })?.with_instant_series(replica);
        let raise = crate::history::control_section(&crate::sections::HistoryFloorRaised { position: Version(2), time: 2 });
        let head = head.fold_control(&raise, 4)?;
        let reopened = DbHead::restore(&head.snapshots()?, &crate::catalog::roots::base_inventory())?;
        let mut child = reopened.instant_series().through(Version(2))?;
        child.rewind(Version(2))?;
        assert_eq!(child.live_samples(&key, Version(2), |_| false)?, visible);
        assert_eq!(child.series[&key].blocks().len(), 1);
        Ok(())
    }

    /// Unrun.
    #[test]
    fn an_erased_sample_leaves_no_key_in_a_retained_edit() -> Result<()> {
        let of = |id: u8, key: &[u8], edit: Edit| Edit { series_id: vec![id], key_payload: key.to_vec(), ..edit };
        let first = of(7, b"first", put(1, 1));
        let table = first.table.table_ref();
        let tx = |v, edits| InstantSeriesDelta { version: Version(v), registrations: vec![table.clone()], edits };
        let manifest = InstantSeriesManifest::replay(&[
            // Of series 7 only samples of unit 1 are ever stored, and a later edit of the same commit replaced one of unit 6.
            tx(1, vec![first.clone(), of(7, b"replaced", put(2, 6)), of(7, b"second", put(2, 1))]),
            tx(2, vec![of(8, b"stands", put(5, 2)), of(8, b"erased", put(9, 1))]),
            tx(3, vec![Edit { op: Op::Point(1), key_payload: b"point".to_vec(), ..first.clone() }]),
            tx(4, vec![of(8, b"over", put(5, 1)), Edit { op: Op::Span { from: 4, to: None }, ..of(8, b"span", first.clone()) }]),
            tx(5, vec![Edit { op: Op::Point(77), key_payload: b"other".to_vec(), ..first.clone() }]),
        ])?;
        let closed = [KeyId::of(&[1; 8])].into();
        let (clean, _) = manifest.close_at(Version(6), &closed)?;
        assert!(clean.events.values().flat_map(|batch| batch.values()).all(|edit| edit.names_no_series() == (*edit == Edit::erased(first.table.clone()))),
            "an edit that lost its series keeps no place and no label");
        let left = |v: u64| clean.events[&Version(v)].iter()
            .map(|(_, edit)| (edit.names_no_series(), edit.key_payload.clone(), edit.op.extent().unwrap())).collect::<Vec<_>>();
        let blank = (true, vec![], (0, 0));
        assert_eq!(left(1), [blank.clone(), (false, b"replaced".to_vec(), (2, 2)), (false, vec![], (2, 2))]);
        assert_eq!(left(2), [(false, b"stands".to_vec(), (5, 5)), blank.clone()]);
        assert_eq!(left(3), [blank], "the edit that removed the sample carried its key too");
        assert_eq!(left(4), [(false, vec![], (5, 5)), (false, vec![], (5, 5))], "both reach the sample that stands and ended with this commit");
        assert_eq!(left(5), [(true, vec![], (0, 0))], "a removal that hit no sample names the series too");
        clean.require_history(Version(6), 0, std::iter::empty())?;
        assert_eq!(InstantSeriesManifest::decode_standalone(&clean.encode_standalone()?)?, clean);
        assert_eq!(clean.rewrite_excluding(&closed)?, clean);
        // The replaced put is erased by its own unit, although no block ever held it.
        let clean = clean.rewrite_excluding(&[KeyId::of(&[6; 8])].into())?;
        assert!(clean.events[&Version(1)].iter().all(|(_, edit)| edit.names_no_series() && edit.key_payload.is_empty()));
        clean.require_history(Version(6), 0, std::iter::empty())
    }

    /// A trimmed sample keeps its slot, and with it its units, after the floor has passed the trim. So an erase finds the series.
    #[test]
    fn a_series_trimmed_and_settled_before_the_erase_leaves_no_address() -> Result<()> {
        let person = |edit: Edit| Edit { place: b"place-person".to_vec(), series_id: b"series-person".to_vec(), ..edit };
        let trim = Edit { op: Op::Span { from: 0, to: None }, ..put(1, 1) };
        let table = trim.table.table_ref();
        let tx = |v, edits| InstantSeriesDelta { version: Version(v), registrations: vec![table.clone()], edits };
        let mut manifest = InstantSeriesManifest::replay(&[
            tx(1, vec![person(put(1, 1)), person(put(2, 1))]), tx(2, vec![person(trim)]), tx(3, vec![put(5, 2)]),
        ])?;
        manifest.compact_through(Version(3))?;
        let names = |manifest: &InstantSeriesManifest| -> Result<bool> {
            let bytes = manifest.encode_standalone()?;
            Ok([b"place-person".as_slice(), b"series-person"].iter().any(|part| bytes.windows(part.len()).any(|window| window == *part)))
        };
        assert!(names(&manifest)?);
        let (clean, _) = manifest.close_at(Version(4), &[KeyId::of(&[1; 8])].into())?;
        assert!(!names(&clean)?);
        assert_eq!(clean.series.len(), 1);
        Ok(())
    }

    /// Unrun.
    #[test]
    fn a_fork_with_a_valid_time_cap_names_no_sample_that_it_does_not_hold() -> Result<()> {
        let first = put(1, 1);
        let table = first.table.table_ref();
        let tx = |v, edits| InstantSeriesDelta { version: Version(v), registrations: vec![table.clone()], edits };
        let span = |id: u8, from, to| Edit { series_id: vec![id], op: Op::Span { from, to: Some(to) }, ..first.clone() };
        let manifest = InstantSeriesManifest::replay(&[
            // Series 7 has a sample above the cap only, and series 2 one on each side.
            tx(1, vec![Edit { series_id: vec![7], ..put(30, 1) }, put(10, 2), put(30, 1)]),
            tx(2, vec![span(7, 5, 40), span(2, 5, 40)]),
            tx(3, vec![span(2, 5, 40)]),
        ])?;
        let child = manifest.capped_valid_time(20)?;
        let edits = |manifest: &InstantSeriesManifest| manifest.events.iter()
            .flat_map(|(at, edits)| edits.iter().map(|(_, edit)| (at.0, edit.series_id.clone(), edit.op.extent().unwrap()))).collect::<Vec<_>>();
        assert_eq!(edits(&child), [(1, vec![2], (10, 10)), (2, vec![2], (5, 20))]);
        child.require_history(Version(3), 0, std::iter::empty())?;
        let mut settled = manifest;
        settled.compact_through(Version(2))?;
        assert_eq!(edits(&settled.capped_valid_time(20)?), [(2, vec![2], (5, 20))], "the floor commit ended the sealed sample");
        Ok(())
    }

    /// Unrun.
    #[test]
    fn an_edit_keeps_only_what_the_standing_sample_that_it_ended_says() -> Result<()> {
        let first = put(1, 1);
        let table = first.table.table_ref();
        let tx = |v, edits| InstantSeriesDelta { version: Version(v), registrations: vec![table.clone()], edits };
        let point = Edit { op: Op::Point(5), ..first.clone() };
        let manifest = InstantSeriesManifest::replay(&[
            tx(1, vec![put(5, 2)]), tx(2, vec![put(5, 1)]), tx(3, vec![point.clone()]), tx(4, vec![put(5, 1)]), tx(5, vec![point]),
        ])?;
        let (clean, _) = manifest.close_at(Version(6), &[KeyId::of(&[1; 8])].into())?;
        let kept = clean.events.iter().filter(|(_, edits)| !edits[&0].names_no_series())
            .map(|(at, edits)| (at.0, edits[&0].label.clone())).collect::<Vec<_>>();
        assert_eq!(kept, [(1, vec![2]), (2, vec![2])], "the replacement has the label of the sample that it ended");
        assert!(clean.events[&Version(2)][&0].key_payload.is_empty());
        clean.require_history(Version(6), 0, std::iter::empty())?;
        assert_eq!(InstantSeriesManifest::decode_standalone(&clean.encode_standalone()?)?, clean);
        Ok(())
    }

    #[test]
    fn partial_rewrite_moves_floor_and_suffix_bits_and_fails_atomically() -> Result<()> {
        let edit = put(0, 0);
        let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place, edit.series_id);
        let samples: Vec<_> = (1..=4).map(|i| match put(i, i as u8).op {
            Op::Put(sample) => sample,
            _ => unreachable!(),
        }).collect();
        let mut block = PersistedTimeSeriesBlock::from_samples(Version(1), &samples)?;
        block.retractions.record_delta(Version(2), [1].into_iter().collect());
        block.retractions.record_delta(Version(3), [3].into_iter().collect());
        let mut source = InstantSeriesManifest::default();
        source.series.ensure(key.clone(), Default::default).append_entry(block)?;
        source.compact_through(Version(2))?;
        let closed = [KeyId::of(&[1; 8])].into();
        let clean = source.rewrite_excluding(&closed)?;
        assert_eq!(clean.series[&key].blocks()[0].samples(|_| Ok(()))?, samples[1..]);
        for cut in [Version(2), Version(3)] {
            assert_eq!(clean.live_samples(&key, cut, |_| false)?,
                source.live_samples(&key, cut, |unit| closed.contains(unit))?);
        }
        assert_eq!(clean.live_samples(&key, Version(3), |_| false)?.keys().copied().collect::<Vec<_>>(), [3]);
        assert_eq!(clean.rewrite_excluding(&closed)?, clean);
        let mut broken = source.series[&key].blocks()[0].clone();
        broken.row_count += 1;
        source.series.get_mut(&key).unwrap().blocks[0] = broken;
        let original = source.clone();
        assert!(source.rewrite_excluding(&closed).is_err());
        assert!(source.compact_through(Version(3)).is_err());
        assert_eq!(source, original);
        Ok(())
    }

    #[test]
    fn native_seek_matches_retained_scan_across_replacement_rewind_and_slot_remap() -> Result<()> {
        use rtdb_typed_model::{read::series::Seek, workspace::Workspace};
        let edit = put(5, 1);
        let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
        let history = InstantSeriesManifest::replay(&[
            InstantSeriesDelta { version: Version(1), registrations: vec![key.table.clone()],
                edits: vec![put(i64::MIN, 1), edit, put(20, 2)] },
            InstantSeriesDelta { version: Version(2), registrations: vec![],
                edits: vec![put(5, 3), put(15, 4), put(i64::MAX, 4)] },
        ])?;
        let clean = history.rewrite_excluding(&[KeyId::of(&[1; 8])].into())?;
        let fork = history.through(Version(1))?;
        for (manifest, since) in [(&history, Version(2)), (&clean, Version(2)), (&fork, Version(1))] {
            for cut in [Version(1), Version(2)] {
                let live = manifest.live_samples(&key, cut, |_| false)?;
                let zones = rtdb_format::zone_map::ZoneMapQuery::unrestricted();
                let mut cursor = super::Cursor::new(&manifest.series[&key], manifest.check_retained_version(cut)?, &zones);
                let mut expected = rtdb_typed_model::read::series::range::Index::default();
                for (version, row) in live.values() { expected.put(*version, row); }
                if cut >= since {
                    assert_eq!(cursor.index(), Some(&expected));
                } else {
                    assert!(cursor.index().is_none());
                }
                let overlay = rtdb_typed_model::instant::Reduction::default();
                let mut scratch = 0;
                let mut budget = Workspace::default();
                for probe in [i64::MIN, 4, 5, 10, 15, 19, 20, i64::MAX] {
                    let before = cursor.seek(&overlay, i64::MIN, probe, true, &mut scratch, &mut budget)?;
                    assert_eq!(before, live.range(..=probe).next_back().map(|(_, (v, s))| (*v, s)));
                    if let Some((origin, sample)) = before {
                        let instant = sample.at_micros;
                        let peak = scratch;
                        let repeated = cursor.seek(&overlay, instant, instant, false, &mut scratch, &mut budget)?;
                        assert_eq!(repeated, Some((origin, &live[&instant].1)));
                        assert_eq!(scratch, peak);
                    }
                    if let Some(lo) = probe.checked_add(1) {
                        let after = cursor.seek(&overlay, lo, i64::MAX, false, &mut scratch, &mut budget)?;
                        assert_eq!(after, live.range(lo..).next().map(|(_, (v, s))| (*v, s)));
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn raised_floor_reopens_like_memory_and_refuses_retired_anchors() -> Result<()> {
        use rtdb_typed_model::{
            filter::{Keyset, Predicate, ValidSelect}, instant::Reduction, model::Value, query::{Query, Shape},
            read::series::{self, IndexedTimeline, Purpose}, workspace::Workspace,
        };
        use rtdb_domain::scope::RowAccess;
        let edit = put(-5, 1);
        let key = InstantSeriesKey::new(edit.table.table_ref(), edit.place.clone(), edit.series_id.clone());
        let mut query = Query {
            predicate: Predicate { table: edit.table.clone(), places: [vec![1]].into(), families: Default::default(),
                valid: ValidSelect::All, filter: None },
            shape: Shape::InstantSeries { reduction: None, direction: rtdb_typed_model::query::SeriesDirection::Ascending, ids: [vec![2]].into(), prefix: None, limit: 1, after: None },
            staged: Default::default(), section_after: None,
        };
        let mut source = InstantSeriesManifest::new();
        let mut memory = IndexedTimeline::default();
        let mut cuts = Vec::new();
        for (i, edits) in [
            vec![edit.clone(), put(30, 2), put(50, 3)],
            vec![put(10, 4), put(20, 5)],
            vec![Edit { op: Op::Point(30), ..edit.clone() }, Edit { op: Op::Point(31), ..edit.clone() }],
            vec![put(50, 3)],
            vec![Edit { op: Op::Point(10), ..edit.clone() }],
        ].into_iter().enumerate() {
            let version = Version(i as u64 + 1);
            let mut reduction = Reduction::default();
            for item in &edits { reduction.push(&item.op); }
            memory.apply(version, &reduction);
            cuts.push(memory.clone());
            source.apply_delta(&InstantSeriesDelta {
                version, registrations: vec![key.table.clone()], edits,
            })?;
        }
        let head = DbHead::genesis([1; 16]).advance(TimedCut {
            basis: Cut::new([1; 16], 5), system_time: Timestamp(5),
        })?.with_instant_series(source);
        let raise = crate::history::control_section(&crate::sections::HistoryFloorRaised { position: Version(3), time: 3 });
        let packed = head.fold_control(&raise, 6)?;
        let reopened = DbHead::restore(&packed.snapshots()?, &crate::catalog::roots::base_inventory())?;
        let manifest = reopened.instant_series();
        assert_eq!(manifest.series[&key].blocks().len(), 2);
        assert!(manifest.check_retained_version(Version(2)).is_err());
        assert_eq!(manifest.events.iter().next().unwrap().0, &Version(3));
        assert_eq!(manifest.events[&Version(3)], head.instant_series().events[&Version(3)]);
        assert_eq!(manifest.events[&Version(3)].keys().nth(1), Some(&1));
        assert_eq!(manifest.through(Version(3))?.events[&Version(3)][&1].op, Op::Point(31));
        let read = |q: &Query, cut| manifest.select_samples(q, cut, Timestamp(5), RowAccess::All, None,
            |_| false, &mut Workspace::unlimited(), Purpose::Record);
        assert!(matches!(read(&query, Version(2)), Err(e) if e.code.name == crate::errors::CUT_RETIRED.name));
        let first = read(&query, Version(3))?;
        assert!(first.erasure.intersects(|unit| *unit == KeyId::of(&[3; 8]), |_, _| false));
        assert_ne!(first.digest, read(&query, Version(4))?.digest);
        for (i, live) in cuts.iter().enumerate().skip(2) {
            let cut = Version(i as u64 + 1);
            for valid in [ValidSelect::All, ValidSelect::At(-6), ValidSelect::Present(15), ValidSelect::At(30)] {
                query.predicate.valid = valid;
                let address = (vec![1], vec![2]);
                let expected = series::select(&query, |lower| (lower <= &address).then(|| (address.clone(), live)),
                    Timestamp(5), RowAccess::All, None, |_| false, &mut Workspace::unlimited(), Purpose::Record)?;
                let actual = read(&query, cut)?;
                assert_eq!(actual.digest, expected.digest);
                assert_eq!(actual.erasure, expected.erasure);
                assert_eq!(actual.holds_at(valid, Timestamp(20)), expected.holds_at(valid, Timestamp(20)));
            }
        }
        query.predicate.valid = ValidSelect::All;
        let Shape::InstantSeries { after, .. } = &mut query.shape else { unreachable!() };
        *after = Some(Keyset(vec![Value::Binary(vec![0; 32]), Value::Binary(vec![1]),
            Value::Binary(vec![2]), Value::Timestamp(10)]));
        assert_eq!(read(&query, Version(3))?.digest, first.digest);
        assert!(read(&query, Version(5)).is_err());

        let mut branch = manifest.through(Version(3))?;
        branch.apply_delta(&InstantSeriesDelta {
            version: Version(6), registrations: vec![], edits: vec![put(10, 6)],
        })?;
        branch.compact_through(Version(6))?;
        let clean = branch.rewrite_excluding(&[KeyId::of(&[6; 8])].into())?;
        let restored = InstantSeriesManifest::decode_standalone(&clean.encode_standalone()?)?;
        let live = restored.live_samples(&key, Version(6), |_| false)?;
        assert!(!live.contains_key(&10));
        assert_eq!(live[&50].0, Version(1));
        assert_eq!(live[&20].0, Version(2));
        Ok(())
    }

    #[test]
    fn restored_line_rejects_an_undone_origin_inside_a_later_packed_block() -> Result<()> {
        use crate::history::RestoreRecord;
        use rtdb_typed_model::{
            filter::{Predicate, ValidSelect}, query::{Query, Shape}, read::series::Purpose, workspace::Workspace,
        };
        use rtdb_domain::scope::RowAccess;
        let first = put(-10, 1);
        let key = InstantSeriesKey::new(first.table.table_ref(), first.place.clone(), first.series_id.clone());
        let query = Query {
            predicate: Predicate { table: first.table.clone(), places: [vec![1]].into(), families: Default::default(),
                valid: ValidSelect::All, filter: None },
            shape: Shape::InstantSeries { reduction: None, direction: rtdb_typed_model::query::SeriesDirection::Ascending, ids: [vec![2]].into(), prefix: None, limit: 1, after: None },
            staged: Default::default(), section_after: None,
        };
        let tx = |v, mut edits: Vec<Edit>| {
            for edit in &mut edits {
                if let Op::Put(row) = &mut edit.op { row.accepted_micros = Some(v as i64); }
            }
            InstantSeriesDelta { version: Version(v), registrations: vec![key.table.clone()],
                edits }
        };
        let original = InstantSeriesManifest::replay(&[
            tx(1, vec![first.clone(), put(20, 2)]), tx(2, vec![put(10, 3)]),
            tx(3, vec![Edit { op: Op::Point(20), ..first.clone() }, put(30, 4)]),
            tx(4, vec![put(-10, 5), put(40, 6)]),
        ])?;
        let cut = |v| TimedCut { basis: Cut::new([1; 16], v), system_time: Timestamp(v as i64) };
        let raise = |v| crate::history::control_section(&crate::sections::HistoryFloorRaised { position: Version(v), time: v as i64 });
        let reopen = |head: &DbHead| DbHead::restore(&head.snapshots()?, &crate::catalog::roots::base_inventory());
        let head = DbHead::genesis([1; 16]).advance(cut(4))?.with_instant_series(original.clone());
        let mut future = original.clone();
        let block = future.series.get_mut(&key).unwrap().blocks.last_mut().unwrap();
        block.retract_at(Version(5), [0].into_iter().collect())?;
        let detached = InstantSeriesManifest::decode_standalone(&future.encode_standalone()?)?;
        assert!(reopen(&head.with_instant_series(detached.clone())).is_err());
        let fifth = head.advance(cut(5))?;
        assert!(reopen(&fifth.with_instant_series(detached)).is_err());
        let justified = fifth.apply_instant_series_delta(&tx(5, vec![Edit { op: Op::Point(-10), ..first.clone() }]))?;
        reopen(&justified)?;
        let raised = head.fold_control(&raise(3), 5)?;
        assert!(reopen(&raised.with_instant_series(original.clone())).is_err());
        assert!(reopen(&raised.with_instant_series(InstantSeriesManifest::default())).is_err());
        let packed = reopen(&raised)?;
        let mut wire = super::super::encode_manifest_proto(packed.instant_series())?;
        wire.events.rotate_right(2);
        assert!(super::super::decode_manifest_proto(wire).is_err());
        let marker = |position| RestoreRecord {
            position, cap: Timestamp(position as i64), at: 6, marker_commit: Some(Timestamp(6)),
            through: 5, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        };
        assert!(packed.restored(marker(2)).is_err());
        let branch = packed.restored(marker(3))?.advance(cut(6))?;
        let correction = tx(7, vec![put(-10, 7), put(15, 8)]);
        let mut reference = original.through(Version(3))?;
        reference.apply_delta(&correction)?;
        let corrected = branch.advance(cut(7))?.apply_instant_series_delta(&correction)?;
        let purge = [KeyId::of(&[7; 8])].into();
        reference = reference.rewrite_excluding(&purge)?;
        assert!(corrected.instant_series().close_at(Version(3), &purge).is_err());
        let clean = corrected.advance(cut(8))?.with_instant_series(corrected.instant_series().close_at(Version(8), &purge)?.0);
        let restored = reopen(&clean)?;
        assert!(restored.check_not_undone(4).is_err());
        assert!(restored.check_not_undone(3).is_ok());
        assert!(restored.check_retained_version(Version(2)).is_err());
        let actual = restored.instant_series();
        reference.events.retain(|v, _| *v >= Version(3));
        assert_eq!(actual.events, reference.events);
        assert_eq!(actual.events[&Version(3)].keys().nth(1), Some(&1));
        assert_eq!(actual.events[&Version(7)][&0].op, Op::Point(-10));
        assert_eq!(actual.events[&Version(7)].keys().nth(1), Some(&1));
        for at in [Version(3), Version(6), Version(7), Version(8)] {
            let expected = reference.live_samples(&key, at, |_| false)?;
            assert_eq!(actual.live_samples(&key, at, |_| false)?, expected);
            let read = |manifest: &InstantSeriesManifest, purpose| manifest.select_samples(
                &query, at, Timestamp(8), RowAccess::All, None, |_| false, &mut Workspace::unlimited(), purpose);
            let issued = read(&reference, Purpose::Record)?;
            assert_eq!(read(actual, Purpose::Record)?, issued);
            let replay = read(actual, Purpose::Replay)?;
            assert_eq!(replay.digest, issued.digest);
            assert_eq!(replay.erasure, issued.erasure);
        }
        let live = actual.live_samples(&key, Version(8), |_| false)?;
        assert_eq!(live.keys().copied().collect::<Vec<_>>(), [10, 15, 30]);
        assert_eq!(live[&10].0, Version(2));
        let sealed = clean.fold_control(&raise(7), 9)?;
        let repacked = reopen(&sealed)?;
        for at in [Version(7), Version(8)] {
            assert_eq!(repacked.instant_series().live_samples(&key, at, |_| false)?,
                reference.live_samples(&key, at, |_| false)?);
        }
        let mut bad = repacked.instant_series().clone();
        let store = bad.series.get_mut(&key).unwrap();
        let last = store.blocks.last_mut().unwrap();
        assert_eq!(last.created_at, Version(7));
        let mut rows = last.versioned_samples(|_| Ok(()))?;
        rows.iter_mut().find(|(_, row)| row.at_micros == 15).unwrap().0 = Version(4);
        let (origins, samples): (Vec<_>, Vec<_>) = rows.into_iter().map(|(v, s)| (v.0 as i64, s)).unzip();
        let mut forged = PersistedTimeSeriesBlock::from_versioned_samples(last.created_at, &samples, origins)?;
        forged.retractions = last.retractions.clone();
        *last = forged;
        let detached = InstantSeriesManifest::decode_standalone(&bad.encode_standalone()?)?;
        assert!(reopen(&sealed.with_instant_series(detached)).is_err());
        Ok(())
    }

    #[test]
    fn selected_feed_requires_every_creation_and_its_first_physical_mask() -> Result<()> {
        use rtdb_format::timeseries::VersionedRetractions;
        let first = put(20, 1);
        let key = InstantSeriesKey::new(first.table.table_ref(), first.place.clone(), first.series_id.clone());
        let point = |at| Edit { op: Op::Point(at), ..first.clone() };
        let mut source = InstantSeriesManifest::new();
        for (i, edits) in [
            vec![first.clone(), put(40, 2)],
            vec![put(10, 3), point(20), put(30, 4), point(30), put(30, 5)],
            vec![point(40)],
            vec![point(40), put(50, 6)],
        ].into_iter().enumerate() {
            source.apply_delta(&InstantSeriesDelta {
                version: Version(i as u64 + 1), registrations: vec![key.table.clone()], edits,
            })?;
        }
        let head = DbHead::genesis([1; 16]).advance(TimedCut {
            basis: Cut::new([1; 16], 4), system_time: Timestamp(4),
        })?.with_instant_series(source.clone());
        let raised = head.fold_control(&crate::history::control_section(
            &crate::sections::HistoryFloorRaised { position: Version(2), time: 2 }), 5)?;
        let reopen = |image| DbHead::restore(&raised.with_instant_series(image).snapshots()?,
            &crate::catalog::roots::base_inventory());
        let good = raised.instant_series();
        let recovered = reopen(good.clone())?;
        let blocks = recovered.instant_series().series[&key].blocks();
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0].retractions.base().iter().collect::<Vec<_>>(), [1]);
        assert_eq!(blocks[0].retractions.deltas()[0].1.iter().collect::<Vec<_>>(), [3]);
        for at in [Version(2), Version(3), Version(4)] {
            assert_eq!(recovered.instant_series().live_samples(&key, at, |_| false)?,
                source.live_samples(&key, at, |_| false)?);
        }
        for (sealed, displaced, at) in [(0, 3, 3), (1, 2, 3), (1, 3, 4)] {
            let mut bad = good.clone();
            let mut masks = VersionedRetractions::new([sealed].into_iter().collect());
            masks.record_delta(Version(at), [displaced].into_iter().collect());
            bad.series.get_mut(&key).unwrap().blocks[0].retractions = masks.into();
            assert!(reopen(bad).is_err());
        }
        let mut missing = good.clone();
        missing.series.get_mut(&key).unwrap().blocks.pop();
        assert!(reopen(missing.clone()).is_err());
        missing.series = Default::default();
        assert!(reopen(missing.clone()).is_err());
        // A self-consistent substitution of both sources needs an external root binding.
        missing.events = Default::default();
        reopen(missing)?;
        let mut wrong_last = good.clone();
        *wrong_last.events.get_mut(&Version(2)).unwrap().get_mut(&4).unwrap() = put(30, 4);
        assert!(reopen(wrong_last).is_err());
        let purged = good.rewrite_excluding(&[KeyId::of(&[6; 8])].into())?;
        assert_eq!(reopen(purged)?.instant_series().series[&key].blocks().len(), 1);
        Ok(())
    }

    #[test]
    fn the_read_floor_settles_the_edits_before_it_without_a_raise() -> Result<()> {
        let first = put(10, 1);
        let key = InstantSeriesKey::new(first.table.table_ref(), first.place.clone(), first.series_id.clone());
        let point = |at| Edit { op: Op::Point(at), ..first.clone() };
        let cut = |v: u64| TimedCut { basis: Cut::new([1; 16], v), system_time: Timestamp(v as i64 * 10) };
        let reopen = |head: &DbHead| DbHead::restore(&head.snapshots()?, &crate::catalog::roots::base_inventory());
        let mut head = DbHead::genesis([1; 16]);
        for (version, edits) in [(1, vec![put(10, 1), put(20, 2)]), (3, vec![point(10)]), (5, vec![put(30, 3)]), (8, vec![point(20)])] {
            head = head.advance(cut(version))?.apply_instant_series_delta(&InstantSeriesDelta {
                version: Version(version), registrations: vec![key.table.clone()], edits,
            })?;
        }
        let whole = head.instant_series().clone();
        let left = |head: &DbHead| head.instant_series().events.keys().map(|at| at.0).collect::<Vec<_>>();
        // (the floor, the oldest cut that is still answered, the commits whose edits stay)
        for (floor, oldest, edits) in [
            (10, 0, vec![1, 3, 5, 8]), (30, 1, vec![1, 3, 5, 8]), (31, 3, vec![3, 5, 8]), (50, 3, vec![3, 5, 8]),
            (75, 5, vec![5, 8]), (81, 8, vec![8]), (900, 8, vec![8]),
        ] {
            let settled = reopen(&head.compact_below(Timestamp(floor))?)?;
            let series = settled.instant_series();
            assert_eq!((series.retained_floor(), left(&settled)), (Version(oldest), edits), "{floor}");
            for at in oldest.max(1)..=8 {
                assert_eq!(series.live_samples(&key, Version(at), |_| false)?, whole.live_samples(&key, Version(at), |_| false)?);
            }
            assert_eq!(settled.compact_below(Timestamp(floor))?.instant_series(), series, "the same floor settles nothing more");
        }

        let settled = head.compact_below(Timestamp(75))?;
        // A raise below the settled edits changes no series, and one above them settles more.
        let raise = |v: u64| crate::history::control_section(&crate::sections::HistoryFloorRaised { position: Version(v), time: v as i64 * 10 });
        assert_eq!(settled.fold_control(&raise(2), 9)?.instant_series(), settled.instant_series());
        assert_eq!(reopen(&settled.fold_control(&raise(7), 9)?)?.instant_series().retained_floor(), Version(7));

        // The mark of an erase goes with the edits before it.
        let (series, _) = head.advance(cut(9))?.instant_series().close_at(Version(9), &[KeyId::of(&[1; 8])].into())?;
        let erased = head.advance(cut(9))?.with_instant_series(series).advance(cut(11))?
            .apply_instant_series_delta(&InstantSeriesDelta { version: Version(11), registrations: vec![], edits: vec![point(30)] })?;
        assert_eq!(erased.compact_below(Timestamp(110))?.instant_series().erased_at(&key.table), Some(Version(9)));
        assert_eq!(erased.compact_below(Timestamp(111))?.instant_series().erased_at(&key.table), None);
        Ok(())
    }

    #[test]
    fn block_lookup_follows_rewind_and_partial_purge() -> Result<()> {
        let first = put(-1, 1);
        let key = InstantSeriesKey::new(first.table.table_ref(), first.place.clone(), first.series_id.clone());
        let mut history = InstantSeriesManifest::replay(&[
            InstantSeriesDelta { version: Version(1), registrations: vec![key.table.clone()],
                edits: vec![first, put(3, 2)] },
            InstantSeriesDelta { version: Version(2), registrations: vec![],
                edits: vec![put(5, 3)] },
        ])?;
        history.rewind(Version(1))?;
        let mut clean = history.rewrite_excluding(&[KeyId::of(&[1; 8])].into())?;
        assert_eq!(clean.series[&key].blocks().len(), 1);
        clean.apply_delta(&InstantSeriesDelta { version: Version(3), registrations: vec![],
            edits: vec![Edit { op: Op::Point(3), ..put(3, 2) }] })?;
        assert!(clean.live_samples(&key, Version(3), |_| false)?.is_empty());
        Ok(())
    }

    #[test]
    fn packed_page_requires_its_own_peak_but_covered_replay_needs_no_block() -> Result<()> {
        use rtdb_typed_model::{
            filter::{Predicate, ValidSelect}, query::{Query, Shape}, read::series::Purpose, workspace::Workspace,
        };
        use rtdb_domain::scope::RowAccess;
        let mut large = put(100, 3);
        if let Op::Put(row) = &mut large.op { row.value = vec![8; 65536]; }
        let query = Query {
            predicate: Predicate { table: large.table.clone(), places: [vec![1]].into(), families: Default::default(),
                valid: ValidSelect::All, filter: None },
            shape: Shape::InstantSeries { reduction: None, direction: rtdb_typed_model::query::SeriesDirection::Ascending, ids: [vec![2]].into(), prefix: None, limit: 1, after: None },
            staged: Default::default(), section_after: None,
        };
        let source = InstantSeriesManifest::replay(&[
            InstantSeriesDelta { version: Version(1), registrations: vec![large.table.table_ref()],
                edits: vec![large] },
            InstantSeriesDelta { version: Version(2), registrations: vec![],
                edits: vec![put(-10, 1), put(0, 2)] },
        ])?;
        let mut packed = source.clone();
        packed.compact_through(Version(2))?;
        let packed = InstantSeriesManifest::decode_standalone(&packed.encode_standalone()?)?;
        let read = |manifest: &InstantSeriesManifest, purpose, budget: &mut Workspace|
            manifest.select_samples(&query, Version(2), Timestamp(2), RowAccess::All, None, |_| false, budget, purpose);
        let mut small = Workspace::unlimited();
        let issued = read(&source, Purpose::Record, &mut small)?;
        let mut large = Workspace::unlimited();
        let again = read(&packed, Purpose::Record, &mut large)?;
        assert!(small.peak() < large.peak());
        assert!(read(&packed, Purpose::Record, &mut Workspace::new(large.peak() - 1)).is_err());
        for manifest in [&source, &packed] {
            let page = read(manifest, Purpose::Record, &mut Workspace::new(large.peak()))?;
            let replay = read(manifest, Purpose::Replay, &mut Workspace::new(small.peak()))?;
            for selection in [page, replay] {
                assert_eq!(selection.digest, issued.digest);
                assert_eq!(selection.erasure, issued.erasure);
            }
        }
        assert_eq!(again, issued);
        Ok(())
    }

    #[test]
    fn settled_runs_keep_origins_masks_and_holds_after_recovery() -> Result<()> {
        let first = put(10, 1);
        let key = InstantSeriesKey::new(first.table.table_ref(), first.place.clone(), first.series_id.clone());
        let remove = |op| Edit { op, ..first.clone() };
        let mut original = InstantSeriesManifest::new();
        for (i, edits) in [
            vec![first.clone(), put(30, 2), put(50, 3)],
            vec![put(20, 4), put(40, 5)],
            vec![remove(Op::Point(30))],
            vec![remove(Op::Span { from: 10, to: Some(40) })],
            vec![put(30, 6)],
        ].into_iter().enumerate() {
            original.apply_delta(&InstantSeriesDelta {
                version: Version(i as u64 + 1), registrations: vec![key.table.clone()], edits,
            })?;
        }
        let mut packed = original.clone();
        packed.compact_through(Version(3))?;
        assert!(packed.through(Version(2)).is_err());
        let before = packed.clone();
        assert!(packed.rewind(Version(2)).is_err());
        assert_eq!(packed, before);
        let recovered = InstantSeriesManifest::decode_standalone(&packed.encode_standalone()?)?;
        assert_eq!(recovered.series[&key].blocks().len(), 2);
        for at in [Version(3), Version(4), Version(5)] {
            let expected = original.live_samples(&key, at, |_| false)?;
            assert_eq!(recovered.live_samples(&key, at, |_| false)?, expected);
            assert_eq!(recovered.through(at)?.live_samples(&key, at, |_| false)?, expected);
        }
        let units = [KeyId::of(&[1; 8])].into();
        assert_eq!(recovered.rewrite_excluding(&units)?.live_samples(&key, Version(3), |_| false)?,
            original.rewrite_excluding(&units)?.live_samples(&key, Version(3), |_| false)?);
        Ok(())
    }

    #[test]
    fn native_page_skips_large_unrelated_blocks_and_refuses_a_required_block() -> Result<()> {
        use rtdb_typed_model::{
            filter::{Predicate, ValidSelect}, query::{Query, Shape}, read::series::Purpose, workspace::Workspace,
        };
        use rtdb_domain::scope::RowAccess;
        let mut large = put(100, 1);
        if let Op::Put(row) = &mut large.op { row.value = vec![8; 65536]; }
        let query = Query {
            predicate: Predicate { table: large.table.clone(), places: [vec![1]].into(), families: Default::default(),
                valid: ValidSelect::All, filter: None },
            shape: Shape::InstantSeries { reduction: None, direction: rtdb_typed_model::query::SeriesDirection::Ascending, ids: [vec![2]].into(), prefix: None, limit: 1, after: None },
            staged: Default::default(), section_after: None,
        };
        let mut history = InstantSeriesManifest::default();
        for (i, edit) in [large, put(10, 2), put(20, 3)].into_iter().enumerate() {
            history.apply_delta(&InstantSeriesDelta { version: Version(i as u64 + 1),
                registrations: vec![edit.table.table_ref()], edits: vec![edit] })?;
        }
        let read = |purpose| history.select_samples(&query, Version(3), Timestamp(1), RowAccess::All, None,
            |_| false, &mut Workspace::new(8192), purpose);
        assert!(read(Purpose::Page)?.digest.is_none());
        let recorded = read(Purpose::Record)?;
        assert_eq!(recorded.digest, read(Purpose::Replay)?.digest);
        assert!(recorded.erasure.intersects(|unit| *unit == KeyId::of(&[1; 8]), |_, _| false));
        let recovered = InstantSeriesManifest::decode_standalone(&history.encode_standalone()?)?;
        let mut units = Workspace::new(128);
        let replay = recovered.select_samples(&query, Version(3), Timestamp(1), RowAccess::All, None,
            |_| false, &mut units, Purpose::Replay)?;
        assert_eq!(recorded.digest, replay.digest);
        assert_eq!(units.peak(), 128);
        assert_eq!(recorded.erasure, replay.erasure);
        assert!(recovered.select_samples(&query, Version(2), Timestamp(1), RowAccess::All, None,
            |_| false, &mut Workspace::new(8192), Purpose::Replay).is_err());
        let closed = |unit: &KeyId| *unit == KeyId::of(&[1; 8]);
        let mut remaining = Workspace::new(96);
        let restricted = recovered.select_samples(&query, Version(3), Timestamp(1), RowAccess::All, None,
            closed, &mut remaining, Purpose::Replay)?;
        assert_eq!(remaining.peak(), 96);
        assert_ne!(restricted.digest, recorded.digest);
        assert!(!restricted.erasure.intersects(closed, |_, _| false));
        assert!(recovered.select_samples(&query, Version(3), Timestamp(1), RowAccess::All, None,
            closed, &mut Workspace::new(95), Purpose::Replay).is_err());
        assert!(recovered.select_samples(&query, Version(2), Timestamp(1), RowAccess::All, None,
            closed, &mut Workspace::new(8192), Purpose::Replay).is_err());
        let mut staged = query.clone();
        staged.staged.instant_series.push(put(30, 4));
        let issued = history.select_samples(&staged, Version(3), Timestamp(1), RowAccess::All, None,
            |_| false, &mut Workspace::new(8192), Purpose::Record)?;
        let reopened = recovered.select_samples(&staged, Version(3), Timestamp(1), RowAccess::All, None,
            |_| false, &mut Workspace::new(8192), Purpose::Replay)?;
        assert_ne!(issued.digest, recorded.digest);
        assert_eq!(issued.digest, reopened.digest);
        assert_eq!(issued.erasure, reopened.erasure);
        for byte in [1, 4] {
            assert!(reopened.erasure.intersects(|u| *u == KeyId::of(&[byte; 8]), |_, _| false));
        }
        assert!(recovered.select_samples(&staged, Version(2), Timestamp(1), RowAccess::All, None,
            |_| false, &mut Workspace::new(8192), Purpose::Replay).is_err());
        staged.staged.instant_series.push(put(100, 5));
        let replaced = recovered.select_samples(&staged, Version(3), Timestamp(1), RowAccess::All, None,
            |u| *u == KeyId::of(&[1; 8]), &mut Workspace::new(8192), Purpose::Replay)?;
        assert!(!replaced.erasure.intersects(|u| *u == KeyId::of(&[1; 8]), |_, _| false));
        assert!(replaced.erasure.intersects(|u| *u == KeyId::of(&[5; 8]), |_, _| false));
        let mut hidden = query.clone();
        hidden.predicate.valid = ValidSelect::At(100);
        let labels = [vec![2]].into();
        assert!(history.select_samples(&hidden, Version(3), Timestamp(1), RowAccess::Labels(&labels),
            Some("label"), |_| false, &mut Workspace::new(8192), Purpose::Page).is_ok());
        let mut masked = query.clone();
        let mut removal = put(100, 1);
        removal.op = Op::Span { from: 21, to: None };
        masked.staged.instant_series.push(removal);
        let selected = history.select_samples(&masked, Version(3), Timestamp(1), RowAccess::All, None,
            |_| false, &mut Workspace::new(8192), Purpose::Record)?;
        assert_eq!(restricted.digest, selected.digest);
        assert_eq!(restricted.erasure, selected.erasure);
        Ok(())
    }
}

impl super::PersistedTimeSeriesStore {
    /// Pack settled transaction blocks in creation order. A repeated start
    /// begins another run so retained holds keep both incarnations.
    pub(super) fn merge_settled(&self, cut: super::BlockCut, floor: Version) -> Result<Self> {
        super::admit_cut(cut.floor, floor)?;
        // The read floor rises with each root. A series that it reaches nothing new of keeps its blocks, and none is decoded.
        let reached = |block: &PersistedTimeSeriesBlock| sample_retention_step::reached(
            block.created_at.0, cut.floor, floor.0, block.retractions.deltas().first().map(|(at, _)| at.0),
        );
        if !self.blocks.iter().any(reached) {
            let mut store = self.clone();
            store.compact_through(floor);
            return Ok(store);
        }
        self.pack_settled(floor, super::BlockCut { floor: floor.0, ..cut })
    }

    fn pack_settled(&self, floor: Version, cut: super::BlockCut) -> Result<Self> {
        let mut output = Self::default();
        let mut run = Run::new();
        let mut upper = floor;
        for block in self.blocks.iter() {
            if !sample_retention_step::is_settled(block.created_at.0, floor.0) {
                output.append_run(upper, run.take(), cut)?;
                output.append_registered(block.clone(), Version(0), cut)?;
                continue;
            }
            let bytes = self.inline.get(&block.created_at).ok_or_else(|| invalid("Missing inline block extent"))?.packing_bytes;
            let load = Load { rows: block.row_count, bytes };
            match run.load().place(load) {
                Place::Joins => {}
                Place::Opens => output.append_run(upper, run.take(), cut)?,
                Place::Alone => {
                    output.append_run(upper, run.take(), cut)?;
                    let mut retained = block.clone();
                    retained.compact_through(floor);
                    output.append_registered(retained, Version(0), cut)?;
                    continue;
                }
            }
            let slots = block.transaction_slots()?.into_iter().map(|slot| (slot.1.at_micros, slot)).collect();
            if let Err(slots) = run.join(load, slots) {
                output.append_run(upper, run.take(), cut)?;
                run.join(load, slots).map_err(|_| invalid("Repeated start in settled transaction run"))?;
            }
            upper = block.created_at;
        }
        output.append_run(upper, run.take(), cut)?;
        output.reuse_blocks(self);
        Ok(output)
    }

    fn append_run(&mut self, upper: Version, run: BTreeMap<i64, (Version, Sample, SlotEnd)>, cut: super::BlockCut) -> Result<()> {
        if run.is_empty() { return Ok(()); }
        self.append_registered(PersistedTimeSeriesBlock::from_slots(upper, Version(cut.floor), run.into_values())?, Version(0), cut)
    }
}
