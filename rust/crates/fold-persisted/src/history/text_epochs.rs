//! Authenticated section statistics, retained independently of a posting file's lifetime.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bincode::Options;
use prost::Message;
use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LedgerBoundary, LedgerTarget};
use rtdb_index::{projection::VersionId, section::SectionKey};
use rtdb_text_epochs::epochs::{ErasePartition, OwnerPartial, PlaceEpochs, PublishedCorrection, SourceDeltas, SourceErase, changed_rows};
use rtdb_storage_encoding::{coord::{TimedCut, Version}, id::Iid, keyed_index::{Noted, list_under, relist, renote}, schema::{Schema, SchemaId}};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use super::DbHead;
use crate::named_cut::{decided_over, goes_on};
#[cfg(test)]
use super::HistoryCorrection;
use crate::{proto, schemas::{TEXT_EPOCHS_SNAPSHOT_ID, TEXT_EPOCHS_SNAPSHOT_NAME}, sections::{TextEraseCorrections, TextEraseSources}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erase_path;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_epochs_step;

use erase_path::{ErasePath, InheritedPath, erase_path, inherited_erase_path, kept_in_shares, same_place};

/// Where a partial an owner holds of a place came from (SHARD-v2 R57 §3.1): the giver's shard and the version of the `Place`
/// that moved it to this owner. Never the shard alone, so a round trip of the same shards never overwrites one absorption
/// with another.
pub type PartialOrigin = (u32, u64);

/// Where an owner's partial of a place lies in its register (SHARD-v2 R57 §3.1): projection, place, and `None` for the owner's
/// own partial or the origin of one it absorbed.
type PartialKey = (SectionKey, Vec<u8>, Option<PartialOrigin>);

/// Where a signed historical correction lies (SHARD-v2 R57 §3.1, R51): projection, place, the version of the erase that made it,
/// and the owner shard that authored it. The owner is fixed when the correction is authored and travels with it, so a partial
/// that changes hands never gives the correction a second identity.
pub type CorrectionKey = (SectionKey, Vec<u8>, u64, u32);

/// The text partials a head holds at the places a handoff names (SHARD-v2 R57 §3.1): each exact signed partial by projection
/// and place, with `None` for the head's own partial and the origin of each it absorbed.
#[cfg(test)]
pub type MovedTextPartials = Vec<(SectionKey, Vec<u8>, Option<PartialOrigin>, Arc<OwnerPartial>)>;

/// The epoch sets a head holds at the places a handoff names, by projection and place: a whole place's set, or a shared place's
/// published history (SHARD-v2 ix-stats, R27, R57 §3.1).
#[cfg(test)]
pub type MovedTextEpochs = Vec<(SectionKey, Vec<u8>, Arc<PlaceEpochs>)>;

/// Numeric evidence for the freshly reflected subjects of an inherited mask.
/// Affected tables also include legacy or restored projections whose source histories are unavailable.
pub struct InheritedTextErase {
    pub corrections: TextEraseCorrections,
    pub affected_tables: BTreeSet<TableRef>,
}

/// The erase marks an inherited mask holds for one row (SHARD-v2 R57 §3.1, R51): the latest whole-subject mark covering every
/// version at or below it, and the versions named exactly.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InheritedEraseMarks {
    pub through: Option<EraseMark>,
    pub exact: BTreeSet<EraseMark>,
}

/// The subjects of an inherited mask, keyed by issuer slot in the record's prefix list, table and iid.
/// Replay uses the applying version and the same lineage as the owner that holds the source records.
pub type MaskedTextSubjects = BTreeMap<(u32, TableRef, Iid), InheritedEraseMarks>;

/// The text subjects of a mask reflecting one issuer's suffix.
pub fn masked_text_subjects(suffix: &[ErasedSubjects]) -> MaskedTextSubjects {
    let mut selected = MaskedTextSubjects::new();
    record_masked_text_subjects(&mut selected, 0, suffix);
    selected
}

/// Adds the subjects of the suffix at `issuer_slot` in the same record's prefix list.
pub fn record_masked_text_subjects(selected: &mut MaskedTextSubjects, issuer_slot: u32, suffix: &[ErasedSubjects]) {
    for subjects in suffix {
        for (table, rows) in &subjects.tables {
            for (&iid, &ordinal) in rows {
                let mark = EraseMark { time: subjects.t_e, version: subjects.version, ordinal };
                let through = &mut selected.entry((issuer_slot, table.clone(), iid)).or_default().through;
                *through = (*through).max(Some(mark));
            }
        }
        for (table, rows) in &subjects.versions {
            for (&iid, versions) in rows {
                selected.entry((issuer_slot, table.clone(), iid)).or_default().exact.extend(versions);
            }
        }
    }
}

impl InheritedEraseMarks {
    fn retired(&self, head: &DbHead, issuer: [u8; 16], held: &[VersionId]) -> BTreeSet<VersionId> {
        let whole = self.through.map(|mark| LedgerBoundary {
            issuer, version: Version(mark.version), time: mark.time,
            target: LedgerTarget::Whole { ordinal: mark.ordinal },
        });
        let shared = head.shared_ancestor_through(issuer);
        held.iter().copied().filter(|version| {
            let source = EraseMark { time: Timestamp(version.system_from), version: version.version, ordinal: version.ordinal };
            whole.as_ref().is_some_and(|boundary| head.ledger_erase_slot(boundary, source).is_some())
                || (shared.is_some_and(|through| source.version <= through) && self.exact.contains(&source))
        }).collect()
    }

    pub(crate) fn within_prefix(&self, through: u64) -> bool {
        self.through.is_none_or(|mark| text_epochs_step::mark_within_prefix(mark.version, through))
            && self.exact.iter().all(|mark| text_epochs_step::mark_within_prefix(mark.version, through))
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct TextEpochs {
    images: imbl::OrdMap<(SectionKey, Vec<u8>), Arc<PlaceEpochs>>,
    by_place: imbl::OrdMap<(TableRef, Vec<u8>), imbl::OrdSet<SectionKey>>,
    by_iid: imbl::OrdMap<(TableRef, Iid), imbl::OrdSet<(SectionKey, Vec<u8>)>>,
    /// The named places that count nothing now, by the time from which they do.
    resting: imbl::OrdSet<(Timestamp, (SectionKey, Vec<u8>))>,
    // Older or rewound checkpoints have no complete live source evidence.
    unbacked: imbl::OrdSet<(SectionKey, Vec<u8>)>,
    /// The exact signed partials this owner holds of places several shards own (SHARD-v2 R57 §3.1), by projection, place and
    /// origin: `None` for its own, into which the deltas of the rows at its cells fold, and the origin (giver shard, `Place`
    /// version) of each it absorbed from a giver of its last cell of a place. A register apart from `images`, where a shared
    /// place keeps only its published history, at the owner of its anchor cell: a partial is never published, banded or read
    /// as a place's statistic, and a history never takes a delta.
    partials: imbl::OrdMap<PartialKey, Arc<OwnerPartial>>,
    /// The signed historical corrections the owners of split places owe their anchors (SHARD-v2 R57 §3.1, R51): what an erase's
    /// subtraction from an owner's partial corrects of the samples published before it, authored once at the owner and read by
    /// the anchor at its next sample. Kept until the history floor passes the decision.
    owed: imbl::OrdMap<CorrectionKey, Arc<PublishedCorrection>>,
    /// The anchor's settle-once ledger of the corrections it applied, by the version of the sample that applied each: a
    /// correction it holds is never applied again, whichever owner's head still shows it owed. It moves with the history.
    settled: imbl::OrdMap<CorrectionKey, Version>,
}

/// When the image of a named place began to count nothing, and whether an image has no complete live source evidence.
/// A shared place's published history holds no sources by design: its rows' records are the owners' partials'
/// (SHARD-v2 R57 §3.1), so it is never an unbacked checkpoint.
fn noted(place: &[u8], image: Option<&PlaceEpochs>) -> Noted<Timestamp> {
    Noted {
        at: image.filter(|_| !place.is_empty()).and_then(PlaceEpochs::resting_since),
        marked: image.is_some_and(|image| {
            text_epochs_step::noted_is_unbacked(image.has_live_source_history(), image.is_history())
        }),
    }
}

impl TextEpochs {
    fn from_images(images: impl IntoIterator<Item = ((SectionKey, Vec<u8>), Arc<PlaceEpochs>)>) -> Self {
        let mut out = Self::default();
        for ((key, place), image) in images {
            out.replace(key, place, image);
        }
        out
    }

    fn replace(&mut self, key: SectionKey, place: Vec<u8>, set: Arc<PlaceEpochs>) {
        let previous = self.images.get(&(key.clone(), place.clone()));
        let changed: BTreeSet<_> = previous.into_iter().flat_map(|set| set.source_iids())
            .chain(set.source_iids()).collect();
        self.insert(key, place, set, changed);
    }

    /// Holds `set` as the counts of `place` under `key`.
    ///
    /// The address holds the place in clear, so it is not kept once every row version counted there is erased. Without it a
    /// read at any cut takes exact statistics, an answer that rests on the counts is stale, and the next write counts the rows
    /// of the place. The empty place names nobody and stays.
    fn insert(&mut self, key: SectionKey, place: Vec<u8>, set: Arc<PlaceEpochs>, changed: impl IntoIterator<Item = [u8; 16]>) {
        if set.is_emptied() && !place.is_empty() { return self.remove(&key, &place); }
        let address = (key, place);
        self.index_sources(&address, Some(&set), changed);
        list_under(&mut self.by_place, (address.0.table.clone(), address.1.clone()), &address.0, true);
        let was = self.noted(&address);
        renote(&mut self.resting, &mut self.unbacked, &address, was, noted(&address.1, Some(&set)));
        self.images.insert(address, set);
    }

    fn remove_image(&mut self, key: SectionKey, place: Vec<u8>) {
        let address = (key, place);
        let was = self.noted(&address);
        renote(&mut self.resting, &mut self.unbacked, &address, was, noted(&address.1, None));
        if let Some(removed) = self.images.remove(&address) {
            self.index_sources(&address, None, removed.source_iids().collect::<BTreeSet<_>>());
        }
    }

    /// What `resting` and `unbacked` say of the image at `address`.
    fn noted(&self, address: &(SectionKey, Vec<u8>)) -> Noted<Timestamp> {
        noted(&address.1, self.images.get(address).map(Arc::as_ref))
    }

    /// Drops the named places that have counted nothing since a time before `horizon` or a version up to `floor`.
    fn retire_resting(&mut self, horizon: Timestamp, floor: Version) {
        let retired: Vec<_> = self.resting.iter().take_while(|(since, address)| {
            *since < horizon || self.images.get(address).is_some_and(|held| held.through() <= floor)
        }).map(|(_, address)| address.clone()).collect();
        for (key, place) in retired { self.remove(&key, &place); }
    }

    fn retire_unbacked(&mut self) {
        for (key, place) in self.unbacked.clone() { self.remove(&key, &place); }
    }

    /// Removes the set of `place` under `key`, with its locality and source entries.
    fn remove(&mut self, key: &SectionKey, place: &[u8]) {
        list_under(&mut self.by_place, (key.table.clone(), place.to_vec()), key, false);
        self.remove_image(key.clone(), place.to_vec());
    }

    fn index_sources(
        &mut self, address: &(SectionKey, Vec<u8>), set: Option<&PlaceEpochs>, changed: impl IntoIterator<Item = [u8; 16]>,
    ) {
        let sources = changed.into_iter().map(|iid| (address.0.table.clone(), Iid(iid))).collect();
        relist(&mut self.by_iid, address, sources, |(_, iid): &(TableRef, Iid)| {
            set.is_some_and(|epochs| epochs.source_versions(iid.0).next().is_some())
        });
    }

    /// Takes the statistics back to `cap`. A named place that counted nothing there leaves, because the time rule
    /// ([`Self::retire_resting`]) has no time for it, and an erase may never name it.
    pub(crate) fn rewind(&mut self, cap: Version) -> Result<()> {
        let partials = self.partials.iter()
            .map(|(key, partial)| Ok((key.clone(), Arc::new(partial.at_restore_cap(cap)?)))).collect::<Result<_>>()?;
        // A correction authored above the cap, and the sample that settled one, are rewound with the history they corrected.
        let owed = self.owed.iter()
            .filter(|((_, _, decision, _), _)| text_epochs_step::keep_rewound_version(*decision, cap.0))
            .map(|(key, owed)| (key.clone(), Arc::clone(owed))).collect();
        let settled = self.settled.iter()
            .filter(|(_, sample)| text_epochs_step::keep_rewound_version(sample.0, cap.0))
            .map(|(key, sample)| (key.clone(), *sample)).collect();
        *self = Self::from_images(self.images.iter().filter_map(|(key, epochs)| {
            epochs.at_restore_cap(cap).filter(|epochs| key.1.is_empty() || !epochs.sources_count_nothing())
                .map(|epochs| (key.clone(), Arc::new(epochs)))
        }));
        self.partials = partials;
        self.owed = owed;
        self.settled = settled;
        Ok(())
    }

    pub(crate) fn validate(&self, through: Version) -> Result<()> {
        self.images.values().try_for_each(|epochs| epochs.validate(through))?;
        self.partials.values().try_for_each(|partial| partial.validate(through))?;
        if self.owed.keys().any(|(_, _, decision, _)| text_epochs_step::correction_exceeds_through(*decision, through.0))
            || self.settled.values().any(|sample| text_epochs_step::correction_exceeds_through(sample.0, through.0))
        {
            return Err(invalid());
        }
        Ok(())
    }

    /// Drops everything held of `key`, at every place.
    ///
    /// A record that ends the declaration of a projection calls this, because no later write or erase corrects what is held
    /// and its addresses name places in clear. A read at an earlier cut takes exact statistics.
    ///
    /// A record that begins to maintain a projection calls it too. The lease of a stage may have ended before and be taken
    /// again. The writes between the two folded nothing here, so what is held counts rows that are gone and misses rows that
    /// are there, and an overwrite of a row written between them would retract a source that was never counted. The next write
    /// at each place seeds it from its rows, as for a projection never maintained before.
    pub(crate) fn begin(&mut self, key: &SectionKey) {
        let places: Vec<_> = self.images.range((key.clone(), Vec::new())..).take_while(|((held, _), _)| held == key)
            .map(|((_, place), _)| place.clone()).collect();
        for place in places { self.remove(key, &place); }
        let partials: Vec<_> = self.partials.range((key.clone(), Vec::new(), None)..).take_while(|((held, ..), _)| held == key)
            .map(|(at, _)| at.clone()).collect();
        for at in partials { self.partials.remove(&at); }
        let corrections: Vec<_> = self.owed.keys().chain(self.settled.keys()).filter(|(held, ..)| held == key).cloned().collect();
        for at in corrections {
            self.owed.remove(&at);
            self.settled.remove(&at);
        }
    }

    /// Drops the corrections of erases at or below the history floor `floor`: the anchor refuses to apply one there
    /// ([`super::TextSamplePublished`]), so neither side's record of it is consulted again.
    fn compact_corrections(&mut self, floor: Version) {
        if !text_epochs_step::compact_floor_active(floor.0) { return; }
        let below = |key: &CorrectionKey| text_epochs_step::correction_below_floor(key.2, floor.0);
        for key in self.owed.keys().filter(|key| below(key)).cloned().collect::<Vec<_>>() { self.owed.remove(&key); }
        for key in self.settled.keys().filter(|key| below(key)).cloned().collect::<Vec<_>>() { self.settled.remove(&key); }
    }

    /// Folds the anchor's sample record `sample` (SHARD-v2 R57 §3.1): the place's published history advanced by it, refused
    /// unless the fold reproduces the history the anchor published. A whole set held of the place until now is the owner's
    /// share: it stays its own partial, and only its history is advanced.
    ///
    /// A place born split holds neither a set nor a history: its first sample starts from the empty history
    /// ([`super::TextSamplePublished::born`]), under `visibility`, the table's.
    pub(crate) fn publish_sample(&mut self, sample: &super::TextSamplePublished, visibility: Option<&str>) -> Result<()> {
        let history = self.resolve_sample_history(sample, visibility)?;
        let settles = self.validate_sample_corrections(sample)?;
        let next = sample.publish(&history)?;
        self.replace(sample.key.clone(), sample.place.clone(), Arc::new(next));
        for key in settles { self.settled.insert(key, sample.sample.basis.version()); }
        self.compact_corrections(sample.floor);
        Ok(())
    }

    fn resolve_sample_history(&mut self, sample: &super::TextSamplePublished, visibility: Option<&str>) -> Result<PlaceEpochs> {
        let address = (sample.key.clone(), sample.place.clone());
        match self.images.get(&address).map(Arc::clone) {
            None => sample.born(visibility),
            Some(held) if held.is_history() => Ok(held.as_ref().clone()),
            Some(held) => {
                let own = (sample.key.clone(), sample.place.clone(), None);
                if !self.partials.contains_key(&own) {
                    self.partials.insert(own, Arc::new(OwnerPartial::of_whole(&held)?));
                }
                Ok(held.history())
            }
        }
    }

    fn validate_sample_corrections(&self, sample: &super::TextSamplePublished) -> Result<Vec<CorrectionKey>> {
        let mut settles = Vec::with_capacity(sample.corrections.len());
        for correction in &sample.corrections {
            let key = (sample.key.clone(), sample.place.clone(), correction.decision, correction.owner);
            let valid = text_epochs_step::sample_correction_valid(
                correction.decision,
                sample.floor.0,
                sample.sample.basis.position(),
                self.settled.contains_key(&key),
            );
            if !valid { return Err(invalid()); }
            settles.push(key);
        }
        Ok(settles)
    }

    /// The projections and places whose own partial holds a source record of the row `iid` of `table` (SHARD-v2 R57 §3.1): where
    /// an inherited erase of the row retires it at a split place. The register holds only the places several shards own, or
    /// owned, so the walk is over those and no set.
    fn partial_locations_of(&self, table: &TableRef, iid: Iid) -> BTreeSet<(SectionKey, Vec<u8>)> {
        self.partials.iter().filter(|((key, _, origin), partial)| {
            key.table == *table && origin.is_none() && partial.source_versions(iid.0).next().is_some()
        }).map(|((key, place, _), _)| (key.clone(), place.clone())).collect()
    }

    /// The partials held of `place` under `key`, own first, then each absorbed one by origin.
    fn partials_at<'a>(&'a self, key: &SectionKey, place: &[u8]) -> impl Iterator<Item = (Option<PartialOrigin>, &'a Arc<OwnerPartial>)> + 'a {
        let lo = (key.clone(), place.to_vec(), None);
        let hi = (key.clone(), place.to_vec(), Some((u32::MAX, u64::MAX)));
        self.partials.range(lo..=hi).map(|((_, _, origin), partial)| (*origin, partial))
    }
}

impl DbHead {
    /// The caller holds this register and the postings under the same authenticated head.
    pub fn text_epochs(&self, key: &SectionKey, place: &[u8]) -> Option<&PlaceEpochs> {
        self.index.text_epochs.images.get(&(key.clone(), place.to_vec())).map(Arc::as_ref)
    }

    /// The retained projections of one logical place, including the projections no longer maintained.
    #[allow(clippy::expect_used, reason = "The directory of a place names only installed checkpoints. A read without one would rank against other statistics.")]
    pub fn text_checkpoints_at<'a>(&'a self, table: &TableRef, place: &'a [u8]) -> impl Iterator<Item = (&'a SectionKey, &'a PlaceEpochs)> + 'a {
        self.index.text_epochs.by_place.get(&(table.clone(), place.to_vec())).into_iter().flatten().map(move |key| {
            (key, self.text_epochs(key, place).expect("a locality indexes an installed checkpoint"))
        })
    }

    pub fn has_unbacked_text_checkpoints(&self, table: &TableRef) -> bool {
        let first = SectionKey { table: table.clone(), identity: [0; 32], generation: 0 };
        self.index.text_epochs.unbacked.range((first, Vec::new())..).next()
            .is_some_and(|(key, _)| key.table == *table)
    }

    /// The retained numeric sources of an exact physical row identity, including retracted versions.
    pub fn text_locations_of(&self, table: &TableRef, iid: Iid) -> impl Iterator<Item = (&SectionKey, &[u8])> {
        self.index.text_epochs.by_iid.get(&(table.clone(), iid)).into_iter().flatten()
            .map(|(key, place)| (key, place.as_slice()))
    }

    pub fn current_text_checkpoint(
        &self, key: &SectionKey, place: &[u8], visibility: Option<&str>,
    ) -> Option<&PlaceEpochs> {
        let marker = self.incarnation_at(self.head().basis.position());
        self.text_epochs(key, place).filter(|epochs| {
            text_epochs_step::checkpoint_is_current(epochs.through().0, marker, epochs.matches_visibility(visibility))
        })
    }

    /// A newly loaded ancestor mask may hide text before the owner can fold its lineage record.
    pub fn admits_text_statistics(&self, table: &TableRef, masks: &rtdb_fold_core::erasure::LineageErasures) -> bool {
        text_epochs_step::admits_text_stats(
            masks.inherits_erase_of(table),
            masks.inherited_through(|ancestor| self.erasure().applied_erase_mask(ancestor)),
        )
    }

    /// Whether some place is counted under both `left` and `right`.
    pub fn counts_text_place_under_both(&self, left: &SectionKey, right: &SectionKey) -> bool {
        let images = &self.index.text_epochs.images;
        images.range((left.clone(), Vec::new())..).take_while(|((held, _), _)| held == left)
            .any(|((_, place), _)| images.contains_key(&(right.clone(), place.clone())))
    }

    /// Forgets the statistics of a text projection that the record at this head begins to maintain or ends
    /// ([`TextEpochs::begin`]).
    pub fn begin_text_statistics(&mut self, key: &SectionKey) {
        self.index_mut().text_epochs.begin(key);
    }

    pub fn install_text_epochs(&mut self, key: SectionKey, place: Vec<u8>, epochs: PlaceEpochs) {
        self.index_mut().text_epochs.replace(key, place, Arc::new(epochs));
    }

    /// Folds `changes` of row versions at this head into the statistics held of `place`. The rows whose sources change are read
    /// from `changes` here, so no caller can leave one out of the directory by which an erase finds the place.
    pub fn advance_text_epochs(&mut self, key: &SectionKey, place: &[u8], changes: SourceDeltas) -> Result<()> {
        let changed = changed_rows(&changes);
        let held = self.text_epochs(key, place).ok_or_else(invalid)?;
        let next = held.apply_sources(self.head(), changes, self.floor_version())?;
        self.index_mut().text_epochs.insert(key.clone(), place.to_vec(), Arc::new(next), changed);
        Ok(())
    }

    /// Installs what the erase `edit` left of the statistics of `place`. A named place that counts nothing afterwards leaves at once:
    /// a version that the files dropped before the erase is not among those it names, and must not keep the name.
    fn install_erased_text_epochs(&mut self, key: SectionKey, place: Vec<u8>, epochs: PlaceEpochs, edit: &SourceErase) {
        if epochs.counts_nothing() && !place.is_empty() {
            self.index_mut().text_epochs.remove(&key, &place);
        } else {
            self.index_mut().text_epochs.insert(key, place, Arc::new(epochs), edit.rows());
        }
    }

    /// Drops the statistics of every named place that has counted nothing for the readable window, or since the ordered floor.
    /// After an ordinary delete no erase may ever name the place.
    ///
    /// A commit calls this last, so its writer and every replay of it drop the same places, and the head that the next one
    /// starts from says which places it has to count. The published root's own floor is not in the log and must not decide.
    /// A place that stopped counting less than a window ago stays, so that filling it again does not count its rows each time.
    pub fn retire_resting_text(&mut self) {
        if self.index.text_epochs.resting.is_empty() { return; }
        let window = u64::try_from(self.readable_window().as_micros()).unwrap_or(u64::MAX);
        let horizon = self.head().system_time.before_at_the_earliest(window);
        let floor = self.floor_version();
        self.index_mut().text_epochs.retire_resting(horizon, floor);
    }

    /// Resolves exact source edits against the ordered predecessor, without opening payload files.
    pub fn prepare_text_erase(&self, cut: TimedCut, sources: TextEraseSources) -> Result<TextEraseCorrections> {
        if !goes_on(self.head(), cut) { return Err(invalid()); }
        let places = sources.iter().map(|(key, edit)| {
            // A shared place's erase subtracts from the partial of the owner of the erased rows' cells (SHARD-v2 R57 §3.1,
            // R51): its evidence is the owner's source transition alone, which the owner's partial folds, and no label
            // partition of the place, which sums every owner's rows.
            if self.holds_text_partials(&key.0, &key.1) {
                let own = self.own_text_partial(&key.0, &key.1)?.ok_or_else(invalid)?;
                own.erase(cut.basis.version(), edit)?;
                return Ok((key.clone(), BTreeMap::new()));
            }
            let previous = self.text_epochs(&key.0, &key.1).ok_or_else(invalid)?;
            let corrections = previous.source_erasure(cut, edit)?.ok_or_else(invalid)?;
            Ok((key.clone(), corrections))
        }).collect::<Result<_>>()?;
        TextEraseCorrections::from_transitions(cut, places, sources)
    }

    /// Resolves the newly reflected issuer prefixes against this owner's retained sources.
    pub fn prepare_masked_text_erase(
        &self, cut: TimedCut, erases: &[([u8; 16], u64)], selected: &MaskedTextSubjects,
    ) -> Result<InheritedTextErase> {
        let applying = self.record_lineage_masks(cut.basis.version(), erases);
        let mut sources = TextEraseSources::new();
        let mut affected_tables = BTreeSet::new();
        for ((issuer_slot, table, iid), marks) in selected {
            let &(issuer, through) = erases.get(*issuer_slot as usize).ok_or_else(invalid)?;
            if !marks.within_prefix(through) { return Err(invalid()); }
            let iid = *iid;
            affected_tables.insert(table.clone());
            let mut held = self.held_partial_versions(table, iid)?;
            self.append_live_source_versions(self.text_locations_of(table, iid), iid, &mut held)?;
            for (key, place, versions) in held {
                let retired = marks.retired(&applying, issuer, &versions);
                if !retired.is_empty() { sources.entry((key, place)).or_default().retired.extend(retired); }
            }
        }
        let corrections = self.prepare_text_erase(cut, sources)?;
        Ok(InheritedTextErase { corrections, affected_tables })
    }

    fn held_partial_versions(&self, table: &TableRef, iid: Iid) -> Result<Vec<(SectionKey, Vec<u8>, Vec<VersionId>)>> {
        let mut held = Vec::new();
        for (key, place) in self.index.text_epochs.partial_locations_of(table, iid) {
            let Some(own) = self.own_text_partial(&key, &place)? else { continue };
            held.push((key, place, own.source_versions(iid.0).collect()));
        }
        Ok(held)
    }

    fn append_live_source_versions<'a>(
        &self,
        locations: impl Iterator<Item = (&'a SectionKey, &'a [u8])>,
        iid: Iid,
        held: &mut Vec<(SectionKey, Vec<u8>, Vec<VersionId>)>,
    ) -> Result<()> {
        for (key, place) in locations {
            let epochs = self.text_epochs(key, place).ok_or_else(invalid)?;
            if !epochs.has_live_source_history() { continue; }
            held.push((key.clone(), place.to_vec(), epochs.source_versions(iid.0).collect()));
        }
        Ok(())
    }

    /// Applies evidence authenticated by the ordered erase at this cut.
    /// The caller supplies the complete signed transition for the affected places.
    pub fn with_text_erase_corrections(&self, evidence: TextEraseCorrections) -> Result<Self> {
        self.fold_text_erase_corrections(evidence, None)
    }

    /// [`Self::with_text_erase_corrections`] for the evidence of `owner`, a shard of a placed database (SHARD-v2 R51): the one
    /// path that folds a correction into a partial, which it records as owed to the place's anchor under that owner.
    #[cfg(test)]
    pub(crate) fn with_owner_text_erase_corrections(&self, owner: u32, evidence: TextEraseCorrections) -> Result<Self> {
        self.fold_text_erase_corrections(evidence, Some(owner))
    }

    fn fold_text_erase_corrections(&self, evidence: TextEraseCorrections, owner: Option<u32>) -> Result<Self> {
        let cut = evidence.cut();
        if cut != self.head() { return Err(invalid()); }
        let floor = self.floor_version();
        let mut next = self.clone();
        let (places, mut sources) = evidence.into_transitions();
        let placed = owner.is_some() || self.placed();
        for ((key, place), labels) in places {
            let edit = sources.remove(&(key.clone(), place.clone()));
            let in_shares = self.keeps_in_shares(&key, &place, placed);
            match (erase_path(in_shares, edit.is_some(), !labels.is_empty(), owner), edit) {
                // A partial is only ever corrected as a shard's: its owner authors the correction owed to the anchor.
                (ErasePath::Share { owner }, Some(edit)) => {
                    next.erase_text_partial(&key, &place, cut.basis.version(), &edit, owner)?;
                }
                (ErasePath::Sources, Some(edit)) => {
                    let previous = self.text_epochs(&key, &place).ok_or_else(invalid)?;
                    let epochs = previous.apply_source_erasure(cut, &edit, labels, floor)?;
                    next.install_erased_text_epochs(key, place, epochs, &edit);
                }
                (ErasePath::Numbers, None) => {
                    let previous = self.text_epochs(&key, &place).ok_or_else(invalid)?;
                    let epochs = previous.apply_erasure(cut, labels, floor)?;
                    next.install_text_epochs(key, place, epochs);
                }
                _ => return Err(invalid()),
            }
        }
        Ok(next)
    }

    /// Reflects one unsharded mask and its authenticated numeric evidence at the same control entry.
    pub fn with_corrected_lineage_mask(
        &self, decision: Version, erases: &[([u8; 16], u64)], evidence: TextEraseCorrections,
    ) -> Result<Self> {
        if self.placed() { return Err(invalid()); }
        self.fold_corrected_lineage_mask(decision, erases, evidence, None)
    }

    fn fold_corrected_lineage_mask(
        &self, decision: Version, erases: &[([u8; 16], u64)], evidence: TextEraseCorrections, owner: Option<u32>,
    ) -> Result<Self> {
        let head = self.head();
        let admitted = self.admitted_schemas().require::<TextEraseCorrections>().is_ok();
        if !admitted || !decided_over(head, decision, evidence.cut()) { return Err(invalid()); }
        let floor = self.floor_version();
        let (places, mut sources) = evidence.into_transitions();
        if places.len() != sources.len() { return Err(invalid()); }
        let mut next = self.clone();
        for ((key, place), labels) in places {
            let edit = sources.remove(&(key.clone(), place.clone())).ok_or_else(invalid)?;
            let in_shares = self.keeps_in_shares(&key, &place, true);
            match inherited_erase_path(in_shares, !labels.is_empty(), owner).ok_or_else(invalid)? {
                // A split place's inherited erase subtracts from the partial of the owner of the erased rows' cells, with no
                // label partition of the place, and is owed to the anchor like an erase's (SHARD-v2 R57 §3.1, R51).
                InheritedPath::Share { owner } => next.erase_text_partial(&key, &place, decision, &edit, owner)?,
                InheritedPath::Sources => {
                    let previous = self.text_epochs(&key, &place).ok_or_else(invalid)?;
                    let epochs = previous.apply_inherited_source_erasure(head, decision, &edit, labels, floor)?;
                    next.install_erased_text_epochs(key, place, epochs, &edit);
                }
            }
        }
        let index = next.index_mut();
        index.text_epochs.retire_unbacked();
        index.decided_through.decide(decision);
        index.erasure.record_lineage_masks(decision, erases);
        if !erases.is_empty() { index.table_versions.advance(decision, super::VersionMask::ERASURE_ONLY); }
        Ok(next)
    }

    /// The epoch sets this head holds at the places `keep` holds, each whole and as published (SHARD-v2 ix-stats, R27): a
    /// whole place's set, or a shared place's published history. Never read per label here; a set moves as one value.
    #[cfg(test)]
    pub fn moved_text_epochs(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> MovedTextEpochs {
        self.index.text_epochs.images.iter().filter(|((key, place), _)| keep(&key.table, place))
            .map(|((key, place), epochs)| (key.clone(), place.clone(), Arc::clone(epochs))).collect()
    }

    /// The partials this owner holds in its register at the places `keep` holds, own and absorbed, as they are (SHARD-v2 R57
    /// §3.1): what a handoff of this owner's last cell of those places to a shard that held none of them carries, beside the
    /// sets ([`Self::moved_text_epochs`]). Each partial moves as one value, its origin with it.
    #[cfg(test)]
    pub fn moved_text_partials(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> MovedTextPartials {
        self.index.text_epochs.partials.iter().filter(|((key, place, _), _)| keep(&key.table, place))
            .map(|((key, place, origin), partial)| (key.clone(), place.clone(), *origin, Arc::clone(partial))).collect()
    }

    /// The shared places this owner holds its own partial of, by projection and place (SHARD-v2 R57 §3.1): the places the
    /// anchors' tick discovers, a place born split holding no history until its anchor's first sample.
    #[cfg(test)]
    pub fn text_partial_places(&self) -> BTreeSet<(SectionKey, Vec<u8>)> {
        self.index.text_epochs.partials.keys().map(|(key, place, _)| (key.clone(), place.clone())).collect()
    }

    /// The anchor's sample record of `place` under `key` (SHARD-v2 R57 §3.1): the place's published history, as this head
    /// holds it, advanced from `sum`, every owner's exact partial summed at the pinned cut `sample`, with this head's history
    /// floor, and the digest of what it publishes. The caller is the owner of the place's anchor cell at `sample`; the record,
    /// appended to its stream and folded ([`DbHead::fold_control`]), is the publication. A place this head holds no
    /// history of is born split: its first sample starts from the empty history ([`super::TextSamplePublished::born`]).
    #[cfg(test)]
    pub fn text_sample(
        &self, key: &SectionKey, place: &[u8], sample: TimedCut, sum: BTreeMap<rtdb_text_epochs::epochs::TextLabel, rtdb_text_epochs::epochs::PartitionDelta>,
        owed: Vec<HistoryCorrection>,
    ) -> Result<super::TextSamplePublished> {
        let floor = self.floor_version();
        // The signed corrections the owners owe the place's samples, each applied once per (decision, owner): those above the
        // history floor, visible at the sample's cut and not yet in this anchor's ledger, ordered, one of each.
        let mut corrections: Vec<HistoryCorrection> = owed.into_iter().filter(|correction| {
            correction.decision > floor.0 && correction.decision <= sample.basis.position()
                && !self.index.text_epochs.settled.contains_key(&(key.clone(), place.to_vec(), correction.decision, correction.owner))
        }).collect();
        corrections.sort_by_key(|correction| (correction.decision, correction.owner));
        corrections.dedup_by_key(|correction| (correction.decision, correction.owner));
        let mut record = super::TextSamplePublished {
            key: key.clone(), place: place.to_vec(), sample, floor, sum, corrections, published: [0; 32],
        };
        // A place born split holds no history yet: its first sample starts from the empty one (SHARD-v2 R57 §3.1).
        let history = match self.text_epochs(key, place) {
            Some(held) if held.is_history() => held.clone(),
            Some(held) => held.history(),
            None => record.born(self.visibility(&key.table).map(|visibility| visibility.column.as_str()))?,
        };
        record.published = super::published_digest(&record.advance(&history)?)?;
        Ok(record)
    }

    /// The signed historical corrections the owners of `place` under `key` owe its anchor, as this head holds them (SHARD-v2
    /// R57 §3.1, R51): the anchor reads them from every owner's pinned head at its sample ([`Self::text_sample`]). Held by the
    /// owner that authored them, and by a receiver of its partial, so one correction can be shown by several heads: it is one
    /// (decision, owner) either way.
    #[cfg(test)]
    pub fn owed_text_corrections(&self, key: &SectionKey, place: &[u8]) -> Vec<HistoryCorrection> {
        let lo = (key.clone(), place.to_vec(), 0, 0);
        let hi = (key.clone(), place.to_vec(), u64::MAX, u32::MAX);
        self.index.text_epochs.owed.range(lo..=hi)
            .map(|((_, _, decision, owner), correction)| HistoryCorrection { decision: *decision, owner: *owner, correction: correction.as_ref().clone() })
            .collect()
    }

    /// Whether this head's ledger holds the correction of `owner`'s erase at `decision` as applied to `place` under `key`.
    #[cfg(test)]
    pub fn text_correction_settled(&self, key: &SectionKey, place: &[u8], decision: u64, owner: u32) -> bool {
        self.index.text_epochs.settled.contains_key(&(key.clone(), place.to_vec(), decision, owner))
    }

    /// The published histories of the places `keep` holds (SHARD-v2 R57 §3.1): a shared place's history as this head holds it,
    /// or, for a set this owner held while it owned the place whole, that set without its source records. What a handoff of a
    /// shared place's anchor cell carries to the receiver that owns the anchor cell from then on.
    #[cfg(test)]
    pub fn moved_text_histories(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> MovedTextEpochs {
        self.index.text_epochs.images.iter().filter(|((key, place), _)| keep(&key.table, place))
            .map(|((key, place), set)| {
                let history = if set.is_history() { Arc::clone(set) } else { Arc::new(set.history()) };
                (key.clone(), place.clone(), history)
            }).collect()
    }

    /// This owner's own partial of `place` under `key` (SHARD-v2 R57 §3.1): the one its rows' deltas folded into, else the
    /// exact counts of the whole set it held while it owned the place alone ([`OwnerPartial::of_whole`]), else none. A
    /// published history is never a partial.
    pub fn own_text_partial(&self, key: &SectionKey, place: &[u8]) -> Result<Option<Arc<OwnerPartial>>> {
        if let Some(own) = self.index.text_epochs.partials.get(&(key.clone(), place.to_vec(), None)) {
            return Ok(Some(Arc::clone(own)));
        }
        match self.text_epochs(key, place) {
            Some(set) if !set.is_history() => Ok(Some(Arc::new(OwnerPartial::of_whole(set)?))),
            _ => Ok(None),
        }
    }

    /// The text partials this owner holds of `place` under `key`, own (`None`) and absorbed (by origin): together they are
    /// this owner's exact share of the place, which the anchor sums with every other owner's at one cut (SHARD-v2 R57 §3.1).
    pub fn text_partials(&self, key: &SectionKey, place: &[u8]) -> Result<Vec<(Option<PartialOrigin>, Arc<OwnerPartial>)>> {
        let own = self.own_text_partial(key, place)?.map(|own| (None, own));
        let absorbed = self.index.text_epochs.partials_at(key, place).filter(|(origin, _)| origin.is_some())
            .map(|(origin, partial)| (origin, Arc::clone(partial)));
        Ok(own.into_iter().chain(absorbed).collect())
    }

    /// The exact sum of this owner's own and absorbed partials of `place` under `key` (SHARD-v2 R57 §3.1): the only form in
    /// which a consumer outside the fold and handoff code reads this owner's share. A partial is never read on its own.
    pub fn text_partial_sum(
        &self, key: &SectionKey, place: &[u8],
    ) -> Result<BTreeMap<rtdb_text_epochs::epochs::TextLabel, rtdb_text_epochs::epochs::PartitionDelta>> {
        let partials = self.text_partials(key, place)?;
        rtdb_text_epochs::epochs::sum_partials(partials.iter().map(|(_, partial)| partial.as_ref()))
    }

    /// Whether this owner keeps `place` under `key` as partials (SHARD-v2 R57 §3.1): it holds a partial of it, own or absorbed,
    /// or its published history. Such a place stays kept so while this owner holds any of it, even once it owns the whole
    /// place again: what it holds is a share and a history, never a set it may recount into one.
    pub fn holds_text_partials(&self, key: &SectionKey, place: &[u8]) -> bool {
        self.text_epochs(key, place).is_some_and(PlaceEpochs::is_history)
            || self.index.text_epochs.partials_at(key, place).next().is_some()
    }

    /// Whether an erase corrects `place` under `key` in the share of an owner. `placed` says that the database counts its shared
    /// places so.
    fn keeps_in_shares(&self, key: &SectionKey, place: &[u8], placed: bool) -> bool {
        let shares = self.index.text_epochs.partials_at(key, place).next().is_some();
        kept_in_shares(shares, self.text_epochs(key, place).is_some_and(PlaceEpochs::is_history), placed)
    }

    /// [`Self::holds_text_partials`] under any projection of `table` at `place`.
    pub fn holds_text_place_partials(&self, table: &TableRef, place: &[u8]) -> bool {
        self.text_checkpoints_at(table, place).any(|(_, epochs)| epochs.is_history())
            || self.index.text_epochs.partials.keys().any(|(key, at, _)| key.table == *table && at == place)
    }

    /// Retires the erased rows' records `edit` names from this owner's own partial of `place` under `key` at the erase cut
    /// `at`, with the same-cut changes it carries (SHARD-v2 R57 §3.1, R51, [`OwnerPartial::erase`]): the erase subtracts from
    /// the partial of the owner of the rows' cells, never from another owner's or from the place's published history.
    fn erase_text_partial(
        &mut self, key: &SectionKey, place: &[u8], at: Version, edit: &rtdb_text_epochs::epochs::SourceErase, owner: u32,
    ) -> Result<()> {
        let own = self.own_text_partial(key, place)?.ok_or_else(invalid)?;
        let (next, corrections) = own.erase(at, edit)?;
        self.install_own_partial(key, place, next);
        // The erase corrected the samples published before it, which only the anchor holds: what each of this owner's erased
        // sources contributed over its own sample intervals is owed to the anchor, signed, to be applied once at its next sample.
        let owed = ErasePartition::published_of(&corrections);
        let floor = self.floor_version();
        let epochs = &mut self.index_mut().text_epochs;
        if !owed.is_empty() {
            epochs.owed.insert((key.clone(), place.to_vec(), at.0, owner), Arc::new(owed));
        }
        epochs.compact_corrections(floor);
        Ok(())
    }

    /// Installs `next` as this owner's own partial of `place` under `key`. A whole set it held of the place until now, whose
    /// counts `next` started from, stays only as the place's published history, without its source records.
    fn install_own_partial(&mut self, key: &SectionKey, place: &[u8], next: OwnerPartial) {
        let epochs = &mut self.index_mut().text_epochs;
        let whole = epochs.images.get(&(key.clone(), place.to_vec())).filter(|set| !set.is_history()).cloned();
        if let Some(set) = whole {
            epochs.replace(key.clone(), place.to_vec(), Arc::new(set.history()));
        }
        epochs.partials.insert((key.clone(), place.to_vec(), None), Arc::new(next));
    }

    /// The projections of `table` at `place` this owner keeps as partials ([`Self::holds_text_partials`]).
    pub fn text_partial_keys(&self, table: &TableRef, place: &[u8]) -> BTreeSet<SectionKey> {
        let held = self.text_checkpoints_at(table, place).filter(|(_, epochs)| epochs.is_history()).map(|(key, _)| key.clone());
        let partials = self.index.text_epochs.partials.keys().filter(|(key, at, _)| key.table == *table && at == place)
            .map(|(key, _, _)| key.clone());
        held.chain(partials).collect()
    }

    /// Folds this owner's signed per-row changes `changes`, committed at `at`, into its own partial of `place` under `key`
    /// (SHARD-v2 R57 §3.1): never into a set, and never recounted from its rows. The first fold after the place came to be
    /// shared starts from the whole set this owner held until then, its exact counts ([`OwnerPartial::of_whole`]), and that set
    /// stays as the place's published history, without its source records, its live counts the band reference of the next
    /// publication. An owner that held no set starts from an empty partial: the rows it took count here only by the signed
    /// deltas of their later changes, since the giver's partial still counts them, so a delete of a moved row makes it negative.
    pub fn fold_text_partial(&mut self, key: &SectionKey, place: &[u8], at: Version, changes: &SourceDeltas) -> Result<()> {
        let own = self.own_text_partial(key, place)?;
        let next = own.as_deref().cloned().unwrap_or_default().apply(at, changes)?;
        self.install_own_partial(key, place, next);
        Ok(())
    }

    /// This head with its sets and partials at the places `keep` holds made exactly the giver's, `epochs` and `partials`
    /// (SHARD-v2 R27, R57 §3.1): the receiver held no cell of those places, so the giver's own partial becomes its own, each
    /// partial the giver absorbed stays under its origin, the giver's set or published history becomes its own, and none of
    /// the receiver's stale copies survives. Idempotent: a handoff repeated sets the same values again.
    #[cfg(test)]
    pub fn with_handed_text_epochs(
        &self, keep: impl Fn(&TableRef, &[u8]) -> bool, epochs: &MovedTextEpochs, partials: &MovedTextPartials,
    ) -> Self {
        let mut next = self.clone();
        next.retain_text_epochs(|key, place| !keep(&key.table, place));
        let held = &mut next.index_mut().text_epochs;
        for (key, place, set) in epochs.iter().filter(|(key, place, _)| keep(&key.table, place)) {
            held.replace(key.clone(), place.clone(), Arc::clone(set));
        }
        for (key, place, origin, partial) in partials.iter().filter(|(key, place, ..)| keep(&key.table, place)) {
            held.partials.insert((key.clone(), place.clone(), *origin), Arc::clone(partial));
        }
        next
    }

    /// This head with the published histories of the places `keep` holds **set** to `histories`, the giver's, as the anchor
    /// cell of each moves to it (SHARD-v2 R57 §3.1): its own copy, if any, is replaced, never added to, so a replayed handoff
    /// sets the same history again. Its partials stay, and a whole set it held of such a place, its share until now, becomes
    /// its own partial first ([`OwnerPartial::of_whole`]): a history never takes a share's place.
    #[cfg(test)]
    pub fn with_text_histories(&self, keep: impl Fn(&TableRef, &[u8]) -> bool, histories: &MovedTextEpochs) -> Result<Self> {
        let mut next = self.clone();
        let held: Vec<_> = next.index.text_epochs.images.keys().filter(|(key, place)| keep(&key.table, place)).cloned().collect();
        let mut shares = Vec::new();
        for (key, place) in &held {
            if let Some(own) = self.own_text_partial(key, place)? {
                shares.push(((key.clone(), place.clone(), None), own));
            }
        }
        let epochs = &mut next.index_mut().text_epochs;
        for (key, place) in held {
            epochs.remove(&key, &place);
        }
        for (address, own) in shares {
            epochs.partials.insert(address, own);
        }
        for (key, place, history) in histories.iter().filter(|(key, place, _)| keep(&key.table, place)) {
            epochs.replace(key.clone(), place.clone(), Arc::clone(history));
        }
        Ok(next)
    }

    pub fn clear_text_place_epochs(&mut self, table: &TableRef, place: &[u8]) {
        let epochs = &mut self.index_mut().text_epochs;
        let partials: Vec<_> = epochs.partials.keys()
            .filter(|(key, at, _)| same_place(key.table == *table, at == place)).cloned().collect();
        for key in partials { epochs.partials.remove(&key); }
        let corrections: Vec<_> = epochs.owed.keys().chain(epochs.settled.keys())
            .filter(|(key, at, ..)| same_place(key.table == *table, at == place)).cloned().collect();
        for key in corrections {
            epochs.owed.remove(&key);
            epochs.settled.remove(&key);
        }
        for key in epochs.by_place.remove(&(table.clone(), place.to_vec())).into_iter().flatten() {
            epochs.remove_image(key, place.to_vec());
        }
    }

    #[cfg(test)]
    fn retain_text_epochs(&mut self, mut retain: impl FnMut(&SectionKey, &[u8]) -> bool) {
        let epochs = &mut self.index_mut().text_epochs;
        let partials = epochs.partials.iter().filter(|((key, place, _), _)| retain(key, place))
            .map(|(key, partial)| (key.clone(), Arc::clone(partial))).collect();
        // The corrections of the places kept stay with them: a handoff that sets a place's sets and partials leaves what the
        // owners owe its anchor, and what the anchor settled, to the union the carry makes.
        let owed = epochs.owed.clone();
        let settled = epochs.settled.clone();
        *epochs = TextEpochs::from_images(epochs.images.iter().filter(|((key, place), _)| retain(key, place))
            .map(|(key, epochs)| (key.clone(), Arc::clone(epochs))));
        epochs.partials = partials;
        epochs.owed = owed;
        epochs.settled = settled;
    }
}

impl Schema for TextEpochs {
    const NAME: &'static str = TEXT_EPOCHS_SNAPSHOT_NAME;
    const ID: SchemaId = TEXT_EPOCHS_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let places: BTreeMap<_, _> = self.images.iter().collect();
        let partitions_with_source_histories = codec().serialize(&places).map_err(|_| invalid())?;
        // Empty where no place was ever split, so the snapshot of a database of one owner is the bytes it always was.
        let owner_partials = if self.partials.is_empty() { Vec::new() } else {
            let partials: BTreeMap<_, _> = self.partials.iter().collect();
            codec().serialize(&partials).map_err(|_| invalid())?
        };
        // Likewise empty where no erase corrected a split place.
        let history_corrections = if text_epochs_step::corrections_payload_empty(self.owed.is_empty(), self.settled.is_empty()) { Vec::new() } else {
            let owed: BTreeMap<_, _> = self.owed.iter().collect();
            let settled: BTreeMap<_, _> = self.settled.iter().collect();
            codec().serialize(&(owed, settled)).map_err(|_| invalid())?
        };
        Ok(proto::TextEpochsSnapshot { partitions_with_source_histories, owner_partials: Some(owner_partials), history_corrections: Some(history_corrections), source_identity_revision: Some(VersionId::ENCODING_REVISION), ..Default::default() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::TextEpochsSnapshot::decode(bytes).map_err(|_| invalid())?;
        let mut epochs = Self::decode_positioned_snapshot(&snapshot)?;
        let bytes = snapshot.history_corrections.as_ref().ok_or_else(invalid)?;
        if !bytes.is_empty() {
            let (owed, settled): (BTreeMap<CorrectionKey, Arc<PublishedCorrection>>, BTreeMap<CorrectionKey, Version>) =
                codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
            if text_epochs_step::corrections_payload_empty(owed.is_empty(), settled.is_empty()) { return Err(invalid()); }
            epochs.owed = owed.into_iter().collect();
            epochs.settled = settled.into_iter().collect();
        }
        Ok(epochs)
    }
}

impl TextEpochs {
    fn decode_positioned_snapshot(snapshot: &proto::TextEpochsSnapshot) -> Result<Self> {
        if !text_epochs_step::snapshot_revision_valid(
            snapshot.source_identity_revision,
            VersionId::ENCODING_REVISION,
            snapshot.absorbed_partials.is_empty(),
        ) {
            return Err(invalid());
        }
        let mut epochs = Self::decode_own(snapshot)?;
        let bytes = snapshot.owner_partials.as_ref().ok_or_else(invalid)?;
        if !bytes.is_empty() {
            let partials: BTreeMap<PartialKey, Arc<OwnerPartial>> =
                codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
            if partials.is_empty() { return Err(invalid()); }
            epochs.partials = partials.into_iter().collect();
        }
        Ok(epochs)
    }

    fn decode_own(snapshot: &proto::TextEpochsSnapshot) -> Result<Self> {
        if !text_epochs_step::legacy_snapshot_fields_empty(
            snapshot.places.is_empty(),
            snapshot.partitions.is_empty(),
            snapshot.partitions_with_expiry.is_empty(),
            snapshot.partitions_with_axes.is_empty(),
            snapshot.partitions_with_sample_clocks.is_empty(),
        ) {
            return Err(invalid());
        }
        let bytes = &snapshot.partitions_with_source_histories;
        let places: BTreeMap<_, _> = codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
        Ok(Self::from_images(places))
    }

}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid text statistics snapshot")
}


#[cfg(test)]
mod tests;
