//! Authenticated section statistics, retained independently of a posting file's lifetime.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bincode::Options;
use prost::Message;
use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects, LedgerBoundary, LedgerTarget};
use rtdb_index::{projection::VersionId, section::SectionKey, text::epochs::{ErasePartition, OwnerPartial, PlaceEpochs, PublishedCorrection, SourceDeltas, legacy}};
use rtdb_value::{coord::{TimedCut, Version}, error::{Anomaly, Result}, id::{Iid, TableRef}, schema::{Ancestor, Schema, SchemaId}, timestamp::Timestamp};

use super::{DbHead, HistoryCorrection};
use crate::{proto, schemas::{AXIS_TEXT_EPOCHS_ID, CORPUS_TEXT_EPOCHS_ID, NONEXPIRING_TEXT_EPOCHS_ID, SAMPLED_TEXT_EPOCHS_ID, TEXT_EPOCHS_SNAPSHOT_ID, TEXT_EPOCHS_SNAPSHOT_NAME, UNPARTITIONED_TEXT_EPOCHS_ID}, sections::{TextEraseCorrections, TextEraseSources}};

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

/// The historical corrections a head holds at the places a handoff names: those the owners of a split place owe its anchor
/// (`owed`), and the anchor's settle-once ledger of those it applied, each with the version of the sample that applied it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MovedTextCorrections {
    pub owed: Vec<(CorrectionKey, Arc<PublishedCorrection>)>,
    pub settled: Vec<(CorrectionKey, Version)>,
}

impl MovedTextCorrections {
    pub fn is_empty(&self) -> bool { self.owed.is_empty() && self.settled.is_empty() }
}

/// Where an owner stands at a place whose text history or set it holds, once a handoff moved the place's anchor cell
/// (SHARD-v2 R57 §3.1): the owner of the anchor cell, an owner of other cells of the place, or no owner of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextSeat {
    /// It owns the anchor cell: the published history is its own to keep and advance.
    Anchor,
    /// It owns other cells of the place only: its share is its partial, and a history or set it holds is a copy the anchor's
    /// owner took at the handoff.
    Share,
    /// It owns no cell of the place: a history it holds is a copy, and its partials moved with its last cell.
    Gone,
}

/// The text partials a head holds at the places a handoff names (SHARD-v2 R57 §3.1): each exact signed partial by projection
/// and place, with `None` for the head's own partial and the origin of each it absorbed.
pub type MovedTextPartials = Vec<(SectionKey, Vec<u8>, Option<PartialOrigin>, Arc<OwnerPartial>)>;

/// The epoch sets a head holds at the places a handoff names, by projection and place: a whole place's set, or a shared place's
/// published history (SHARD-v2 ix-stats, R27, R57 §3.1).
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
        self.through.is_none_or(|mark| mark.version <= through)
            && self.exact.iter().all(|mark| mark.version <= through)
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct TextEpochs {
    images: imbl::OrdMap<(SectionKey, Vec<u8>), Arc<PlaceEpochs>>,
    by_place: imbl::OrdMap<(TableRef, Vec<u8>), imbl::OrdSet<SectionKey>>,
    by_iid: imbl::OrdMap<(TableRef, Iid), imbl::OrdSet<(SectionKey, Vec<u8>)>>,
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

    fn insert(&mut self, key: SectionKey, place: Vec<u8>, set: Arc<PlaceEpochs>, changed: impl IntoIterator<Item = [u8; 16]>) {
        self.index_sources(&key, &place, Some(&set), changed);
        let locality = (key.table.clone(), place.clone());
        let mut keys = self.by_place.get(&locality).cloned().unwrap_or_default();
        keys.insert(key.clone());
        self.by_place.insert(locality, keys);
        let address = (key, place);
        // A shared place's published history holds no sources by design: its rows' records are the owners' partials'
        // (SHARD-v2 R57 §3.1), so it is never an unbacked checkpoint.
        if set.has_live_source_history() || set.is_history() {
            self.unbacked.remove(&address);
        } else {
            self.unbacked.insert(address.clone());
        }
        self.images.insert(address, set);
    }

    fn remove_image(&mut self, key: SectionKey, place: Vec<u8>) {
        let address = (key, place);
        self.unbacked.remove(&address);
        if let Some(removed) = self.images.remove(&address) {
            let (key, place) = &address;
            self.index_sources(key, place, None, removed.source_iids().collect::<BTreeSet<_>>());
        }
    }

    fn retire_unbacked(&mut self) {
        for (key, place) in self.unbacked.clone() {
            let locality = (key.table.clone(), place.clone());
            if let Some(keys) = self.by_place.get_mut(&locality) {
                keys.remove(&key);
                if keys.is_empty() { self.by_place.remove(&locality); }
            }
            self.remove_image(key, place);
        }
    }

    /// Removes the set of `place` under `key`, with its locality and source entries.
    fn remove(&mut self, key: &SectionKey, place: &[u8]) {
        let locality = (key.table.clone(), place.to_vec());
        if let Some(keys) = self.by_place.get_mut(&locality) {
            keys.remove(key);
            if keys.is_empty() { self.by_place.remove(&locality); }
        }
        self.remove_image(key.clone(), place.to_vec());
    }

    fn index_sources(
        &mut self, key: &SectionKey, place: &[u8], set: Option<&PlaceEpochs>,
        changed: impl IntoIterator<Item = [u8; 16]>,
    ) {
        for iid in changed {
            let source = (key.table.clone(), Iid(iid));
            let location = (key.clone(), place.to_vec());
            let mut locations = self.by_iid.get(&source).cloned().unwrap_or_default();
            if set.is_some_and(|epochs| epochs.source_versions(iid).next().is_some()) {
                locations.insert(location);
            } else {
                locations.remove(&location);
            }
            if locations.is_empty() {
                self.by_iid.remove(&source);
            } else {
                self.by_iid.insert(source, locations);
            }
        }
    }

    pub(crate) fn rewind(&mut self, cap: Version) -> Result<()> {
        let partials = self.partials.iter()
            .map(|(key, partial)| Ok((key.clone(), Arc::new(partial.at_restore_cap(cap)?)))).collect::<Result<_>>()?;
        // A correction authored above the cap, and the sample that settled one, are rewound with the history they corrected.
        let owed = self.owed.iter().filter(|((_, _, decision, _), _)| *decision <= cap.0).map(|(key, owed)| (key.clone(), Arc::clone(owed))).collect();
        let settled = self.settled.iter().filter(|(_, sample)| **sample <= cap).map(|(key, sample)| (key.clone(), *sample)).collect();
        *self = Self::from_images(self.images.iter().filter_map(|(key, epochs)| {
            epochs.at_restore_cap(cap).map(|epochs| (key.clone(), Arc::new(epochs)))
        }));
        self.partials = partials;
        self.owed = owed;
        self.settled = settled;
        Ok(())
    }

    pub(crate) fn validate(&self, through: Version) -> Result<()> {
        self.images.values().try_for_each(|epochs| epochs.validate(through))?;
        self.partials.values().try_for_each(|partial| partial.validate(through))?;
        if self.owed.keys().any(|(_, _, decision, _)| *decision > through.0) || self.settled.values().any(|sample| *sample > through) {
            return Err(invalid());
        }
        Ok(())
    }

    /// Drops the corrections of erases at or below the history floor `floor`: the anchor refuses to apply one there
    /// ([`DbHead::text_sample`]), so neither side's record of it is consulted again.
    fn compact_corrections(&mut self, floor: Version) {
        if floor.0 == 0 { return; }
        let below = |key: &CorrectionKey| key.2 <= floor.0;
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
        let address = (sample.key.clone(), sample.place.clone());
        let history = match self.images.get(&address).map(Arc::clone) {
            None => sample.born(visibility)?,
            Some(held) if held.is_history() => held.as_ref().clone(),
            Some(held) => {
                let own = (sample.key.clone(), sample.place.clone(), None);
                if !self.partials.contains_key(&own) {
                    self.partials.insert(own, Arc::new(OwnerPartial::of_whole(&held)?));
                }
                held.history()
            }
        };
        // The corrections the anchor applies lie above its history floor and at or below the sample's cut, and each is applied once
        // per (decision, owner): a record naming one the ledger holds is refused, as a replay folds each record once.
        let settles: Vec<CorrectionKey> = sample.corrections.iter()
            .map(|correction| (sample.key.clone(), sample.place.clone(), correction.decision, correction.owner)).collect();
        if sample.corrections.iter().any(|correction| correction.decision <= sample.floor.0 || correction.decision > sample.sample.basis.position())
            || settles.iter().any(|key| self.settled.contains_key(key))
        {
            return Err(invalid());
        }
        let next = sample.publish(&history)?;
        self.replace(sample.key.clone(), sample.place.clone(), Arc::new(next));
        for key in settles { self.settled.insert(key, sample.sample.basis.version()); }
        self.compact_corrections(sample.floor);
        Ok(())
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
        self.text_epochs(key, place).filter(|epochs| epochs.through().0 >= marker && epochs.matches_visibility(visibility))
    }

    /// A newly loaded ancestor mask may hide text before the owner can fold its lineage record.
    pub fn admits_text_statistics(&self, table: &TableRef, masks: &rtdb_fold_core::erasure::LineageErasures) -> bool {
        !masks.inherits_erase_of(table)
            || masks.inherited_through(|ancestor| self.erasure().applied_erase_mask(ancestor))
    }

    pub fn install_text_epochs(&mut self, key: SectionKey, place: Vec<u8>, epochs: PlaceEpochs) {
        self.index_mut().text_epochs.replace(key, place, Arc::new(epochs));
    }

    pub fn install_text_epoch_update(
        &mut self, key: SectionKey, place: Vec<u8>, epochs: PlaceEpochs,
        changed: impl IntoIterator<Item = [u8; 16]>,
    ) {
        self.index_mut().text_epochs.insert(key, place, Arc::new(epochs), changed);
    }

    /// Resolves exact source edits against the ordered predecessor, without opening payload files.
    pub fn prepare_text_erase(&self, cut: TimedCut, sources: TextEraseSources) -> Result<TextEraseCorrections> {
        if cut.basis.database_id() != self.head().basis.database_id()
            || cut.basis.version() <= self.head().basis.version()
            || cut.system_time < self.head().system_time
        {
            return Err(invalid());
        }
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
            // Where the row's source records are held: a set's, and, at a split place, the owner's own partial, which retires
            // what it holds of the row by the same marks and nothing of another owner's (SHARD-v2 R57 §3.1).
            let mut held: Vec<(SectionKey, Vec<u8>, Vec<VersionId>)> = Vec::new();
            for (key, place) in self.index.text_epochs.partial_locations_of(table, iid) {
                let Some(own) = self.own_text_partial(&key, &place)? else { continue };
                held.push((key, place, own.source_versions(iid.0).collect()));
            }
            for (key, place) in self.text_locations_of(table, iid) {
                let epochs = self.text_epochs(key, place).ok_or_else(invalid)?;
                if !epochs.has_live_source_history() { continue; }
                held.push((key.clone(), place.to_vec(), epochs.source_versions(iid.0).collect()));
            }
            for (key, place, versions) in held {
                let retired = marks.retired(&applying, issuer, &versions);
                if !retired.is_empty() {
                    sources.entry((key, place)).or_default().retired.extend(retired);
                }
            }
        }
        let corrections = self.prepare_text_erase(cut, sources)?;
        Ok(InheritedTextErase { corrections, affected_tables })
    }

    /// Applies evidence authenticated by the ordered erase at this cut.
    /// The caller supplies the complete signed transition for the affected places.
    pub fn with_text_erase_corrections(&self, evidence: TextEraseCorrections) -> Result<Self> {
        self.fold_text_erase_corrections(evidence, None)
    }

    /// [`Self::with_text_erase_corrections`] for the evidence of `owner`, a shard of a placed database (SHARD-v2 R51): the one
    /// path that folds a correction into a partial, which it records as owed to the place's anchor under that owner.
    pub(crate) fn with_owner_text_erase_corrections(&self, owner: u32, evidence: TextEraseCorrections) -> Result<Self> {
        self.fold_text_erase_corrections(evidence, Some(owner))
    }

    fn fold_text_erase_corrections(&self, evidence: TextEraseCorrections, owner: Option<u32>) -> Result<Self> {
        let cut = evidence.cut();
        if cut != self.head() { return Err(invalid()); }
        let floor = Version(self.raised_floor().map_or(0, |floor| floor.position));
        let mut next = self.clone();
        let (places, mut sources) = evidence.into_transitions();
        for ((key, place), labels) in places {
            if self.holds_text_partials(&key, &place) {
                let edit = sources.remove(&(key.clone(), place.clone())).filter(|_| labels.is_empty()).ok_or_else(invalid)?;
                // A partial is only ever corrected as a shard's: its owner authors the correction owed to the anchor.
                next.erase_text_partial(&key, &place, cut.basis.version(), &edit, owner.ok_or_else(invalid)?)?;
                continue;
            }
            let previous = self.text_epochs(&key, &place).ok_or_else(invalid)?;
            if let Some(edit) = sources.remove(&(key.clone(), place.clone())) {
                let epochs = previous.apply_source_erasure(cut, &edit, labels, floor)?;
                let changed = edit.retired.iter().chain(edit.changes.keys()).map(|version| version.iid).collect::<BTreeSet<_>>();
                next.install_text_epoch_update(key, place, epochs, changed);
            } else {
                let epochs = previous.apply_erasure(cut, labels, floor)?;
                next.install_text_epochs(key, place, epochs);
            }
        }
        Ok(next)
    }

    /// Reflects one unsharded mask and its authenticated numeric evidence at the same control entry.
    pub fn with_corrected_lineage_mask(
        &self, decision: Version, erases: &[([u8; 16], u64)], evidence: TextEraseCorrections,
    ) -> Result<Self> {
        if !self.shard_placement().is_absent() { return Err(invalid()); }
        self.fold_corrected_lineage_mask(decision, erases, evidence, None)
    }

    /// Reflects one inherited mask and `owner`'s authenticated numeric evidence at the same control entry of a placed database
    /// (SHARD-v2 R57 §3.1, R51): the owner's evidence names, at each place it keeps whole, the correction an unsharded mask
    /// folds, and, at each place it keeps as partials, the source transition of its own partial alone, which the partial
    /// subtracts and owes the place's anchor as a signed correction like an erase's. Applied once per (decision, owner) through
    /// the settle-once ledger of owner corrections: a repeat folds nothing, and a mask recorded twice records its erases once.
    pub fn with_owner_corrected_lineage_mask(
        &self, owner: u32, decision: Version, erases: &[([u8; 16], u64)], evidence: TextEraseCorrections, floor: Timestamp,
    ) -> Result<Self> {
        if self.shard_placement().is_absent() { return Err(invalid()); }
        if self.index.erasure.settled_corrections.contains_key(&(decision.0, owner)) { return Ok(self.clone()); }
        let mut next = self.fold_corrected_lineage_mask(decision, erases, evidence, Some(owner))?;
        let time = next.head().system_time;
        let erasure = &mut next.index_mut().erasure;
        erasure.settled_corrections.insert((decision.0, owner), time);
        erasure.compact_settlements(floor);
        Ok(next)
    }

    /// Reflects one inherited mask of a placed database at this owner (SHARD-v2 R57 §3.1, R51), from the rows the record names
    /// ([`LineageMask::subjects`](crate::sections::LineageMask::subjects)): the owner derives its own evidence from what it holds,
    /// at each place it keeps whole the correction an unsharded mask folds, and at each place it keeps as partials the source
    /// transition of its own partial alone, owed to the anchor like an erase's, through the same settle-once path as
    /// [`Self::with_owner_corrected_lineage_mask`]. A repeat of the (decision, owner) folds nothing. A database with no placement,
    /// one that has not admitted the evidence schema, and a record that names no row keep the earlier reading: the erases are
    /// recorded and the text statistics are rebuilt.
    pub fn with_masked_text(
        &self, owner: u32, decision: Version, erases: &[([u8; 16], u64)], subjects: &MaskedTextSubjects, floor: Timestamp,
    ) -> Result<Self> {
        let admitted = self.admitted_schemas().schemas()
            .any(|(family, id)| family == TextEraseCorrections::NAME && id == TextEraseCorrections::ID);
        if self.shard_placement().is_absent() || !admitted || subjects.is_empty() {
            return Ok(self.record_lineage_masks(decision, erases));
        }
        if self.owner_corrections_settled(decision.0, owner) { return Ok(self.clone()); }
        let head = self.head();
        if decision <= head.basis.version() { return Err(invalid()); }
        let cut = TimedCut { basis: rtdb_value::coord::Cut::new(head.basis.database_id(), decision.0), system_time: head.system_time };
        let evidence = self.prepare_masked_text_erase(cut, erases, subjects)?.corrections;
        self.with_owner_corrected_lineage_mask(owner, decision, erases, evidence, floor)
    }

    fn fold_corrected_lineage_mask(
        &self, decision: Version, erases: &[([u8; 16], u64)], evidence: TextEraseCorrections, owner: Option<u32>,
    ) -> Result<Self> {
        let head = self.head();
        let admitted = self.admitted_schemas().schemas()
            .any(|(family, id)| family == TextEraseCorrections::NAME && id == TextEraseCorrections::ID);
        if !admitted || decision <= head.basis.version()
            || evidence.cut().basis != rtdb_value::coord::Cut::new(head.basis.database_id(), decision.0)
            || evidence.cut().system_time != head.system_time
        {
            return Err(invalid());
        }
        let floor = Version(self.raised_floor().map_or(0, |floor| floor.position));
        let (places, mut sources) = evidence.into_transitions();
        if places.len() != sources.len() { return Err(invalid()); }
        let mut next = self.clone();
        for ((key, place), labels) in places {
            let edit = sources.remove(&(key.clone(), place.clone())).ok_or_else(invalid)?;
            if self.holds_text_partials(&key, &place) {
                // A split place's inherited erase subtracts from the partial of the owner of the erased rows' cells, with no
                // label partition of the place, and is owed to the anchor like an erase's (SHARD-v2 R57 §3.1, R51).
                if !labels.is_empty() { return Err(invalid()); }
                next.erase_text_partial(&key, &place, decision, &edit, owner.ok_or_else(invalid)?)?;
                continue;
            }
            let previous = self.text_epochs(&key, &place).ok_or_else(invalid)?;
            let epochs = previous.apply_inherited_source_erasure(head, decision, &edit, labels, floor)?;
            let changed = edit.retired.iter().map(|version| version.iid).collect::<BTreeSet<_>>();
            next.install_text_epoch_update(key, place, epochs, changed);
        }
        let index = next.index_mut();
        index.text_epochs.retire_unbacked();
        index.erasure.record_lineage_masks(decision, erases);
        Ok(next)
    }

    /// The epoch sets this head holds at the places `keep` holds, each whole and as published (SHARD-v2 ix-stats, R27): a
    /// whole place's set, or a shared place's published history. Never read per label here; a set moves as one value.
    pub fn moved_text_epochs(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> MovedTextEpochs {
        self.index.text_epochs.images.iter().filter(|((key, place), _)| keep(&key.table, place))
            .map(|((key, place), epochs)| (key.clone(), place.clone(), Arc::clone(epochs))).collect()
    }

    /// The partials this owner holds in its register at the places `keep` holds, own and absorbed, as they are (SHARD-v2 R57
    /// §3.1): what a handoff of this owner's last cell of those places to a shard that held none of them carries, beside the
    /// sets ([`Self::moved_text_epochs`]). Each partial moves as one value, its origin with it.
    pub fn moved_text_partials(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> MovedTextPartials {
        self.index.text_epochs.partials.iter().filter(|((key, place, _), _)| keep(&key.table, place))
            .map(|((key, place, origin), partial)| (key.clone(), place.clone(), *origin, Arc::clone(partial))).collect()
    }

    /// This owner's exact share of the places `keep` holds, by place: its own partial ([`Self::text_partials`]) and each it
    /// absorbed. What a handoff of this owner's last cell of a place to a shard that owns other cells of it carries, to be
    /// absorbed there under (giver, `Place` version).
    pub fn moved_owner_partials(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> Result<MovedTextPartials> {
        let epochs = &self.index.text_epochs;
        let places: BTreeSet<(SectionKey, Vec<u8>)> = epochs.images.keys().cloned()
            .chain(epochs.partials.keys().map(|(key, place, _)| (key.clone(), place.clone())))
            .filter(|(key, place)| keep(&key.table, place)).collect();
        let mut moved = Vec::new();
        for (key, place) in places {
            for (origin, partial) in self.text_partials(&key, &place)? {
                moved.push((key.clone(), place.clone(), origin, partial));
            }
        }
        Ok(moved)
    }

    /// The places this head holds a published text history of (SHARD-v2 R57 §3.1): a shared place's history, which only the owner of
    /// its anchor cell advances. What the anchor's sampling tick walks.
    pub fn text_history_places(&self) -> Vec<(SectionKey, Vec<u8>)> {
        self.index.text_epochs.images.iter().filter(|(_, set)| set.is_history()).map(|(address, _)| address.clone()).collect()
    }

    /// The shared places this owner holds its own partial of, by projection and place (SHARD-v2 R57 §3.1): the places the
    /// anchors' tick discovers, a place born split holding no history until its anchor's first sample.
    pub fn text_partial_places(&self) -> BTreeSet<(SectionKey, Vec<u8>)> {
        self.index.text_epochs.partials.keys().map(|(key, place, _)| (key.clone(), place.clone())).collect()
    }

    /// The anchor's sample record of `place` under `key` (SHARD-v2 R57 §3.1): the place's published history, as this head
    /// holds it, advanced from `sum`, every owner's exact partial summed at the pinned cut `sample`, with this head's history
    /// floor, and the digest of what it publishes. The caller is the owner of the place's anchor cell at `sample`; the record,
    /// appended to its stream and folded ([`DbHead::fold_control`]), is the publication. A place this head holds no
    /// history of is born split: its first sample starts from the empty history ([`super::TextSamplePublished::born`]).
    pub fn text_sample(
        &self, key: &SectionKey, place: &[u8], sample: TimedCut, sum: BTreeMap<rtdb_index::text::epochs::TextLabel, rtdb_index::text::epochs::PartitionDelta>,
        owed: Vec<HistoryCorrection>,
    ) -> Result<super::TextSamplePublished> {
        let floor = Version(self.raised_floor().map_or(0, |floor| floor.position));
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
    pub fn owed_text_corrections(&self, key: &SectionKey, place: &[u8]) -> Vec<HistoryCorrection> {
        let lo = (key.clone(), place.to_vec(), 0, 0);
        let hi = (key.clone(), place.to_vec(), u64::MAX, u32::MAX);
        self.index.text_epochs.owed.range(lo..=hi)
            .map(|((_, _, decision, owner), correction)| HistoryCorrection { decision: *decision, owner: *owner, correction: correction.as_ref().clone() })
            .collect()
    }

    /// Whether this head's ledger holds the correction of `owner`'s erase at `decision` as applied to `place` under `key`.
    pub fn text_correction_settled(&self, key: &SectionKey, place: &[u8], decision: u64, owner: u32) -> bool {
        self.index.text_epochs.settled.contains_key(&(key.clone(), place.to_vec(), decision, owner))
    }

    /// The corrections owed and settled at the places `keep` holds: what a handoff carries with them, whichever cells it moves,
    /// so the owners and the anchor of the place find them wherever its partials and history come to lie.
    pub fn moved_text_corrections(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> MovedTextCorrections {
        let epochs = &self.index.text_epochs;
        MovedTextCorrections {
            owed: epochs.owed.iter().filter(|((key, place, ..), _)| keep(&key.table, place))
                .map(|(key, owed)| (key.clone(), Arc::clone(owed))).collect(),
            settled: epochs.settled.iter().filter(|((key, place, ..), _)| keep(&key.table, place))
                .map(|(key, sample)| (key.clone(), *sample)).collect(),
        }
    }

    /// This head with a giver's corrections at the places `keep` holds joined to its own: a union, since a correction is the same
    /// (decision, owner) wherever it is shown and a ledger entry the giver holds is settled at the place; a repeated handoff
    /// changes nothing.
    pub fn with_carried_text_corrections(&self, keep: impl Fn(&TableRef, &[u8]) -> bool, carried: &MovedTextCorrections) -> Self {
        let held = &self.index.text_epochs;
        let owed: Vec<_> = carried.owed.iter().filter(|((key, place, ..), _)| keep(&key.table, place))
            .filter(|(key, _)| !held.owed.contains_key(key)).collect();
        let settled: Vec<_> = carried.settled.iter().filter(|((key, place, ..), _)| keep(&key.table, place))
            .filter(|(key, _)| !held.settled.contains_key(key)).collect();
        if owed.is_empty() && settled.is_empty() { return self.clone(); }
        let mut next = self.clone();
        let epochs = &mut next.index_mut().text_epochs;
        for (key, correction) in owed { epochs.owed.insert(key.clone(), Arc::clone(correction)); }
        for (key, sample) in settled { epochs.settled.insert(key.clone(), *sample); }
        next
    }

    /// The published histories of the places `keep` holds (SHARD-v2 R57 §3.1): a shared place's history as this head holds it,
    /// or, for a set this owner held while it owned the place whole, that set without its source records. What a handoff of a
    /// shared place's anchor cell carries to the receiver that owns the anchor cell from then on.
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
    ) -> Result<BTreeMap<rtdb_index::text::epochs::TextLabel, rtdb_index::text::epochs::PartitionDelta>> {
        let partials = self.text_partials(key, place)?;
        rtdb_index::text::epochs::sum_partials(partials.iter().map(|(_, partial)| partial.as_ref()))
    }

    /// Whether this owner keeps `place` under `key` as partials (SHARD-v2 R57 §3.1): it holds a partial of it, own or absorbed,
    /// or its published history. Such a place stays kept so while this owner holds any of it, even once it owns the whole
    /// place again: what it holds is a share and a history, never a set it may recount into one.
    pub fn holds_text_partials(&self, key: &SectionKey, place: &[u8]) -> bool {
        self.text_epochs(key, place).is_some_and(PlaceEpochs::is_history)
            || self.index.text_epochs.partials_at(key, place).next().is_some()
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
        &mut self, key: &SectionKey, place: &[u8], at: Version, edit: &rtdb_index::text::epochs::SourceErase, owner: u32,
    ) -> Result<()> {
        let own = self.own_text_partial(key, place)?.ok_or_else(invalid)?;
        let (next, corrections) = own.erase(at, edit)?;
        self.install_own_partial(key, place, next);
        // The erase corrected the samples published before it, which only the anchor holds: what each of this owner's erased
        // sources contributed over its own sample intervals is owed to the anchor, signed, to be applied once at its next sample.
        let owed = ErasePartition::published_of(&corrections);
        let floor = Version(self.raised_floor().map_or(0, |floor| floor.position));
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

    /// This head with the giver's partials at the places `keep` holds absorbed beside its own (SHARD-v2 R57 §3.1): the receiver
    /// owns other cells of those places and keeps its own partial of each; the giver's own partial is **set** under `origin`
    /// (the giver's shard and the version of the `Place` that moved it), and each one the giver absorbed is set under its own
    /// origin. A replayed handoff sets the same entries, and an absorption under another `Place` version never overwrites this
    /// one.
    pub fn with_absorbed_text_epochs(
        &self, keep: impl Fn(&TableRef, &[u8]) -> bool, origin: PartialOrigin, partials: &MovedTextPartials,
    ) -> Self {
        let mut next = self.clone();
        let held = &mut next.index_mut().text_epochs.partials;
        let stale: Vec<_> = held.keys().filter(|(key, place, held)| keep(&key.table, place) && *held == Some(origin)).cloned().collect();
        for key in stale {
            held.remove(&key);
        }
        for (key, place, from, partial) in partials.iter().filter(|(key, place, ..)| keep(&key.table, place)) {
            held.insert((key.clone(), place.clone(), Some(from.unwrap_or(origin))), Arc::clone(partial));
        }
        next
    }

    /// This head with the published histories of the places `keep` holds **set** to `histories`, the giver's, as the anchor
    /// cell of each moves to it (SHARD-v2 R57 §3.1): its own copy, if any, is replaced, never added to, so a replayed handoff
    /// sets the same history again. Its partials stay, and a whole set it held of such a place, its share until now, becomes
    /// its own partial first ([`OwnerPartial::of_whole`]): a history never takes a share's place.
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

    /// This head without the published histories it holds at places whose anchor cell it no longer owns (SHARD-v2 R57 §3.1): the
    /// owner of the anchor cell took the history at the handoff, set not added, and is the only one that advances it, so a copy
    /// left here is never read and never advanced. `seat` says where this owner stands at each place it holds a set or history
    /// of, `None` for a place it concerns not. An owner that keeps other cells of the place keeps its share as its partial: a
    /// whole set it still held becomes its own partial first ([`OwnerPartial::of_whole`]), as a history never takes a share's
    /// place; an owner of no cell keeps none (its partials moved), and a whole set it holds is the giver's of a place handed
    /// whole, which this does not touch.
    pub fn with_released_histories(&self, seat: impl Fn(&TableRef, &[u8]) -> Result<Option<TextSeat>>) -> Result<Self> {
        let mut released = Vec::new();
        for ((key, place), set) in self.index.text_epochs.images.iter() {
            match seat(&key.table, place)? {
                Some(TextSeat::Share) => {
                    let share = if set.is_history() { None } else { Some(self.own_text_partial(key, place)?.ok_or_else(invalid)?) };
                    released.push((key.clone(), place.clone(), share));
                }
                Some(TextSeat::Gone) if set.is_history() => released.push((key.clone(), place.clone(), None)),
                Some(TextSeat::Anchor | TextSeat::Gone) | None => {}
            }
        }
        if released.is_empty() { return Ok(self.clone()); }
        let mut next = self.clone();
        let epochs = &mut next.index_mut().text_epochs;
        for (key, place, share) in released {
            if let Some(share) = share {
                epochs.partials.entry((key.clone(), place.clone(), None)).or_insert(share);
            }
            epochs.remove(&key, &place);
        }
        Ok(next)
    }

    pub fn clear_text_place_epochs(&mut self, table: &TableRef, place: &[u8]) {
        let epochs = &mut self.index_mut().text_epochs;
        let partials: Vec<_> = epochs.partials.keys().filter(|(key, at, _)| key.table == *table && at == place).cloned().collect();
        for key in partials {
            epochs.partials.remove(&key);
        }
        let corrections: Vec<_> = epochs.owed.keys().chain(epochs.settled.keys())
            .filter(|(key, at, ..)| key.table == *table && at == place).cloned().collect();
        for key in corrections {
            epochs.owed.remove(&key);
            epochs.settled.remove(&key);
        }
        if let Some(keys) = epochs.by_place.remove(&(table.clone(), place.to_vec())) {
            for key in keys {
                epochs.remove_image(key, place.to_vec());
            }
        }
    }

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
    const ANCESTORS: &'static [Ancestor<Self>] = &[
        Ancestor {
            id: UNPARTITIONED_TEXT_EPOCHS_ID,
            decode_and_upgrade: Self::decode_unpartitioned,
        },
        Ancestor {
            id: NONEXPIRING_TEXT_EPOCHS_ID,
            decode_and_upgrade: Self::decode_nonexpiring,
        },
        Ancestor {
            id: CORPUS_TEXT_EPOCHS_ID,
            decode_and_upgrade: Self::decode_corpus,
        },
        Ancestor {
            id: AXIS_TEXT_EPOCHS_ID,
            decode_and_upgrade: Self::decode_axes,
        },
        Ancestor {
            id: SAMPLED_TEXT_EPOCHS_ID,
            decode_and_upgrade: Self::decode_sample_clocks,
        },
    ];

    fn encode(&self) -> Result<Vec<u8>> {
        let places: BTreeMap<_, _> = self.images.iter().collect();
        let partitions_with_source_histories = codec().serialize(&places).map_err(|_| invalid())?;
        // Empty where no place was ever split, so the snapshot of a database of one owner is the bytes it always was.
        let owner_partials = if self.partials.is_empty() { Vec::new() } else {
            let partials: BTreeMap<_, _> = self.partials.iter().collect();
            codec().serialize(&partials).map_err(|_| invalid())?
        };
        // Likewise empty where no erase corrected a split place.
        let history_corrections = if self.owed.is_empty() && self.settled.is_empty() { Vec::new() } else {
            let owed: BTreeMap<_, _> = self.owed.iter().collect();
            let settled: BTreeMap<_, _> = self.settled.iter().collect();
            codec().serialize(&(owed, settled)).map_err(|_| invalid())?
        };
        Ok(proto::TextEpochsSnapshot { partitions_with_source_histories, owner_partials, history_corrections, source_identity_revision: Some(VersionId::ENCODING_REVISION), ..Default::default() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::TextEpochsSnapshot::decode(bytes).map_err(|_| invalid())?;
        let mut epochs = Self::decode_positioned_snapshot(&snapshot)?;
        if !snapshot.history_corrections.is_empty() {
            let bytes = &snapshot.history_corrections;
            let (owed, settled): (BTreeMap<CorrectionKey, Arc<PublishedCorrection>>, BTreeMap<CorrectionKey, Version>) =
                codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
            if owed.is_empty() && settled.is_empty() { return Err(invalid()); }
            epochs.owed = owed.into_iter().collect();
            epochs.settled = settled.into_iter().collect();
        }
        Ok(epochs)
    }
}

impl TextEpochs {
    fn decode_positioned_snapshot(snapshot: &proto::TextEpochsSnapshot) -> Result<Self> {
        if snapshot.source_identity_revision != Some(VersionId::ENCODING_REVISION) || !snapshot.absorbed_partials.is_empty() {
            return Err(invalid());
        }
        let mut epochs = Self::decode_own(snapshot)?;
        if !snapshot.owner_partials.is_empty() {
            let bytes = &snapshot.owner_partials;
            let partials: BTreeMap<PartialKey, Arc<OwnerPartial>> =
                codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
            if partials.is_empty() { return Err(invalid()); }
            epochs.partials = partials.into_iter().collect();
        }
        Ok(epochs)
    }

    fn decode_own(snapshot: &proto::TextEpochsSnapshot) -> Result<Self> {
        if !snapshot.places.is_empty() || !snapshot.partitions.is_empty()
            || !snapshot.partitions_with_expiry.is_empty() || !snapshot.partitions_with_axes.is_empty()
            || !snapshot.partitions_with_sample_clocks.is_empty()
        {
            return Err(invalid());
        }
        let bytes = &snapshot.partitions_with_source_histories;
        let places: BTreeMap<_, _> = codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
        Ok(Self::from_images(places))
    }

    fn decode_unpartitioned(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::TextEpochsSnapshot::decode(bytes).map_err(|_| invalid())?;
        if !snapshot.partitions.is_empty() || !snapshot.partitions_with_expiry.is_empty() || !snapshot.partitions_with_axes.is_empty()
            || !snapshot.partitions_with_sample_clocks.is_empty() || !snapshot.partitions_with_source_histories.is_empty()
        { return Err(invalid()); }
        let places: BTreeMap<(SectionKey, Vec<u8>), legacy::Corpus> = codec()
            .with_limit(snapshot.places.len() as u64).deserialize(&snapshot.places).map_err(|_| invalid())?;
        Ok(Self::from_images(places.into_iter().map(|(key, era)| {
            Ok((key, Arc::new(PlaceEpochs::from_unlabelled(Arc::new(era.upgrade()?)))))
        }).collect::<Result<Vec<_>>>()?))
    }

    fn decode_nonexpiring(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::TextEpochsSnapshot::decode(bytes).map_err(|_| invalid())?;
        if !snapshot.places.is_empty() || !snapshot.partitions_with_expiry.is_empty() || !snapshot.partitions_with_axes.is_empty()
            || !snapshot.partitions_with_sample_clocks.is_empty() || !snapshot.partitions_with_source_histories.is_empty()
        { return Err(invalid()); }
        let places: BTreeMap<(SectionKey, Vec<u8>), legacy::Labels> = codec()
            .with_limit(snapshot.partitions.len() as u64).deserialize(&snapshot.partitions).map_err(|_| invalid())?;
        Ok(Self::from_images(places.into_iter().map(|(key, images)| Ok((key, Arc::new(images.upgrade()?))))
            .collect::<Result<Vec<_>>>()?))
    }

    fn decode_corpus(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::TextEpochsSnapshot::decode(bytes).map_err(|_| invalid())?;
        if !snapshot.places.is_empty() || !snapshot.partitions.is_empty() || !snapshot.partitions_with_axes.is_empty()
            || !snapshot.partitions_with_sample_clocks.is_empty() || !snapshot.partitions_with_source_histories.is_empty()
        { return Err(invalid()); }
        let places: BTreeMap<(SectionKey, Vec<u8>), legacy::Place> = codec().with_limit(snapshot.partitions_with_expiry.len() as u64)
            .deserialize(&snapshot.partitions_with_expiry).map_err(|_| invalid())?;
        Ok(Self::from_images(places.into_iter().map(|(key, place)| Ok((key, Arc::new(place.upgrade()?))))
            .collect::<Result<Vec<_>>>()?))
    }

    fn decode_axes(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::TextEpochsSnapshot::decode(bytes).map_err(|_| invalid())?;
        if !snapshot.places.is_empty() || !snapshot.partitions.is_empty() || !snapshot.partitions_with_expiry.is_empty()
            || !snapshot.partitions_with_sample_clocks.is_empty() || !snapshot.partitions_with_source_histories.is_empty()
        { return Err(invalid()); }
        let bytes = snapshot.partitions_with_axes;
        let places: BTreeMap<(SectionKey, Vec<u8>), legacy::AxesPlace> = codec()
            .with_limit(bytes.len() as u64).deserialize(&bytes).map_err(|_| invalid())?;
        Ok(Self::from_images(places.into_iter().map(|(key, place)| (key, Arc::new(place.upgrade())))))
    }

    fn decode_sample_clocks(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::TextEpochsSnapshot::decode(bytes).map_err(|_| invalid())?;
        if !snapshot.places.is_empty() || !snapshot.partitions.is_empty() || !snapshot.partitions_with_expiry.is_empty()
            || !snapshot.partitions_with_axes.is_empty() || !snapshot.partitions_with_source_histories.is_empty()
        { return Err(invalid()); }
        let bytes = snapshot.partitions_with_sample_clocks;
        let places: BTreeMap<(SectionKey, Vec<u8>), legacy::SampledPlace> = codec()
            .with_limit(bytes.len() as u64).deserialize(&bytes).map_err(|_| invalid())?;
        Ok(Self::from_images(places.into_iter().map(|(key, place)| (key, Arc::new(place.upgrade())))))
    }
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid text statistics snapshot")
}


#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_index::text::epochs::{CorpusDelta, CorpusEpochs, PartitionDelta};
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

    #[test]
    fn text_statistics_snapshot_is_required_after_schema_admission() -> Result<()> {
        use rtdb_history::{Entry, admission::SchemaAdmitted};

        let inventory = crate::catalog::roots::host_inventory();
        let without_epoch = |head: &DbHead| {
            Entry::new(head.snapshots()?.sections().iter()
                .filter(|section| section.family() != TextEpochs::NAME).cloned().collect())
        };
        let genesis = DbHead::genesis([1; 16]);
        assert!(DbHead::restore(&without_epoch(&genesis)?, &inventory).is_ok());

        let admitted = genesis.admit_schemas(
            SchemaAdmitted::from_single(TextEpochs::NAME, TextEpochs::ID), &inventory,
        )?;
        assert!(DbHead::restore(&without_epoch(&admitted)?, &inventory).is_err());
        assert!(DbHead::restore(&admitted.snapshots()?, &inventory).is_ok());
        Ok(())
    }

    #[test]
    fn text_statistics_reopen_with_the_same_published_and_live_corpus() -> Result<()> {
        let mut head = DbHead::genesis([1; 16]).advance(TimedCut {
            basis: Cut::new([1; 16], 11), system_time: Timestamp(11),
        })?;
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let term = [7; 32];
        let corpus = CorpusDelta {
            documents: 640, length: 6400, frequencies: BTreeMap::from([(term.to_vec(), 30)]),
        };
        let drift = || CorpusDelta { documents: 10, length: 100, frequencies: BTreeMap::new() };
        let epoch = CorpusEpochs::from_corpus(Version(10), corpus)?.apply(Version(11), drift(), Version(0))?;
        head.install_text_epochs(key.clone(), b"place".to_vec(), PlaceEpochs::from_unlabelled(Arc::new(epoch)));
        let reopened = DbHead::restore(&head.snapshots()?, &crate::catalog::roots::host_inventory())?;
        let before = reopened.text_epochs(&key, b"place").unwrap();
        let held = before.select(Version(11), 0, Some([None]), &[term], 1).unwrap().unwrap();
        assert_eq!(held.statistics.documents, 640);
        let delta = PartitionDelta { corpus: drift(), ..PartitionDelta::default() };
        let after = before.apply(Version(12), 12, BTreeMap::from([(None, delta)]), Version(0))?;
        assert_eq!(after.first_change(&held.epochs, Version(11), Version(12)), Some(Version(12)));
        assert_eq!(after.select(Version(12), 0, Some([None]), &[term], 1).unwrap().unwrap().statistics.documents, 660);
        assert!(reopened.text_epochs(&key, b"foreign").is_none());
        Ok(())
    }

    #[test]
    fn text_statistics_reopen_with_the_predecessor_contribution_of_each_source() -> Result<()> {
        use rtdb_index::projection::VersionId;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let source = VersionId { iid: [4; 16], system_from: 100, version: 0, ordinal: 2 };
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let delta = |sign| PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: 3 * sign, frequencies: BTreeMap::new() },
            expiries: BTreeMap::from([(1000, sign)]),
        };
        let mut owner = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        let checkpoint = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([(source, (None, delta(1)))]))?;
        owner.install_text_epochs(key.clone(), b"place".to_vec(), checkpoint);

        let reopened = DbHead::restore(&owner.snapshots()?, &crate::catalog::roots::host_inventory())?;
        let before = reopened.text_epochs(&key, b"place").unwrap();
        let after = before.apply_sources(cut(11, 110), BTreeMap::from([(source, (None, delta(-1)))]), Version(0))?;
        assert_eq!(after.statistics(Version(10), &[]).unwrap().1.documents, 1);
        assert_eq!(after.statistics(Version(11), &[]).unwrap().1.documents, 0);
        let missing = VersionId { ordinal: 3, ..source };
        assert!(before.apply_sources(cut(11, 110), BTreeMap::from([(missing, (None, delta(-1)))]), Version(0)).is_err());
        Ok(())
    }

    #[test]
    fn text_statistics_carry_sample_clocks_across_checkpoint_and_handoff() -> Result<()> {
        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let open = || DbHead::genesis([1; 16]).advance(cut(11, 301));
        let mut giver = open()?;
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let corpus = || CorpusDelta { documents: 400, length: 800, frequencies: BTreeMap::new() };
        let delta = || CorpusDelta { documents: 1, length: 2, frequencies: BTreeMap::new() };
        let epochs = CorpusEpochs::from_corpus(cut(10, 200), corpus())?.apply(cut(11, 300), delta(), Version(0))?;
        giver.install_text_epochs(key.clone(), b"place".to_vec(), PlaceEpochs::from_unlabelled(Arc::new(epochs)));
        let snapshot = giver.index.text_epochs.encode()?;
        let reopened = DbHead::restore(&giver.snapshots()?, &crate::catalog::roots::host_inventory())?;
        let keep = |table: &TableRef, place: &[u8]| *table == key.table && place == b"place";
        let receiver = open()?.with_handed_text_epochs(keep, &reopened.moved_text_epochs(keep), &reopened.moved_text_partials(keep));
        assert_eq!(receiver.index.text_epochs.encode()?, snapshot);

        let before = receiver.text_epochs(&key, b"place").unwrap();
        let updates = || BTreeMap::from([(None, PartitionDelta { corpus: delta(), ..PartitionDelta::default() })]);
        assert!(before.apply(Version(12), 299, updates(), Version(0)).is_err());
        assert!(before.apply(Version(12), 300, updates(), Version(0)).is_ok());
        Ok(())
    }

    #[test]
    fn text_checkpoint_requires_the_positioned_source_identity_revision() -> Result<()> {
        let encoded = TextEpochs::default().encode()?;
        let mut frame = proto::TextEpochsSnapshot::decode(encoded.as_slice()).unwrap();
        assert_eq!(frame.source_identity_revision, Some(VersionId::ENCODING_REVISION));
        assert!(TextEpochs::try_decode(&encoded).is_ok());

        frame.source_identity_revision = None;
        assert!(TextEpochs::try_decode(&frame.encode_to_vec()).is_err());
        Ok(())
    }

    #[test]
    fn text_statistics_erase_evidence_round_trips_and_folds_at_its_bound_cut() -> Result<()> {
        use rtdb_index::text::epochs::SourceErase;
        use rtdb_value::schema::Framed;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let before = cut(10, 100);
        let erase = cut(11, 150);
        let mut head = DbHead::genesis([1; 16]).advance(before)?;
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let place = b"here".to_vec();
        let foreign = b"there".to_vec();
        let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 0, ordinal: 1 };
        let documents = (0..10).map(|id| (row(id), (None, PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 2, frequencies: BTreeMap::new() },
            ..PartitionDelta::default()
        }))).collect();
        let initial = PlaceEpochs::from_sources(before, None, documents)?;
        head.install_text_epochs(key.clone(), place.clone(), initial.clone());
        head.install_text_epochs(key.clone(), foreign.clone(), initial);
        let evidence = head.prepare_text_erase(erase, BTreeMap::from([((key.clone(), place.clone()), SourceErase {
            retired: BTreeSet::from([row(0)]), changes: BTreeMap::new(),
        })]))?;
        let section = Framed::encode(&evidence)?.into_untyped();
        let decoded: TextEraseCorrections = section.decode()?;
        assert_eq!(decoded, evidence);
        assert!(head.with_text_erase_corrections(decoded.clone()).is_err());
        let erased = head.advance(erase)?.with_text_erase_corrections(decoded.clone())?;
        assert!(erased.with_text_erase_corrections(decoded).is_err());
        let reopened = DbHead::restore(&erased.snapshots()?, &crate::catalog::roots::host_inventory())?;
        let stats = |place: &[u8]| reopened.text_epochs(&key, place).unwrap()
            .statistics(before.basis.version(), &[]).unwrap().1;
        assert_eq!((stats(&place).documents, stats(&place).length), (9, 18));
        assert_eq!((stats(&foreign).documents, stats(&foreign).length), (10, 20));
        Ok(())
    }

    #[test]
    fn text_statistics_erase_evidence_retires_historical_sources_with_same_cut_writes() -> Result<()> {
        use rtdb_index::{projection::VersionId, text::epochs::SourceErase};
        use rtdb_value::schema::Framed;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let version = |id, time| VersionId { iid: [id; 16], system_from: time, version: 0, ordinal: 1 };
        let erase = version(1, 100);
        let kept = version(2, 100);
        let replacement = version(1, 110);
        let inserted = version(3, 120);
        let delta = |sign, length| (None, PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: sign * length, frequencies: BTreeMap::new() },
            ..PartitionDelta::default()
        });
        let seed = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([
            (erase, delta(1, 3)), (kept, delta(1, 2)),
        ]))?;
        let before = seed.apply_sources(cut(11, 110), BTreeMap::from([
            (erase, delta(-1, 3)), (replacement, delta(1, 4)),
        ]), Version(0))?;
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let place = b"place".to_vec();
        let mut head = DbHead::genesis([1; 16]).advance(cut(11, 110))?;
        head.install_text_epochs(key.clone(), place.clone(), before);
        let sources = BTreeMap::from([((key.clone(), place.clone()), SourceErase {
            retired: [erase].into_iter().collect(), changes: BTreeMap::from([(inserted, delta(1, 2))]),
        })]);
        let evidence = head.prepare_text_erase(cut(12, 120), sources)?;
        let frame = Framed::encode(&evidence)?.into_untyped();
        let opened: TextEraseCorrections = frame.decode()?;
        assert_eq!(opened, evidence);
        let (mut partitions, sources) = opened.into_transitions();
        partitions.get_mut(&(key.clone(), place.clone())).unwrap().get_mut(&None).unwrap().live.corpus.length += 1;
        let wrong = TextEraseCorrections::from_transitions(cut(12, 120), partitions, sources)?;
        let staged = head.advance(cut(12, 120))?;
        assert!(staged.with_text_erase_corrections(wrong).is_err());
        let applied = staged.with_text_erase_corrections(evidence)?;
        let epochs = applied.text_epochs(&key, &place).unwrap();
        let historical = epochs.statistics(Version(10), &[]).unwrap().1;
        let current = epochs.statistics(Version(12), &[]).unwrap().1;
        assert_eq!((historical.documents, historical.length), (1, 2));
        assert_eq!((current.documents, current.length), (3, 8));
        let retry = epochs.source_erasure(cut(13, 130), &SourceErase {
            retired: [erase].into_iter().collect(), changes: BTreeMap::new(),
        })?;
        assert!(retry.unwrap().is_empty());
        Ok(())
    }

    #[test]
    fn inherited_text_erase_plans_only_the_named_sources_from_the_reflected_suffix() -> Result<()> {
        use rtdb_history::admission::SchemaAdmitted;
        use rtdb_value::schema::Framed;
        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let table = TableRef::new("app", "docs");
        let legacy = TableRef::new("app", "legacy");
        let key = SectionKey { table: table.clone(), identity: [2; 32], generation: 1 };
        let a = VersionId { iid: [1; 16], system_from: 50, version: 0, ordinal: 1 };
        let b = VersionId { iid: [2; 16], system_from: 50, version: 0, ordinal: 1 };
        let newer = VersionId { iid: a.iid, system_from: 110, version: 0, ordinal: 3 };
        let contribution = |documents, length| (None, PartitionDelta {
            corpus: CorpusDelta { documents, length, frequencies: BTreeMap::new() },
            ..PartitionDelta::default()
        });
        let first = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([(a, contribution(1, 3))]))?;
        let left = first.apply_sources(cut(11, 110), BTreeMap::from([
            (a, contribution(-1, -3)), (newer, contribution(1, 5)),
        ]), Version(0))?;
        let inventory = crate::catalog::roots::host_inventory();
        let mut head = DbHead::genesis([1; 16]).with_ancestors([9; 16], 4, &DbHead::genesis([9; 16]))
            .advance(cut(11, 110))?.admit_schemas(
            SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &inventory,
        )?;
        head.install_text_epochs(key.clone(), b"left".to_vec(), left);
        head.install_text_epochs(key.clone(), b"right".to_vec(), PlaceEpochs::from_sources(cut(10, 100), None,
            BTreeMap::from([(b, contribution(1, 4))]))?);
        head.install_text_epochs(key.clone(), b"other".to_vec(), PlaceEpochs::from_sources(cut(11, 110), None,
            BTreeMap::from([(VersionId { iid: [3; 16], ..b }, contribution(1, 7))]))?);
        let rewound = PlaceEpochs::from_sources(cut(10, 100), None,
            BTreeMap::from([(VersionId { iid: [4; 16], ..b }, contribution(1, 3))]))?
            .apply_sources(cut(11, 110), BTreeMap::new(), Version(0))?
            .at_restore_cap(Version(10)).unwrap();
        assert!(!rewound.has_live_source_history());
        head.install_text_epochs(key.clone(), b"rewound".to_vec(), rewound);
        let suffix = [
            ErasedSubjects {
                t_e: Timestamp(110), version: 0,
                tables: BTreeMap::from([
                    (table.clone(), BTreeMap::from([(Iid(a.iid), 2)])),
                    (legacy.clone(), BTreeMap::from([(Iid(a.iid), 2)])),
                ]),
                versions: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid(b.iid), BTreeSet::from([
                    EraseMark { time: Timestamp(50), version: 0, ordinal: 1 },
                    EraseMark { time: Timestamp(57), version: 0, ordinal: 1 },
                ]))]))]),
            },
            ErasedSubjects {
                t_e: Timestamp(49), version: 0,
                tables: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid(a.iid), 1)]))]),
                versions: BTreeMap::new(),
            },
        ];
        let erases = [([9; 16], 7)];
        let plan = head.prepare_masked_text_erase(cut(20, 110), &erases, &masked_text_subjects(&suffix))?;
        assert_eq!(plan.affected_tables, BTreeSet::from([table.clone(), legacy]));
        let edits = plan.corrections.source_transitions();
        assert_eq!(edits[&(key.clone(), b"left".to_vec())].retired, BTreeSet::from([a]));
        assert_eq!(edits[&(key.clone(), b"right".to_vec())].retired, BTreeSet::from([b]));
        let section = Framed::encode(&plan.corrections)?.into_untyped();
        let evidence: TextEraseCorrections = section.decode()?;
        assert!(head.with_corrected_lineage_mask(Version(21), &erases, evidence.clone()).is_err());
        let reflected = head.with_corrected_lineage_mask(Version(20), &erases, evidence)?;
        assert_eq!(reflected.head(), head.head());
        assert_eq!(reflected.applied_erase_mask([9; 16]), Some(7));
        let reopened = DbHead::restore(&reflected.snapshots()?, &inventory)?;
        assert!(reopened.text_epochs(&key, b"rewound").is_none());
        let stats = |at, place: &[u8]| reopened.text_epochs(&key, place).unwrap().statistics(at, &[]).unwrap().1;
        assert_eq!(stats(Version(10), b"left").documents, 0);
        assert_eq!(stats(Version(11), b"left").length, 5);
        assert_eq!(stats(Version(11), b"other").length, 7);
        assert_eq!(stats(Version(10), b"right").documents, 0);
        Ok(())
    }

    #[test]
    fn text_statistics_upgrade_an_axis_checkpoint_without_sample_clocks() -> Result<()> {
        let place = (SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 }, vec![1u8]);
        let at = Version(10);
        let partitions = BTreeMap::from([(None::<[u8; 32]>, (
            at, None::<()>, BTreeMap::from([(at, 30i128)]), BTreeMap::from([(at, 90i128)]),
            BTreeMap::<Vec<u8>, ()>::new(),
        ))]);
        let image = (None::<String>, at, at, partitions);
        let expiry = BTreeMap::from([(None::<[u8; 32]>, (
            None::<BTreeMap<i64, i128>>, BTreeMap::from([(at, Some(40i64))]),
        ))]);
        let axes = (image, expiry);
        let partitions_with_axes = codec().serialize(&BTreeMap::from([(place.clone(), axes)])).unwrap();
        let bytes = proto::TextEpochsSnapshot { partitions_with_axes, ..Default::default() }.encode_to_vec();
        let upgraded = TextEpochs::decode_axes(&bytes)?;
        upgraded.validate(at)?;
        let (_, stats) = upgraded.images[&place].statistics(at, &[]).unwrap();
        assert_eq!((stats.documents, stats.length), (30, 90));
        assert!(upgraded.images[&place].select(at, 39, Some([None]), &[], 1).unwrap().is_some());
        assert!(upgraded.images[&place].select(at, 40, Some([None]), &[], 1).unwrap().is_none());
        assert!(TextEpochs::try_decode(&bytes).is_err());
        Ok(())
    }

    /// SHARD-v2 R57 §3.1, the double count: a place the giver held whole is shared with a receiver that takes rows 2 and 3 by
    /// handoff and holds no set of it. The receiver's delete of moved row 2 and the giver's delete of its own row 1 each fold
    /// into the deleting owner's partial; nothing is recounted, so the owners' sum is the one row left, counted once.
    /// Today's bug recounted the receiver's rows (2 and 3) into a set of its own while the giver still counted them.
    #[test]
    fn a_shared_place_s_deletes_at_both_owners_fold_into_their_partials_and_never_count_twice() -> Result<()> {
        use rtdb_index::text::epochs::sum_partials;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let row = |id| VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 };
        let document = |sign| (None, PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: 4 * sign, frequencies: BTreeMap::new() },
            ..PartitionDelta::default()
        });
        let whole = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([
            (row(1), document(1)), (row(2), document(1)), (row(3), document(1)),
        ]))?;
        let mut giver = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        giver.install_text_epochs(key.clone(), b"place".to_vec(), whole);
        let mut receiver = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        assert!(!receiver.holds_text_partials(&key, b"place") && giver.text_partials(&key, b"place")?.len() == 1);

        receiver.fold_text_partial(&key, b"place", Version(11), &BTreeMap::from([(row(2), document(-1))]))?;
        giver.fold_text_partial(&key, b"place", Version(12), &BTreeMap::from([(row(1), document(-1))]))?;
        let receiver = receiver.advance(cut(11, 110))?;
        let giver = giver.advance(cut(12, 120))?;
        let own = |head: &DbHead| head.text_partials(&key, b"place").unwrap();
        assert_eq!(own(&receiver)[0].1.label(None).documents, -1, "the moved row's delete is a signed delta at the receiver");
        assert_eq!(own(&giver)[0].1.label(None).documents, 2, "the giver's partial is its whole set's counts less its own delete");
        assert!(giver.text_epochs(&key, b"place").unwrap().is_history(), "the giver's set stays as the published history alone");
        assert!(receiver.text_epochs(&key, b"place").is_none(), "no set is recounted at the receiver");
        assert!(giver.text_locations_of(&key.table, Iid(row(3).iid)).next().is_none(), "a history indexes no source");
        let partials: Vec<_> = own(&giver).into_iter().chain(own(&receiver)).map(|(_, partial)| partial).collect();
        let sum = sum_partials(partials.iter().map(|partial| partial.as_ref()))?;
        assert_eq!(sum[&None].corpus.documents, 1, "only row 3 is left, counted once");

        let reopened = DbHead::restore(&receiver.snapshots()?, &crate::catalog::roots::host_inventory())?;
        assert_eq!(own(&reopened)[0].1.label(None).documents, -1, "the partial register reopens from its own snapshot field");
        Ok(())
    }

    /// SHARD-v2 R57 §3.1 (#4): the anchor's sample is a durable record. Folding it advances the published history exactly as
    /// the anchor published it; a replay from the anchor's snapshot, or a failover that reopens its stream, folds the same
    /// record to the same history; a new anchor owner that took the history at handoff continues from it; and a record whose
    /// fold does not reproduce the recorded history is refused.
    #[test]
    fn an_anchor_s_sample_record_reproduces_its_publication_on_replay_and_failover() -> Result<()> {
        use rtdb_index::text::epochs::sum_partials;
        use rtdb_value::schema::Framed;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let documents = (0..200u8).map(|id| (VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 }, (None, PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 10, frequencies: BTreeMap::new() },
            ..PartitionDelta::default()
        }))).collect();
        let whole = PlaceEpochs::from_sources(cut(10, 100), None, documents)?;
        let mut anchor = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        anchor.install_text_epochs(key.clone(), b"place".to_vec(), whole.clone());
        anchor.fold_text_partial(&key, b"place", Version(11), &BTreeMap::new())?;
        let anchor = anchor.advance(cut(12, 120))?;
        // Another owner grew the place by 100 documents: the sum at the pinned cut is outside the band.
        let own = OwnerPartial::of_whole(&whole)?;
        let grown = (0..100u8).map(|id| (VersionId { iid: [id; 16], system_from: 11, version: 0, ordinal: 1 }, (None, PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 10, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
        }))).collect();
        let other = OwnerPartial::default().apply(Version(11), &grown)?;
        let sum = sum_partials([&own, &other])?;
        let record = anchor.text_sample(&key, b"place", cut(12, 120), sum, Vec::new())?;
        let section = Framed::encode(&record)?.into_untyped();
        let decoded: crate::history::TextSamplePublished = section.decode()?;
        assert_eq!(decoded, record, "the record round-trips");

        let before = DbHead::restore(&anchor.snapshots()?, &crate::catalog::roots::host_inventory())?;
        let published = anchor.fold_control(&section, 13)?;
        let replayed = before.fold_control(&section, 13)?;
        let documents = |head: &DbHead, at| head.text_epochs(&key, b"place").unwrap().statistics(Version(at), &[]).unwrap().1.documents;
        assert_eq!(documents(&published, 12), 300, "the anchor published the sum");
        assert_eq!(documents(&published, 10), 200, "an earlier sample is unchanged");
        assert_eq!(crate::history::published_digest(published.text_epochs(&key, b"place").unwrap())?, record.published);
        assert_eq!(crate::history::published_digest(replayed.text_epochs(&key, b"place").unwrap())?, record.published,
            "a replay or a failover folds the record to the same history");
        assert!(published.text_epochs(&key, b"place").unwrap().is_history());
        assert_eq!(published.text_partials(&key, b"place")?[0].1.label(None).documents, 200, "the anchor's own share stays its partial");

        let mut forged = record.clone();
        forged.published[0] ^= 1;
        assert!(anchor.fold_control(&Framed::encode(&forged)?.into_untyped(), 13).is_err(), "a fold must reproduce the record");

        // A new anchor owner takes the history at handoff and continues from it with its next sample.
        let keep = |table: &TableRef, place: &[u8]| *table == key.table && place == b"place";
        let successor = DbHead::genesis([1; 16]).advance(cut(13, 130))?
            .with_text_histories(keep, &published.moved_text_histories(keep))?;
        let next = successor.text_sample(&key, b"place", cut(14, 140), sum_partials([&own])?, Vec::new())?;
        let continued = successor.fold_control(&Framed::encode(&next)?.into_untyped(), 15)?;
        assert_eq!(documents(&continued, 12), 300, "the new anchor holds what the old one published");
        assert_eq!(documents(&continued, 14), 200, "and publishes its own sample after it");
        Ok(())
    }

    /// SHARD-v2 R57 §3.1, R51: an erase at a shared place is charged to the partial of the owner of the erased rows' cells.
    /// The owner's correction is its source transition alone, with no label partition of the place; applying it retires the
    /// rows' records from the owner's own partial, and a correction that names a label partition there is refused.
    #[test]
    fn a_shared_place_s_erase_retires_the_rows_from_the_owner_s_partial() -> Result<()> {
        use rtdb_index::text::epochs::SourceErase;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let row = |id| VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 };
        let document = (None, PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 4, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
        });
        let mut owner = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        owner.fold_text_partial(&key, b"place", Version(10), &BTreeMap::from([(row(1), document.clone()), (row(2), document)]))?;
        let sources = BTreeMap::from([((key.clone(), b"place".to_vec()), SourceErase {
            retired: [row(1)].into_iter().collect(), changes: BTreeMap::new(),
        })]);
        let evidence = owner.prepare_text_erase(cut(11, 110), sources)?;
        assert!(evidence.covers(&key, b"place"));
        let applied = owner.advance(cut(11, 110))?.with_owner_text_erase_corrections(1, evidence)?;
        assert_eq!(applied.text_partials(&key, b"place")?[0].1.label(None).documents, 1, "the erased row left the owner's partial");
        assert!(applied.text_epochs(&key, b"place").is_none(), "no set is installed or recounted");

        let labelled = TextEraseCorrections::from_transitions(cut(11, 110), BTreeMap::from([((key.clone(), b"place".to_vec()),
            BTreeMap::from([(None, rtdb_index::text::epochs::ErasePartition::default())]))]), BTreeMap::from([((key.clone(), b"place".to_vec()),
            SourceErase { retired: [row(1)].into_iter().collect(), changes: BTreeMap::new() })]))?;
        assert!(owner.advance(cut(11, 110))?.with_text_erase_corrections(labelled).is_err(),
            "a shared place's correction names no label partition of the place");
        Ok(())
    }

    /// SHARD-v2 R57 §3.1, R51 (the signed carrier): an owner's erase at a split place owes the anchor its signed correction of the
    /// samples published before it. The anchor applies it with its next sample, once per (decision, owner): the next sample
    /// carries none, a record that names a settled one is refused, and the ledger and the owed set reopen from their snapshot.
    /// GUESSED fixture (unrun): three one-document rows published at cut 10; the anchor is the owner.
    #[test]
    fn an_owner_s_erase_correction_reaches_the_anchor_s_published_history_once() -> Result<()> {
        use rtdb_index::text::epochs::{SourceErase, sum_partials};
        use rtdb_value::schema::Framed;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let row = |id| VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 };
        let document = (None, PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 4, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
        });
        let whole = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([
            (row(1), document.clone()), (row(2), document.clone()), (row(3), document),
        ]))?;
        let mut anchor = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        anchor.install_text_epochs(key.clone(), b"place".to_vec(), whole);
        // The place came to be shared: the set stays as the published history and the partial keeps the sources.
        anchor.fold_text_partial(&key, b"place", Version(11), &BTreeMap::new())?;
        let sources = BTreeMap::from([((key.clone(), b"place".to_vec()), SourceErase {
            retired: [row(1)].into_iter().collect(), changes: BTreeMap::new(),
        })]);
        let evidence = anchor.prepare_text_erase(cut(12, 120), sources)?;
        let erased = anchor.advance(cut(12, 120))?.with_owner_text_erase_corrections(1, evidence)?;
        let owed = erased.owed_text_corrections(&key, b"place");
        assert_eq!(owed.len(), 1, "the erase owes the anchor one correction, authored by its owner");
        assert_eq!((owed[0].decision, owed[0].owner), (12, 1));
        assert!(owed[0].correction[&None].iter().any(|subtraction| subtraction.count == 1), "the erased row's document, over its sample interval");

        let documents = |head: &DbHead, at| head.text_epochs(&key, b"place").unwrap().statistics(Version(at), &[]).unwrap().1.documents;
        assert_eq!(documents(&erased, 10), 3, "the published sample still counts the erased row");
        let sum = |head: &DbHead| sum_partials(head.text_partials(&key, b"place").unwrap().iter().map(|(_, partial)| partial.as_ref()));
        let record = erased.text_sample(&key, b"place", cut(13, 130), sum(&erased)?, owed.clone())?;
        assert_eq!(record.corrections.len(), 1);
        let decoded: crate::history::TextSamplePublished = Framed::encode(&record)?.into_untyped().decode()?;
        assert_eq!(decoded, record, "the record carries its corrections");
        let published = erased.advance(cut(13, 130))?.fold_control(&Framed::encode(&record)?.into_untyped(), 14)?;
        assert_eq!(documents(&published, 10), 2, "the correction subtracted the erased row from the sample it was published in");
        assert!(published.text_correction_settled(&key, b"place", 12, 1));

        let again = published.text_sample(&key, b"place", cut(15, 150), sum(&published)?, owed)?;
        assert!(again.corrections.is_empty(), "a correction the ledger holds is applied once, though the owner still shows it owed");
        let mut replayed = record.clone();
        replayed.sample = cut(15, 150);
        assert!(published.fold_control(&Framed::encode(&replayed)?.into_untyped(), 16).is_err(), "a settled correction is never applied again");

        let reopened = DbHead::restore(&published.snapshots()?, &crate::catalog::roots::host_inventory())?;
        assert!(reopened.text_correction_settled(&key, b"place", 12, 1), "the settle-once ledger is durable");
        assert_eq!(reopened.owed_text_corrections(&key, b"place").len(), 1, "what is owed is durable");
        Ok(())
    }

    /// SHARD-v2 R57 §3.1, R51: an inherited mask erases a row of a split place from the partial of the owner that holds its
    /// record, never from another owner's or from the place's history, and the erase is owed to the anchor as a signed
    /// correction like any other. GUESSED fixture (unrun): the head stands in for a placed owner, whose fold takes its shard
    /// as `owner`; the partial of row `a` is at the owner that folds the mask.
    #[test]
    fn an_inherited_mask_at_a_split_place_goes_through_the_owner_s_partial_and_is_owed_to_the_anchor() -> Result<()> {
        use rtdb_fold_core::erasure::ErasedSubjects;
        use rtdb_history::admission::SchemaAdmitted;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let table = TableRef::new("app", "docs");
        let key = SectionKey { table: table.clone(), identity: [3; 32], generation: 2 };
        let a = VersionId { iid: [1; 16], system_from: 50, version: 0, ordinal: 1 };
        let b = VersionId { iid: [2; 16], system_from: 50, version: 0, ordinal: 1 };
        let contribution = |documents, length| (None, PartitionDelta {
            corpus: CorpusDelta { documents, length, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
        });
        let inventory = crate::catalog::roots::host_inventory();
        let mut head = DbHead::genesis([1; 16]).advance(cut(11, 110))?.admit_schemas(
            SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &inventory,
        )?;
        head.fold_text_partial(&key, b"split", Version(10), &BTreeMap::from([(a, contribution(1, 3)), (b, contribution(1, 4))]))?;
        let suffix = [ErasedSubjects {
            t_e: Timestamp(110), version: 0,
            tables: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid(a.iid), 2)]))]),
            versions: BTreeMap::new(),
        }];
        let erases = [([9; 16], 7)];
        let plan = head.prepare_masked_text_erase(cut(20, 110), &erases, &masked_text_subjects(&suffix))?;
        let edits = plan.corrections.source_transitions();
        assert_eq!(edits[&(key.clone(), b"split".to_vec())].retired, BTreeSet::from([a]), "the owner's partial holds the row's record");
        assert!(plan.corrections.covers(&key, b"split"));

        let section = rtdb_value::schema::Framed::encode(&plan.corrections)?.into_untyped();
        let evidence: TextEraseCorrections = section.decode()?;
        assert!(head.fold_corrected_lineage_mask(Version(20), &erases, evidence.clone(), None).is_err(),
            "a partial is only ever corrected as a shard's");
        let reflected = head.fold_corrected_lineage_mask(Version(20), &erases, evidence, Some(3))?;
        assert_eq!(reflected.applied_erase_mask([9; 16]), Some(7));
        assert_eq!(reflected.text_partials(&key, b"split")?[0].1.label(None).documents, 1, "the erased row left the owner's partial");
        let owed = reflected.owed_text_corrections(&key, b"split");
        assert_eq!(owed.iter().map(|owed| (owed.decision, owed.owner)).collect::<Vec<_>>(), vec![(20, 3)], "owed to the anchor, by owner 3");
        Ok(())
    }

    #[test]
    fn text_retirement_distinguishes_tied_sources_on_diverged_histories() {
        let (root, parent, child) = ([1; 16], [2; 16], [3; 16]);
        let root_head = DbHead::genesis(root);
        let parent_head = DbHead::genesis(parent).with_ancestors(root, 4, &root_head);
        let child_head = DbHead::genesis(child).with_ancestors(parent, 5, &parent_head);
        let applying = child_head.record_lineage_masks(Version(7), &[(root, 9), (parent, 9)]);
        let source = |version| VersionId { iid: [1; 16], system_from: 100, version, ordinal: 1 };
        let epoch = |version| EraseMark { time: Timestamp(100), version, ordinal: 1 };
        let held = [source(4), source(5), source(6), source(7)];
        let exact = InheritedEraseMarks { through: None, exact: BTreeSet::from([epoch(4), epoch(5), epoch(6)]) };
        assert_eq!(exact.retired(&applying, root, &held), BTreeSet::from([source(4)]));
        assert_eq!(exact.retired(&applying, parent, &held), BTreeSet::from([source(4), source(5)]));
        let whole = InheritedEraseMarks { through: Some(epoch(9)), exact: BTreeSet::new() };
        assert_eq!(whole.retired(&applying, root, &held), BTreeSet::from([source(4), source(5), source(6)]));
    }

    /// SHARD-v2 R57 §3.1: a place born split holds no set and so no history to sample. Its anchor starts the history empty at
    /// the cut below its first sample and advances it by that sample, as any later one: the record reproduces on a replay, a
    /// forged digest is refused, and the history is the published one (no source records). GUESSED fixture (unrun): the owner of
    /// the anchor cell holds the only partial, two one-document rows, and the table has no visibility.
    #[test]
    fn a_place_born_split_publishes_on_its_first_sample() -> Result<()> {
        use rtdb_index::text::epochs::sum_partials;
        use rtdb_value::schema::Framed;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let row = |id| VersionId { iid: [id; 16], system_from: 10, version: 0, ordinal: 1 };
        let document = (None, PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 4, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
        });
        let mut anchor = DbHead::genesis([1; 16]).advance(cut(10, 100))?;
        anchor.fold_text_partial(&key, b"place", Version(10), &BTreeMap::from([(row(1), document.clone()), (row(2), document)]))?;
        assert!(anchor.text_epochs(&key, b"place").is_none(), "born split: no set and no history yet");
        assert!(anchor.text_partial_places().contains(&(key.clone(), b"place".to_vec())), "the owners' partials name the place");

        let sum = sum_partials(anchor.text_partials(&key, b"place")?.iter().map(|(_, partial)| partial.as_ref()))?;
        let record = anchor.text_sample(&key, b"place", cut(12, 120), sum.clone(), Vec::new())?;
        let section = Framed::encode(&record)?.into_untyped();
        let before = DbHead::restore(&anchor.snapshots()?, &crate::catalog::roots::host_inventory())?;
        let published = anchor.fold_control(&section, 13)?;
        let replayed = before.fold_control(&section, 13)?;
        let history = published.text_epochs(&key, b"place").expect("the first sample published a history");
        assert!(history.is_history(), "a history holds no source records");
        assert_eq!(history.statistics(Version(12), &[]).unwrap().1.documents, 2);
        assert_eq!(history.statistics(Version(12), &[]).unwrap().1.length, 8);
        assert_eq!(crate::history::published_digest(history)?, record.published);
        assert_eq!(crate::history::published_digest(replayed.text_epochs(&key, b"place").unwrap())?, record.published,
            "a replay folds the record to the same history, from the record alone");
        assert_eq!(published.text_partials(&key, b"place")?[0].1.label(None).documents, 2, "the owner's share stays its partial");

        let mut forged = record.clone();
        forged.published[0] ^= 1;
        assert!(anchor.fold_control(&Framed::encode(&forged)?.into_untyped(), 13).is_err(), "a fold must reproduce the record");

        // The next sample advances the history it started, and starts none again.
        let later = published.text_sample(&key, b"place", cut(14, 140), sum, Vec::new())?;
        assert!(published.fold_control(&Framed::encode(&later)?.into_untyped(), 15).is_ok());
        Ok(())
    }
}
