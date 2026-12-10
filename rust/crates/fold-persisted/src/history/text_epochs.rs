//! Authenticated section statistics, retained independently of a posting file's lifetime.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bincode::Options;
use prost::Message;
use rtdb_fold_core::erasure::{EraseMark, ErasedSubjects};
use rtdb_index::{projection::VersionId, section::SectionKey, text::epochs::{PlaceEpochs, legacy}};
use rtdb_value::{coord::{TimedCut, Version}, error::{Anomaly, Result}, id::{Iid, TableRef}, schema::{Ancestor, Schema, SchemaId}, timestamp::Timestamp};

use super::DbHead;
use crate::{proto, schemas::{AXIS_TEXT_EPOCHS_ID, CORPUS_TEXT_EPOCHS_ID, NONEXPIRING_TEXT_EPOCHS_ID, SAMPLED_TEXT_EPOCHS_ID, SOURCE_TEXT_EPOCHS_ID, TEXT_EPOCHS_SNAPSHOT_ID, TEXT_EPOCHS_SNAPSHOT_NAME, UNPARTITIONED_TEXT_EPOCHS_ID}, sections::{TextEraseCorrections, TextEraseSources}};

/// Where a partial an owner holds of a place came from (SHARD-v2 R57 §3.1): the giver's shard and the version of the `Place`
/// that moved it to this owner. Never the shard alone, so a round trip of the same shards never overwrites one absorption
/// with another.
pub type PartialOrigin = (u32, u64);

/// The text partials a head holds at the places a handoff names (SHARD-v2 R57 §3.1): each set by projection and place, with
/// `None` for the head's own partial and the origin of each it absorbed.
pub type MovedTextPartials = Vec<(SectionKey, Vec<u8>, Option<PartialOrigin>, Arc<PlaceEpochs>)>;

/// Numeric evidence for the freshly reflected subjects of an inherited mask.
/// Affected tables also include legacy or restored projections whose source histories are unavailable.
pub struct InheritedTextErase {
    pub corrections: TextEraseCorrections,
    pub affected_tables: BTreeSet<TableRef>,
}

#[derive(Default)]
struct InheritedEraseMarks {
    through: Option<EraseMark>,
    exact: BTreeSet<EraseMark>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct TextEpochs {
    images: imbl::OrdMap<(SectionKey, Vec<u8>), Arc<PlaceEpochs>>,
    by_place: imbl::OrdMap<(TableRef, Vec<u8>), imbl::OrdSet<SectionKey>>,
    by_iid: imbl::OrdMap<(TableRef, Iid), imbl::OrdSet<(SectionKey, Vec<u8>)>>,
    // Older or rewound checkpoints have no complete live source evidence.
    unbacked: imbl::OrdSet<(SectionKey, Vec<u8>)>,
    /// The partials this owner absorbed from givers of their last cell of a place it also owns (SHARD-v2 R57 §3.1), by
    /// projection, place and origin. Summed with the owner's own image of the place, never carried apart from it.
    absorbed: imbl::OrdMap<(SectionKey, Vec<u8>, PartialOrigin), Arc<PlaceEpochs>>,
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
        if set.has_live_source_history() {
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

    pub(crate) fn rewind(&mut self, cap: Version) {
        let absorbed = self.absorbed.iter().filter_map(|(key, epochs)| {
            epochs.at_restore_cap(cap).map(|epochs| (key.clone(), Arc::new(epochs)))
        }).collect();
        *self = Self::from_images(self.images.iter().filter_map(|(key, epochs)| {
            epochs.at_restore_cap(cap).map(|epochs| (key.clone(), Arc::new(epochs)))
        }));
        self.absorbed = absorbed;
    }

    pub(crate) fn validate(&self, through: Version) -> Result<()> {
        self.images.values().chain(self.absorbed.values()).try_for_each(|epochs| epochs.validate(through))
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
            let previous = self.text_epochs(&key.0, &key.1).ok_or_else(invalid)?;
            let corrections = previous.source_erasure(cut, edit)?.ok_or_else(invalid)?;
            Ok((key.clone(), corrections))
        }).collect::<Result<_>>()?;
        TextEraseCorrections::from_transitions(cut, places, sources)
    }

    /// Resolves the new committed prefix of an ancestor ledger at the reflecting owner's admitted cut.
    /// The caller holds the complete prefix change and binds it to the same entry as this evidence.
    pub fn prepare_inherited_text_erase(&self, cut: TimedCut, suffix: &[ErasedSubjects]) -> Result<InheritedTextErase> {
        let mut selected = BTreeMap::<_, InheritedEraseMarks>::new();
        for subjects in suffix {
            for (table, rows) in &subjects.tables {
                for (&iid, &ordinal) in rows {
                    let mark = EraseMark { time: subjects.t_e, ordinal };
                    let through = &mut selected.entry((table, iid)).or_default().through;
                    *through = (*through).max(Some(mark));
                }
            }
            for (table, rows) in &subjects.versions {
                for (&iid, versions) in rows {
                    selected.entry((table, iid)).or_default().exact.extend(versions);
                }
            }
        }

        let mut sources = TextEraseSources::new();
        let mut affected_tables = BTreeSet::new();
        for ((table, iid), marks) in selected {
            affected_tables.insert(table.clone());
            for (key, place) in self.text_locations_of(table, iid) {
                let epochs = self.text_epochs(key, place).ok_or_else(invalid)?;
                if !epochs.has_live_source_history() { continue; }
                let whole = epochs.source_versions(iid.0).take_while(|version| {
                    marks.through.is_some_and(|mark| mark.covers(Timestamp(version.system_from), version.ordinal))
                });
                let exact = marks.exact.iter().map(|mark| VersionId {
                    iid: iid.0, system_from: mark.time.0, ordinal: mark.ordinal,
                }).filter(|&version| epochs.contains_source_version(version));
                let retired: BTreeSet<_> = whole.chain(exact).collect();
                if !retired.is_empty() {
                    sources.entry((key.clone(), place.to_vec())).or_default().retired.extend(retired);
                }
            }
        }
        let corrections = self.prepare_text_erase(cut, sources)?;
        Ok(InheritedTextErase { corrections, affected_tables })
    }

    /// Applies evidence authenticated by the ordered erase at this cut.
    /// The caller supplies the complete signed transition for the affected places.
    pub fn with_text_erase_corrections(&self, evidence: TextEraseCorrections) -> Result<Self> {
        let cut = evidence.cut();
        if cut != self.head() { return Err(invalid()); }
        let floor = Version(self.raised_floor().map_or(0, |floor| floor.position));
        let mut next = self.clone();
        let (places, mut sources) = evidence.into_transitions();
        for ((key, place), labels) in places {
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
        let head = self.head();
        let admitted = self.admitted_schemas().schemas()
            .any(|(family, id)| family == TextEraseCorrections::NAME && id == TextEraseCorrections::ID);
        if !self.shard_placement().is_absent() || !admitted || decision <= head.basis.version()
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
            let previous = self.text_epochs(&key, &place).ok_or_else(invalid)?;
            let epochs = previous.apply_inherited_source_erasure(head, decision, &edit, labels, floor)?;
            let changed = edit.retired.iter().map(|version| version.iid).collect::<BTreeSet<_>>();
            next.install_text_epoch_update(key, place, epochs, changed);
        }
        let index = next.index_mut();
        index.text_epochs.retire_unbacked();
        index.erasure.record_lineage_masks(erases);
        Ok(next)
    }

    /// The epoch sets this head holds as its own at the places `keep` holds, each whole and as published (SHARD-v2 ix-stats,
    /// R27). Never read per label here; a set moves as one value.
    pub fn moved_text_epochs(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> Vec<(SectionKey, Vec<u8>, Arc<PlaceEpochs>)> {
        self.index.text_epochs.images.iter().filter(|((key, place), _)| keep(&key.table, place))
            .map(|((key, place), epochs)| (key.clone(), place.clone(), Arc::clone(epochs))).collect()
    }

    /// This owner's partial of the places `keep` holds, own and absorbed (SHARD-v2 R57 §3.1): what a handoff of this owner's
    /// last cell of those places carries. Each set moves as one value, its origin with it.
    pub fn moved_text_partials(&self, keep: impl Fn(&TableRef, &[u8]) -> bool) -> MovedTextPartials {
        let own = self.index.text_epochs.images.iter().filter(|((key, place), _)| keep(&key.table, place))
            .map(|((key, place), epochs)| (key.clone(), place.clone(), None, Arc::clone(epochs)));
        let absorbed = self.index.text_epochs.absorbed.iter().filter(|((key, place, _), _)| keep(&key.table, place))
            .map(|((key, place, origin), epochs)| (key.clone(), place.clone(), Some(*origin), Arc::clone(epochs)));
        own.chain(absorbed).collect()
    }

    /// The text partials this owner holds of `place` under `key`, own (`None`) and absorbed (by origin): together they are
    /// this owner's exact share of the place, which the anchor sums with every other owner's at one cut (SHARD-v2 R57 §3.1).
    pub fn text_partials<'a>(&'a self, key: &SectionKey, place: &[u8]) -> impl Iterator<Item = (Option<PartialOrigin>, &'a PlaceEpochs)> + 'a {
        let own = self.text_epochs(key, place).map(|epochs| (None, epochs));
        let lo = (key.clone(), place.to_vec(), (0, 0));
        let hi = (key.clone(), place.to_vec(), (u32::MAX, u64::MAX));
        own.into_iter().chain(self.index.text_epochs.absorbed.range(lo..=hi).map(|((_, _, origin), epochs)| (Some(*origin), epochs.as_ref())))
    }

    /// This head with its partials at the places `keep` holds made exactly `partials`, the giver's (SHARD-v2 R27, R57 §3.1):
    /// the receiver held no cell of those places, so the giver's own partial becomes its own, each partial the giver absorbed
    /// stays under its origin, and none of the receiver's stale copy survives. Idempotent: a handoff repeated sets the same
    /// partials again.
    pub fn with_handed_text_epochs(&self, keep: impl Fn(&TableRef, &[u8]) -> bool, partials: &[(SectionKey, Vec<u8>, Option<PartialOrigin>, Arc<PlaceEpochs>)]) -> Self {
        let held = self.moved_text_partials(&keep);
        let kept: Vec<_> = partials.iter().filter(|(key, place, ..)| keep(&key.table, place)).collect();
        if held.len() == kept.len() && held.iter().zip(&kept).all(|(a, b)| a.0 == b.0 && a.1 == b.1 && a.2 == b.2 && Arc::ptr_eq(&a.3, &b.3)) {
            return self.clone();
        }
        let mut next = self.clone();
        next.retain_text_epochs(|key, place| !keep(&key.table, place));
        let epochs = &mut next.index_mut().text_epochs;
        for (key, place, origin, set) in kept {
            match origin {
                None => epochs.replace(key.clone(), place.clone(), Arc::clone(set)),
                Some(origin) => { epochs.absorbed.insert((key.clone(), place.clone(), *origin), Arc::clone(set)); }
            }
        }
        next
    }

    /// This head with the giver's partials at the places `keep` holds absorbed beside its own (SHARD-v2 R57 §3.1): the receiver
    /// owns other cells of those places and keeps its own partial of each; the giver's own partial is **set** under `origin`
    /// (the giver's shard and the version of the `Place` that moved it), and each one the giver absorbed is set under its own
    /// origin. A replayed handoff sets the same entries, and an absorption under another `Place` version never overwrites this
    /// one.
    pub fn with_absorbed_text_epochs(
        &self, keep: impl Fn(&TableRef, &[u8]) -> bool, origin: PartialOrigin,
        partials: &[(SectionKey, Vec<u8>, Option<PartialOrigin>, Arc<PlaceEpochs>)],
    ) -> Self {
        let mut next = self.clone();
        let absorbed = &mut next.index_mut().text_epochs.absorbed;
        let stale: Vec<_> = absorbed.keys().filter(|(key, place, held)| keep(&key.table, place) && *held == origin).cloned().collect();
        for key in stale {
            absorbed.remove(&key);
        }
        for (key, place, from, set) in partials.iter().filter(|(key, place, ..)| keep(&key.table, place)) {
            absorbed.insert((key.clone(), place.clone(), from.unwrap_or(origin)), Arc::clone(set));
        }
        next
    }

    pub fn clear_text_place_epochs(&mut self, table: &TableRef, place: &[u8]) {
        let epochs = &mut self.index_mut().text_epochs;
        let absorbed: Vec<_> = epochs.absorbed.keys().filter(|(key, at, _)| key.table == *table && at == place).cloned().collect();
        for key in absorbed {
            epochs.absorbed.remove(&key);
        }
        if let Some(keys) = epochs.by_place.remove(&(table.clone(), place.to_vec())) {
            for key in keys {
                epochs.remove_image(key, place.to_vec());
            }
        }
    }

    fn retain_text_epochs(&mut self, mut retain: impl FnMut(&SectionKey, &[u8]) -> bool) {
        let epochs = &mut self.index_mut().text_epochs;
        let absorbed = epochs.absorbed.iter().filter(|((key, place, _), _)| retain(key, place))
            .map(|(key, epochs)| (key.clone(), Arc::clone(epochs))).collect();
        *epochs = TextEpochs::from_images(epochs.images.iter().filter(|((key, place), _)| retain(key, place))
            .map(|(key, epochs)| (key.clone(), Arc::clone(epochs))));
        epochs.absorbed = absorbed;
    }
}

impl Schema for TextEpochs {
    const NAME: &'static str = TEXT_EPOCHS_SNAPSHOT_NAME;
    const ID: SchemaId = TEXT_EPOCHS_SNAPSHOT_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[
        Ancestor {
            id: SOURCE_TEXT_EPOCHS_ID,
            decode_and_upgrade: Self::decode_sources,
        },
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
        let absorbed_partials = if self.absorbed.is_empty() { Vec::new() } else {
            let absorbed: BTreeMap<_, _> = self.absorbed.iter().collect();
            codec().serialize(&absorbed).map_err(|_| invalid())?
        };
        Ok(proto::TextEpochsSnapshot { partitions_with_source_histories, absorbed_partials, ..Default::default() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::TextEpochsSnapshot::decode(bytes).map_err(|_| invalid())?;
        let mut epochs = Self::decode_own(&snapshot)?;
        if !snapshot.absorbed_partials.is_empty() {
            let bytes = &snapshot.absorbed_partials;
            let absorbed: BTreeMap<(SectionKey, Vec<u8>, PartialOrigin), Arc<PlaceEpochs>> =
                codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
            if absorbed.is_empty() { return Err(invalid()); }
            epochs.absorbed = absorbed.into_iter().collect();
        }
        Ok(epochs)
    }
}

impl TextEpochs {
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

    /// The layout before origin-keyed partials (SHARD-v2 R57 §3.1): every set is the owner's own, and none was absorbed.
    fn decode_sources(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::TextEpochsSnapshot::decode(bytes).map_err(|_| invalid())?;
        if !snapshot.absorbed_partials.is_empty() { return Err(invalid()); }
        Self::decode_own(&snapshot)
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
        let source = VersionId { iid: [4; 16], system_from: 100, ordinal: 2 };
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
        let receiver = open()?.with_handed_text_epochs(keep, &reopened.moved_text_partials(keep));
        assert_eq!(receiver.index.text_epochs.encode()?, snapshot);

        let before = receiver.text_epochs(&key, b"place").unwrap();
        let updates = || BTreeMap::from([(None, PartitionDelta { corpus: delta(), ..PartitionDelta::default() })]);
        assert!(before.apply(Version(12), 299, updates(), Version(0)).is_err());
        assert!(before.apply(Version(12), 300, updates(), Version(0)).is_ok());
        Ok(())
    }

    #[test]
    fn text_statistics_erase_evidence_round_trips_and_folds_at_its_bound_cut() -> Result<()> {
        use rtdb_index::text::epochs::{ErasePartition, SampleSubtraction, StatisticsAxis};
        use rtdb_value::schema::Framed;

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let before = cut(10, 100);
        let erase = cut(11, 150);
        let mut head = DbHead::genesis([1; 16]).advance(before)?;
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        let place = b"here".to_vec();
        let foreign = b"there".to_vec();
        let initial = PlaceEpochs::from_partitions(before, None, BTreeMap::from([(None, PartitionDelta {
            corpus: CorpusDelta { documents: 10, length: 20, frequencies: BTreeMap::new() },
            expiries: BTreeMap::new(),
        })]))?;
        head.install_text_epochs(key.clone(), place.clone(), initial.clone());
        head.install_text_epochs(key.clone(), foreign.clone(), initial);
        let published = |axis, count| SampleSubtraction {
            axis, from: before.basis.version(), through: before.basis.version(), count,
        };
        let places = BTreeMap::from([((key.clone(), place.clone()), BTreeMap::from([(None, ErasePartition {
            published: vec![published(StatisticsAxis::Documents, 1), published(StatisticsAxis::Length, 2)],
            live: PartitionDelta {
                corpus: CorpusDelta { documents: -1, length: -2, frequencies: BTreeMap::new() },
                expiries: BTreeMap::new(),
            },
        })]))]);
        let evidence = TextEraseCorrections::new(erase, places)?;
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
        let version = |id, time| VersionId { iid: [id; 16], system_from: time, ordinal: 1 };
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
        let a = VersionId { iid: [1; 16], system_from: 50, ordinal: 1 };
        let b = VersionId { iid: [2; 16], system_from: 50, ordinal: 1 };
        let newer = VersionId { iid: a.iid, system_from: 110, ordinal: 3 };
        let contribution = |documents, length| (None, PartitionDelta {
            corpus: CorpusDelta { documents, length, frequencies: BTreeMap::new() },
            ..PartitionDelta::default()
        });
        let first = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([(a, contribution(1, 3))]))?;
        let left = first.apply_sources(cut(11, 110), BTreeMap::from([
            (a, contribution(-1, -3)), (newer, contribution(1, 5)),
        ]), Version(0))?;
        let inventory = crate::catalog::roots::host_inventory();
        let mut head = DbHead::genesis([1; 16]).advance(cut(11, 110))?.admit_schemas(
            SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &inventory,
        )?;
        head.install_text_epochs(key.clone(), b"left".to_vec(), left);
        head.install_text_epochs(key.clone(), b"right".to_vec(), PlaceEpochs::from_sources(cut(10, 100), None,
            BTreeMap::from([(b, contribution(1, 4))]))?);
        head.install_text_epochs(key.clone(), b"other".to_vec(), PlaceEpochs::from_sources(cut(11, 110), None,
            BTreeMap::from([(VersionId { iid: [3; 16], ..b }, contribution(1, 7))]))?);
        head.install_text_epochs(key.clone(), b"aggregate-only".to_vec(), PlaceEpochs::from_corpus(Version(10),
            CorpusDelta { documents: 1, length: 3, frequencies: BTreeMap::new() })?);
        let suffix = [
            ErasedSubjects {
                t_e: Timestamp(110),
                tables: BTreeMap::from([
                    (table.clone(), BTreeMap::from([(Iid(a.iid), 2)])),
                    (legacy.clone(), BTreeMap::from([(Iid(a.iid), 2)])),
                ]),
                versions: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid(b.iid), BTreeSet::from([
                    EraseMark { time: Timestamp(50), ordinal: 1 },
                    EraseMark { time: Timestamp(57), ordinal: 1 },
                ]))]))]),
            },
            ErasedSubjects {
                t_e: Timestamp(49),
                tables: BTreeMap::from([(table.clone(), BTreeMap::from([(Iid(a.iid), 1)]))]),
                versions: BTreeMap::new(),
            },
        ];
        let plan = head.prepare_inherited_text_erase(cut(20, 110), &suffix)?;
        assert_eq!(plan.affected_tables, BTreeSet::from([table.clone(), legacy]));
        let edits = plan.corrections.source_transitions();
        assert_eq!(edits[&(key.clone(), b"left".to_vec())].retired, BTreeSet::from([a]));
        assert_eq!(edits[&(key.clone(), b"right".to_vec())].retired, BTreeSet::from([b]));
        let section = Framed::encode(&plan.corrections)?.into_untyped();
        let evidence: TextEraseCorrections = section.decode()?;
        let erases = [([9; 16], 7)];
        assert!(head.with_corrected_lineage_mask(Version(21), &erases, evidence.clone()).is_err());
        let reflected = head.with_corrected_lineage_mask(Version(20), &erases, evidence)?;
        assert_eq!(reflected.head(), head.head());
        assert_eq!(reflected.applied_erase_mask([9; 16]), Some(7));
        let reopened = DbHead::restore(&reflected.snapshots()?, &inventory)?;
        assert!(reopened.text_epochs(&key, b"aggregate-only").is_none());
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
}
