//! Text statistics carried by the owner of one logical place's signed section.

mod partials;
mod samples;
mod sources;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use imbl::OrdMap;
use rtdb_text::score::{epoch::{STATISTICS_DIVISOR, StatisticsCheckpoint, StatisticsEpoch}, stability::CountBand};
use rtdb_value::{coord::{TimedCut, Version}, error::{Anomaly, Result}, labels::RowAccess, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use samples::{AxisValue, Samples};

pub use rtdb_text::score::{epoch::CorpusDelta, stability::TextStatistics};
pub use sources::{SourceDeltas, SourceErase, by_label as source_label_deltas};
pub use partials::{LabelPartial, OwnerPartial, sum_partials};
use sources::Sources;

/// Labels are domain-separated lineage digests. The unlabelled partition has no label digest.
pub type TextLabel = Option<[u8; 32]>;

/// When the owner sampled an axis or its live drift.
#[derive(Clone, Copy)]
pub struct SampleCut {
    at: Version,
    clock: Option<Timestamp>,
}

impl From<TimedCut> for SampleCut {
    fn from(cut: TimedCut) -> Self {
        Self { at: cut.basis.version(), clock: Some(cut.system_time) }
    }
}

impl From<Version> for SampleCut {
    fn from(at: Version) -> Self {
        Self { at, clock: None }
    }
}

pub const MAX_STATISTICS_PARTITIONS: usize = 64;
/// At this frequency a publication's drift radius is at least 64 postings.
pub const FREQUENT_TERM_THRESHOLD: i128 = 4096;

#[derive(Clone, Copy, Debug)]
pub struct PartitionLimit;

/// The place-label epochs a whole read may admit: [`MAX_STATISTICS_PARTITIONS`] across every place and every owner of the
/// read, never per place or per owner (SHARD-v2 ix-stats, R36). One budget is opened per read and spent in place order, so
/// a read of one database and a read across owners under one pinned cut admit the same partitions.
#[derive(Clone, Copy, Debug)]
pub struct PartitionBudget { remaining: usize }

impl PartitionBudget {
    /// The budget of a read of `places` places for a reader `access` admits: a reader with more admitted labels than the
    /// budget holds for its places is already past the cap and reads the exact summary.
    pub fn new(access: rtdb_value::labels::RowAccess<'_>, places: usize) -> std::result::Result<Self, PartitionLimit> {
        let remaining = MAX_STATISTICS_PARTITIONS;
        if let rtdb_value::labels::RowAccess::Labels(labels) = access {
            let per_place = labels.iter().filter(|label| !label.is_empty()).count();
            if per_place.saturating_mul(places) > remaining { return Err(PartitionLimit); }
        }
        Ok(Self { remaining })
    }

    /// The place-label epochs a place's summing may still admit.
    pub fn remaining(&self) -> usize { self.remaining }

    /// Charges the epochs one place's summing admitted.
    pub fn spend(&mut self, epochs: &EpochSelection) { self.remaining = self.remaining.saturating_sub(epochs.len()); }
}

/// Admits all selected places' published statistics under one reader scope and partition budget.
/// A missing epoch or an exceeded budget requires exact statistics for the entire corpus.
pub fn admit<'a>(
    access: RowAccess<'_>,
    places: impl ExactSizeIterator<Item = &'a [u8]>,
    mut select: impl FnMut(&'a [u8], RowAccess<'_>, usize) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit>,
) -> std::result::Result<Option<Vec<(&'a [u8], PublishedStatistics)>>, PartitionLimit> {
    let mut budget = PartitionBudget::new(access, places.len())?;
    let mut published = Vec::new();
    for place in places {
        let Some(local) = select(place, access, budget.remaining())? else { return Ok(None); };
        budget.spend(&local.epochs);
        published.push((place, local));
    }
    Ok(Some(published))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochSelection {
    all: bool,
    versions: BTreeMap<TextLabel, Option<PartitionAxes>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct PartitionAxes {
    documents: Version,
    length: Version,
    terms: BTreeMap<[u8; 32], Version>,
    values: [u8; 32],
}

fn axis_values(documents: i128, length: i128, terms: impl IntoIterator<Item = ([u8; 32], i128)>) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.text-axis-values\0");
    digest.update(documents.to_be_bytes());
    digest.update(length.to_be_bytes());
    for (term, value) in terms {
        digest.update(term);
        digest.update(value.to_be_bytes());
    }
    digest.finalize().into()
}

pub type TextEpochs = BTreeMap<(crate::section::SectionKey, Vec<u8>), EpochSelection>;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionDelta {
    pub corpus: CorpusDelta,
    pub expiries: BTreeMap<i64, i128>,
}

impl PartitionDelta {
    pub fn accumulate(&mut self, other: Self) {
        self.corpus.documents += other.corpus.documents;
        self.corpus.length += other.corpus.length;
        for (term, count) in other.corpus.frequencies {
            *self.corpus.frequencies.entry(term).or_default() += count;
        }
        for (expiry, count) in other.expiries {
            *self.expiries.entry(expiry).or_default() += count;
        }
    }
}

/// One published counter to which an erased contribution belonged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StatisticsAxis {
    Documents,
    Length,
    Frequency([u8; 32]),
}

/// Subtracts a contribution from publications sampled in an inclusive interval of original cuts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SampleSubtraction {
    pub axis: StatisticsAxis,
    pub from: Version,
    pub through: Version,
    pub count: i128,
}

/// The numeric correction of one label partition and its signed live transition.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErasePartition {
    pub published: Vec<SampleSubtraction>,
    pub live: PartitionDelta,
}

/// An owner's signed historical correction of the published samples of one place, by label: what the anchor of a place several
/// shards own applies to its published history, once per (decision, owner) (SHARD-v2 R57 §3.1, R51).
pub type PublishedCorrection = BTreeMap<TextLabel, Vec<SampleSubtraction>>;

impl ErasePartition {
    /// The published part of `corrections`, label by label, without the labels that correct no sample: an owner's carrier to the
    /// anchor, which holds no live counts of the owner's partial.
    pub fn published_of(corrections: &BTreeMap<TextLabel, ErasePartition>) -> PublishedCorrection {
        corrections.iter().filter(|(_, correction)| !correction.published.is_empty())
            .map(|(label, correction)| (*label, correction.published.clone())).collect()
    }
}

pub struct PublishedStatistics {
    pub epochs: EpochSelection,
    pub statistics: TextStatistics,
    /// The rest of each queried term's df is read from its signed posting range.
    pub rare: Vec<RareTerm>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RareTerm {
    Published,
    Exact,
    Except(BTreeSet<TextLabel>),
}

impl RareTerm {
    pub fn needs_postings(&self) -> bool { !matches!(self, Self::Published) }

    pub fn admits(&self, label: TextLabel) -> bool {
        match self {
            Self::Published => false,
            Self::Exact => true,
            Self::Except(frequent) => !frequent.contains(&label),
        }
    }
}

impl EpochSelection {
    pub fn len(&self) -> usize { self.versions.len() }
}

/// One projection and place's complete label directory and its independent epoch histories.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlaceEpochs {
    images: LabelEpochImages,
    expiry: OrdMap<TextLabel, Arc<ExpiryTimeline>>,
    // Older checkpoints cannot attest which source versions their original samples contained.
    sources: Option<Sources>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LabelEpochImages {
    visibility: Option<String>,
    since: Version,
    through: Version,
    clock: Option<Timestamp>,
    partitions: OrdMap<TextLabel, Arc<CorpusEpochs>>,
}

/// Historical layouts are admitted only through the persisted schema's ancestor decoders.
pub mod legacy {
    use super::*;

    #[derive(Deserialize)]
    pub struct SampledPlace {
        images: LabelEpochImages,
        expiry: OrdMap<TextLabel, Arc<ExpiryTimeline>>,
    }

    impl SampledPlace {
        pub fn upgrade(self) -> PlaceEpochs {
            PlaceEpochs { images: self.images, expiry: self.expiry, sources: None }
        }
    }

    #[derive(Deserialize)]
    pub struct AxesPlace {
        images: AxesLabels,
        expiry: OrdMap<TextLabel, Arc<ExpiryTimeline>>,
    }

    #[derive(Deserialize)]
    struct AxesLabels {
        visibility: Option<String>,
        since: Version,
        through: Version,
        partitions: BTreeMap<TextLabel, AxesCorpus>,
    }

    #[derive(Deserialize)]
    struct AxesCorpus {
        through: Version,
        live: Option<LiveCorpus>,
        documents: AxesHistory<i128>,
        length: AxesHistory<i128>,
        terms: OrdMap<Vec<u8>, AxesHistory<Option<i128>>>,
    }

    #[derive(Clone, Deserialize)]
    struct AxesHistory<T: Clone> { values: OrdMap<Version, T> }

    impl<T: Clone> AxesHistory<T> {
        fn upgrade(self) -> AxisHistory<T> where T: AxisValue {
            AxisHistory { values: self.values.into_iter().map(|(at, value)| {
                (at, Sampled { clock: None, value })
            }).collect() }
        }
    }

    impl AxesPlace {
        pub fn upgrade(self) -> PlaceEpochs {
            let AxesLabels { visibility, since, through, partitions } = self.images;
            let partitions = partitions.into_iter().map(|(label, corpus)| {
                (label, Arc::new(CorpusEpochs {
                    through: corpus.through,
                    live: corpus.live.map(|value| Sampled { clock: None, value }),
                    documents: corpus.documents.upgrade(),
                    length: corpus.length.upgrade(),
                    terms: corpus.terms.into_iter().map(|(term, axis)| (term, axis.upgrade())).collect(),
                }))
            }).collect();
            PlaceEpochs {
                images: LabelEpochImages { visibility, since, through, clock: None, partitions },
                expiry: self.expiry,
                sources: None,
            }
        }
    }

    #[derive(Deserialize)]
    pub struct Place {
        images: Labels,
        expiry: OrdMap<TextLabel, Arc<ExpiryTimeline>>,
    }

    #[derive(Deserialize)]
    pub struct Labels {
        visibility: Option<String>,
        since: Version,
        through: Version,
        partitions: BTreeMap<TextLabel, Arc<Corpus>>,
    }

    #[derive(Deserialize)]
    pub struct Corpus {
        checkpoint: StatisticsCheckpoint,
        older: BTreeMap<Version, Arc<StatisticsEpoch>>,
    }

    impl Place {
        pub fn upgrade(self) -> Result<PlaceEpochs> {
            let mut epochs = self.images.upgrade()?;
            epochs.expiry = self.expiry;
            Ok(epochs)
        }
    }

    impl Labels {
        pub fn upgrade(self) -> Result<PlaceEpochs> {
            let partitions = self.partitions.into_iter().map(|(label, corpus)| {
                Ok((label, Arc::new(corpus.upgrade()?)))
            }).collect::<Result<_>>()?;
            Ok(PlaceEpochs::from_label_images(LabelEpochImages {
                visibility: self.visibility, since: self.since, through: self.through, clock: None, partitions,
            }))
        }
    }

    impl Corpus {
        pub fn upgrade(&self) -> Result<CorpusEpochs> {
            if !self.checkpoint.valid() { return Err(invalid()); }
            let (published, live) = self.checkpoint.clone().into_images();
            let mut axes = None::<CorpusEpochs>;
            for (at, image) in self.older.iter().map(|(at, image)| (*at, image.as_ref())).chain([(published.at(), &published)]) {
                if at != image.at() || axes.as_ref().is_some_and(|axes| axes.through >= at) {
                    return Err(invalid());
                }
                let image = CorpusEpochs::from_corpus(at, image.clone().into_summary())?;
                axes = Some(match axes {
                    Some(previous) => previous.with_restored_successor(image),
                    None => image,
                });
            }
            let mut axes = axes.ok_or_else(invalid)?;
            let at = live.at();
            if at > axes.through {
                let current = live.into_summary();
                let previous = published.into_summary();
                let mut frequencies = current.frequencies.clone();
                for (term, count) in previous.frequencies { *frequencies.entry(term).or_default() -= count; }
                axes = axes.apply(at, CorpusDelta {
                    documents: current.documents - previous.documents,
                    length: current.length - previous.length,
                    frequencies,
                }, Version(0))?;
            }
            Ok(axes)
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ExpiryTimeline {
    /// Absent after a rewind until the first successor write rebuilds the live histogram.
    live: Option<OrdMap<i64, i128>>,
    minima: OrdMap<Version, Option<i64>>,
}

impl ExpiryTimeline {
    fn empty() -> Self { Self { live: Some(OrdMap::new()), minima: OrdMap::new() } }

    fn apply(mut self, at: Version, delta: BTreeMap<i64, i128>, floor: Version) -> Result<Self> {
        let live = self.live.as_mut().ok_or_else(invalid)?;
        let before = live.keys().next().copied();
        for (expiry, change) in delta {
            let count = live.get(&expiry).copied().unwrap_or_default().checked_add(change)
                .filter(|count| *count >= 0).ok_or_else(invalid)?;
            if count == 0 { live.remove(&expiry); } else { live.insert(expiry, count); }
        }
        let after = live.keys().next().copied();
        if before != after { self.minima.insert(at, after); }
        if let Some(baseline) = self.minima.range(..=floor).next_back().map(|(at, _)| *at) {
            while let Some(oldest) = self.minima.get_min().map(|(at, _)| *at).filter(|at| *at < baseline) {
                self.minima.remove(&oldest);
            }
        }
        Ok(self)
    }

    fn earliest(&self, at: Version) -> Option<i64> {
        self.minima.range(..=at).next_back().and_then(|(_, expiry)| *expiry)
    }

    fn rewind(&self, cap: Version) -> Self {
        Self { live: None, minima: self.minima.range(..=cap).map(|(at, expiry)| (*at, *expiry)).collect() }
    }
}

impl PlaceEpochs {
    pub fn from_label_images(images: LabelEpochImages) -> Self {
        Self { images, expiry: OrdMap::new(), sources: None }
    }

    /// Constructs the checkpoint of a table without a visibility declaration.
    pub fn from_corpus(at: Version, corpus: CorpusDelta) -> Result<Self> {
        Ok(Self::from_unlabelled(Arc::new(CorpusEpochs::from_corpus(at, corpus)?)))
    }

    /// Reads the unlabelled image of an ungoverned table, where no label admission is needed.
    pub fn statistics(&self, at: Version, terms: &[[u8; 32]]) -> Option<(Version, TextStatistics)> {
        if !self.matches_visibility(None) { return None; }
        self.images.partitions.get(&None)?.statistics(at, terms)
    }

    pub fn from_unlabelled(epoch: Arc<CorpusEpochs>) -> Self {
        Self::from_label_images(LabelEpochImages {
            visibility: None, since: epoch.first(), through: epoch.through(),
            clock: epoch.live.as_ref().and_then(|sample| sample.clock),
            partitions: std::iter::once((None, epoch)).collect(),
        })
    }

    pub fn from_corpora(at: Version, visibility: Option<&str>, corpora: BTreeMap<TextLabel, CorpusDelta>) -> Result<Self> {
        Self::from_partitions(at, visibility, corpora.into_iter().map(|(label, corpus)| (label, PartitionDelta {
            corpus, expiries: BTreeMap::new(),
        })).collect())
    }

    pub fn from_partitions(cut: impl Into<SampleCut>, visibility: Option<&str>, corpora: BTreeMap<TextLabel, PartitionDelta>) -> Result<Self> {
        let cut = cut.into();
        let at = cut.at;
        let mut out = Self::from_label_images(LabelEpochImages {
            visibility: visibility.map(str::to_owned), since: at, through: at, clock: cut.clock,
            partitions: OrdMap::new(),
        });
        for (label, delta) in corpora {
            out.images.partitions.insert(label, Arc::new(CorpusEpochs::from_corpus(cut, delta.corpus)?));
            out.apply_expiries(label, at, delta.expiries, at)?;
        }
        Ok(out)
    }

    /// Seeds both the scoring image and the source histories from the same complete corpus.
    pub fn from_sources(cut: TimedCut, visibility: Option<&str>, sources: SourceDeltas) -> Result<Self> {
        let mut history = Sources::default();
        history.apply(cut.basis.version(), &sources)?;
        let mut epochs = Self::from_partitions(cut, visibility, sources::by_label(&sources))?;
        epochs.sources = Some(history);
        Ok(epochs)
    }

    /// Folds the exact source changes together with their label-level statistics.
    pub fn apply_sources(&self, cut: TimedCut, changes: SourceDeltas, floor: Version) -> Result<Self> {
        let at = cut.basis.version();
        if at <= self.through() { return Err(invalid()); }
        let mut next = self.apply(at, cut.system_time.0, sources::by_label(&changes), floor)?;
        if let Some(history) = &mut next.sources {
            history.apply(at, &changes)?;
        }
        Ok(next)
    }

    pub fn has_live_source_history(&self) -> bool {
        self.sources.is_some() && self.images.clock.is_some()
    }

    pub fn source_versions(&self, iid: [u8; 16]) -> impl Iterator<Item = crate::projection::VersionId> + '_ {
        self.sources.iter().flat_map(move |sources| sources.versions_of(iid))
    }

    pub fn source_iids(&self) -> impl Iterator<Item = [u8; 16]> + '_ {
        self.sources.iter().flat_map(|sources| sources.iids())
    }

    pub fn contains_source_version(&self, version: crate::projection::VersionId) -> bool {
        self.sources.as_ref().is_some_and(|sources| sources.contains(version))
    }

    /// Replaces the due labels' numeric images while keeping the ordinary changes to other labels.
    pub fn reconcile_sources(
        &self, due: &BTreeSet<TextLabel>, mut changes: SourceDeltas, observed: SourceDeltas,
    ) -> Result<SourceDeltas> {
        if due.is_empty() { return Ok(changes); }
        self.sources.as_ref().ok_or_else(invalid)?.reconcile(due, &mut changes, observed)?;
        Ok(changes)
    }

    /// Resolves the erased source versions to numeric changes in the original sample intervals.
    pub fn source_erasure(&self, cut: TimedCut, edit: &SourceErase) -> Result<Option<BTreeMap<TextLabel, ErasePartition>>> {
        if cut.basis.version() <= self.through() { return Err(invalid()); }
        self.sources.as_ref().map(|sources| sources.erase(cut.basis.version(), edit).map(|(_, corrections)| corrections)).transpose()
    }

    /// Folds the recorded numeric evidence and retires the corresponding source histories atomically.
    pub fn apply_source_erasure(
        &self, cut: TimedCut, edit: &SourceErase, corrections: BTreeMap<TextLabel, ErasePartition>, floor: Version,
    ) -> Result<Self> {
        let sources = self.sources.as_ref().ok_or_else(invalid)?;
        let (sources, expected) = sources.erase(cut.basis.version(), edit)?;
        if expected != corrections { return Err(invalid()); }
        let mut next = self.fold_erasure(cut, corrections, floor)?;
        next.sources = Some(sources);
        Ok(next)
    }

    /// An inherited ledger advance has an ordered decision version and leaves the transaction cut fixed.
    /// Its numeric evidence retires sources sampled through that cut, including a sample at the current head.
    pub fn apply_inherited_source_erasure(
        &self, head: TimedCut, decision: Version, edit: &SourceErase,
        corrections: BTreeMap<TextLabel, ErasePartition>, floor: Version,
    ) -> Result<Self> {
        let at = head.basis.version();
        if decision <= at || at < self.through() || self.images.clock.is_some_and(|clock| head.system_time < clock)
            || !edit.changes.is_empty()
        {
            return Err(invalid());
        }
        let sources = self.sources.as_ref().ok_or_else(invalid)?;
        let (sources, expected) = sources.erase(decision, edit)?;
        if expected != corrections { return Err(invalid()); }
        let (mut next, live) = self.correct_erasure_samples(decision, corrections)?;
        for (label, delta) in live {
            let previous = next.images.partitions.get(&label).ok_or_else(invalid)?;
            let epoch = previous.fold_live_delta(head.into(), delta.corpus, floor)?;
            next.images.partitions.insert(label, Arc::new(epoch));
            next.apply_expiries(label, at, delta.expiries, floor)?;
        }
        next.images.through = at;
        next.images.clock = Some(head.system_time);
        next.sources = Some(sources);
        Ok(next)
    }

    pub fn matches_visibility(&self, visibility: Option<&str>) -> bool { self.images.visibility.as_deref() == visibility }

    pub fn through(&self) -> Version { self.images.through }

    pub fn select(
        &self, at: Version, now: i64, labels: Option<impl IntoIterator<Item = TextLabel>>, terms: &[[u8; 32]], limit: usize,
    ) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit> {
        if at < self.images.since { return Ok(None); }
        let all = labels.is_none();
        let selected = match labels {
            Some(labels) => labels.into_iter().take(limit + 1).collect::<Vec<_>>(),
            None => self.images.partitions.iter().filter(|(_, epochs)| epochs.version_at(at).is_some())
                .take(limit + 1).map(|(label, _)| *label).collect(),
        };
        if selected.len() > limit { return Err(PartitionLimit); }
        if selected.iter().any(|label| self.expiry.get(label).and_then(|timeline| timeline.earliest(at)).is_some_and(|expiry| expiry <= now)) {
            return Ok(None);
        }
        let mut statistics = TextStatistics { documents: 0, length: 0, frequencies: vec![0; terms.len()] };
        let mut versions = BTreeMap::new();
        let mut frequent = vec![BTreeSet::new(); terms.len()];
        let mut partitions = 0;
        for label in selected {
            let published = self.images.partitions.get(&label).and_then(|epochs| {
                let (documents, n) = epochs.documents.at(at)?;
                let (length, l) = epochs.length.at(at)?;
                partitions += 1;
                statistics.documents += n;
                statistics.length += l;
                let mut selected_terms = BTreeMap::new();
                for (index, term) in terms.iter().enumerate() {
                    if let Some((version, Some(df))) = epochs.terms.get(term.as_slice()).and_then(|axis| axis.at(at)) {
                        selected_terms.insert(*term, (version, df));
                        frequent[index].insert(label);
                        statistics.frequencies[index] += df;
                    }
                }
                let values = axis_values(n, l, selected_terms.iter().map(|(term, (_, df))| (*term, *df)));
                let terms = selected_terms.into_iter().map(|(term, (version, _))| (term, version)).collect();
                Some(PartitionAxes { documents, length, terms, values })
            });
            versions.insert(label, published);
        }
        let rare = frequent.into_iter().map(|labels| {
            if labels.len() == partitions { RareTerm::Published }
            else if labels.is_empty() { RareTerm::Exact }
            else { RareTerm::Except(labels) }
        }).collect();
        Ok(Some(PublishedStatistics { epochs: EpochSelection { all, versions }, statistics, rare }))
    }

    pub fn first_change(&self, selected: &EpochSelection, since: Version, stale: Version) -> Option<Version> {
        if since < self.images.since { return Some(stale); }
        let named = selected.versions.iter().filter_map(|(label, at)| {
            let epochs = self.images.partitions.get(label);
            match (epochs, at) {
                (Some(epochs), Some(axes)) => epochs.first_axis_change(axes, since, stale),
                (Some(epochs), None) => epochs.version_at(since).map(|_| stale).or_else(|| epochs.first_after(since)),
                (None, Some(_)) => Some(stale),
                (None, None) => None,
            }
        });
        let unnamed = self.images.partitions.iter().filter_map(|(label, epochs)| {
            if !selected.all || selected.versions.contains_key(label) { return None; }
            if epochs.version_at(since).is_some() { return Some(stale); }
            epochs.first_after(since)
        });
        named.chain(unnamed).min()
    }

    pub fn earliest_expiry(&self, selected: &EpochSelection, at: Version) -> Option<i64> {
        selected.versions.keys().filter_map(|label| self.expiry.get(label)?.earliest(at)).min()
    }

    /// Label partitions whose corpus has an unapplied expiry or valid-time transition.
    pub fn due_partitions(&self, time: i64) -> BTreeSet<TextLabel> {
        self.expiry.iter()
            .filter(|(_, timeline)| timeline.earliest(self.through()).is_some_and(|deadline| deadline <= time))
            .map(|(label, _)| *label)
            .collect()
    }

    /// Reconciles scheduled SQL valid-time transitions with the partition's live counts.
    /// The caller supplies the new exact image of just the due labels.
    pub fn reconcile_partitions(
        &mut self, cut: TimedCut, floor: Version, partitions: BTreeMap<TextLabel, PartitionDelta>,
    ) -> Result<()> {
        let at = cut.basis.version();
        for (label, mut observed) in partitions {
            let epoch = match self.images.partitions.get(&label) {
                Some(previous) => {
                    let live = &previous.live.as_ref().ok_or_else(invalid)?.value;
                    observed.corpus.documents -= live.documents;
                    observed.corpus.length -= live.length;
                    for (term, &count) in &live.terms {
                        *observed.corpus.frequencies.entry(term.clone()).or_default() -= count;
                    }
                    previous.apply(cut, observed.corpus, floor)?
                }
                None => CorpusEpochs::from_corpus(cut, observed.corpus)?,
            };
            self.images.partitions.insert(label, Arc::new(epoch));
            if let Some(previous) = self.expiry.get(&label).and_then(|history| history.live.as_ref()) {
                for (deadline, count) in previous {
                    *observed.expiries.entry(*deadline).or_default() -= count;
                }
            }
            self.apply_expiries(label, at, observed.expiries, floor)?;
        }
        self.images.through = at;
        self.images.clock = Some(cut.system_time);
        Ok(())
    }

    /// Folds the owner's signed entries at its commit cut.
    pub fn apply(&self, at: Version, clock: i64, changes: BTreeMap<TextLabel, PartitionDelta>, floor: Version) -> Result<Self> {
        let cut = SampleCut { at, clock: Some(Timestamp(clock)) };
        let mut next = self.clone();
        next.images.through = at;
        next.images.clock = cut.clock;
        for (label, delta) in changes {
            let epoch = match self.images.partitions.get(&label) {
                Some(previous) => previous.apply(cut, delta.corpus, floor)?,
                None => CorpusEpochs::from_corpus(cut, delta.corpus)?,
            };
            next.images.partitions.insert(label, Arc::new(epoch));
            next.apply_expiries(label, at, delta.expiries, floor)?;
        }
        Ok(next)
    }

    /// Applies pre-resolved numeric erase evidence from this owner.
    /// The live transition is signed once and includes any ordinary writes to these partitions in the same commit.
    pub fn apply_erasure(
        &self, cut: TimedCut, corrections: BTreeMap<TextLabel, ErasePartition>, floor: Version,
    ) -> Result<Self> {
        if self.sources.is_some() { return Err(invalid()); }
        self.fold_erasure(cut, corrections, floor)
    }

    fn fold_erasure(
        &self, cut: TimedCut, corrections: BTreeMap<TextLabel, ErasePartition>, floor: Version,
    ) -> Result<Self> {
        let at = cut.basis.version();
        if at <= self.through() || self.images.clock.is_some_and(|clock| cut.system_time < clock) {
            return Err(invalid());
        }
        let (next, live) = self.correct_erasure_samples(at, corrections)?;
        next.apply(at, cut.system_time.0, live, floor)
    }

    fn correct_erasure_samples(
        &self, decision: Version, corrections: BTreeMap<TextLabel, ErasePartition>,
    ) -> Result<(Self, BTreeMap<TextLabel, PartitionDelta>)> {
        let mut next = self.clone();
        let mut live = BTreeMap::new();
        for (label, mut correction) in corrections {
            if !correction.published.is_empty() {
                let previous = next.images.partitions.get_mut(&label).ok_or_else(invalid)?;
                let epochs = Arc::make_mut(previous);
                for subtraction in correction.published {
                    if subtraction.through >= decision || subtraction.from > subtraction.through || subtraction.count <= 0 {
                        return Err(invalid());
                    }
                    let range = subtraction.from..=subtraction.through;
                    match subtraction.axis {
                        StatisticsAxis::Documents => epochs.documents.values.subtract(range, subtraction.count)?,
                        StatisticsAxis::Length => epochs.length.values.subtract(range, subtraction.count)?,
                        StatisticsAxis::Frequency(term) => {
                            if let Some(axis) = epochs.terms.get_mut(term.as_slice()) {
                                axis.values.subtract(range, subtraction.count)?;
                            }
                            correction.live.corpus.frequencies.entry(term.to_vec()).or_default();
                        }
                    }
                }
            }
            live.insert(label, correction.live);
        }
        Ok((next, live))
    }

    /// Whether `sum`, every owner's exact partial summed at a sample cut, differs from the live counts this history holds, label
    /// by label (SHARD-v2 R57 §3.1): the drift a sample would fold in. A sample of a sum that does not differ changes no live
    /// count and so, with no correction owed, publishes nothing the band could move: the anchor's tick skips it.
    pub fn drifts_from(&self, sum: &BTreeMap<TextLabel, PartitionDelta>) -> bool {
        let none = PartitionDelta::default();
        let labels: BTreeSet<TextLabel> = sum.keys().copied().chain(self.images.partitions.keys().copied()).collect();
        labels.into_iter().any(|label| {
            let observed = sum.get(&label).unwrap_or(&none);
            let live = self.images.partitions.get(&label).and_then(|epochs| epochs.live.as_ref()).map(|sampled| &sampled.value);
            let (documents, length) = live.map_or((0, 0), |live| (live.documents, live.length));
            let terms_differ = {
                let held = live.map(|live| &live.terms);
                observed.corpus.frequencies.iter().any(|(term, &count)| held.and_then(|held| held.get(term)).copied().unwrap_or(0) != count)
                    || held.is_some_and(|held| held.iter().any(|(term, &count)| count != 0 && !observed.corpus.frequencies.contains_key(term)))
            };
            let deadlines = self.expiry.get(&label).and_then(|timeline| timeline.live.as_ref());
            let expiries_differ = observed.expiries.iter().any(|(deadline, &count)| deadlines.and_then(|held| held.get(deadline)).copied().unwrap_or(0) != count)
                || deadlines.is_some_and(|held| held.iter().any(|(deadline, &count)| count != 0 && !observed.expiries.contains_key(deadline)));
            documents != observed.corpus.documents || length != observed.corpus.length || terms_differ || expiries_differ
        })
    }

    /// Applies an owner's signed historical correction to this published history (SHARD-v2 R57 §3.1, R51): each label's
    /// subtractions over the samples its intervals name, a negative count a give-back, as the anchor applies the signed
    /// carrier of an erase at a place several shards own ([`OwnerPartial::erase`]). A label the history never published, and
    /// so no sample to correct, is skipped. Give-backs apply before subtractions, so a term's frequency never falls under its
    /// publication threshold between the two. A correction names samples below its decision `decision` only. The live counts
    /// are untouched: the owner's partial already holds the erase, and the next sample's sum sets them.
    pub fn correct_published(&self, decision: Version, corrections: &BTreeMap<TextLabel, Vec<SampleSubtraction>>) -> Result<Self> {
        if !self.is_history() { return Err(invalid()); }
        let mut next = self.clone();
        for (label, subtractions) in corrections {
            let Some(previous) = next.images.partitions.get_mut(label) else { continue };
            let epochs = Arc::make_mut(previous);
            let gives = subtractions.iter().filter(|subtraction| subtraction.count < 0);
            let takes = subtractions.iter().filter(|subtraction| subtraction.count > 0);
            for step in gives.chain(takes) {
                if step.through >= decision || step.from > step.through { return Err(invalid()); }
                let (window, amount) = (step.from..=step.through, step.count);
                match step.axis {
                    StatisticsAxis::Documents => epochs.documents.values.subtract(window, amount)?,
                    StatisticsAxis::Length => epochs.length.values.subtract(window, amount)?,
                    StatisticsAxis::Frequency(term) => {
                        if let Some(axis) = epochs.terms.get_mut(term.as_slice()) {
                            axis.values.subtract(window, amount)?;
                        }
                    }
                }
            }
        }
        Ok(next)
    }

    fn apply_expiries(&mut self, label: TextLabel, at: Version, delta: BTreeMap<i64, i128>, floor: Version) -> Result<()> {
        if delta.is_empty() { return Ok(()); }
        let timeline = self.expiry.get(&label).map_or_else(ExpiryTimeline::empty, |timeline| timeline.as_ref().clone());
        self.expiry.insert(label, Arc::new(timeline.apply(at, delta, floor)?));
        Ok(())
    }

    pub fn at_restore_cap(&self, cap: Version) -> Option<Self> {
        if cap < self.images.since { return None; }
        if self.through() <= cap { return Some(self.clone()); }
        let partitions = self.images.partitions.iter().filter_map(|(label, epochs)| {
            epochs.at_restore_cap(cap).map(|epochs| (*label, Arc::new(epochs)))
        }).collect::<OrdMap<_, _>>();
        let expiry = self.expiry.iter().filter(|(label, _)| partitions.contains_key(*label))
            .map(|(label, timeline)| (*label, Arc::new(timeline.rewind(cap)))).collect();
        let images = LabelEpochImages {
            visibility: self.images.visibility.clone(), since: self.images.since, through: cap, clock: None, partitions,
        };
        let sources = self.sources.as_ref().map(|sources| sources.rewind(cap));
        Some(Self { images, expiry, sources })
    }

    pub fn with_restored_successor(&self, mut successor: Self) -> Self {
        successor.images.since = self.images.since;
        let cut = SampleCut { at: successor.through(), clock: successor.images.clock };
        successor.sources = self.sources.as_ref().zip(successor.sources.as_ref())
            .map(|(previous, seeded)| previous.restored(cut.at, seeded));
        for (label, previous) in &self.images.partitions {
            // A partition that is empty after restore still publishes its zero at the successor.
            let epoch = successor.images.partitions.remove(label).unwrap_or_else(|| {
                Arc::new(CorpusEpochs::empty(cut))
            });
            let epoch = previous.with_restored_successor(epoch.as_ref().clone());
            successor.images.partitions.insert(*label, Arc::new(epoch));
        }
        for (label, previous) in &self.expiry {
            let mut timeline = successor.expiry.remove(label).map_or_else(ExpiryTimeline::empty, |timeline| timeline.as_ref().clone());
            let at = successor.through();
            let earliest = timeline.earliest(at);
            timeline.minima.clone_from(&previous.minima);
            timeline.minima.insert(at, earliest);
            successor.expiry.insert(*label, Arc::new(timeline));
        }
        successor
    }

    pub fn validate(&self, through: Version) -> Result<()> {
        if self.images.since > self.through() || self.through() > through
            || self.sources.as_ref().is_some_and(|sources| !sources.valid(
                self.images.since, self.through(), self.images.visibility.is_some(),
            ))
            || self.images.partitions.values().any(|corpus| {
                matches!((corpus.live.as_ref().and_then(|sample| sample.clock), self.images.clock),
                    (Some(clock), Some(through)) if clock > through)
            })
            || (self.images.visibility.is_none() && self.images.partitions.keys().any(Option::is_some))
        {
            return Err(invalid());
        }
        for (label, timeline) in &self.expiry {
            if !self.images.partitions.contains_key(label)
                || timeline.minima.keys().any(|at| *at < self.images.since || *at > self.through())
                || timeline.live.as_ref().is_some_and(|live| live.values().any(|count| *count <= 0)
                    || live.keys().next().copied() != timeline.earliest(self.through()))
            {
                return Err(invalid());
            }
        }
        self.images.partitions.values().try_for_each(|epochs| epochs.validate(self.through()))
    }
}

/// A history of one integer axis. A term's None entry ends the previous
/// published interval when that term becomes rare.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(from = "AxisLayout<T>", into = "AxisLayout<T>")]
#[serde(bound(serialize = "T: AxisValue + Serialize", deserialize = "T: AxisValue + Deserialize<'de>"))]
struct AxisHistory<T: AxisValue> {
    values: Samples<T>,
}

/// The checkpoint remains an ordered map of fully resolved sample values.
#[derive(Serialize, Deserialize)]
struct AxisLayout<T: Clone> {
    values: OrdMap<Version, Sampled<T>>,
}

impl<T: AxisValue> From<AxisLayout<T>> for AxisHistory<T> {
    fn from(layout: AxisLayout<T>) -> Self { Self { values: layout.values.into_iter().collect() } }
}

impl<T: AxisValue> From<AxisHistory<T>> for AxisLayout<T> {
    fn from(axis: AxisHistory<T>) -> Self {
        let mut values = OrdMap::new();
        axis.values.visit(|at, sample| { values.insert(at, sample); });
        Self { values }
    }
}

/// A pre-clock checkpoint has no authoritative sample time for its old values.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Sampled<T> {
    clock: Option<Timestamp>,
    value: T,
}

impl<T: AxisValue> AxisHistory<T> {
    fn new(cut: SampleCut, value: T) -> Self {
        Self { values: std::iter::once((cut.at, Sampled { clock: cut.clock, value })).collect() }
    }

    fn at(&self, at: Version) -> Option<(Version, T)> {
        self.values.at(at).map(|(at, sample)| (at, sample.value))
    }

    fn first_after(&self, at: Version) -> Option<Version> {
        self.values.first_after(at)
    }

    fn latest(&self) -> T {
        self.at(Version(u64::MAX)).expect("an axis has a publication").1
    }

    fn publish(&mut self, cut: SampleCut, value: T) {
        self.values.insert(cut.at, Sampled { clock: cut.clock, value });
    }

    fn prune(&mut self, floor: Version) {
        if let Some((baseline, _)) = self.at(floor) {
            self.values.keep(baseline..=Version(u64::MAX));
        }
    }

    fn rewind(&self, cap: Version) -> Option<Self> {
        self.at(cap)?;
        let mut result = self.clone();
        result.values.keep(Version(0)..=cap);
        Some(result)
    }

    fn append(&self, successor: &Self) -> Self {
        let mut result = self.clone();
        successor.values.visit(|at, sample| {
            if result.latest() != sample.value { result.values.insert(at, sample); }
        });
        result
    }

    fn clocks_valid(&self, latest: Option<Timestamp>) -> bool {
        let mut previous = None;
        self.all_samples(|_, sample| {
            if let Some(clock) = sample.clock {
                if previous.is_some_and(|previous| clock < previous) || latest.is_some_and(|latest| clock > latest) {
                    return false;
                }
                previous = Some(clock);
            }
            true
        })
    }

    fn all_samples(&self, mut check: impl FnMut(Version, Sampled<T>) -> bool) -> bool {
        let mut valid = self.values.first().is_some();
        self.values.visit(|at, sample| { valid = valid && check(at, sample); });
        valid
    }
}

fn inside_band(published: i128, live: i128) -> bool {
    CountBand::around(published, STATISTICS_DIVISOR).contains(live)
}

fn advance_count(axis: &mut AxisHistory<i128>, cut: SampleCut, live: i128) {
    let published = axis.latest();
    if (published == 0) != (live == 0) || !inside_band(published, live) {
        axis.publish(cut, live);
    }
}

fn advance_frequency(axis: &mut AxisHistory<Option<i128>>, cut: SampleCut, live: i128) {
    match (axis.latest(), live >= FREQUENT_TERM_THRESHOLD) {
        (Some(_), false) => axis.publish(cut, None),
        (Some(published), true) if !inside_band(published, live) => axis.publish(cut, Some(live)),
        (None, true) => axis.publish(cut, Some(live)),
        _ => {}
    }
}

/// One label's independent signed publications and pending live drift.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CorpusEpochs {
    through: Version,
    live: Option<Sampled<LiveCorpus>>,
    documents: AxisHistory<i128>,
    length: AxisHistory<i128>,
    terms: OrdMap<Vec<u8>, AxisHistory<Option<i128>>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LiveCorpus {
    documents: i128,
    length: i128,
    terms: OrdMap<Vec<u8>, i128>,
    multiplicities: OrdMap<i128, usize>,
}

impl LiveCorpus {
    fn new(documents: i128, length: i128, terms: BTreeMap<Vec<u8>, i128>) -> Self {
        let mut multiplicities = OrdMap::new();
        for &frequency in terms.values() {
            let count = multiplicities.get(&frequency).copied().unwrap_or_default();
            multiplicities.insert(frequency, count + 1);
        }
        Self { documents, length, terms: terms.into_iter().collect(), multiplicities }
    }

    fn set_frequency(&mut self, term: Vec<u8>, previous: i128, next: i128) {
        if previous != 0 {
            let count = self.multiplicities[&previous];
            if count == 1 { self.multiplicities.remove(&previous); }
            else { self.multiplicities.insert(previous, count - 1); }
        }
        if next == 0 { self.terms.remove(&term); }
        else {
            let count = self.multiplicities.get(&next).copied().unwrap_or_default();
            self.multiplicities.insert(next, count + 1);
            self.terms.insert(term, next);
        }
    }

    fn frequency(&self, term: &[u8]) -> i128 { self.terms.get(term).copied().unwrap_or_default() }
}

impl CorpusEpochs {
    fn empty(cut: SampleCut) -> Self { Self::from_corpus(cut, CorpusDelta::default()).expect("zero corpus") }

    fn first(&self) -> Version { self.documents.values.first().expect("a corpus has document statistics") }

    /// Seeds a new projection or place from its complete admitted corpus.
    pub fn from_corpus(cut: impl Into<SampleCut>, corpus: CorpusDelta) -> Result<Self> {
        let cut = cut.into();
        let terms = corpus.frequencies.iter().filter(|(_, freq)| **freq >= FREQUENT_TERM_THRESHOLD)
            .map(|(term, &freq)| (term.clone(), AxisHistory::new(cut, Some(freq)))).collect();
        let result = Self {
            through: cut.at,
            live: Some(Sampled { clock: cut.clock, value: LiveCorpus::new(corpus.documents, corpus.length, corpus.frequencies) }),
            documents: AxisHistory::new(cut, corpus.documents),
            length: AxisHistory::new(cut, corpus.length),
            terms,
        };
        result.validate(cut.at)?;
        Ok(result)
    }

    pub fn apply(&self, cut: impl Into<SampleCut>, delta: CorpusDelta, floor: Version) -> Result<Self> {
        let cut = cut.into();
        if cut.at <= self.through { return Err(invalid()); }
        self.fold_live_delta(cut, delta, floor)
    }

    fn fold_live_delta(&self, cut: SampleCut, delta: CorpusDelta, floor: Version) -> Result<Self> {
        let mut next = self.clone();
        next.through = cut.at;
        let live = next.live.as_mut().ok_or_else(invalid)?;
        if matches!((live.clock, cut.clock), (Some(previous), Some(next)) if next < previous) { return Err(invalid()); }
        live.clock = cut.clock;
        let counts = &mut live.value;
        counts.documents = add_count(counts.documents, delta.documents)?;
        counts.length = add_count(counts.length, delta.length)?;
        if counts.documents == 0 && counts.length != 0 { return Err(invalid()); }
        advance_count(&mut next.documents, cut, counts.documents);
        advance_count(&mut next.length, cut, counts.length);
        next.documents.prune(floor);
        next.length.prune(floor);
        for (term, change) in delta.frequencies {
            let previous = counts.frequency(&term);
            let live = add_count(previous, change)?;
            if change != 0 { counts.set_frequency(term.clone(), previous, live); }
            if let Some(axis) = next.terms.get_mut(&term) {
                advance_frequency(axis, cut, live);
                axis.prune(floor);
                let retired = axis.latest().is_none() && axis.values.first() == axis.values.last()
                    && axis.values.last().is_some_and(|version| version <= floor);
                if retired { next.terms.remove(&term); }
            } else if live >= FREQUENT_TERM_THRESHOLD {
                next.terms.insert(term, AxisHistory::new(cut, Some(live)));
            }
        }
        if counts.multiplicities.get_max().is_some_and(|(df, _)| *df > counts.documents) {
            return Err(invalid());
        }
        Ok(next)
    }

    fn statistics(&self, at: Version, terms: &[[u8; 32]]) -> Option<(Version, TextStatistics)> {
        let (version, documents) = self.documents.at(at)?;
        let (_, length) = self.length.at(at)?;
        let frequencies = terms.iter().map(|term| self.terms.get(term.as_slice()).and_then(|axis| axis.at(at))
            .and_then(|(_, count)| count).unwrap_or_default()).collect();
        Some((version, TextStatistics { documents, length, frequencies }))
    }

    fn version_at(&self, at: Version) -> Option<Version> { Some(self.documents.at(at)?.0) }

    pub fn through(&self) -> Version { self.through }

    /// Retain the published intervals that survive the cap. The owner
    /// reconstructs live drift from the surviving rows before its successor.
    fn at_restore_cap(&self, cap: Version) -> Option<Self> {
        if self.through <= cap { return Some(self.clone()); }
        let documents = self.documents.rewind(cap)?;
        let length = self.length.rewind(cap)?;
        let terms: OrdMap<_, _> = self.terms.iter().filter_map(|(term, axis)| {
            axis.rewind(cap).map(|axis| (term.clone(), axis))
        }).collect();
        Some(Self { through: cap, live: None, documents, length, terms })
    }

    fn with_restored_successor(&self, mut successor: Self) -> Self {
        let cut = SampleCut { at: successor.through, clock: successor.live.as_ref().and_then(|sample| sample.clock) };
        successor.documents = self.documents.append(&successor.documents);
        successor.length = self.length.append(&successor.length);
        for (term, older) in &self.terms {
            let history = match successor.terms.get(term) {
                Some(newer) => older.append(newer),
                None => {
                    let mut history = older.clone();
                    if history.latest().is_some() { history.publish(cut, None); }
                    history
                }
            };
            successor.terms.insert(term.clone(), history);
        }
        successor
    }

    fn first_after(&self, at: Version) -> Option<Version> {
        self.documents.first_after(at).into_iter().chain(self.length.first_after(at)).min()
    }

    fn first_axis_change(&self, selected: &PartitionAxes, since: Version, stale: Version) -> Option<Version> {
        let Some((documents, n)) = self.documents.at(since) else { return Some(stale); };
        let Some((length, l)) = self.length.at(since) else { return Some(stale); };
        if documents != selected.documents || length != selected.length {
            return Some(stale);
        }
        let mut earliest = self.first_after(since);
        let mut values = Vec::with_capacity(selected.terms.len());
        for (term, at) in &selected.terms {
            let Some(axis) = self.terms.get(term.as_slice()) else { return Some(stale); };
            let Some((version, Some(df))) = axis.at(since) else { return Some(stale); };
            if version != *at { return Some(stale); }
            values.push((*term, df));
            earliest = earliest.into_iter().chain(axis.first_after(since)).min();
        }
        if axis_values(n, l, values) != selected.values {
            return Some(stale);
        }
        earliest
    }

    pub fn validate(&self, through: Version) -> Result<()> {
        let live_clock = self.live.as_ref().and_then(|sample| sample.clock);
        let count_history = |axis: &AxisHistory<i128>| {
            axis.clocks_valid(live_clock)
                && axis.all_samples(|at, sample| at <= self.through && sample.value >= 0)
        };
        let term_history = |axis: &AxisHistory<Option<i128>>| {
            axis.clocks_valid(live_clock) && axis.all_samples(|at, sample| {
                at <= self.through && sample.value.is_none_or(|value| value >= FREQUENT_TERM_THRESHOLD)
            })
        };
        if self.through > through || !count_history(&self.documents) || !count_history(&self.length)
            || !self.terms.values().all(term_history)
        {
            return Err(invalid());
        }
        if let Some(live) = self.live.as_ref().map(|sample| &sample.value) {
            let count_admitted = |published, live| inside_band(published, live) && (published == 0) == (live == 0) && live >= 0;
            let term_admitted = |term: &Vec<u8>| {
                let df = live.frequency(term);
                match self.terms.get(term).and_then(|axis| axis.latest()) {
                    Some(published) => df >= FREQUENT_TERM_THRESHOLD && inside_band(published, df),
                    None => df < FREQUENT_TERM_THRESHOLD,
                }
            };
            let mut multiplicities = OrdMap::new();
            for (_, &df) in live.terms.iter() {
                if !(1..=live.documents).contains(&df) { return Err(invalid()); }
                let count = multiplicities.get(&df).copied().unwrap_or_default();
                multiplicities.insert(df, count + 1);
            }
            if !count_admitted(self.documents.latest(), live.documents)
                || !count_admitted(self.length.latest(), live.length)
                || (live.documents == 0 && live.length != 0)
                || live.multiplicities != multiplicities
                || !self.terms.keys().chain(live.terms.keys()).all(term_admitted)
            {
                return Err(invalid());
            }
        }
        Ok(())
    }
}

fn add_count(count: i128, delta: i128) -> Result<i128> {
    count.checked_add(delta).filter(|count| *count >= 0).ok_or_else(invalid)
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Invalid cut-bound text statistics")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::Cut;

    fn cut(at: u64, clock: i64) -> TimedCut {
        TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) }
    }

    fn delta(corpus: CorpusDelta) -> PartitionDelta {
        PartitionDelta { corpus, ..PartitionDelta::default() }
    }

    #[test]
    fn whole_corpus_admission_spends_one_budget_and_discards_partial_epochs() {
        let labels = (1..=33).map(|id| vec![id]).collect();
        let places = [b"a".as_slice(), b"b".as_slice()];
        assert!(admit(RowAccess::Labels(&labels), places.into_iter(), |_, _, _| unreachable!()).is_err());

        let partitions = (1..=33).map(|id| (Some([id; 32]), CorpusDelta::default())).collect();
        let epochs = PlaceEpochs::from_corpora(Version(1), Some("label"), partitions).unwrap();
        let select = |_: &[u8], _: RowAccess<'_>, limit| epochs.select(Version(1), 0, None::<Vec<TextLabel>>, &[], limit);
        assert!(admit(RowAccess::All, places.into_iter(), select).is_err());
        assert!(admit(RowAccess::All, places.into_iter(), |place, access, limit| {
            if place == b"b" { return Ok(None); }
            select(place, access, limit)
        }).unwrap().is_none());
    }

    #[test]
    fn reconciling_sql_valid_time_keeps_in_bound_axes_and_other_labels() {
        let visible = Some([1; 32]);
        let moving = Some([2; 32]);
        let corpus = |documents| CorpusDelta { documents, length: documents * 3, frequencies: BTreeMap::new() };
        let mut epochs = PlaceEpochs::from_partitions(Version(10), Some("label"), BTreeMap::from([
            (visible, delta(corpus(12))),
            (moving, PartitionDelta { corpus: corpus(2), expiries: BTreeMap::from([(20, 1)]) }),
        ])).unwrap();
        let before = epochs.select(Version(10), 10, Some([visible]), &[], 64).unwrap().unwrap();
        assert_eq!(epochs.due_partitions(20), BTreeSet::from([moving]));
        assert!(epochs.select(Version(10), 20, Some([moving]), &[], 64).unwrap().is_none());
        epochs.reconcile_partitions(cut(11, 110), Version(0), BTreeMap::from([(moving, delta(corpus(3)))])).unwrap();
        let after = epochs.select(Version(11), 20, Some([visible]), &[], 64).unwrap().unwrap();
        assert_eq!(after.epochs, before.epochs);
        assert_eq!(after.statistics, before.statistics);
        assert_eq!(epochs.select(Version(10), 10, Some([moving]), &[], 64).unwrap().unwrap().statistics.documents, 2);
        let reconciled = epochs.select(Version(11), 20, Some([moving]), &[], 64).unwrap().unwrap();
        assert_eq!(reconciled.statistics.documents, 2);
        assert_eq!(reconciled.statistics.length, 9);
        assert_eq!(epochs.earliest_expiry(&reconciled.epochs, Version(11)), None);
        let moving = &epochs.images.partitions[&moving];
        assert_eq!(moving.documents.values.at(Version(10)).unwrap().1.clock, None);
        assert_eq!(moving.length.values.at(Version(11)).unwrap().1.clock, Some(Timestamp(110)));
        assert_eq!(moving.live.as_ref().unwrap().clock, Some(Timestamp(110)));
    }

    #[test]
    fn sql_source_reconciliation_keeps_old_samples_and_clears_the_due_boundary() -> Result<()> {
        use crate::projection::VersionId;

        let old = VersionId { iid: [1; 16], system_from: 100, ordinal: 1 };
        let kept = VersionId { iid: [2; 16], ..old };
        let stable = delta(CorpusDelta { documents: 1, length: 1, frequencies: BTreeMap::new() });
        let before = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([
            (old, (None, PartitionDelta { expiries: BTreeMap::from([(200, 1)]), ..stable.clone() })),
            (kept, (None, stable.clone())),
        ]))?;
        let due = before.due_partitions(200);
        assert_eq!(due, BTreeSet::from([None]));
        let changes = before.reconcile_sources(&due, SourceDeltas::new(), BTreeMap::from([(kept, (None, stable))]))?;
        let after = before.apply_sources(cut(20, 200), changes, Version(0))?;
        assert!(after.due_partitions(200).is_empty());
        assert_eq!(after.statistics(Version(20), &[]).unwrap().0, Version(10));
        let erase = SourceErase { retired: BTreeSet::from([old]), changes: SourceDeltas::new() };
        let evidence = after.source_erasure(cut(30, 300), &erase)?.unwrap();
        let corrected = after.apply_source_erasure(cut(30, 300), &erase, evidence, Version(0))?;
        for at in [Version(10), Version(20), Version(30)] {
            let (_, statistics) = corrected.statistics(at, &[]).unwrap();
            assert_eq!((statistics.documents, statistics.length), (1, 1));
        }
        Ok(())
    }

    #[test]
    fn text_statistics_keep_each_axis_sample_clock_through_restore() -> Result<()> {
        let term = [9; 32].to_vec();
        let initial = CorpusDelta {
            documents: 10_000, length: 10_000, frequencies: BTreeMap::from([(term.clone(), 5000)]),
        };
        let baseline = CorpusEpochs::from_corpus(cut(10, 200), initial.clone())?;
        let drift = CorpusDelta {
            documents: 0, length: 0, frequencies: BTreeMap::from([(term.clone(), 80)]),
        };
        let changed = baseline.apply(cut(11, 350), drift, Version(0))?;
        let successor = changed.apply(cut(12, 550), CorpusDelta::default(), Version(0))?;
        assert!(successor.apply(cut(13, 549), CorpusDelta::default(), Version(0)).is_err());
        let rewound = successor.at_restore_cap(Version(11)).unwrap();
        assert!(rewound.live.is_none());
        let rebuilt = CorpusEpochs::from_corpus(cut(13, 800), initial)?;
        let restored = rewound.with_restored_successor(rebuilt);
        assert_eq!(restored.documents.values.at(Version(10)).unwrap().1.clock, Some(Timestamp(200)));
        assert_eq!(restored.length.values.at(Version(10)).unwrap().1.clock, Some(Timestamp(200)));
        assert_eq!(restored.terms[&term].values.at(Version(11)).unwrap().1.clock, Some(Timestamp(350)));
        assert_eq!(restored.terms[&term].values.at(Version(13)).unwrap().1.clock, Some(Timestamp(800)));
        assert_eq!(restored.live.as_ref().unwrap().clock, Some(Timestamp(800)));
        restored.validate(Version(13))
    }

    #[test]
    fn erasure_subtracts_original_axis_samples_and_the_signed_live_delta() -> Result<()> {
        let label = Some([1; 32]);
        let other = Some([2; 32]);
        let term = [9; 32];
        let corpus = |documents, frequency| delta(CorpusDelta {
            documents, length: documents * 2, frequencies: BTreeMap::from([(term.to_vec(), frequency)]),
        });
        let before = PlaceEpochs::from_partitions(cut(10, 100), Some("label"), BTreeMap::from([
            (label, corpus(5000, 4097)), (other, corpus(5000, 4097)),
        ]))?;
        let before = before.apply(Version(20), 200, BTreeMap::from([(label, corpus(150, 100))]), Version(0))?;
        let subtract = |axis, through, count| SampleSubtraction {
            axis, from: Version(10), through: Version(through), count,
        };
        let corrections = || BTreeMap::from([(label, ErasePartition {
            published: vec![
                subtract(StatisticsAxis::Documents, 20, 2),
                subtract(StatisticsAxis::Length, 20, 4),
                subtract(StatisticsAxis::Frequency(term), 19, 2),
                SampleSubtraction { from: Version(20), ..subtract(StatisticsAxis::Frequency(term), 20, 1) },
            ],
            live: corpus(-2, -1),
        })]);
        let corrected = before.apply_erasure(cut(21, 210), corrections(), Version(0))?;
        let old = corrected.select(Version(10), 100, Some([label]), &[term], 1).unwrap().unwrap();
        assert_eq!((old.statistics.documents, old.statistics.length), (4998, 9996));
        assert_eq!(old.rare, vec![RareTerm::Exact]);
        let current = corrected.select(Version(21), 210, Some([label]), &[term], 1).unwrap().unwrap();
        assert_eq!((current.statistics.documents, current.statistics.length), (5148, 10_296));
        assert_eq!(current.statistics.frequencies, vec![4196]);
        assert_eq!(current.rare, vec![RareTerm::Published]);
        assert!(Arc::ptr_eq(&before.images.partitions[&other], &corrected.images.partitions[&other]));
        assert!(corrected.apply_erasure(cut(21, 210), corrections(), Version(0)).is_err());
        let saved = bincode::serialize(&corrected).unwrap();
        let reopened: PlaceEpochs = bincode::deserialize(&saved).unwrap();
        reopened.validate(Version(21))?;
        assert_eq!(bincode::serialize(&reopened).unwrap(), saved);
        let rewound = reopened.at_restore_cap(Version(10)).unwrap();
        let documents = &rewound.images.partitions[&label].documents;
        assert_eq!(documents.values.at(Version(10)).unwrap().1.clock, Some(Timestamp(100)));
        assert_eq!(documents.at(Version(10)), Some((Version(10), 4998)));
        Ok(())
    }

    #[test]
    fn erasure_range_subtraction_checks_interior_samples_and_leaves_the_floor_baseline() -> Result<()> {
        let mut axis = AxisHistory::new(cut(10, 100).into(), 6i128);
        axis.publish(cut(40, 400).into(), 2);
        axis.publish(cut(50, 500).into(), 9);
        axis.publish(cut(60, 600).into(), 9);
        assert!(axis.values.subtract(Version(11)..=Version(55), 3).is_err());
        assert_eq!(axis.at(Version(50)), Some((Version(50), 9)));
        axis.values.subtract(Version(11)..=Version(55), 2)?;
        assert_eq!(axis.at(Version(39)), Some((Version(10), 6)));
        assert_eq!(axis.at(Version(40)), Some((Version(40), 0)));
        assert_eq!(axis.at(Version(59)), Some((Version(50), 7)));
        assert_eq!(axis.at(Version(60)), Some((Version(60), 9)));
        axis.prune(Version(52));
        assert_eq!(axis.values.first(), Some(Version(50)));
        assert_eq!(axis.first_after(Version(50)), Some(Version(60)));
        assert_eq!(axis.at(Version(52)), Some((Version(50), 7)));
        let encoded = bincode::serialize(&axis).unwrap();
        let layout: AxisLayout<i128> = bincode::deserialize(&encoded).unwrap();
        assert_eq!(layout.values[&Version(50)].value, 7);
        assert_eq!(layout.values[&Version(50)].clock, Some(Timestamp(500)));
        Ok(())
    }

    #[test]
    fn erasure_witness_binds_values_only_of_its_selected_axes() -> Result<()> {
        let changed = [1; 32];
        let unchanged = [2; 32];
        let before = PlaceEpochs::from_partitions(cut(10, 100), None, BTreeMap::from([(None, delta(CorpusDelta {
            documents: 10_000, length: 10_000,
            frequencies: BTreeMap::from([(changed.to_vec(), 5000), (unchanged.to_vec(), 6000)]),
        }))]))?;
        let select = |epochs: &PlaceEpochs, at, terms: &[[u8; 32]]| {
            epochs.select(Version(at), 100, Some([None]), terms, 1).unwrap().unwrap().epochs
        };
        let observes_term = select(&before, 10, &[changed]);
        let other_term = select(&before, 10, &[unchanged]);
        let corrected = before.apply_erasure(cut(11, 110), BTreeMap::from([(None, ErasePartition {
            published: vec![SampleSubtraction {
                axis: StatisticsAxis::Frequency(changed), from: Version(10), through: Version(10), count: 1,
            }],
            live: PartitionDelta::default(),
        })]), Version(0))?;
        assert_eq!(corrected.first_change(&observes_term, Version(10), Version(11)), Some(Version(11)));
        assert_eq!(corrected.first_change(&other_term, Version(10), Version(11)), None);
        let refreshed = select(&corrected, 11, &[changed]);
        assert_eq!(corrected.first_change(&refreshed, Version(11), Version(11)), None);
        let documents = corrected.apply_erasure(cut(12, 120), BTreeMap::from([(None, ErasePartition {
            published: vec![SampleSubtraction {
                axis: StatisticsAxis::Documents, from: Version(10), through: Version(10), count: 1,
            }],
            live: PartitionDelta::default(),
        })]), Version(0))?;
        assert_eq!(documents.first_change(&other_term, Version(10), Version(12)), Some(Version(12)));
        assert_eq!(documents.first_change(&refreshed, Version(11), Version(12)), Some(Version(12)));
        Ok(())
    }

    #[test]
    fn restricted_text_statistics_sum_exactly_the_admitted_epochs() {
        let visible = Some([1; 32]);
        let hidden = Some([2; 32]);
        let also_visible = Some([3; 32]);
        let vacant = Some([4; 32]);
        let term = [9; 32];
        let corpus = |documents, frequency| CorpusDelta {
            documents, length: documents * 10, frequencies: BTreeMap::from([(term.to_vec(), frequency)]),
        };
        let before = PlaceEpochs::from_corpora(Version(10), Some("label"), BTreeMap::from([
            (visible, corpus(640, 64)), (also_visible, corpus(10, 4)), (hidden, corpus(30, 8)), (None, corpus(8, 2)),
        ])).unwrap();
        let allowed = [visible, also_visible, vacant];
        let pinned = before.select(Version(10), 0, Some(allowed), &[term], 3).unwrap().unwrap();
        assert_eq!(pinned.statistics.documents, 650);
        assert_eq!(pinned.statistics.length, 6500);
        assert_eq!(pinned.statistics.frequencies, [0]);
        assert_eq!(pinned.rare, [RareTerm::Exact]);
        assert!(before.select(Version(10), 0, Some(allowed), &[term], 2).is_err());
        let hidden_insert = before.apply(Version(11), 0, BTreeMap::from([(hidden, delta(corpus(3, 3)))]), Version(0)).unwrap();
        let after = hidden_insert.select(Version(11), 0, Some(allowed), &[term], 3).unwrap().unwrap();
        assert_eq!(pinned.epochs, after.epochs);
        assert_eq!(pinned.statistics, after.statistics);
        assert_eq!(hidden_insert.first_change(&pinned.epochs, Version(10), Version(11)), None);

        let started = hidden_insert.apply(Version(12), 0, BTreeMap::from([(vacant, delta(corpus(1, 1)))]), Version(0)).unwrap();
        assert_eq!(started.first_change(&pinned.epochs, Version(10), Version(12)), Some(Version(12)));
    }

    #[test]
    fn frequent_axis_changes_only_invalidate_queries_that_named_it() {
        let term = [9; 32];
        let other = [8; 32];
        let rare = [7; 32];
        let baseline = PlaceEpochs::from_corpus(Version(10), CorpusDelta {
            documents: 10_000, length: 10_000,
            frequencies: BTreeMap::from([(term.to_vec(), 4096), (other.to_vec(), 4500), (rare.to_vec(), 2)]),
        }).unwrap();
        let select = |epochs: &PlaceEpochs, at, terms: &[[u8; 32]]| {
            epochs.select(Version(at), 0, Some([None]), terms, 1).unwrap().unwrap()
        };
        let observed = select(&baseline, 10, &[term, rare]);
        assert_eq!(observed.statistics.frequencies, [4096, 0]);
        assert_eq!(observed.rare, [RareTerm::Published, RareTerm::Exact]);
        let change = |term: [u8; 32], count| BTreeMap::from([(None, delta(CorpusDelta {
            documents: 0, length: 0, frequencies: BTreeMap::from([(term.to_vec(), count)]),
        }))]);
        let unrelated = baseline.apply(Version(11), 0, change(other, 72), Version(0)).unwrap();
        assert_eq!(unrelated.first_change(&observed.epochs, Version(10), Version(11)), None);
        let dropped = unrelated.apply(Version(12), 0, change(term, -1), Version(0)).unwrap();
        assert_eq!(dropped.first_change(&observed.epochs, Version(10), Version(12)), Some(Version(12)));
        assert_eq!(select(&dropped, 12, &[term]).rare, [RareTerm::Exact]);
        assert_eq!(select(&dropped, 10, &[term]).statistics.frequencies, [4096]);
        let promoted = dropped.apply(Version(13), 0, change(term, 1), Version(0)).unwrap();
        assert_eq!(select(&promoted, 13, &[term]).statistics.frequencies, [4096]);
        assert_eq!(promoted.images.partitions[&None].documents.at(Version(13)).unwrap().0, Version(10));
    }

    #[test]
    fn mixed_label_frequencies_require_postings_only_outside_the_published_labels() {
        let term = [12; 32];
        let frequent = Some([11; 32]);
        let rare = Some([13; 32]);
        let corpus = |documents| CorpusDelta {
            documents, length: documents * 2, frequencies: BTreeMap::from([(term.to_vec(), documents)]),
        };
        let epochs = PlaceEpochs::from_corpora(Version(1), Some("label"), BTreeMap::from([
            (frequent, corpus(FREQUENT_TERM_THRESHOLD)), (rare, corpus(2)),
        ])).unwrap();
        let selected = epochs.select(Version(1), 0, Some([frequent, rare]), &[term], 2).unwrap().unwrap();
        assert_eq!(selected.statistics.frequencies, [FREQUENT_TERM_THRESHOLD]);
        assert_eq!(selected.rare, [RareTerm::Except(BTreeSet::from([frequent]))]);
        assert!(selected.rare[0].admits(rare));
        assert!(!selected.rare[0].admits(frequent));
    }

    #[test]
    fn text_statistics_expiry_sweep_subtracts_within_the_drift_box() {
        let visible = Some([1; 32]);
        let hidden = Some([2; 32]);
        let corpus = |documents, deadline, count| PartitionDelta {
            corpus: CorpusDelta { documents, length: documents * 3, frequencies: BTreeMap::new() },
            expiries: BTreeMap::from([(deadline, count)]),
        };
        let base = PlaceEpochs::from_partitions(Version(10), Some("label"), BTreeMap::from([
            (visible, corpus(10, 30, 1)), (hidden, corpus(10, 20, 1)),
        ])).unwrap();
        let pinned = base.select(Version(10), 10, Some([visible]), &[], 1).unwrap().unwrap();
        assert_eq!(base.earliest_expiry(&pinned.epochs, Version(10)), Some(30));
        assert!(base.select(Version(10), 20, Some([visible]), &[], 1).unwrap().is_some());
        assert!(base.select(Version(10), 20, Some([hidden]), &[], 1).unwrap().is_none());
        assert!(base.select(Version(10), 30, Some([visible]), &[], 1).unwrap().is_none());
        let hidden_sweep = base.apply(Version(11), 21, BTreeMap::from([(hidden, corpus(-1, 20, -1))]), Version(0)).unwrap();
        assert_eq!(hidden_sweep.first_change(&pinned.epochs, Version(10), Version(11)), None);
        let visible_sweep = hidden_sweep.apply(Version(12), 31, BTreeMap::from([(visible, corpus(-1, 30, -1))]), Version(0)).unwrap();
        assert_eq!(visible_sweep.first_change(&pinned.epochs, Version(10), Version(12)), None);
        assert_eq!(visible_sweep.earliest_expiry(&pinned.epochs, Version(11)), Some(30));
        assert_eq!(visible_sweep.earliest_expiry(&pinned.epochs, Version(12)), None);
        assert_eq!(visible_sweep.select(Version(12), 31, Some([visible]), &[], 1).unwrap().unwrap().statistics.documents, 10);
        let another = visible_sweep.apply(Version(13), 31, BTreeMap::from([(visible, delta(CorpusDelta {
            documents: -1, length: -3, frequencies: BTreeMap::new(),
        }))]), Version(0)).unwrap();
        assert_eq!(another.first_change(&pinned.epochs, Version(10), Version(13)), Some(Version(13)));
        assert_eq!(another.select(Version(13), 31, Some([visible]), &[], 1).unwrap().unwrap().statistics.documents, 8);
        let rewound = visible_sweep.at_restore_cap(Version(11)).unwrap();
        rewound.validate(Version(11)).unwrap();
        assert_eq!(rewound.earliest_expiry(&pinned.epochs, Version(11)), Some(30));
    }

    #[test]
    fn text_statistics_deadline_pruning_keeps_the_floor_baseline_and_later_changes() -> Result<()> {
        let before = ExpiryTimeline::empty()
            .apply(Version(10), BTreeMap::from([(100, 1), (200, 1), (300, 1)]), Version(0))?
            .apply(Version(12), BTreeMap::from([(100, -1)]), Version(0))?;
        let after = before.clone().apply(Version(15), BTreeMap::from([(200, -1)]), Version(13))?;
        assert_eq!(after.minima.keys().copied().collect::<Vec<_>>(), [Version(12), Version(15)]);
        assert_eq!(after.earliest(Version(13)), Some(200));
        assert_eq!(after.earliest(Version(14)), Some(200));
        assert_eq!(after.earliest(Version(15)), Some(300));
        assert_eq!(before.earliest(Version(10)), Some(100));
        Ok(())
    }

    #[test]
    fn text_statistics_restore_keeps_surviving_images_through_the_first_new_write() {
        let term = [1; 32];
        let first = CorpusEpochs::from_corpus(Version(10), CorpusDelta {
            documents: 640, length: 6400, frequencies: BTreeMap::from([(term.to_vec(), 64)]),
        }).unwrap();
        let drift = || CorpusDelta { documents: 10, length: 100, frequencies: BTreeMap::new() };
        let within = first.apply(Version(11), drift(), Version(8)).unwrap();
        let later = within.apply(Version(12), drift(), Version(8)).unwrap();
        let rewound = later.at_restore_cap(Version(11)).unwrap();
        assert_eq!(rewound.first_after(Version(11)), None);
        assert_eq!(rewound.statistics(Version(13), &[term]), within.statistics(Version(11), &[term]));

        let rebuilt = CorpusEpochs::from_corpus(Version(14), CorpusDelta {
            documents: 660, length: 6600, frequencies: BTreeMap::from([(term.to_vec(), 64)]),
        }).unwrap();
        let resumed = rewound.with_restored_successor(rebuilt);
        assert_eq!(resumed.version_at(Version(13)), Some(Version(10)));
        assert_eq!(resumed.version_at(Version(14)), Some(Version(14)));
    }

    #[test]
    fn text_statistics_keep_the_old_epoch_and_replay_pending_drift() {
        let term = [1; 32];
        let first = CorpusEpochs::from_corpus(Version(10), CorpusDelta {
            documents: 640, length: 6400, frequencies: BTreeMap::from([(term.to_vec(), 64)]),
        }).unwrap();
        let delta = || CorpusDelta { documents: 10, length: 90, frequencies: BTreeMap::new() };
        let within = first.apply(Version(11), delta(), Version(8)).unwrap();
        assert_eq!(within.statistics(Version(11), &[term]), first.statistics(Version(10), &[term]));

        let bytes = bincode::serialize(&within).unwrap();
        let resumed: CorpusEpochs = bincode::deserialize(&bytes).unwrap();
        resumed.validate(Version(11)).unwrap();
        assert!(resumed.validate(Version(10)).is_err());

        let outside = resumed.apply(Version(12), delta(), Version(9)).unwrap();
        assert_eq!(outside.version_at(Version(12)), Some(Version(12)));
        assert_eq!(outside.statistics(Version(11), &[term]), first.statistics(Version(10), &[term]));
        assert_eq!(outside.statistics(Version(12), &[term]).unwrap().1.documents, 660);
    }
}
