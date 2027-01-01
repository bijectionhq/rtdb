//! Text statistics carried by the owner of one logical place's signed section.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod epochs_w29_step;
mod partials;
mod samples;
mod sources;

use std::{collections::{BTreeMap, BTreeSet, btree_map::Entry}, convert::Infallible, sync::Arc};

use imbl::OrdMap;
use rtdb_text::score::epoch::within_statistics_band;
use {rtdb_storage_encoding::{budget::Budget, coord::{TimedCut, Version}}, rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_domain::scope::RowAccess};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::epochs_step::{self, RareMode, RestoreCapAction};
use epochs_w29_step as admitted;
use samples::{AxisValue, Samples};

pub use rtdb_text::score::{epoch::CorpusDelta, stability::TextStatistics};
pub use sources::{SourceDeltas, SourceErase, by_label as source_label_deltas, changed_rows};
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
#[derive(Debug)]
pub struct PartitionBudget(Budget<Partitions>);

/// Place-label epochs.
#[derive(Debug)]
struct Partitions;

impl PartitionBudget {
    pub fn new(_access: rtdb_domain::scope::RowAccess, _places: usize) -> std::result::Result<Self, PartitionLimit> {
        let whole = Budget::new(MAX_STATISTICS_PARTITIONS as u64);
        Ok(Self(whole))
    }

    /// The place-label epochs a place's summing may still admit.
    pub fn remaining(&self) -> usize { self.0.left() as usize }

    /// Charges the epochs one place's summing admitted. More than remained is refused, and the read is exact.
    pub fn spend(&mut self, epochs: &EpochSelection) -> std::result::Result<(), PartitionLimit> {
        if self.0.spend(epochs.len() as u64) { Ok(()) } else { Err(PartitionLimit) }
    }
}

/// Admits all selected places' published statistics under one reader scope and partition budget.
/// A missing epoch or an exceeded budget requires exact statistics for the entire corpus.
pub fn admit<'a>(
    access: RowAccess,
    places: impl ExactSizeIterator<Item = &'a [u8]>,
    mut select: impl FnMut(&'a [u8], RowAccess, usize) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit>,
) -> std::result::Result<Option<Vec<(&'a [u8], PublishedStatistics)>>, PartitionLimit> {
    if !access.is_allowed() { return Ok(None); }
    let mut budget = PartitionBudget::new(access, places.len())?;
    let mut published = Vec::new();
    for place in places {
        let Some(local) = select(place, access, budget.remaining())? else { return Ok(None); };
        budget.spend(&local.epochs)?;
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

pub type TextEpochs = BTreeMap<(rtdb_index::section::SectionKey, Vec<u8>), EpochSelection>;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionDelta {
    pub corpus: CorpusDelta,
    pub expiries: BTreeMap<i64, i128>,
}

/// A mutable view of the same counters in a whole place delta or an owner's narrower partial.
struct PartitionCounters<'a, Count> {
    documents: &'a mut Count,
    length: &'a mut Count,
    frequencies: &'a mut BTreeMap<Vec<u8>, Count>,
    expiries: &'a mut BTreeMap<i64, Count>,
}

struct CounterEdits<F, E> {
    documents: i128,
    length: i128,
    frequencies: F,
    expiries: E,
}

#[derive(Clone, Copy)]
enum ZeroCounts { Keep, Remove }

impl<Count: Copy + Default + PartialEq> PartitionCounters<'_, Count> {
    fn edit<E, Term: AsRef<[u8]> + Into<Vec<u8>>>(
        &mut self, edits: CounterEdits<impl IntoIterator<Item = (Term, i128)>, impl IntoIterator<Item = (i64, i128)>>,
        zeros: ZeroCounts, edit_count: impl Fn(Count, i128) -> std::result::Result<Count, E>,
    ) -> std::result::Result<(), E> {
        *self.documents = edit_count(*self.documents, edits.documents)?;
        *self.length = edit_count(*self.length, edits.length)?;
        let next = |before, change| {
            let after = edit_count(before, change)?;
            let remove = epochs_step::remove_counter(matches!(zeros, ZeroCounts::Remove), after == Count::default());
            Ok::<_, E>((!remove).then_some(after))
        };
        for (term, change) in edits.frequencies {
            self.edit_frequency(term, change, &next)?;
        }
        for (at, change) in edits.expiries {
            let entry = self.expiries.entry(at);
            let before = match &entry {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(_) => Count::default(),
            };
            store_expiry(entry, next(before, change)?);
        }
        Ok(())
    }

    fn edit_frequency<E>(
        &mut self, term: impl AsRef<[u8]> + Into<Vec<u8>>, change: i128,
        next: impl FnOnce(Count, i128) -> std::result::Result<Option<Count>, E>,
    ) -> std::result::Result<(), E> {
        let held = self.frequencies.get_mut(term.as_ref());
        let after = next(held.as_deref().map_or_else(Count::default, |count| *count), change)?;
        match (held, after) {
            (Some(value), Some(after)) => *value = after,
            (Some(_), None) => { self.frequencies.remove(term.as_ref()); }
            (None, Some(after)) => { self.frequencies.insert(term.into(), after); }
            (None, None) => {}
        }
        Ok(())
    }
}

fn store_expiry<Count>(entry: Entry<'_, i64, Count>, after: Option<Count>) {
    match (entry, after) {
        (Entry::Occupied(entry), None) => { entry.remove(); }
        (Entry::Occupied(mut entry), Some(after)) => { *entry.get_mut() = after; }
        (Entry::Vacant(entry), Some(after)) => { entry.insert(after); }
        (Entry::Vacant(_), None) => {}
    }
}

impl PartitionDelta {
    fn counters(&mut self) -> PartitionCounters<'_, i128> {
        PartitionCounters {
            documents: &mut self.corpus.documents, length: &mut self.corpus.length,
            frequencies: &mut self.corpus.frequencies, expiries: &mut self.expiries,
        }
    }

    fn edits(&self) -> CounterEdits<impl Iterator<Item = (&[u8], i128)> + '_, impl Iterator<Item = (i64, i128)> + '_> {
        CounterEdits {
            documents: self.corpus.documents, length: self.corpus.length,
            frequencies: self.corpus.frequencies.iter().map(|(term, &count)| (term.as_slice(), count)),
            expiries: self.expiries.iter().map(|(&at, &count)| (at, count)),
        }
    }

    pub fn accumulate(&mut self, other: &Self) {
        if *self == Self::default() {
            self.clone_from(other);
            return;
        }
        let Ok(()) = self.counters().edit(other.edits(), ZeroCounts::Keep, |count, delta| Ok::<_, Infallible>(count + delta));
    }

    fn subtract(&mut self, edits: CounterEdits<
        impl IntoIterator<Item = (impl AsRef<[u8]> + Into<Vec<u8>>, i128)>, impl IntoIterator<Item = (i64, i128)>,
    >) {
        let Ok(()) = self.counters().edit(edits, ZeroCounts::Keep, |count, delta| Ok::<_, Infallible>(count - delta));
    }

    fn remove_zeros(&mut self) {
        self.corpus.frequencies.retain(|_, count| *count != 0);
        self.expiries.retain(|_, count| *count != 0);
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
    fn mode(&self) -> RareMode {
        match self {
            Self::Published => RareMode::Published,
            Self::Exact => RareMode::Exact,
            Self::Except(_) => RareMode::Except,
        }
    }

    pub fn needs_postings(&self) -> bool { epochs_step::rare_term_needs_postings(self.mode()) }

    pub fn admits(&self, label: TextLabel) -> bool {
        let in_frequent = match self {
            Self::Except(frequent) => frequent.contains(&label),
            Self::Published | Self::Exact => false,
        };
        epochs_step::rare_term_admits(self.mode(), in_frequent)
    }
}

impl EpochSelection {
    pub fn len(&self) -> usize { self.versions.len() }
}

/// What a place counts at its newest cut ([`PlaceEpochs::counted`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counted {
    pub rows: i128,
    /// Each different term of a row once.
    pub terms: i128,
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

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ExpiryTimeline {
    /// Absent after a rewind until the first successor write rebuilds the live histogram.
    live: Option<OrdMap<i64, i128>>,
    minima: OrdMap<Version, Option<i64>>,
}

impl ExpiryTimeline {
    fn empty() -> Self { Self { live: Some(OrdMap::new()), minima: OrdMap::new() } }

    fn minimum(live: &OrdMap<i64, i128>) -> Option<i64> {
        live.get_min().map(|(deadline, _)| *deadline)
    }

    fn apply(mut self, at: Version, delta: BTreeMap<i64, i128>, floor: Version) -> Result<Self> {
        let live = self.live.as_mut().ok_or_else(invalid)?;
        let before = Self::minimum(live);
        Self::count_deadlines(live, delta)?;
        let after = Self::minimum(live);
        if admitted::minimum_moves(before, after) { self.minima.insert(at, after); }
        self.prune_minima(floor);
        Ok(self)
    }

    fn prune_minima(&mut self, floor: Version) {
        if self.minima.get_min().is_none_or(|(first, _)| *first >= floor) { return; }
        if let Some(baseline) = self.minima.range(..=floor).next_back().map(|(at, _)| *at) {
            while let Some(oldest) = self.minima.get_min().map(|(at, _)| *at).filter(|at| epochs_step::before_baseline(at.0, baseline.0)) {
                self.minima.remove(&oldest);
            }
        }
    }

    fn count_deadlines(live: &mut OrdMap<i64, i128>, delta: BTreeMap<i64, i128>) -> Result<()> {
        for (expiry, change) in delta {
            let count = add_count(live.get(&expiry).copied().unwrap_or_default(), change)?;
            if admitted::counter_stays(count) { live.insert(expiry, count); } else { live.remove(&expiry); }
        }
        Ok(())
    }

    fn earliest(&self, at: Version) -> Option<i64> {
        let (last, expiry) = self.minima.get_max()?;
        if *last <= at { return *expiry; }
        self.minima.range(..=at).next_back().and_then(|(_, expiry)| *expiry)
    }

    fn rewind(&self, cap: Version) -> Self {
        let minima = if self.minima.get_max().is_none_or(|(last, _)| *last <= cap) {
            self.minima.clone()
        } else {
            self.minima.range(..=cap).map(|(at, expiry)| (*at, *expiry)).collect()
        };
        Self { live: None, minima }
    }
}

#[derive(Clone, Copy)]
enum PartitionUpdate { Delta, Image, InheritedErasure }

/// What a selection has summed over the partitions it read so far.
struct Tally<'a> {
    statistics: TextStatistics,
    terms: &'a [[u8; 32]],
    /// Number of distinct labels publishing each term. Their identities are already in the witness.
    frequent: Vec<usize>,
    partitions: usize,
}

impl<'a> Tally<'a> {
    fn of_terms(terms: &'a [[u8; 32]]) -> Self {
        Self {
            statistics: TextStatistics { documents: 0, length: 0, frequencies: vec![0; terms.len()] },
            terms, frequent: vec![0; terms.len()], partitions: 0,
        }
    }

    /// Adds what `epochs` published by `at`, and names the samples. A partition that had published nothing adds nothing.
    fn count_partition(&mut self, epochs: &CorpusEpochs, at: Version, first_label_visit: bool) -> Option<PartitionAxes> {
        let ((documents, n), (length, l)) = epochs.denominators(at)?;
        self.partitions += 1;
        self.statistics.documents += n;
        self.statistics.length += l;
        let mut selected_terms = BTreeMap::new();
        for ((term, labels), frequency) in self.terms.iter().zip(&mut self.frequent).zip(&mut self.statistics.frequencies) {
            if let Some((_, version, df)) = epochs.published_frequency(term, at) {
                selected_terms.insert(*term, (version, df));
                if first_label_visit { *labels += 1; }
                *frequency += df;
            }
        }
        let values = axis_values(n, l, selected_terms.iter().map(|(term, (_, df))| (*term, *df)));
        let terms = selected_terms.into_iter().map(|(term, (version, _))| (term, version)).collect();
        Some(PartitionAxes { documents, length, terms, values })
    }

    fn published(self, epochs: EpochSelection) -> PublishedStatistics {
        let partitions = self.partitions;
        let rare = self.terms.iter().zip(self.frequent).map(|(term, count)| match epochs_step::rare_term_mode(count, partitions) {
            RareMode::Published => RareTerm::Published,
            RareMode::Exact => RareTerm::Exact,
            RareMode::Except => RareTerm::Except(epochs.versions.iter().filter_map(|(&label, axes)| {
                axes.as_ref()?.terms.contains_key(term).then_some(label)
            }).collect()),
        }).collect();
        PublishedStatistics { epochs, statistics: self.statistics, rare }
    }
}

impl PlaceEpochs {
    pub fn from_label_images(images: LabelEpochImages) -> Self {
        Self { images, expiry: OrdMap::new(), sources: None }
    }

    /// Constructs the checkpoint of a table without a visibility declaration.
    pub fn from_corpus(at: Version, corpus: CorpusDelta) -> Result<Self> {
        Self::from_corpora(at, None, BTreeMap::from([(None, corpus)]))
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
        let mut next = Self::empty(cut, visibility);
        next.update_partitions(cut, cut.at, corpora, PartitionUpdate::Delta)?;
        Ok(next)
    }

    fn empty(cut: SampleCut, visibility: Option<&str>) -> Self {
        Self::from_label_images(LabelEpochImages {
            visibility: visibility.map(str::to_owned), since: cut.at, through: cut.at, clock: cut.clock,
            partitions: OrdMap::new(),
        })
    }

    /// Seeds both the scoring image and the source histories from the same complete corpus.
    pub fn from_sources(cut: TimedCut, visibility: Option<&str>, sources: SourceDeltas) -> Result<Self> {
        let history = Sources::seeded(cut.basis.version(), sources)?;
        // A whole seed contains only nonempty, nonnegative images, so no sum cancels.
        let mut epochs = Self::from_partitions(cut, visibility, history.totals())?;
        epochs.sources = Some(history);
        Ok(epochs)
    }

    /// Folds the exact source changes together with their label-level statistics.
    pub fn apply_sources(&self, cut: TimedCut, changes: SourceDeltas, floor: Version) -> Result<Self> {
        let at = cut.basis.version();
        if !epochs_step::cut_strictly_advances(at.0, self.through().0) { return Err(invalid()); }
        let mut next = self.apply(at, cut.system_time.0, sources::by_label(&changes), floor)?;
        if let Some(history) = &mut next.sources {
            history.apply(at, &changes)?;
        }
        Ok(next)
    }

    pub fn has_live_source_history(&self) -> bool {
        self.sources.is_some() && self.images.clock.is_some()
    }

    pub fn source_versions(&self, iid: [u8; 16]) -> impl Iterator<Item = rtdb_index::projection::VersionId> + '_ {
        self.sources.iter().flat_map(move |sources| sources.versions_of(iid))
    }

    /// How many rows this place counts now, and how many terms these rows have together. The sums say it, so no row is visited.
    pub fn counted(&self) -> Counted {
        self.images.partitions.values().filter_map(|partition| partition.live.as_ref()).fold(Counted::default(), |sum, live| {
            let terms = live.value.multiplicities.iter()
                .fold(0_i128, |terms, (&rows, &with)| terms.saturating_add(rows.saturating_mul(with as i128)));
            Counted { rows: sum.rows.saturating_add(live.value.documents), terms: sum.terms.saturating_add(terms) }
        })
    }

    pub fn source_iids(&self) -> impl Iterator<Item = [u8; 16]> + '_ {
        self.sources.iter().flat_map(|sources| sources.iids())
    }

    /// Calculates the signed change from held source images to the new images of the written rows.
    pub fn replace_written_sources(
        &self, rows: &BTreeSet<rtdb_storage_encoding::id::Iid>, observed: SourceDeltas,
    ) -> Result<SourceDeltas> {
        self.sources.as_ref().ok_or_else(invalid)?.replace_rows(rows, observed)
    }

    /// The rows whose held counts passed a valid-time boundary by `time`. Time changes the counts of no other row.
    pub fn due_rows(&self, time: i64) -> BTreeSet<[u8; 16]> {
        self.sources.as_ref().map_or_else(BTreeSet::new, |sources| sources.due_rows(time))
    }

    /// Resolves the erased source versions to numeric changes in the original sample intervals.
    pub fn source_erasure(&self, cut: TimedCut, edit: &SourceErase) -> Result<Option<BTreeMap<TextLabel, ErasePartition>>> {
        if !epochs_step::cut_strictly_advances(cut.basis.version().0, self.through().0) { return Err(invalid()); }
        self.sources.as_ref().map(|sources| sources.erase(cut.basis.version(), edit).map(|(_, corrections)| corrections)).transpose()
    }

    /// Folds the recorded numeric evidence and retires the corresponding source histories atomically.
    pub fn apply_source_erasure(
        &self, cut: TimedCut, edit: &SourceErase, corrections: BTreeMap<TextLabel, ErasePartition>, floor: Version,
    ) -> Result<Self> {
        let labels = corrections.keys().map(|&label| (label, false)).collect();
        let sources = self.check_source_erasure(cut.basis.version(), edit, &corrections)?;
        let mut next = self.fold_erasure(cut, corrections, floor)?;
        next.sources = Some(sources);
        next.drop_emptied_labels(labels);
        Ok(next)
    }

    /// Whether every row version that this place ever counted is erased. Then only the place's name is left. Counts that do not
    /// name their rows cannot tell.
    pub fn is_emptied(&self) -> bool { self.sources.as_ref().is_some_and(Sources::is_empty) }

    /// Whether this place counts no document now and no row begins to count at a later valid time.
    ///
    /// Row versions that were retracted may still be recorded. An erase cannot name one that the files dropped before it, so
    /// the record of such a version is no reason to keep the place's name. A shared place's history does not say what the
    /// place counts.
    pub fn counts_nothing(&self) -> bool {
        epochs_step::empty_place(
            self.has_live_source_history(),
            self.images.partitions.values().all(|epochs| epochs.live.as_ref().is_some_and(|live| live.value.documents == 0)),
            self.expiry.values().all(|timeline| timeline.live.as_ref().is_some_and(|live| live.is_empty())),
        )
    }

    /// [`Self::counts_nothing`] as the recorded row versions say it. A restore rewinds them exactly, and it leaves no live
    /// counts and no time from which the place could rest.
    pub fn sources_count_nothing(&self) -> bool { self.sources.as_ref().is_some_and(Sources::count_nothing) }

    /// The time from which this place has counted nothing ([`Self::counts_nothing`]).
    pub fn resting_since(&self) -> Option<Timestamp> { self.images.clock.filter(|_| self.counts_nothing()) }

    /// Drops those of `labels` under which no row version is left. A label can name a person as a place can.
    ///
    /// The erase took every contribution out of the samples of such a label, so it counted zero at each cut and a reader finds
    /// the same numbers without it. What a reader saw of it before the erase is stale ([`Self::first_change`]).
    fn drop_emptied_labels(&mut self, mut labels: BTreeMap<TextLabel, bool>) {
        let Some(sources) = &self.sources else { return };
        sources.mark_held_labels(&mut labels);
        for (label, held) in labels {
            let counts = self.images.partitions.get(&label).and_then(|epochs| epochs.live.as_ref())
                .is_some_and(|live| live.value.documents > 0);
            if !epochs_step::should_drop_emptied_label(counts, held) { continue; }
            self.images.partitions.remove(&label);
            self.expiry.remove(&label);
        }
    }

    /// An inherited ledger advance has an ordered decision version and leaves the transaction cut fixed.
    /// Its numeric evidence retires sources sampled through that cut, including a sample at the current head.
    pub fn apply_inherited_source_erasure(
        &self, head: TimedCut, decision: Version, edit: &SourceErase,
        corrections: BTreeMap<TextLabel, ErasePartition>, floor: Version,
    ) -> Result<Self> {
        let at = head.basis.version();
        if !epochs_step::inherit_at(
            decision.0, at.0, self.through().0,
            admitted::runs_ahead(self.images.clock.map(|clock| clock.0), Some(head.system_time.0)),
            !edit.changes.is_empty(),
        ) {
            return Err(invalid());
        }
        let labels = corrections.keys().map(|&label| (label, false)).collect();
        let sources = self.check_source_erasure(decision, edit, &corrections)?;
        let (mut next, live) = self.correct_erasure_samples(decision, corrections)?;
        next.update_partitions(head.into(), floor, live, PartitionUpdate::InheritedErasure)?;
        next.sources = Some(sources);
        next.drop_emptied_labels(labels);
        Ok(next)
    }

    fn check_source_erasure(
        &self, decision: Version, edit: &SourceErase, corrections: &BTreeMap<TextLabel, ErasePartition>,
    ) -> Result<Sources> {
        let sources = self.sources.as_ref().ok_or_else(invalid)?;
        let (sources, expected) = sources.erase(decision, edit)?;
        if &expected != corrections { return Err(invalid()); }
        Ok(sources)
    }

    pub fn matches_visibility(&self, visibility: Option<&str>) -> bool { self.images.visibility.as_deref() == visibility }

    pub fn through(&self) -> Version { self.images.through }

    /// The partitions that a read admits at `at`: those it names, or every published one.
    fn admitted_labels(
        &self, at: Version, labels: Option<impl IntoIterator<Item = TextLabel>>, limit: usize,
    ) -> std::result::Result<Vec<TextLabel>, PartitionLimit> {
        let selected = match labels {
            Some(labels) => labels.into_iter().take(limit + 1).collect::<Vec<_>>(),
            None => self.images.partitions.iter().filter(|(_, epochs)| epochs.published_by(at))
                .take(limit + 1).map(|(label, _)| *label).collect(),
        };
        if admitted::exceeds_budget(selected.len(), limit) { return Err(PartitionLimit); }
        Ok(selected)
    }

    pub fn select(
        &self, at: Version, now: i64, labels: Option<impl IntoIterator<Item = TextLabel>>, terms: &[[u8; 32]], limit: usize,
    ) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit> {
        if admitted::precedes_history(at.0, self.images.since.0) { return Ok(None); }
        let all = labels.is_none();
        let selected = self.admitted_labels(at, labels, limit)?;
        if selected.iter().any(|label| {
            epochs_step::expired_at(self.expiry.get(label).and_then(|timeline| timeline.earliest(at)), now)
        }) {
            return Ok(None);
        }
        Ok(Some(self.tally_selected(selected, terms, at, all)))
    }

    fn tally_selected(&self, selected: Vec<TextLabel>, terms: &[[u8; 32]], at: Version, all: bool) -> PublishedStatistics {
        let mut tally = Tally::of_terms(terms);
        let mut versions = BTreeMap::new();
        for label in selected {
            let published = self.images.partitions.get(&label).and_then(|epochs| {
                tally.count_partition(epochs, at, all || !versions.contains_key(&label))
            });
            versions.insert(label, published);
        }
        tally.published(EpochSelection { all, versions })
    }

    pub fn first_change(&self, selected: &EpochSelection, since: Version, stale: Version) -> Option<Version> {
        if admitted::precedes_history(since.0, self.images.since.0) { return Some(stale); }
        // A vacant label is explicit in a restricted read and implicit in an all-label read.
        let named = selected.versions.iter()
            .filter_map(|(label, at)| self.first_label_change(label, at.as_ref(), since, stale));
        if !selected.all { return named.min(); }
        let unnamed = self.images.partitions.iter().filter_map(|(label, epochs)| {
            if !epochs_step::implicit_label(selected.all, selected.versions.contains_key(label)) { return None; }
            epochs.first_publication(since, stale)
        });
        named.chain(unnamed).min()
    }

    /// The first change to what a read took from the partition under `label`. `axes` is absent where it found nothing there.
    fn first_label_change(&self, label: &TextLabel, axes: Option<&PartitionAxes>, since: Version, stale: Version) -> Option<Version> {
        match (self.images.partitions.get(label), axes) {
            (Some(epochs), Some(axes)) => epochs.first_axis_change(axes, since, stale),
            (Some(epochs), None) => epochs.first_publication(since, stale),
            (None, Some(_)) => Some(stale),
            (None, None) => None,
        }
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
        self.update_partitions(cut.into(), floor, partitions, PartitionUpdate::Image)
    }

    /// Folds the owner's signed entries at its commit cut.
    pub fn apply(&self, at: Version, clock: i64, changes: BTreeMap<TextLabel, PartitionDelta>, floor: Version) -> Result<Self> {
        let cut = SampleCut { at, clock: Some(Timestamp(clock)) };
        let mut next = self.clone();
        next.update_partitions(cut, floor, changes, PartitionUpdate::Delta)?;
        Ok(next)
    }

    /// Makes the exact image of a partition the signed change from its live counts. Every other update states its change.
    fn subtract_live(
        &self, label: &TextLabel, previous: Option<&CorpusEpochs>, update: PartitionUpdate, delta: &mut PartitionDelta,
    ) -> Result<()> {
        if matches!(update, PartitionUpdate::Image) {
            let live = previous.map(|previous| previous.live.as_ref().map(|sample| &sample.value).ok_or_else(invalid)).transpose()?;
            let expiry = self.expiry.get(label).and_then(|history| history.live.as_ref());
            Self::subtract_counts(delta, live, expiry);
        }
        Ok(())
    }

    fn subtract_counts(delta: &mut PartitionDelta, live: Option<&LiveCorpus>, expiry: Option<&OrdMap<i64, i128>>) {
        delta.subtract(CounterEdits {
            documents: live.map_or(0, |live| live.documents),
            length: live.map_or(0, |live| live.length),
            frequencies: live.into_iter().flat_map(|live| live.terms.iter()).map(|(term, &count)| (term.clone(), count)),
            expiries: expiry.into_iter().flat_map(|live| live.iter()).map(|(&at, &count)| (at, count)),
        });
    }

    fn update_epoch(
        update: PartitionUpdate, previous: Option<&CorpusEpochs>, cut: SampleCut, corpus: CorpusDelta, floor: Version,
    ) -> Result<CorpusEpochs> {
        match (update, previous) {
            (PartitionUpdate::Delta | PartitionUpdate::Image, Some(previous)) => previous.apply(cut, corpus, floor),
            (PartitionUpdate::Delta | PartitionUpdate::Image, None) => CorpusEpochs::from_corpus(cut, corpus),
            (PartitionUpdate::InheritedErasure, Some(previous)) => previous.fold_live_delta(cut, corpus, floor),
            (PartitionUpdate::InheritedErasure, None) => Err(invalid()),
        }
    }

    fn update_partitions(
        &mut self, cut: SampleCut, floor: Version, changes: BTreeMap<TextLabel, PartitionDelta>, update: PartitionUpdate,
    ) -> Result<()> {
        for (label, mut delta) in changes {
            let previous = self.images.partitions.get(&label);
            self.subtract_live(&label, previous.map(Arc::as_ref), update, &mut delta)?;
            let epoch = Self::update_epoch(update, previous.map(Arc::as_ref), cut, delta.corpus, floor)?;
            self.images.partitions.insert(label, Arc::new(epoch));
            self.apply_expiries(label, cut.at, delta.expiries, floor)?;
        }
        self.images.through = cut.at;
        self.images.clock = cut.clock;
        Ok(())
    }

    /// Applies pre-resolved numeric erase evidence from this owner.
    /// The live transition is signed once and includes any ordinary writes to these partitions in the same commit.
    pub fn apply_erasure(
        &self, cut: TimedCut, corrections: BTreeMap<TextLabel, ErasePartition>, floor: Version,
    ) -> Result<Self> {
        if !epochs_step::erasure_without_sources_allowed(self.sources.is_some()) { return Err(invalid()); }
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
                Self::correct_partition(epochs, decision, &mut correction)?;
            }
            live.insert(label, correction.live);
        }
        Ok((next, live))
    }

    fn correct_partition(epochs: &mut CorpusEpochs, decision: Version, correction: &mut ErasePartition) -> Result<()> {
        for &subtraction in &correction.published {
            if !epochs_step::in_correction_pass(subtraction.count, false) { return Err(invalid()); }
            epochs.correct_sample(decision, subtraction)?;
            if let StatisticsAxis::Frequency(term) = subtraction.axis
                && !correction.live.corpus.frequencies.contains_key(term.as_slice())
            {
                correction.live.corpus.frequencies.insert(term.to_vec(), 0);
            }
        }
        Ok(())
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
            let (first, second) = epochs_step::correction_order();
            Self::correct_pass(epochs, decision, subtractions, first)?;
            Self::correct_pass(epochs, decision, subtractions, second)?;
        }
        Ok(next)
    }

    fn correct_pass(epochs: &mut CorpusEpochs, decision: Version, steps: &[SampleSubtraction], give_back: bool) -> Result<()> {
        for step in steps.iter().filter(|step| epochs_step::in_correction_pass(step.count, give_back)) {
            epochs.correct_sample(decision, *step)?;
        }
        Ok(())
    }

    fn apply_expiries(&mut self, label: TextLabel, at: Version, delta: BTreeMap<i64, i128>, floor: Version) -> Result<()> {
        if delta.is_empty() { return Ok(()); }
        let timeline = self.expiry.get(&label).map_or_else(ExpiryTimeline::empty, |timeline| timeline.as_ref().clone());
        self.expiry.insert(label, Arc::new(timeline.apply(at, delta, floor)?));
        Ok(())
    }

    pub fn at_restore_cap(&self, cap: Version) -> Option<Self> {
        match epochs_step::restore_cap_action(self.images.since.0, self.through().0, cap.0) {
            RestoreCapAction::BeforeSince => return None,
            RestoreCapAction::AlreadyWithinCap => return Some(self.clone()),
            RestoreCapAction::Rewind => {}
        }
        Some(self.rewind_place(cap))
    }

    fn rewind_place(&self, cap: Version) -> Self {
        let sources = self.sources.as_ref().map(|sources| sources.rewind(cap));
        let partitions = self.rewind_partitions(cap, sources.as_ref());
        let expiry = self.expiry.iter().filter(|(label, _)| partitions.contains_key(*label))
            .map(|(label, timeline)| (*label, Arc::new(timeline.rewind(cap)))).collect();
        let images = LabelEpochImages {
            visibility: self.images.visibility.clone(), since: self.images.since, through: cap, clock: None, partitions,
        };
        Self { images, expiry, sources }
    }

    fn rewind_partitions(&self, cap: Version, sources: Option<&Sources>) -> OrdMap<TextLabel, Arc<CorpusEpochs>> {
        // An erase above the cap took what a label counted below it. Only a later row brought the label back.
        let held = sources.map(|sources| {
            let mut labels = self.images.partitions.keys().map(|&label| (label, false)).collect();
            sources.mark_held_labels(&mut labels);
            labels
        });
        let mut partitions = self.images.partitions.clone();
        for (label, epochs) in &self.images.partitions {
            if held.as_ref().is_some_and(|labels| labels.get(label) != Some(&true)) {
                partitions.remove(label);
            } else if epochs.through() > cap {
                match epochs.rewind(cap) {
                    Some(epoch) => { partitions.insert(*label, Arc::new(epoch)); }
                    None => { partitions.remove(label); }
                }
            }
        }
        partitions
    }

    pub fn with_restored_successor(&self, mut successor: Self) -> Self {
        successor.images.since = self.images.since;
        let cut = SampleCut { at: successor.through(), clock: successor.images.clock };
        successor.sources = self.sources.as_ref().zip(successor.sources.as_ref())
            .map(|(previous, seeded)| previous.restored(cut.at, seeded));
        self.restore_partitions(&mut successor, cut);
        self.restore_expiry(&mut successor);
        successor
    }

    fn restore_partitions(&self, successor: &mut Self, cut: SampleCut) {
        for (label, previous) in &self.images.partitions {
            // A partition that is empty after restore still publishes its zero at the successor.
            let epoch = successor.images.partitions.entry(*label).or_insert_with(|| Arc::new(CorpusEpochs::empty(cut)));
            previous.restore_into(Arc::make_mut(epoch));
        }
    }

    fn restore_expiry(&self, successor: &mut Self) {
        let at = successor.through();
        for (label, previous) in &self.expiry {
            let timeline = successor.expiry.entry(*label).or_insert_with(|| Arc::new(ExpiryTimeline::empty()));
            let timeline = Arc::make_mut(timeline);
            let earliest = timeline.earliest(at);
            timeline.minima.clone_from(&previous.minima);
            timeline.minima.insert(at, earliest);
        }
    }

    pub fn validate(&self, through: Version) -> Result<()> {
        let bounds = self.bounds_agree(through);
        if !epochs_step::place_consistent(bounds, self.sources_agree(), self.clocks_agree())
            || !self.expiry.iter().all(|(label, timeline)| self.timeline_agrees(label, timeline))
        {
            return Err(invalid());
        }
        self.images.partitions.values().try_for_each(|epochs| epochs.validate(self.through()))
    }

    fn bounds_agree(&self, through: Version) -> bool {
        epochs_step::place_bounds_valid(
            self.images.since.0,
            self.through().0,
            through.0,
            self.images.visibility.is_some(),
            self.images.partitions.keys().any(Option::is_some),
        )
    }

    fn sources_agree(&self) -> bool {
        self.sources.as_ref().is_none_or(|sources| sources.valid(self.images.since, self.through(), self.images.visibility.is_some()))
    }

    /// No partition was counted after the place was.
    fn clocks_agree(&self) -> bool {
        let place = self.images.clock.map(|clock| clock.0);
        self.images.partitions.values().all(|corpus| {
            !admitted::runs_ahead(corpus.live.as_ref().and_then(|sample| sample.clock).map(|clock| clock.0), place)
        })
    }

    /// A timeline belongs to a partition, and its newest minimum is that of its live histogram.
    fn timeline_agrees(&self, label: &TextLabel, timeline: &ExpiryTimeline) -> bool {
        let (since, through) = (self.images.since, self.through());
        self.images.partitions.contains_key(label)
            && !timeline.minima.keys().any(|at| admitted::outside_window(at.0, since.0, through.0))
            && Self::histogram_agrees(timeline, through)
    }

    fn histogram_agrees(timeline: &ExpiryTimeline, through: Version) -> bool {
        timeline.live.as_ref().is_none_or(|live| {
            epochs_step::timeline_consistent(
                live.values().all(|count| *count > 0),
                ExpiryTimeline::minimum(live) == timeline.earliest(through),
            )
        })
    }
}

/// A history of one integer axis. A term's None entry ends the previous
/// published interval when that term becomes rare.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename = "AxisLayout")]
#[serde(bound(serialize = "T: AxisValue + Serialize", deserialize = "T: AxisValue + Deserialize<'de>"))]
struct AxisHistory<T: AxisValue> {
    values: Samples<T>,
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

    #[allow(clippy::expect_used, reason = "A history starts with a sample and pruning keeps one; `validate` refuses a decoded history without any.")]
    fn latest(&self) -> T {
        self.at(Version(u64::MAX)).expect("an axis has a publication").1
    }

    fn publish(&mut self, cut: SampleCut, value: T) {
        self.values.insert(cut.at, Sampled { clock: cut.clock, value });
    }

    fn prune(&mut self, floor: Version) {
        if let Some(first) = self.values.first()
            && floor > first
            && let Some((baseline, _)) = self.at(floor)
            && baseline > first
        {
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

    fn valid_samples(&self, latest: Option<Timestamp>, check: impl Fn(Version, T) -> bool) -> bool {
        let mut previous: Option<Timestamp> = None;
        let mut valid = self.values.first().is_some();
        self.values.visit(|at, sample| {
            if !valid { return; }
            if let Some(clock) = sample.clock {
                valid = epochs_step::clock_in_order(previous.map(|t| t.0), clock.0, latest.map(|t| t.0));
                previous = Some(clock);
            }
            valid = valid && check(at, sample.value);
        });
        valid
    }
}

fn advance_count(axis: &mut AxisHistory<i128>, cut: SampleCut, live: i128) {
    let published = axis.latest();
    if (published == 0) != (live == 0) || !within_statistics_band(published, live) {
        axis.publish(cut, live);
    }
}

fn advance_frequency(axis: &mut AxisHistory<Option<i128>>, cut: SampleCut, live: i128) {
    match (axis.latest(), live >= FREQUENT_TERM_THRESHOLD) {
        (Some(_), false) => axis.publish(cut, None),
        (Some(published), true) if !within_statistics_band(published, live) => axis.publish(cut, Some(live)),
        (None, true) => axis.publish(cut, Some(live)),
        _ => {}
    }
}

/// A persistent map copies several keys on every changed path.
/// Keep lineage digests inline and share other widths admitted by the corpus API.
/// Both ordering and the checkpoint use the original byte sequence.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Vec<u8>")]
enum EpochTerm {
    Inline([u8; 32]),
    Shared(Arc<[u8]>),
}

impl From<Vec<u8>> for EpochTerm {
    fn from(bytes: Vec<u8>) -> Self {
        match bytes.try_into() {
            Ok(digest) => Self::Inline(digest),
            Err(bytes) => Self::Shared(Arc::from(bytes)),
        }
    }
}

impl AsRef<[u8]> for EpochTerm {
    fn as_ref(&self) -> &[u8] {
        match self { Self::Inline(term) => term, Self::Shared(term) => term }
    }
}

impl std::borrow::Borrow<[u8]> for EpochTerm {
    fn borrow(&self) -> &[u8] { self.as_ref() }
}

impl From<EpochTerm> for Vec<u8> {
    fn from(term: EpochTerm) -> Self { term.as_ref().to_vec() }
}

impl PartialEq for EpochTerm {
    fn eq(&self, other: &Self) -> bool { self.as_ref() == other.as_ref() }
}

impl Eq for EpochTerm {}

impl PartialOrd for EpochTerm {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

impl Ord for EpochTerm {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.as_ref().cmp(other.as_ref()) }
}

impl Serialize for EpochTerm {
    fn serialize<S: serde::Serializer>(&self, output: S) -> std::result::Result<S::Ok, S::Error> {
        self.as_ref().serialize(output)
    }
}

/// One label's independent signed publications and pending live drift.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CorpusEpochs {
    through: Version,
    live: Option<Sampled<LiveCorpus>>,
    documents: AxisHistory<i128>,
    length: AxisHistory<i128>,
    terms: OrdMap<EpochTerm, AxisHistory<Option<i128>>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LiveCorpus {
    documents: i128,
    length: i128,
    terms: OrdMap<EpochTerm, i128>,
    multiplicities: OrdMap<i128, usize>,
}

impl LiveCorpus {
    fn new(documents: i128, length: i128, terms: BTreeMap<Vec<u8>, i128>) -> Self {
        let mut multiplicities = OrdMap::new();
        for &frequency in terms.values() {
            let count = multiplicities.get(&frequency).copied().unwrap_or_default();
            multiplicities.insert(frequency, count + 1);
        }
        let terms = terms.into_iter().map(|(term, count)| (EpochTerm::from(term), count)).collect();
        Self { documents, length, terms, multiplicities }
    }

    fn set_frequency(&mut self, term: EpochTerm, previous: i128, next: i128) -> Result<()> {
        self.release_frequency(previous)?;
        if next == 0 { self.terms.remove(&term); }
        else {
            let count = self.multiplicities.get(&next).copied().unwrap_or_default();
            self.multiplicities.insert(next, count + 1);
            self.terms.insert(term, next);
        }
        Ok(())
    }

    fn release_frequency(&mut self, previous: i128) -> Result<()> {
        if admitted::counter_stays(previous) {
            let count = self.multiplicities.get(&previous).copied().ok_or_else(invalid)?;
            if count == 1 { self.multiplicities.remove(&previous); }
            else { self.multiplicities.insert(previous, count - 1); }
        }
        Ok(())
    }

    fn frequency(&self, term: &EpochTerm) -> i128 { self.terms.get(term).copied().unwrap_or_default() }

    /// Whether some term stands in more documents than there are.
    fn holds_impossible_frequency(&self) -> bool {
        self.multiplicities.get_max().is_some_and(|(df, _)| *df > self.documents)
    }

    /// How many terms have each frequency, or `None` where a frequency is not possible in this corpus.
    fn count_multiplicities(&self) -> Option<OrdMap<i128, usize>> {
        let mut multiplicities = OrdMap::new();
        for (_, &df) in self.terms.iter() {
            if !admitted::frequency_in_corpus(df, self.documents) { return None; }
            let count = multiplicities.get(&df).copied().unwrap_or_default();
            multiplicities.insert(df, count + 1);
        }
        Some(multiplicities)
    }
}

impl CorpusEpochs {
    fn correct_sample(&mut self, decision: Version, step: SampleSubtraction) -> Result<()> {
        if !epochs_step::correction_window(step.from.0, step.through.0, decision.0) { return Err(invalid()); }
        self.subtract_axis(step)
    }

    fn subtract_axis(&mut self, step: SampleSubtraction) -> Result<()> {
        let range = step.from..=step.through;
        match step.axis {
            StatisticsAxis::Documents => self.documents.values.subtract(range, step.count),
            StatisticsAxis::Length => self.length.values.subtract(range, step.count),
            StatisticsAxis::Frequency(term) => {
                // A mutable miss in the persistent tree copies the search path.
                if !self.terms.contains_key(term.as_slice()) { return Ok(()); }
                if let Some(axis) = self.terms.get_mut(term.as_slice()) {
                    axis.values.subtract(range, step.count)?;
                }
                Ok(())
            }
        }
    }

    fn empty(cut: SampleCut) -> Self { Self::seeded(cut, CorpusDelta::default()) }

    #[allow(clippy::expect_used, reason = "A history starts with a sample and pruning keeps one; `validate` refuses a decoded history without any.")]
    fn first(&self) -> Version { self.documents.values.first().expect("a corpus has document statistics") }

    /// Seeds a new projection or place from its complete admitted corpus.
    pub fn from_corpus(cut: impl Into<SampleCut>, corpus: CorpusDelta) -> Result<Self> {
        let cut = cut.into();
        let result = Self::seeded(cut, corpus);
        result.validate(cut.at)?;
        Ok(result)
    }

    fn seeded(cut: SampleCut, corpus: CorpusDelta) -> Self {
        let live = LiveCorpus::new(corpus.documents, corpus.length, corpus.frequencies);
        let terms = live.terms.iter().filter(|(_, freq)| **freq >= FREQUENT_TERM_THRESHOLD)
            .map(|(term, &freq)| (term.clone(), AxisHistory::new(cut, Some(freq)))).collect();
        Self {
            through: cut.at,
            live: Some(Sampled { clock: cut.clock, value: live }),
            documents: AxisHistory::new(cut, corpus.documents),
            length: AxisHistory::new(cut, corpus.length),
            terms,
        }
    }

    pub fn apply(&self, cut: impl Into<SampleCut>, delta: CorpusDelta, floor: Version) -> Result<Self> {
        let cut = cut.into();
        if !epochs_step::cut_strictly_advances(cut.at.0, self.through.0) { return Err(invalid()); }
        self.fold_live_delta(cut, delta, floor)
    }

    fn fold_live_delta(&self, cut: SampleCut, delta: CorpusDelta, floor: Version) -> Result<Self> {
        let mut next = self.clone();
        next.through = cut.at;
        let live = next.live.as_mut().ok_or_else(invalid)?;
        if admitted::runs_ahead(live.clock.map(|clock| clock.0), cut.clock.map(|clock| clock.0)) { return Err(invalid()); }
        live.clock = cut.clock;
        let counts = &mut live.value;
        counts.documents = add_count(counts.documents, delta.documents)?;
        counts.length = add_count(counts.length, delta.length)?;
        if !epochs_step::live_corpus_consistent(counts.documents, counts.length) { return Err(invalid()); }
        advance_count(&mut next.documents, cut, counts.documents);
        advance_count(&mut next.length, cut, counts.length);
        next.documents.prune(floor);
        next.length.prune(floor);
        Self::fold_frequencies(&mut next.terms, counts, delta.frequencies, cut, floor)?;
        Ok(next)
    }

    fn fold_frequencies(
        axes: &mut OrdMap<EpochTerm, AxisHistory<Option<i128>>>, counts: &mut LiveCorpus,
        changes: BTreeMap<Vec<u8>, i128>, cut: SampleCut, floor: Version,
    ) -> Result<()> {
        let changes = changes.into_iter().map(|(key, change)| (EpochTerm::from(key), change));
        for (term, change) in changes {
            let previous = counts.frequency(&term);
            let live = add_count(previous, change)?;
            if admitted::counter_stays(change) { counts.set_frequency(term.clone(), previous, live)?; }
            Self::advance_term(axes, term, cut, live, floor);
        }
        if counts.holds_impossible_frequency() { return Err(invalid()); }
        Ok(())
    }

    /// Publishes a changed frequency where its drift or the threshold asks for it, and drops an axis that says nothing more.
    fn advance_term(
        axes: &mut OrdMap<EpochTerm, AxisHistory<Option<i128>>>, term: EpochTerm, cut: SampleCut, live: i128, floor: Version,
    ) {
        // Rare terms with no prior publication cannot update or retire an axis.
        if live < FREQUENT_TERM_THRESHOLD && !axes.contains_key(&term) { return; }
        if let Some(axis) = axes.get_mut(&term) {
            advance_frequency(axis, cut, live);
            axis.prune(floor);
            let retired = epochs_step::retire_axis(
                axis.latest().is_none(),
                axis.values.first() == axis.values.last(),
                axis.values.last().map(|version| version.0), floor.0,
            );
            if retired { axes.remove(&term); }
        } else if live >= FREQUENT_TERM_THRESHOLD {
            axes.insert(term, AxisHistory::new(cut, Some(live)));
        }
    }

    fn statistics(&self, at: Version, terms: &[[u8; 32]]) -> Option<(Version, TextStatistics)> {
        let (version, documents) = self.documents.at(at)?;
        let (_, length) = self.length.at(at)?;
        let frequencies = terms.iter().map(|term| self.terms.get(term.as_slice()).and_then(|axis| axis.at(at))
            .and_then(|(_, count)| count).unwrap_or_default()).collect();
        Some((version, TextStatistics { documents, length, frequencies }))
    }

    /// The samples of both scoring denominators that stood at `at`.
    fn denominators(&self, at: Version) -> Option<((Version, i128), (Version, i128))> {
        Some((self.documents.at(at)?, self.length.at(at)?))
    }

    /// The axis of `term` and the frequency that it published by `at`, unless the term was rare then.
    fn published_frequency(&self, term: &[u8], at: Version) -> Option<(&AxisHistory<Option<i128>>, Version, i128)> {
        let axis = self.terms.get(term)?;
        let (version, df) = axis.at(at)?;
        Some((axis, version, df?))
    }

    /// The first publication after `since`, or `stale` where one came before.
    fn first_publication(&self, since: Version, stale: Version) -> Option<Version> {
        if self.published_by(since) { Some(stale) } else { self.first_after(since) }
    }

    fn published_by(&self, at: Version) -> bool {
        self.documents.values.first().is_some_and(|first| first <= at)
    }

    pub fn through(&self) -> Version { self.through }

    /// Retain the published intervals that survive the cap. The owner
    /// reconstructs live drift from the surviving rows before its successor.
    fn rewind(&self, cap: Version) -> Option<Self> {
        let documents = self.documents.rewind(cap)?;
        let length = self.length.rewind(cap)?;
        let mut terms = self.terms.clone();
        for (term, axis) in &self.terms {
            if axis.values.last().is_some_and(|last| last <= cap) { continue; }
            match axis.rewind(cap) {
                Some(clipped) => { terms.insert(term.clone(), clipped); }
                None => { terms.remove(term); }
            }
        }
        Some(Self { through: cap, live: None, documents, length, terms })
    }

    fn restore_into(&self, successor: &mut Self) {
        let cut = SampleCut { at: successor.through, clock: successor.live.as_ref().and_then(|sample| sample.clock) };
        successor.documents = self.documents.append(&successor.documents);
        successor.length = self.length.append(&successor.length);
        for (term, older) in &self.terms {
            if let Some(newer) = successor.terms.get_mut(term) {
                *newer = older.append(newer);
            } else {
                let mut history = older.clone();
                if history.latest().is_some() { history.publish(cut, None); }
                successor.terms.insert(term.clone(), history);
            }
        }
    }

    fn first_after(&self, at: Version) -> Option<Version> {
        self.documents.first_after(at).into_iter().chain(self.length.first_after(at)).min()
    }

    fn first_axis_change(&self, selected: &PartitionAxes, since: Version, stale: Version) -> Option<Version> {
        let Some(((documents, n), (length, l))) = self.denominators(since) else { return Some(stale); };
        if !epochs_step::selected_denominators(documents.0, length.0, selected.documents.0, selected.length.0) {
            return Some(stale);
        }
        self.first_term_change(selected, since, stale, n, l)
    }

    fn first_term_change(&self, selected: &PartitionAxes, since: Version, stale: Version, n: i128, l: i128) -> Option<Version> {
        let mut earliest = self.first_after(since);
        let mut values = Vec::with_capacity(selected.terms.len());
        for (term, at) in &selected.terms {
            let Some((axis, version, df)) = self.published_frequency(term, since) else { return Some(stale); };
            if version != *at { return Some(stale); }
            values.push((*term, df));
            earliest = earliest.into_iter().chain(axis.first_after(since)).min();
        }
        epochs_step::selection_change(axis_values(n, l, values) == selected.values, stale.0, earliest.map(|at| at.0)).map(Version)
    }

    /// Whether an axis holds a sample that its own history does not allow.
    fn histories_corrupt(&self) -> bool {
        let live_clock = self.live.as_ref().and_then(|sample| sample.clock);
        let count_history = |axis: &AxisHistory<i128>| {
            axis.valid_samples(live_clock, |at, count| admitted::count_sample_holds(at.0, self.through.0, count))
        };
        let term_history = |axis: &AxisHistory<Option<i128>>| {
            axis.valid_samples(live_clock, |at, count| {
                admitted::frequency_sample_holds(at.0, self.through.0, count, FREQUENT_TERM_THRESHOLD)
            })
        };
        !epochs_step::histories_valid(count_history(&self.documents), count_history(&self.length), self.terms.values().all(term_history))
    }

    /// Whether the live frequency of `term` is one that needs no publication beyond those of its axis.
    fn frequency_published(&self, live: &LiveCorpus, term: &EpochTerm) -> bool {
        let df = live.frequency(term);
        match self.terms.get(term).and_then(|axis| axis.latest()) {
            Some(published) => df >= FREQUENT_TERM_THRESHOLD && within_statistics_band(published, df),
            None => df < FREQUENT_TERM_THRESHOLD,
        }
    }

    /// Whether the live counts contradict one another or what was published of them.
    fn live_corrupt(&self, live: &LiveCorpus) -> bool {
        live.count_multiplicities().is_none_or(|multiplicities| multiplicities != live.multiplicities)
            || !self.totals_agree(live)
            || !self.terms.keys().chain(live.terms.keys()).all(|term| self.frequency_published(live, term))
    }

    fn totals_agree(&self, live: &LiveCorpus) -> bool {
        let admitted = |published, live| within_statistics_band(published, live) && admitted::zero_boundary_holds(published, live);
        epochs_step::live_totals_valid(
            admitted(self.documents.latest(), live.documents),
            admitted(self.length.latest(), live.length),
            epochs_step::live_corpus_consistent(live.documents, live.length),
        )
    }

    pub fn validate(&self, through: Version) -> Result<()> {
        if self.through > through || self.histories_corrupt()
            || self.live.as_ref().is_some_and(|sample| self.live_corrupt(&sample.value))
        {
            return Err(invalid());
        }
        Ok(())
    }
}

fn add_count(count: i128, delta: i128) -> Result<i128> {
    epochs_step::checked_nonneg_sum(count, delta).ok_or_else(invalid)
}

fn invalid() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid cut-bound text statistics")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::Cut;

    #[derive(Serialize, Deserialize)]
    struct AxisLayout<T: Clone> {
        values: OrdMap<Version, Sampled<T>>,
    }

    fn cut(at: u64, clock: i64) -> TimedCut {
        TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) }
    }

    fn delta(corpus: CorpusDelta) -> PartitionDelta {
        PartitionDelta { corpus, ..PartitionDelta::default() }
    }

    #[test]
    fn counter_edits_own_a_term_only_when_it_enters_the_map() -> Result<()> {
        use std::cell::Cell;

        struct Term<'a>(&'a [u8], &'a Cell<usize>);
        impl AsRef<[u8]> for Term<'_> {
            fn as_ref(&self) -> &[u8] { self.0 }
        }
        impl<'a> From<Term<'a>> for Vec<u8> {
            fn from(term: Term<'a>) -> Self {
                term.1.set(term.1.get() + 1);
                term.0.to_vec()
            }
        }

        let copies = Cell::new(0);
        let edit = |change| CounterEdits {
            documents: 0, length: 0, frequencies: [(Term(b"term", &copies), change)], expiries: [(3, change)],
        };
        let add = |before: i128, change| before.checked_add(change).ok_or_else(invalid);
        let mut delta = PartitionDelta::default();
        delta.counters().edit(edit(0), ZeroCounts::Remove, add)?;
        assert_eq!(copies.get(), 0);
        for change in [4, 1, -3, -2] {
            delta.counters().edit(edit(change), ZeroCounts::Keep, add)?;
        }
        assert_eq!(copies.get(), 1);
        assert_eq!(delta.corpus.frequencies[b"term".as_slice()], 0);
        assert_eq!(delta.expiries[&3], 0);
        delta.counters().edit(edit(0), ZeroCounts::Remove, add)?;
        assert_eq!(delta, PartitionDelta::default());
        assert_eq!(copies.get(), 1);
        delta.counters().edit(edit(i128::MAX), ZeroCounts::Remove, add)?;
        assert!(delta.counters().edit(edit(1), ZeroCounts::Remove, add).is_err());
        assert_eq!(delta.corpus.frequencies[b"term".as_slice()], i128::MAX);
        assert_eq!(delta.expiries[&3], i128::MAX);
        assert_eq!(copies.get(), 2);
        Ok(())
    }

    #[test]
    fn whole_corpus_admission_spends_one_budget_and_discards_partial_epochs() {
        let places = [b"a".as_slice(), b"b".as_slice()];
        assert!(admit(RowAccess::Hidden, places.into_iter(), |_, _, _| unreachable!()).unwrap().is_none());

        let partitions = (1..=33).map(|id| (Some([id; 32]), CorpusDelta::default())).collect();
        let epochs = PlaceEpochs::from_corpora(Version(1), Some("label"), partitions).unwrap();
        let select = |_: &[u8], _: RowAccess, limit| epochs.select(Version(1), 0, None::<Vec<TextLabel>>, &[], limit);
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
        use rtdb_index::projection::VersionId;

        let old = VersionId { iid: [1; 16], system_from: 100, version: 0, ordinal: 1 };
        let kept = VersionId { iid: [2; 16], ..old };
        let stable = delta(CorpusDelta { documents: 1, length: 1, frequencies: BTreeMap::new() });
        let before = PlaceEpochs::from_sources(cut(10, 100), None, BTreeMap::from([
            (old, (None, PartitionDelta { expiries: BTreeMap::from([(200, 1)]), ..stable.clone() })),
            (kept, (None, stable)),
        ]))?;
        let due = before.due_partitions(200);
        assert_eq!(due, BTreeSet::from([None]));
        assert!(before.due_rows(199).is_empty());
        assert_eq!(before.due_rows(200), BTreeSet::from([old.iid]), "the row without a boundary is not read again");
        let changes = before.replace_written_sources(&before.due_rows(200).into_iter().map(rtdb_storage_encoding::id::Iid).collect(), SourceDeltas::new())?;
        assert_eq!(changes.keys().collect::<Vec<_>>(), [&old]);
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
    fn a_multi_label_erase_keeps_retracted_versions_and_drops_only_unheld_timelines() -> Result<()> {
        use rtdb_index::projection::VersionId;

        let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 1, ordinal: 1 };
        let label = |id| Some([id; 32]);
        let value = |id, sign| (label(id), PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: 3 * sign, frequencies: BTreeMap::new() },
            expiries: BTreeMap::from([(900, sign)]),
        });
        let mut seed: SourceDeltas = (0..64).map(|id| (row(id), value(id, 1))).collect();
        let mut retractions = SourceDeltas::new();
        for id in 0..64 {
            if id % 3 == 0 { continue; }
            seed.insert(row(id + 64), value(id, 1));
            if id % 3 == 1 { retractions.insert(row(id + 64), value(id, -1)); }
        }
        let before = PlaceEpochs::from_sources(cut(10, 100), Some("team"), seed)?
            .apply_sources(cut(11, 110), retractions, Version(0))?;
        let edit = SourceErase { retired: (0..64).map(row).collect(), changes: SourceDeltas::new() };
        let at = cut(12, 120);
        let evidence = before.source_erasure(at, &edit)?.unwrap();
        let after = before.apply_source_erasure(at, &edit, evidence, Version(0))?;
        after.validate(Version(12))?;
        for id in 0..64 {
            assert_eq!(after.images.partitions.contains_key(&label(id)), id % 3 != 0);
            assert_eq!(after.expiry.contains_key(&label(id)), id % 3 != 0);
        }
        assert_eq!(before.images.partitions.len(), 64);
        Ok(())
    }

    #[test]
    fn a_label_leaves_with_the_erase_of_its_last_row_version() -> Result<()> {
        use rtdb_index::projection::VersionId;

        let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 0, ordinal: 1 };
        let (gone, stays) = (Some([1; 32]), Some([2; 32]));
        let counted = |sign| PartitionDelta {
            expiries: BTreeMap::from([(900, sign)]),
            ..delta(CorpusDelta { documents: sign, length: 3 * sign, frequencies: BTreeMap::new() })
        };
        let before = PlaceEpochs::from_sources(cut(10, 100), Some("team"), BTreeMap::from([
            (row(1), (gone, counted(1))), (row(2), (gone, counted(1))), (row(3), (stays, counted(1))),
        ]))?;
        // The second row under the label is deleted, not erased, so the label still has a row version.
        let before = before.apply_sources(cut(11, 110), BTreeMap::from([(row(2), (gone, counted(-1)))]), Version(0))?;
        let seen = before.select(Version(11), 110, Some([gone]), &[], 1).unwrap().unwrap().epochs;
        let erase = |held: &PlaceEpochs, at, id| -> Result<PlaceEpochs> {
            let edit = SourceErase { retired: BTreeSet::from([row(id)]), changes: SourceDeltas::new() };
            let evidence = held.source_erasure(at, &edit)?.unwrap();
            held.apply_source_erasure(at, &edit, evidence, Version(0))
        };
        let one = erase(&before, cut(12, 120), 1)?;
        assert!(one.images.partitions.contains_key(&gone) && one.expiry.contains_key(&gone));
        let none = erase(&one, cut(13, 130), 2)?;
        assert!(!none.images.partitions.contains_key(&gone) && !none.expiry.contains_key(&gone));
        none.validate(Version(13))?;
        assert_eq!(none.first_change(&seen, Version(11), Version(13)), Some(Version(13)), "who saw the label reads again");
        for at in [Version(10), Version(13)] {
            assert_eq!(none.select(at, 130, Some([gone, stays]), &[], 2).unwrap().unwrap().statistics.documents, 1);
        }
        assert!(!none.is_emptied());
        assert!(erase(&none, cut(14, 140), 3)?.is_emptied());
        Ok(())
    }

    #[test]
    fn checkpoint_validation_checks_effective_counts_and_order_across_missing_clocks() -> Result<()> {
        let term = [1u8; 32];
        let corpus = CorpusDelta {
            documents: 10_000, length: 20_000, frequencies: BTreeMap::from([(term.to_vec(), 5000)]),
        };
        let mut epochs = CorpusEpochs::from_corpus(cut(1, 10), corpus)?
            .apply(cut(5, 50), CorpusDelta::default(), Version(0))?;
        epochs.documents.publish(Version(2).into(), 10_005);
        epochs.documents.publish(cut(4, 40).into(), 10_005);
        epochs.documents.values.subtract(Version(2)..=Version(4), 5)?;
        epochs.validate(Version(5))?;
        for (at, clock, count) in [(3, 9, 10_000), (3, 41, 10_000), (4, 51, 10_000), (3, 30, -1), (6, 50, 10_000)] {
            let mut bad = epochs.clone();
            bad.documents.publish(cut(at, clock).into(), count);
            assert!(bad.validate(Version(6)).is_err());
        }
        let mut empty = epochs.clone();
        empty.length.values.keep(Version(2)..=Version(5));
        assert!(empty.validate(Version(5)).is_err());
        let mut rare = epochs.clone();
        rare.terms.get_mut(term.as_slice()).unwrap().publish(Version(2).into(), Some(FREQUENT_TERM_THRESHOLD - 1));
        assert!(rare.validate(Version(5)).is_err());
        epochs.validate(Version(5))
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
        let rewound = successor.rewind(Version(11)).unwrap();
        assert!(rewound.live.is_none());
        let mut restored = CorpusEpochs::from_corpus(cut(13, 800), initial)?;
        rewound.restore_into(&mut restored);
        assert_eq!(restored.documents.values.at(Version(10)).unwrap().1.clock, Some(Timestamp(200)));
        assert_eq!(restored.length.values.at(Version(10)).unwrap().1.clock, Some(Timestamp(200)));
        assert_eq!(restored.terms[term.as_slice()].values.at(Version(11)).unwrap().1.clock, Some(Timestamp(350)));
        assert_eq!(restored.terms[term.as_slice()].values.at(Version(13)).unwrap().1.clock, Some(Timestamp(800)));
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
    fn streamed_sample_decode_matches_ordered_map_overwrites_and_rejects_truncation() {
        let entries = [u64::MAX, 1, 0, 7, 1, 8, 7].into_iter().enumerate()
            .map(|(index, at)| (Version(at), Sampled { clock: Some(Timestamp(index as i64)), value: index as i128 }))
            .collect::<Vec<_>>();
        let bytes = bincode::serialize(&entries).unwrap();
        let layout: AxisLayout<i128> = bincode::deserialize(&bytes).unwrap();
        let axis: AxisHistory<i128> = bincode::deserialize(&bytes).unwrap();
        assert_eq!(axis.at(Version(1)), Some((Version(1), 4)));
        assert_eq!(axis.at(Version(7)), Some((Version(7), 6)));
        assert_eq!(bincode::serialize(&axis).unwrap(), bincode::serialize(&layout).unwrap());
        for end in 0..bytes.len() {
            assert!(bincode::deserialize::<AxisHistory<i128>>(&bytes[..end]).is_err());
        }
        assert!(bincode::deserialize::<AxisHistory<i128>>(&u64::MAX.to_le_bytes()).is_err());
    }

    #[test]
    fn sample_checkpoints_stream_ordered_effective_values_and_clocks() -> Result<()> {
        let mut axis = AxisHistory::new(Version(0).into(), None);
        for at in (1..=129).rev() {
            axis.publish(cut(at, at as i64 * 10).into(), Some(4096 + i128::from(at)));
        }
        axis.values.subtract(Version(1)..=Version(100), 5)?;
        let mut expected = OrdMap::unit(Version(0), Sampled { clock: None, value: None });
        for at in 1..=129 {
            let count = 4096 + i128::from(at) - if at <= 100 { 5 } else { 0 };
            let value = (count >= 4096).then_some(count);
            expected.insert(Version(at), Sampled { clock: Some(Timestamp(at as i64 * 10)), value });
        }
        let bytes = bincode::serialize(&axis).unwrap();
        assert_eq!(bytes, bincode::serialize(&AxisLayout { values: expected }).unwrap());
        let reopened: AxisHistory<Option<i128>> = bincode::deserialize(&bytes).unwrap();
        assert_eq!(bincode::serialize(&reopened).unwrap(), bytes);
        let mut short = vec![0; bytes.len() / 2];
        assert!(bincode::serialize_into(&mut short[..], &axis).is_err());
        axis.values.keep(Version(130)..=Version(u64::MAX));
        let empty = AxisLayout::<Option<i128>> { values: OrdMap::new() };
        assert_eq!(bincode::serialize(&axis).unwrap(), bincode::serialize(&empty).unwrap());
        Ok(())
    }

    #[test]
    fn pruning_a_sparse_axis_advances_only_when_the_floor_reaches_the_next_sample() {
        let mut axis = AxisHistory::new(Version(10).into(), 1_i128);
        axis.publish(Version(100).into(), 2);
        axis.publish(Version(u64::MAX).into(), 3);
        for floor in [0, 10, 11, 99] {
            axis.prune(Version(floor));
            assert_eq!(axis.at(Version(99)), Some((Version(10), 1)));
        }
        axis.prune(Version(100));
        assert_eq!(axis.at(Version(99)), None);
        assert_eq!(axis.at(Version(100)), Some((Version(100), 2)));
        axis.prune(Version(u64::MAX));
        assert_eq!(axis.values.first(), Some(Version(u64::MAX)));
        assert_eq!(axis.latest(), 3);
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
    fn restricted_change_search_keeps_the_first_named_publication_in_a_large_directory() -> Result<()> {
        let label = |id| Some([id; 32]);
        let partition = || delta(CorpusDelta { documents: 1, length: 1, ..CorpusDelta::default() });
        let initial = PlaceEpochs::from_partitions(Version(10), Some("label"), BTreeMap::new())?;
        let pin = |labels: Option<Vec<TextLabel>>| initial.select(Version(10), 0, labels, &[], 2).unwrap().unwrap().epochs;
        let hidden = (1..255).map(|id| (label(id), partition())).collect();
        let populated = initial.apply(Version(11), 0, hidden, Version(0))?
            .apply(Version(12), 0, BTreeMap::from([(label(255), partition())]), Version(0))?
            .apply(Version(13), 0, BTreeMap::from([(label(0), partition())]), Version(0))?;
        let named = pin(Some(vec![label(0), label(255)]));
        let none = pin(Some(vec![]));
        assert_eq!(populated.first_change(&named, Version(10), Version(20)), Some(Version(12)));
        assert_eq!(populated.first_change(&none, Version(10), Version(20)), None);
        assert_eq!(populated.first_change(&none, Version(9), Version(20)), Some(Version(20)));
        assert_eq!(populated.first_change(&pin(None), Version(10), Version(20)), Some(Version(11)));
        Ok(())
    }

    #[test]
    fn vacant_labels_invalidate_at_first_publication_only_in_scope() {
        let label = Some([1; 32]);
        let empty = PlaceEpochs::from_corpora(Version(10), Some("label"), BTreeMap::new()).unwrap();
        let pin = |labels: Option<Vec<TextLabel>>| empty.select(Version(10), 0, labels, &[], 1).unwrap().unwrap().epochs;
        let all = pin(None);
        let named = pin(Some(vec![label]));
        let hidden = pin(Some(vec![Some([2; 32])]));
        let change = delta(CorpusDelta { documents: 1, length: 1, ..CorpusDelta::default() });
        let published = empty.apply(Version(12), 0, BTreeMap::from([(label, change)]), Version(0)).unwrap();
        assert_eq!(published.select(Version(10), 0, None::<Vec<TextLabel>>, &[], 0).unwrap().unwrap().epochs, all);
        assert!(published.select(Version(12), 0, None::<Vec<TextLabel>>, &[], 0).is_err());
        for selected in [&all, &named] {
            assert_eq!(empty.first_change(selected, Version(10), Version(15)), None);
            assert_eq!(published.first_change(selected, Version(10), Version(15)), Some(Version(12)));
            assert_eq!(published.first_change(selected, Version(12), Version(15)), Some(Version(15)));
        }
        assert_eq!(published.first_change(&hidden, Version(10), Version(15)), None);
    }

    #[test]
    fn epoch_keys_keep_byte_order_and_share_variable_width_terms_across_cuts() -> Result<()> {
        let mut frequencies: BTreeMap<Vec<u8>, i128> = (0..96u8).map(|id| (vec![id; 32], 5000)).collect();
        let long = vec![48; 4096];
        for key in [vec![], vec![48; 31], long.clone(), vec![255; 33]] {
            frequencies.insert(key, 5000);
        }
        let original = CorpusEpochs::from_corpus(Version(1), CorpusDelta {
            documents: 10_000, length: 1_000_000, frequencies: frequencies.clone(),
        })?;
        let live = &original.live.as_ref().unwrap().value.terms;
        assert!(live.keys().map(|term| term.as_ref()).eq(frequencies.keys().map(Vec::as_slice)));
        assert_eq!(bincode::serialize(live).unwrap(), bincode::serialize(&frequencies).unwrap());
        for term in live.keys() {
            assert_eq!(matches!(term, EpochTerm::Inline(_)), term.as_ref().len() == 32);
        }
        let shared = |epochs: &CorpusEpochs| {
            let terms = &epochs.live.as_ref().unwrap().value.terms;
            let key = terms.get_key_value(long.as_slice()).unwrap().0;
            key.as_ref().as_ptr()
        };
        let changed = original.apply(Version(2), CorpusDelta {
            frequencies: BTreeMap::from([(vec![48; 32], -5000), (vec![49; 32], 500)]),
            ..CorpusDelta::default()
        }, Version(0))?;
        assert_eq!(shared(&changed), shared(&original));
        assert_eq!(original.terms[[48u8; 32].as_slice()].latest(), Some(5000));
        assert_eq!(changed.terms[[48u8; 32].as_slice()].latest(), None);
        assert_eq!(changed.terms[[49u8; 32].as_slice()].latest(), Some(5500));
        let bytes = bincode::serialize(&changed).unwrap();
        let reopened: CorpusEpochs = bincode::deserialize(&bytes).unwrap();
        reopened.validate(Version(2))?;
        assert_eq!(bincode::serialize(&reopened).unwrap(), bytes);
        let place = PlaceEpochs::from_unlabelled(Arc::new(reopened));
        let share = OwnerPartial::of_whole(&place)?.label(None);
        assert_eq!(share.terms[&long], 5000);
        assert!(!share.terms.contains_key([48u8; 32].as_slice()));
        assert_eq!(share.terms[[49u8; 32].as_slice()], 5500);
        Ok(())
    }

    #[test]
    fn rare_changes_and_corrections_share_the_publication_tree_until_an_axis_is_needed() -> Result<()> {
        let rare = [0; 32];
        let frequent = [1; 32];
        let seed = CorpusDelta {
            documents: 10_000, length: 10_000,
            frequencies: BTreeMap::from([(frequent.to_vec(), 5000), (rare.to_vec(), 10)]),
        };
        let original = CorpusEpochs::from_corpus(Version(1), seed)?;
        let change = |by| CorpusDelta { frequencies: BTreeMap::from([(rare.to_vec(), by)]), ..CorpusDelta::default() };
        let mut next = original.apply(Version(2), change(1), Version(0))?;
        assert!(next.terms.ptr_eq(&original.terms));
        let mut correction = ErasePartition {
            live: delta(change(-1)),
            published: [rare, [2; 32], rare].map(|term| SampleSubtraction {
                axis: StatisticsAxis::Frequency(term), from: Version(1), through: Version(2), count: 1,
            }).to_vec(),
        };
        PlaceEpochs::correct_partition(&mut next, Version(3), &mut correction)?;
        assert!(next.terms.ptr_eq(&original.terms));
        assert_eq!(correction.live.corpus.frequencies, BTreeMap::from([(rare.to_vec(), -1), (vec![2; 32], 0)]));
        let frequent_now = next.apply(Version(3), change(FREQUENT_TERM_THRESHOLD - 11), Version(0))?;
        assert_eq!(frequent_now.terms[rare.as_slice()].latest(), Some(FREQUENT_TERM_THRESHOLD));
        let retired = frequent_now.apply(Version(4), change(-1), Version(0))?;
        assert_eq!(retired.terms[rare.as_slice()].latest(), None);
        assert!(retired.terms.contains_key(frequent.as_slice()));
        Ok(())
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
    fn only_mixed_terms_collect_the_distinct_labels_in_their_witness() -> Result<()> {
        let label = Some([5; 32]);
        let vacant = Some([6; 32]);
        let [every, plain, tagged, absent] = [1, 2, 3, 4].map(|id| [id; 32]);
        let corpus = |extra: [u8; 32]| CorpusDelta {
            documents: 6000, length: 30_000,
            frequencies: BTreeMap::from([(every.to_vec(), 5000), (extra.to_vec(), 4500)]),
        };
        let place = PlaceEpochs::from_corpora(Version(1), Some("label"), BTreeMap::from([
            (None, corpus(plain)), (label, corpus(tagged)),
        ]))?;
        let terms = [tagged, every, absent, plain, every];
        let select = |labels: Option<Vec<TextLabel>>| place.select(Version(1), 0, labels, &terms, 5).unwrap().unwrap();
        let restricted = select(Some(vec![label, vacant, None]));
        assert_eq!(restricted.statistics.frequencies, [4500, 10_000, 0, 4500, 10_000]);
        assert_eq!(restricted.rare, [
            RareTerm::Except(BTreeSet::from([label])), RareTerm::Published, RareTerm::Exact,
            RareTerm::Except(BTreeSet::from([None])), RareTerm::Published,
        ]);
        assert_eq!(select(None).rare, restricted.rare);
        assert_eq!(select(Some(vec![vacant])).rare, vec![RareTerm::Published; terms.len()]);
        let repeated = select(Some(vec![label, label, None]));
        assert_eq!(repeated.statistics.frequencies, [9000, 15_000, 0, 4500, 15_000]);
        assert_eq!(repeated.rare[1], RareTerm::Except(BTreeSet::from([None, label])));
        assert_eq!(repeated.rare[0], restricted.rare[0]);
        assert_eq!(place.first_change(&repeated.epochs, Version(1), Version(2)), None);
        Ok(())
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
            corpus: CorpusDelta { documents, length: documents, frequencies: BTreeMap::new() },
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
            documents: -1, length: -1, frequencies: BTreeMap::new(),
        }))]), Version(0)).unwrap();
        assert_eq!(another.first_change(&pinned.epochs, Version(10), Version(13)), Some(Version(13)));
        assert_eq!(another.select(Version(13), 31, Some([visible]), &[], 1).unwrap().unwrap().statistics.documents, 8);
        let rewound = visible_sweep.at_restore_cap(Version(11)).unwrap();
        rewound.validate(Version(11)).unwrap();
        assert_eq!(rewound.earliest_expiry(&pinned.epochs, Version(11)), Some(30));
    }

    #[test]
    fn deadline_extrema_include_empty_minima_and_retain_the_historical_predecessor() -> Result<()> {
        let mut history = ExpiryTimeline::empty();
        assert_eq!(history.earliest(Version(u64::MAX)), None);
        for i in 1..=64 {
            let deadline = 100 - i;
            history = history.apply(Version(i as u64 * 2), BTreeMap::from([(deadline, 1)]), Version(2))?;
        }
        assert_eq!(history.minima.len(), 64);
        assert_eq!(history.earliest(Version(1)), None);
        for at in 2..=129 {
            assert_eq!(history.earliest(Version(at)), Some(100 - (at / 2) as i64));
        }
        let remove = (36..100).map(|deadline| (deadline, -1)).collect();
        let empty = history.apply(Version(130), remove, Version(127))?;
        assert_eq!(empty.earliest(Version(126)), Some(37));
        assert_eq!(empty.earliest(Version(129)), Some(36));
        assert_eq!(empty.earliest(Version(130)), None);
        assert_eq!(empty.earliest(Version(u64::MAX)), None);
        assert!(PlaceEpochs::histogram_agrees(&empty, Version(130)));
        Ok(())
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
    fn rewind_shares_uncut_partitions_and_minima_and_forgets_future_labels() -> Result<()> {
        use rtdb_index::projection::VersionId;

        let row = |id| VersionId { iid: [id; 16], system_from: 100, version: 1, ordinal: 1 };
        let stable = Some([3; 32]);
        let future = Some([4; 32]);
        let image = PartitionDelta {
            corpus: CorpusDelta { documents: 1, length: 1, ..CorpusDelta::default() },
            expiries: BTreeMap::from([(300, 1)]),
        };
        let seeded = PlaceEpochs::from_sources(cut(1, 100), Some("team"), BTreeMap::from([
            (row(1), (stable, image.clone())),
        ]))?;
        let idle = seeded.apply_sources(cut(2, 120), SourceDeltas::new(), Version(0))?;
        let capped = idle.at_restore_cap(Version(1)).unwrap();
        assert!(capped.images.partitions.ptr_eq(&seeded.images.partitions));
        let later = seeded.apply_sources(cut(3, 150), BTreeMap::from([(row(2), (future, image))]), Version(0))?;
        let capped = later.at_restore_cap(Version(2)).unwrap();
        assert!(Arc::ptr_eq(&capped.images.partitions[&stable], &seeded.images.partitions[&stable]));
        assert!(capped.expiry[&stable].minima.ptr_eq(&seeded.expiry[&stable].minima));
        assert!(capped.expiry[&stable].live.is_none());
        assert!(!capped.images.partitions.contains_key(&future));
        assert!(!capped.expiry.contains_key(&future));
        assert_eq!(capped.source_iids().collect::<Vec<_>>(), [row(1).iid]);
        capped.validate(Version(2))
    }

    #[test]
    fn rewind_reuses_unchanged_frequency_histories_but_clips_a_later_promotion() -> Result<()> {
        let first = CorpusEpochs::from_corpus(Version(10), CorpusDelta {
            documents: 10_000, length: 20_000, frequencies: BTreeMap::from([(vec![1; 32], 5000)]),
        })?;
        let idle = first.apply(Version(20), CorpusDelta::default(), Version(0))?;
        let clipped = idle.rewind(Version(15)).unwrap();
        assert!(clipped.terms.ptr_eq(&first.terms));
        assert!(clipped.live.is_none());
        let changes = CorpusDelta {
            frequencies: BTreeMap::from([(vec![1; 32], -5000), (vec![2; 32], 5000)]),
            ..CorpusDelta::default()
        };
        let promoted = first.apply(Version(20), changes, Version(0))?;
        let clipped = promoted.rewind(Version(15)).unwrap();
        assert_eq!(clipped.terms.len(), 1);
        assert_eq!(clipped.terms[[1u8; 32].as_slice()].latest(), Some(5000));
        assert_eq!(promoted.terms[[1u8; 32].as_slice()].latest(), None);
        assert_eq!(promoted.terms[[2u8; 32].as_slice()].latest(), Some(5000));
        clipped.validate(Version(15))
    }

    #[test]
    fn restore_reuses_private_successor_maps_and_preserves_a_shared_seed() -> Result<()> {
        let label = Some([3; 32]);
        let gone = Some([4; 32]);
        let image = |documents, deadline| PartitionDelta {
            corpus: CorpusDelta {
                documents, length: 2 * documents,
                frequencies: BTreeMap::from([(vec![1; 32], documents)]),
            },
            expiries: BTreeMap::from([(deadline, 1)]),
        };
        let prior = PlaceEpochs::from_partitions(cut(1, 100), Some("team"), BTreeMap::from([
            (label, image(5000, 300)), (gone, image(6000, 400)),
        ]))?;
        let seed = || PlaceEpochs::from_partitions(cut(2, 200), Some("team"), BTreeMap::from([(label, image(7000, 500))]));
        let private = seed()?;
        let epoch = Arc::as_ptr(&private.images.partitions[&label]);
        let timeline = Arc::as_ptr(&private.expiry[&label]);
        let term = private.images.partitions[&label].terms.keys().next().unwrap().as_ref().as_ptr();
        let restored = prior.with_restored_successor(private);
        assert_eq!(Arc::as_ptr(&restored.images.partitions[&label]), epoch);
        assert_eq!(Arc::as_ptr(&restored.expiry[&label]), timeline);
        assert_eq!(restored.images.partitions[&label].terms.keys().next().unwrap().as_ref().as_ptr(), term);
        assert_eq!(restored.expiry[&label].earliest(Version(1)), Some(300));
        assert_eq!(restored.expiry[&label].earliest(Version(2)), Some(500));
        assert_eq!(restored.expiry[&gone].earliest(Version(2)), None);
        assert_eq!(restored.images.partitions[&gone].documents.latest(), 0);
        assert_eq!(restored.images.partitions[&gone].terms[[1u8; 32].as_slice()].latest(), None);
        restored.validate(Version(2))?;
        let shared = seed()?;
        let copy = prior.with_restored_successor(shared.clone());
        assert_eq!(bincode::serialize(&copy).unwrap(), bincode::serialize(&restored).unwrap());
        assert_eq!(shared.expiry[&label].earliest(Version(1)), None);
        assert_eq!(shared.images.partitions[&label].documents.at(Version(1)), None);
        assert!(!shared.images.partitions.contains_key(&gone));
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
        let rewound = later.rewind(Version(11)).unwrap();
        assert_eq!(rewound.first_after(Version(11)), None);
        assert_eq!(rewound.statistics(Version(13), &[term]), within.statistics(Version(11), &[term]));

        let mut resumed = CorpusEpochs::from_corpus(Version(14), CorpusDelta {
            documents: 660, length: 6600, frequencies: BTreeMap::from([(term.to_vec(), 64)]),
        }).unwrap();
        rewound.restore_into(&mut resumed);
        assert_eq!(resumed.statistics(Version(13), &[term]).unwrap().0, Version(10));
        assert_eq!(resumed.statistics(Version(14), &[term]).unwrap().0, Version(14));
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
        assert_eq!(outside.statistics(Version(11), &[term]), first.statistics(Version(10), &[term]));
        let (version, statistics) = outside.statistics(Version(12), &[term]).unwrap();
        assert_eq!(version, Version(12));
        assert_eq!(statistics.documents, 660);
    }
}
