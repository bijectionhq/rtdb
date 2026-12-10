//! Text statistics carried by the owner of one logical place's signed section.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_text::score::epoch::{CorpusChange, StatisticsCheckpoint, StatisticsEpoch, StatisticsPublisher};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, labels::RowAccess};
use serde::{Deserialize, Serialize};

pub use rtdb_text::score::{epoch::CorpusDelta, stability::TextStatistics};

/// Labels are domain-separated lineage digests. The unlabelled partition has no label digest.
pub type TextLabel = Option<[u8; 32]>;

pub const MAX_STATISTICS_PARTITIONS: usize = 64;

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
    versions: BTreeMap<TextLabel, Option<Version>>,
}

pub type TextEpochs = BTreeMap<(crate::index::section::SectionKey, Vec<u8>), EpochSelection>;

#[derive(Debug, Default, PartialEq, Eq)]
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

pub struct PublishedStatistics {
    pub epochs: EpochSelection,
    pub statistics: TextStatistics,
}

impl EpochSelection {
    pub fn len(&self) -> usize { self.versions.len() }
}

/// One projection and place's complete label directory and its independent epoch histories.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlaceEpochs {
    images: LabelEpochImages,
    expiry: BTreeMap<TextLabel, Arc<ExpiryTimeline>>,
}

/// Wire image written before expiry timelines were added.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LabelEpochImages {
    visibility: Option<String>,
    since: Version,
    through: Version,
    partitions: BTreeMap<TextLabel, Arc<CorpusEpochs>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ExpiryTimeline {
    /// Absent after a rewind until the first successor write rebuilds the live histogram.
    live: Option<BTreeMap<i64, i128>>,
    minima: BTreeMap<Version, Option<i64>>,
}

impl ExpiryTimeline {
    fn empty() -> Self { Self { live: Some(BTreeMap::new()), minima: BTreeMap::new() } }

    fn apply(&self, at: Version, delta: BTreeMap<i64, i128>, floor: Version) -> Result<Self> {
        let mut next = self.clone();
        let live = next.live.as_mut().ok_or_else(invalid)?;
        let before = live.keys().next().copied();
        for (expiry, change) in delta {
            let count = live.get(&expiry).copied().unwrap_or_default().checked_add(change)
                .filter(|count| *count >= 0).ok_or_else(invalid)?;
            if count == 0 { live.remove(&expiry); } else { live.insert(expiry, count); }
        }
        let after = live.keys().next().copied();
        if before != after { next.minima.insert(at, after); }
        if let Some((&baseline, _)) = next.minima.range(..=floor).next_back() {
            next.minima = next.minima.split_off(&baseline);
        }
        Ok(next)
    }

    fn earliest(&self, at: Version) -> Option<i64> {
        self.minima.range(..=at).next_back().and_then(|(_, expiry)| *expiry)
    }

    fn rewind(&self, cap: Version) -> Self {
        Self { live: None, minima: self.minima.range(..=cap).map(|(at, expiry)| (*at, *expiry)).collect() }
    }
}

impl PlaceEpochs {
    pub fn from_label_images(images: LabelEpochImages) -> Self { Self { images, expiry: BTreeMap::new() } }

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
            partitions: BTreeMap::from([(None, epoch)]),
        })
    }

    pub fn from_corpora(at: Version, visibility: Option<&str>, corpora: BTreeMap<TextLabel, CorpusDelta>) -> Result<Self> {
        Self::from_partitions(at, visibility, corpora.into_iter().map(|(label, corpus)| (label, PartitionDelta {
            corpus, expiries: BTreeMap::new(),
        })).collect())
    }

    pub fn from_partitions(at: Version, visibility: Option<&str>, corpora: BTreeMap<TextLabel, PartitionDelta>) -> Result<Self> {
        let mut out = Self::from_label_images(LabelEpochImages {
            visibility: visibility.map(str::to_owned), since: at, through: at, partitions: BTreeMap::new(),
        });
        for (label, delta) in corpora {
            out.images.partitions.insert(label, Arc::new(CorpusEpochs::from_corpus(at, delta.corpus)?));
            out.apply_expiries(label, at, delta.expiries, at)?;
        }
        Ok(out)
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
        for label in selected {
            let published = self.images.partitions.get(&label).and_then(|epochs| epochs.statistics(at, terms));
            let version = published.map(|(version, local)| {
                statistics.documents += local.documents;
                statistics.length += local.length;
                for (sum, frequency) in statistics.frequencies.iter_mut().zip(local.frequencies) {
                    *sum += frequency;
                }
                version
            });
            versions.insert(label, version);
        }
        Ok(Some(PublishedStatistics { epochs: EpochSelection { all, versions }, statistics }))
    }

    pub fn first_change(&self, selected: &EpochSelection, since: Version, stale: Version) -> Option<Version> {
        if since < self.images.since { return Some(stale); }
        let named = selected.versions.iter().filter_map(|(label, at)| {
            let epochs = self.images.partitions.get(label);
            if epochs.and_then(|epochs| epochs.version_at(since)) != *at { return Some(stale); }
            epochs.and_then(|epochs| epochs.first_after(since))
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

    /// Replaces only the rebuilt partitions. Retained cuts keep their images and deadline observations.
    pub fn replace_partitions(
        &mut self, at: Version, floor: Version, partitions: BTreeMap<TextLabel, PartitionDelta>,
    ) -> Result<()> {
        for (label, delta) in partitions {
            let mut epoch = CorpusEpochs::from_corpus(at, delta.corpus)?;
            if let Some(previous) = self.images.partitions.get(&label) {
                epoch = previous.with_restored_successor(epoch);
                if let Some((&baseline, _)) = epoch.older.range(..=floor).next_back() {
                    epoch.older = epoch.older.split_off(&baseline);
                }
            }
            self.images.partitions.insert(label, Arc::new(epoch));
            let mut timeline = ExpiryTimeline::empty().apply(at, delta.expiries, floor)?;
            if let Some(previous) = self.expiry.get(&label) {
                let earliest = timeline.earliest(at);
                timeline.minima.clone_from(&previous.minima);
                timeline.minima.insert(at, earliest);
                if let Some((&baseline, _)) = timeline.minima.range(..=floor).next_back() {
                    timeline.minima = timeline.minima.split_off(&baseline);
                }
            }
            self.expiry.insert(label, Arc::new(timeline));
        }
        self.images.through = at;
        Ok(())
    }

    pub fn apply(&self, at: Version, changes: BTreeMap<TextLabel, PartitionDelta>, floor: Version) -> Result<Self> {
        let mut next = self.clone();
        next.images.through = at;
        for (label, delta) in changes {
            let epoch = match self.images.partitions.get(&label) {
                Some(previous) => previous.apply(at, delta.corpus, floor)?,
                None => CorpusEpochs::from_corpus(at, delta.corpus)?,
            };
            next.images.partitions.insert(label, Arc::new(epoch));
            next.apply_expiries(label, at, delta.expiries, floor)?;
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
        }).collect::<BTreeMap<_, _>>();
        let expiry = self.expiry.iter().filter(|(label, _)| partitions.contains_key(label))
            .map(|(label, timeline)| (*label, Arc::new(timeline.rewind(cap)))).collect();
        let images = LabelEpochImages { visibility: self.images.visibility.clone(), since: self.images.since, through: cap, partitions };
        Some(Self { images, expiry })
    }

    pub fn with_restored_successor(&self, mut successor: Self) -> Self {
        successor.images.since = self.images.since;
        for (label, previous) in &self.images.partitions {
            // A partition that is empty after restore still publishes its zero at the successor.
            let epoch = successor.images.partitions.remove(label).unwrap_or_else(|| {
                Arc::new(CorpusEpochs::empty(successor.through()))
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

/// The place's live replay checkpoint and its published statistics at retained cuts.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CorpusEpochs {
    checkpoint: StatisticsCheckpoint,
    older: BTreeMap<Version, Arc<StatisticsEpoch>>,
}

impl CorpusEpochs {
    fn empty(at: Version) -> Self {
        let epoch = StatisticsEpoch::from_summary(at, 0, 0, BTreeMap::new()).expect("zero corpus");
        Self { checkpoint: StatisticsPublisher::from_epoch(epoch).checkpoint(), older: BTreeMap::new() }
    }

    fn first(&self) -> Version { self.older.keys().next().copied().unwrap_or(self.checkpoint.published().at()) }

    /// Seeds a new projection or place from its complete admitted corpus.
    pub fn from_corpus(at: Version, corpus: CorpusDelta) -> Result<Self> {
        let epoch = StatisticsEpoch::from_summary(at, corpus.documents, corpus.length, corpus.frequencies)
            .map_err(|_| invalid())?;
        Ok(Self {
            checkpoint: StatisticsPublisher::from_epoch(epoch).checkpoint(),
            older: BTreeMap::new(),
        })
    }

    pub fn start(&self, at: Version, delta: CorpusDelta) -> Result<Self> {
        let mut publisher = StatisticsPublisher::resume(self.checkpoint.clone()).map_err(|_| invalid())?;
        publisher.apply(at, CorpusChange::Erasure(delta)).map_err(|_| invalid())?;
        Ok(Self { checkpoint: publisher.checkpoint(), older: BTreeMap::new() })
    }

    pub fn apply(&self, at: Version, delta: CorpusDelta, floor: Version) -> Result<Self> {
        let mut publisher = StatisticsPublisher::resume(self.checkpoint.clone()).map_err(|_| invalid())?;
        let published = publisher.apply(at, CorpusChange::Writes(delta)).map_err(|_| invalid())?;
        let mut older = self.older.clone();
        if published.is_some() {
            let previous = self.checkpoint.published();
            older.insert(previous.at(), Arc::new(previous.clone()));
        }
        let baseline = older.range(..=floor).next_back().map(|(at, _)| *at).unwrap_or_default();
        older = older.split_off(&baseline);
        Ok(Self { checkpoint: publisher.checkpoint(), older })
    }

    pub fn statistics(&self, at: Version, terms: &[[u8; 32]]) -> Option<(Version, TextStatistics)> {
        let epoch = self.epoch(at)?;
        Some((epoch.at(), epoch.statistics(terms)))
    }

    pub fn version_at(&self, at: Version) -> Option<Version> { Some(self.epoch(at)?.at()) }

    pub fn through(&self) -> Version { self.checkpoint.through() }

    /// The published images at cuts surviving a restore. The next write reconstructs the live corpus.
    pub fn at_restore_cap(&self, cap: Version) -> Option<Self> {
        if self.through() <= cap { return Some(self.clone()); }
        let epoch = self.epoch(cap)?.clone();
        let older = self.older.range(..epoch.at()).map(|(at, image)| (*at, Arc::clone(image))).collect();
        Some(Self { checkpoint: StatisticsPublisher::from_epoch(epoch).checkpoint(), older })
    }

    /// Keep surviving published cuts when the owner has rebuilt the restored live corpus.
    pub fn with_restored_successor(&self, mut successor: Self) -> Self {
        successor.older.clone_from(&self.older);
        let epoch = self.checkpoint.published();
        successor.older.insert(epoch.at(), Arc::new(epoch.clone()));
        successor
    }

    pub fn first_after(&self, at: Version) -> Option<Version> {
        use std::ops::Bound::{Excluded, Unbounded};
        self.older.range((Excluded(at), Unbounded)).next().map(|(at, _)| *at)
            .or_else(|| {
                let published = self.checkpoint.published().at();
                (published > at).then_some(published)
            })
    }

    fn epoch(&self, at: Version) -> Option<&StatisticsEpoch> {
        let published = self.checkpoint.published();
        if published.at() <= at { return Some(published); }
        self.older.range(..=at).next_back().map(|(_, epoch)| epoch.as_ref())
    }

    pub fn validate(&self, through: Version) -> Result<()> {
        StatisticsPublisher::resume(self.checkpoint.clone()).map_err(|_| invalid())?;
        let published = self.checkpoint.published().at();
        if self.checkpoint.through() > through || self.older.iter().any(|(at, epoch)| {
            *at != epoch.at() || *at >= published || epoch.validate().is_err()
        }) {
            return Err(invalid());
        }
        Ok(())
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "Invalid cut-bound text statistics")
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn replacing_due_partitions_preserves_the_other_labels_and_retained_cuts() {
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
        epochs.replace_partitions(Version(11), Version(0), BTreeMap::from([(moving, delta(corpus(3)))])).unwrap();
        let after = epochs.select(Version(11), 20, Some([visible]), &[], 64).unwrap().unwrap();
        assert_eq!(after.epochs, before.epochs);
        assert_eq!(after.statistics, before.statistics);
        assert_eq!(epochs.select(Version(10), 10, Some([moving]), &[], 64).unwrap().unwrap().statistics.documents, 2);
        assert_eq!(epochs.select(Version(11), 20, Some([moving]), &[], 64).unwrap().unwrap().statistics.documents, 3);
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
        assert_eq!(pinned.statistics.frequencies, [68]);
        assert!(before.select(Version(10), 0, Some(allowed), &[term], 2).is_err());
        let hidden_insert = before.apply(Version(11), BTreeMap::from([(hidden, delta(corpus(3, 3)))]), Version(0)).unwrap();
        let after = hidden_insert.select(Version(11), 0, Some(allowed), &[term], 3).unwrap().unwrap();
        assert_eq!(pinned.epochs, after.epochs);
        assert_eq!(pinned.statistics, after.statistics);
        assert_eq!(hidden_insert.first_change(&pinned.epochs, Version(10), Version(11)), None);

        let started = hidden_insert.apply(Version(12), BTreeMap::from([(vacant, delta(corpus(1, 1)))]), Version(0)).unwrap();
        assert_eq!(started.first_change(&pinned.epochs, Version(10), Version(12)), Some(Version(12)));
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
        let hidden_sweep = base.apply(Version(11), BTreeMap::from([(hidden, corpus(-1, 20, -1))]), Version(0)).unwrap();
        assert_eq!(hidden_sweep.first_change(&pinned.epochs, Version(10), Version(11)), None);
        let visible_sweep = hidden_sweep.apply(Version(12), BTreeMap::from([(visible, corpus(-1, 30, -1))]), Version(0)).unwrap();
        assert_eq!(visible_sweep.first_change(&pinned.epochs, Version(10), Version(12)), None);
        assert_eq!(visible_sweep.earliest_expiry(&pinned.epochs, Version(11)), Some(30));
        assert_eq!(visible_sweep.earliest_expiry(&pinned.epochs, Version(12)), None);
        assert_eq!(visible_sweep.select(Version(12), 31, Some([visible]), &[], 1).unwrap().unwrap().statistics.documents, 10);
        let another = visible_sweep.apply(Version(13), BTreeMap::from([(visible, delta(CorpusDelta {
            documents: -1, length: -3, frequencies: BTreeMap::new(),
        }))]), Version(0)).unwrap();
        assert_eq!(another.first_change(&pinned.epochs, Version(10), Version(13)), Some(Version(13)));
        assert_eq!(another.select(Version(13), 31, Some([visible]), &[], 1).unwrap().unwrap().statistics.documents, 8);
        let rewound = visible_sweep.at_restore_cap(Version(11)).unwrap();
        rewound.validate(Version(11)).unwrap();
        assert_eq!(rewound.earliest_expiry(&pinned.epochs, Version(11)), Some(30));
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

        let rebuilt = CorpusEpochs::from_corpus(Version(13), CorpusDelta {
            documents: 650, length: 6500, frequencies: BTreeMap::from([(term.to_vec(), 64)]),
        }).unwrap().start(Version(14), drift()).unwrap();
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
