//! Text statistics carried by the owner of one logical place's signed section.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_text::score::epoch::{CorpusChange, StatisticsCheckpoint, StatisticsEpoch, StatisticsPublisher};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use serde::{Deserialize, Serialize};

pub use rtdb_text::score::{epoch::CorpusDelta, stability::TextStatistics};

/// Labels are domain-separated lineage digests. The unlabelled partition has no label digest.
pub type TextLabel = Option<[u8; 32]>;

pub const MAX_STATISTICS_PARTITIONS: usize = 64;

#[derive(Clone, Copy, Debug)]
pub struct PartitionLimit;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochSelection {
    all: bool,
    versions: BTreeMap<TextLabel, Option<Version>>,
}

pub type TextEpochs = BTreeMap<(crate::index::section::SectionKey, Vec<u8>), EpochSelection>;

pub struct PublishedStatistics {
    pub epochs: EpochSelection,
    pub statistics: TextStatistics,
}

impl EpochSelection {
    pub fn len(&self) -> usize { self.versions.len() }
}

/// One projection and place's complete label directory and its independent epoch histories.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PartitionedEpochs {
    visibility: Option<String>,
    since: Version,
    through: Version,
    partitions: BTreeMap<TextLabel, Arc<PlaceEpochs>>,
}

impl PartitionedEpochs {
    pub fn from_unlabelled(epoch: Arc<PlaceEpochs>) -> Self {
        Self {
            visibility: None, since: epoch.first(), through: epoch.through(),
            partitions: BTreeMap::from([(None, epoch)]),
        }
    }

    pub fn from_corpora(at: Version, visibility: Option<&str>, corpora: BTreeMap<TextLabel, CorpusDelta>) -> Result<Self> {
        let partitions = corpora.into_iter().map(|(label, corpus)| {
            Ok((label, Arc::new(PlaceEpochs::from_corpus(at, corpus)?)))
        }).collect::<Result<_>>()?;
        Ok(Self { visibility: visibility.map(str::to_owned), since: at, through: at, partitions })
    }

    pub fn matches_visibility(&self, visibility: Option<&str>) -> bool { self.visibility.as_deref() == visibility }

    pub fn through(&self) -> Version { self.through }

    pub fn select(
        &self, at: Version, labels: Option<impl IntoIterator<Item = TextLabel>>, terms: &[[u8; 32]], limit: usize,
    ) -> std::result::Result<Option<PublishedStatistics>, PartitionLimit> {
        if at < self.since { return Ok(None); }
        let all = labels.is_none();
        let selected = match labels {
            Some(labels) => labels.into_iter().take(limit + 1).collect::<Vec<_>>(),
            None => self.partitions.iter().filter(|(_, epochs)| epochs.version_at(at).is_some())
                .take(limit + 1).map(|(label, _)| *label).collect(),
        };
        if selected.len() > limit { return Err(PartitionLimit); }
        let mut statistics = TextStatistics { documents: 0, length: 0, frequencies: vec![0; terms.len()] };
        let mut versions = BTreeMap::new();
        for label in selected {
            let published = self.partitions.get(&label).and_then(|epochs| epochs.statistics(at, terms));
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
        if since < self.since { return Some(stale); }
        let named = selected.versions.iter().filter_map(|(label, at)| {
            let epochs = self.partitions.get(label);
            if epochs.and_then(|epochs| epochs.version_at(since)) != *at { return Some(stale); }
            epochs.and_then(|epochs| epochs.first_after(since))
        });
        let unnamed = self.partitions.iter().filter_map(|(label, epochs)| {
            if !selected.all || selected.versions.contains_key(label) { return None; }
            if epochs.version_at(since).is_some() { return Some(stale); }
            epochs.first_after(since)
        });
        named.chain(unnamed).min()
    }

    pub fn apply(&self, at: Version, changes: BTreeMap<TextLabel, CorpusDelta>, floor: Version) -> Result<Self> {
        let mut next = self.clone();
        next.through = at;
        for (label, delta) in changes {
            let epoch = match self.partitions.get(&label) {
                Some(previous) => previous.apply(at, delta, floor)?,
                None => PlaceEpochs::from_corpus(at, delta)?,
            };
            next.partitions.insert(label, Arc::new(epoch));
        }
        Ok(next)
    }

    pub fn at_restore_cap(&self, cap: Version) -> Option<Self> {
        if cap < self.since { return None; }
        let partitions = self.partitions.iter().filter_map(|(label, epochs)| {
            epochs.at_restore_cap(cap).map(|epochs| (*label, Arc::new(epochs)))
        }).collect();
        Some(Self { visibility: self.visibility.clone(), since: self.since, through: self.through.min(cap), partitions })
    }

    pub fn with_restored_successor(&self, mut successor: Self) -> Self {
        successor.since = self.since;
        for (label, previous) in &self.partitions {
            // A partition that is empty after restore still publishes its zero at the successor.
            let epoch = successor.partitions.remove(label).unwrap_or_else(|| {
                Arc::new(PlaceEpochs::empty(successor.through))
            });
            let epoch = previous.with_restored_successor(epoch.as_ref().clone());
            successor.partitions.insert(*label, Arc::new(epoch));
        }
        successor
    }

    pub fn validate(&self, through: Version) -> Result<()> {
        if self.since > self.through || self.through > through
            || (self.visibility.is_none() && self.partitions.keys().any(Option::is_some))
        {
            return Err(invalid());
        }
        self.partitions.values().try_for_each(|epochs| epochs.validate(self.through))
    }
}

/// The place's live replay checkpoint and its published statistics at retained cuts.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlaceEpochs {
    checkpoint: StatisticsCheckpoint,
    older: BTreeMap<Version, Arc<StatisticsEpoch>>,
}

impl PlaceEpochs {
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
        let before = PartitionedEpochs::from_corpora(Version(10), Some("label"), BTreeMap::from([
            (visible, corpus(640, 64)), (also_visible, corpus(10, 4)), (hidden, corpus(30, 8)), (None, corpus(8, 2)),
        ])).unwrap();
        let allowed = [visible, also_visible, vacant];
        let pinned = before.select(Version(10), Some(allowed), &[term], 3).unwrap().unwrap();
        assert_eq!(pinned.statistics.documents, 650);
        assert_eq!(pinned.statistics.length, 6500);
        assert_eq!(pinned.statistics.frequencies, [68]);
        assert!(before.select(Version(10), Some(allowed), &[term], 2).is_err());
        let hidden_insert = before.apply(Version(11), BTreeMap::from([(hidden, corpus(3, 3))]), Version(0)).unwrap();
        let after = hidden_insert.select(Version(11), Some(allowed), &[term], 3).unwrap().unwrap();
        assert_eq!(pinned.epochs, after.epochs);
        assert_eq!(pinned.statistics, after.statistics);
        assert_eq!(hidden_insert.first_change(&pinned.epochs, Version(10), Version(11)), None);

        let started = hidden_insert.apply(Version(12), BTreeMap::from([(vacant, corpus(1, 1))]), Version(0)).unwrap();
        assert_eq!(started.first_change(&pinned.epochs, Version(10), Version(12)), Some(Version(12)));
    }

    #[test]
    fn text_statistics_restore_keeps_surviving_images_through_the_first_new_write() {
        let term = [1; 32];
        let first = PlaceEpochs::from_corpus(Version(10), CorpusDelta {
            documents: 640, length: 6400, frequencies: BTreeMap::from([(term.to_vec(), 64)]),
        }).unwrap();
        let drift = || CorpusDelta { documents: 10, length: 100, frequencies: BTreeMap::new() };
        let within = first.apply(Version(11), drift(), Version(8)).unwrap();
        let later = within.apply(Version(12), drift(), Version(8)).unwrap();
        let rewound = later.at_restore_cap(Version(11)).unwrap();
        assert_eq!(rewound.first_after(Version(11)), None);
        assert_eq!(rewound.statistics(Version(13), &[term]), within.statistics(Version(11), &[term]));

        let rebuilt = PlaceEpochs::from_corpus(Version(13), CorpusDelta {
            documents: 650, length: 6500, frequencies: BTreeMap::from([(term.to_vec(), 64)]),
        }).unwrap().start(Version(14), drift()).unwrap();
        let resumed = rewound.with_restored_successor(rebuilt);
        assert_eq!(resumed.version_at(Version(13)), Some(Version(10)));
        assert_eq!(resumed.version_at(Version(14)), Some(Version(14)));
    }

    #[test]
    fn text_statistics_keep_the_old_epoch_and_replay_pending_drift() {
        let term = [1; 32];
        let first = PlaceEpochs::from_corpus(Version(10), CorpusDelta {
            documents: 640, length: 6400, frequencies: BTreeMap::from([(term.to_vec(), 64)]),
        }).unwrap();
        let delta = || CorpusDelta { documents: 10, length: 90, frequencies: BTreeMap::new() };
        let within = first.apply(Version(11), delta(), Version(8)).unwrap();
        assert_eq!(within.statistics(Version(11), &[term]), first.statistics(Version(10), &[term]));

        let bytes = bincode::serialize(&within).unwrap();
        let resumed: PlaceEpochs = bincode::deserialize(&bytes).unwrap();
        resumed.validate(Version(11)).unwrap();
        assert!(resumed.validate(Version(10)).is_err());

        let outside = resumed.apply(Version(12), delta(), Version(9)).unwrap();
        assert_eq!(outside.version_at(Version(12)), Some(Version(12)));
        assert_eq!(outside.statistics(Version(11), &[term]), first.statistics(Version(10), &[term]));
        assert_eq!(outside.statistics(Version(12), &[term]).unwrap().1.documents, 660);
    }
}
