//! Text statistics carried by the owner of one logical place's signed section.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_text::score::epoch::{CorpusChange, StatisticsCheckpoint, StatisticsEpoch, StatisticsPublisher};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use serde::{Deserialize, Serialize};

pub use rtdb_text::score::{epoch::CorpusDelta, stability::TextStatistics};

/// The place's live replay checkpoint and its published statistics at retained cuts.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlaceEpochs {
    checkpoint: StatisticsCheckpoint,
    older: BTreeMap<Version, Arc<StatisticsEpoch>>,
}

impl PlaceEpochs {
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
