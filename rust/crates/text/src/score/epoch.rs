//! Cut-bound publication of a place's BM25 corpus statistics.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_value::coord::Version;
use serde::{Deserialize, Serialize};

use super::stability::{CountBand, TextStatistics};

/// Radius on each axis of the published corpus, with a minimum radius of one.
pub const STATISTICS_DIVISOR: i128 = 64;

/// The additive document and term deltas of a complete authorized commit.
/// The publisher receives one delta per place after folding both signs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CorpusDelta {
    pub documents: i128,
    pub length: i128,
    pub frequencies: BTreeMap<Vec<u8>, i128>,
}

pub enum CorpusChange {
    Writes(CorpusDelta),
    Erasure(CorpusDelta),
}

/// Immutable statistics at the commit at which the index published them.
/// A section owns this value under its existing projection and place identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatisticsEpoch {
    at: Version,
    documents: i128,
    length: i128,
    frequencies: BTreeMap<Vec<u8>, i128>,
}

impl StatisticsEpoch {
    pub fn from_summary(
        at: Version, documents: i128, length: i128, frequencies: BTreeMap<Vec<u8>, i128>,
    ) -> Result<Self, EpochRefusal> {
        let corpus = Self { at, documents, length, frequencies };
        corpus.validate()?;
        Ok(corpus)
    }

    pub fn at(&self) -> Version { self.at }

    pub fn statistics(&self, terms: impl IntoIterator<Item = impl AsRef<[u8]>>) -> TextStatistics {
        TextStatistics {
            documents: self.documents, length: self.length,
            frequencies: terms.into_iter().map(|term| self.frequency(term.as_ref())).collect(),
        }
    }

    fn frequency(&self, term: &[u8]) -> i128 {
        self.frequencies.get(term).copied().unwrap_or_default()
    }

    pub fn validate(&self) -> Result<(), EpochRefusal> {
        if self.documents < 0 || self.length < 0 || (self.documents == 0 && self.length != 0)
            || self.frequencies.values().any(|frequency| !(1..=self.documents).contains(frequency))
        {
            return Err(EpochRefusal::InvalidCorpus);
        }
        Ok(())
    }

    fn admits_drift(&self, documents: i128, length: i128) -> bool {
        within(self.documents, documents)
            && within(self.length, length)
            && (self.documents == 0) == (documents == 0)
            && (self.length == 0) == (length == 0)
    }
}

fn within(center: i128, live: i128) -> bool {
    CountBand::around(center, STATISTICS_DIVISOR).contains(live)
}

/// One place and projection's replay checkpoint. The section owner binds the
/// checkpoint to its cut, identity and admitted corpus.
/// The live image preserves drift accumulated since the published epoch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatisticsCheckpoint {
    published: StatisticsEpoch,
    live: StatisticsEpoch,
}

impl StatisticsCheckpoint {
    pub fn published(&self) -> &StatisticsEpoch { &self.published }

    pub fn through(&self) -> Version { self.live.at }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EpochRefusal {
    OutOfOrder,
    InvalidCorpus,
}

/// The transient state of the owner applying signed commits. A frozen
/// section keeps the immutable published value, so readers can hold an old
/// epoch while the owner advances to another.
pub struct StatisticsPublisher {
    published: Arc<StatisticsEpoch>,
    live: StatisticsEpoch,
    frequency_counts: BTreeMap<i128, usize>,
}

impl StatisticsPublisher {
    /// Starts at a checkpoint and can replay its signed suffix in commit order.
    pub fn from_epoch(epoch: StatisticsEpoch) -> Self {
        Self::from_images(epoch.clone(), epoch)
    }

    pub fn checkpoint(&self) -> StatisticsCheckpoint {
        StatisticsCheckpoint { published: self.published.as_ref().clone(), live: self.live.clone() }
    }

    /// Validate both signed images before resuming the ordered suffix.
    pub fn resume(checkpoint: StatisticsCheckpoint) -> Result<Self, EpochRefusal> {
        let StatisticsCheckpoint { published, live } = checkpoint;
        published.validate()?;
        live.validate()?;
        if live.at < published.at {
            return Err(EpochRefusal::OutOfOrder);
        }
        if (live.at == published.at && live != published)
            || !published.admits_drift(live.documents, live.length)
            || !published.frequencies.keys().chain(live.frequencies.keys())
                .all(|term| within(published.frequency(term), live.frequency(term)))
        {
            return Err(EpochRefusal::InvalidCorpus);
        }
        Ok(Self::from_images(published, live))
    }

    fn from_images(published: StatisticsEpoch, live: StatisticsEpoch) -> Self {
        let mut frequency_counts = BTreeMap::new();
        for &frequency in live.frequencies.values() {
            *frequency_counts.entry(frequency).or_default() += 1;
        }
        Self { published: Arc::new(published), live, frequency_counts }
    }

    pub fn published(&self) -> Arc<StatisticsEpoch> { Arc::clone(&self.published) }

    /// Returns the new section value when drift leaves the box. Erasure
    /// forces publication even inside the box, so the active snapshot no
    /// longer carries statistics from erased versions.
    pub fn apply(
        &mut self, at: Version, change: CorpusChange,
    ) -> Result<Option<Arc<StatisticsEpoch>>, EpochRefusal> {
        if at <= self.live.at { return Err(EpochRefusal::OutOfOrder); }
        let (delta, erased) = match change {
            CorpusChange::Writes(delta) => (delta, false),
            CorpusChange::Erasure(delta) => (delta, true),
        };
        let invalid = || EpochRefusal::InvalidCorpus;
        let documents = self.live.documents.checked_add(delta.documents).filter(|count| *count >= 0).ok_or_else(invalid)?;
        let length = self.live.length.checked_add(delta.length).filter(|count| *count >= 0).ok_or_else(invalid)?;
        if documents == 0 && length != 0 { return Err(invalid()); }
        let changed = delta.frequencies.into_iter().filter(|(_, delta)| *delta != 0).map(|(term, delta)| {
            let old = self.live.frequency(&term);
            let next = old.checked_add(delta).filter(|count| (0..=documents).contains(count)).ok_or_else(invalid)?;
            Ok((term, old, next))
        }).collect::<Result<Vec<_>, _>>()?;
        // A frequency above the new document count must be reduced by this
        // commit. Check the histogram without scanning the term dictionary.
        use std::ops::Bound::{Excluded, Unbounded};
        let too_frequent = self.frequency_counts.range((Excluded(documents), Unbounded)).map(|(_, terms)| *terms).sum::<usize>();
        if too_frequent != changed.iter().filter(|(_, old, _)| *old > documents).count() {
            return Err(invalid());
        }
        let within_box = self.published.admits_drift(documents, length)
            && changed.iter().all(|(term, _, next)| within(self.published.frequency(term), *next));
        self.live.at = at;
        self.live.documents = documents;
        self.live.length = length;
        for (term, old, next) in changed {
            if old != 0 {
                let count = self.frequency_counts.get_mut(&old).expect("the histogram counts each live term");
                *count -= 1;
                if *count == 0 { self.frequency_counts.remove(&old); }
            }
            if next != 0 {
                self.live.frequencies.insert(term, next);
                *self.frequency_counts.entry(next).or_default() += 1;
            } else {
                self.live.frequencies.remove(&term);
            }
        }
        if erased || !within_box {
            self.published = Arc::new(self.live.clone());
            Ok(Some(self.published()))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn initial() -> StatisticsEpoch {
        StatisticsEpoch::from_summary(Version(10), 640, 6400, BTreeMap::from([(b"fox".to_vec(), 64)])).unwrap()
    }

    #[test]
    fn an_epoch_holds_within_the_box_and_republishes_the_whole_corpus_outside_it() {
        let mut publisher = StatisticsPublisher::from_epoch(initial());
        let old = publisher.published();
        let unrelated = CorpusDelta { documents: 10, length: 100, frequencies: BTreeMap::new() };
        assert_eq!(publisher.apply(Version(11), CorpusChange::Writes(unrelated)), Ok(None));
        assert_eq!(publisher.published().at(), Version(10));
        let extra = CorpusDelta { documents: 1, length: 10, frequencies: BTreeMap::new() };
        let next = publisher.apply(Version(12), CorpusChange::Writes(extra)).unwrap().unwrap();
        assert_eq!(next.at(), Version(12));
        assert_eq!(old.statistics([b"fox"]), TextStatistics { documents: 640, length: 6400, frequencies: vec![64] });
        assert_eq!(next.statistics([b"fox"]), TextStatistics { documents: 651, length: 6510, frequencies: vec![64] });
    }

    #[test]
    fn withdrawing_an_erased_term_republishes_inside_the_drift_bound() {
        let mut publisher = StatisticsPublisher::from_epoch(initial());
        let erased = CorpusDelta { documents: -1, length: -1, frequencies: BTreeMap::from([(b"fox".to_vec(), -1)]) };
        let next = publisher.apply(Version(11), CorpusChange::Erasure(erased)).unwrap().unwrap();
        assert_eq!(next.at(), Version(11));
        assert_eq!(next.statistics([b"fox"]).frequencies, [63]);
    }

    #[test]
    fn a_malformed_commit_cannot_partially_advance_the_corpus() {
        let mut publisher = StatisticsPublisher::from_epoch(initial());
        let incomplete = CorpusDelta { documents: -600, length: -600, frequencies: BTreeMap::new() };
        assert_eq!(publisher.apply(Version(11), CorpusChange::Writes(incomplete)), Err(EpochRefusal::InvalidCorpus));
        let touched_term = CorpusDelta { documents: 2, length: 20, frequencies: BTreeMap::from([(b"fox".to_vec(), 2)]) };
        let next = publisher.apply(Version(11), CorpusChange::Writes(touched_term)).unwrap().unwrap();
        assert_eq!(next.statistics([b"fox"]), TextStatistics { documents: 642, length: 6420, frequencies: vec![66] });
        assert_eq!(publisher.apply(Version(11), CorpusChange::Writes(CorpusDelta::default())), Err(EpochRefusal::OutOfOrder));
    }

    #[test]
    fn replay_from_a_checkpoint_preserves_drift_and_publishes_at_the_same_commit() {
        let mut writer = StatisticsPublisher::from_epoch(initial());
        let drift = || CorpusChange::Writes(CorpusDelta {
            documents: 10, length: 100, frequencies: BTreeMap::from([(b"fox".to_vec(), 1)]),
        });
        assert_eq!(writer.apply(Version(11), drift()), Ok(None));
        let mut replay = StatisticsPublisher::resume(writer.checkpoint()).unwrap();
        assert_eq!(replay.published().at(), Version(10));
        assert_eq!(replay.apply(Version(11), drift()), Err(EpochRefusal::OutOfOrder));
        let next = writer.apply(Version(12), drift()).unwrap().unwrap();
        assert_eq!(replay.apply(Version(12), drift()).unwrap(), Some(next));
        assert_eq!(replay.checkpoint(), writer.checkpoint());
    }

    #[test]
    fn replay_refuses_an_implicitly_removed_term_outside_the_published_box() {
        let checkpoint = StatisticsCheckpoint {
            published: initial(),
            live: StatisticsEpoch::from_summary(Version(11), 640, 6400, BTreeMap::new()).unwrap(),
        };
        assert!(matches!(StatisticsPublisher::resume(checkpoint), Err(EpochRefusal::InvalidCorpus)));
    }
}
