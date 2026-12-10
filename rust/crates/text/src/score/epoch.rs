//! Signed corpus changes and the checkpoint layout of pre-R50 roots.

use std::collections::BTreeMap;

use rtdb_value::coord::Version;
use serde::{Deserialize, Serialize};

use super::stability::CountBand;

/// Radius on each axis of the published corpus, with a minimum radius of one.
pub const STATISTICS_DIVISOR: i128 = 64;

/// The signed document and term deltas of one complete authorized commit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorpusDelta {
    pub documents: i128,
    pub length: i128,
    pub frequencies: BTreeMap<Vec<u8>, i128>,
}

/// An image from the corpus-wide epoch layout.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatisticsEpoch {
    at: Version,
    documents: i128,
    length: i128,
    frequencies: BTreeMap<Vec<u8>, i128>,
}

impl StatisticsEpoch {
    pub fn into_summary(self) -> CorpusDelta {
        CorpusDelta { documents: self.documents, length: self.length, frequencies: self.frequencies }
    }

    pub fn at(&self) -> Version { self.at }

    fn frequency(&self, term: &[u8]) -> i128 {
        self.frequencies.get(term).copied().unwrap_or_default()
    }

    fn valid(&self) -> bool {
        self.documents >= 0 && self.length >= 0 && (self.documents != 0 || self.length == 0)
            && self.frequencies.values().all(|frequency| (1..=self.documents).contains(frequency))
    }

    fn admits_drift(&self, documents: i128, length: i128) -> bool {
        within_statistics_band(self.documents, documents)
            && within_statistics_band(self.length, length)
            && (self.documents == 0) == (documents == 0)
            && (self.length == 0) == (length == 0)
    }
}

/// Whether a live count remains within the published statistics drift band.
pub fn within_statistics_band(center: i128, live: i128) -> bool {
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
    pub fn into_images(self) -> (StatisticsEpoch, StatisticsEpoch) { (self.published, self.live) }

    pub fn valid(&self) -> bool {
        let Self { published, live } = self;
        published.valid() && live.valid() && live.at >= published.at
            && (live.at != published.at || live == published)
            && published.admits_drift(live.documents, live.length)
            && published.frequencies.keys().chain(live.frequencies.keys())
                .all(|term| within_statistics_band(published.frequency(term), live.frequency(term)))
    }
}
