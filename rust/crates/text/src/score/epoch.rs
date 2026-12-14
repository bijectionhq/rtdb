//! Signed corpus changes and the publication drift band.

use std::collections::BTreeMap;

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

/// Whether a live count remains within the published statistics drift band.
pub fn within_statistics_band(center: i128, live: i128) -> bool {
    CountBand::around(center, STATISTICS_DIVISOR).contains(live)
}
