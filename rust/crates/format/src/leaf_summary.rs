use rtdb_value::timestamp::Timestamp;
use crate::trie::{TemporalSummary, reach_step::Extent};

impl TemporalSummary {
    /// The bounds of the times of a page of a file, or none where the file does not record each of them.
    pub fn of_leaf(times: &crate::LeafTimes) -> Option<Self> {
        let Extent { valid, system } = times.extent()?;
        Some(Self {
            min_valid_from: Timestamp(valid.0), max_valid_to: Timestamp(valid.1),
            min_system_from: Timestamp(system.0), max_system_from: Timestamp(system.1),
        })
    }
}
