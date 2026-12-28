use rtdb_history::lineage::restore::RestoreScopeChange;
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};

/// A restore folded at `at`, the position of its `Restored` record, back to the batch at `position` at system time
/// `cap`: every batch in `(position, at)` reads as never written, and every file the catalog admitted before `at`
/// is read under the cap. The restored root is identified by its coverage and digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Restore {
    /// The version of the batch restored to (engine audit A9).
    pub position: u64,
    pub cap: Timestamp,
    /// The R127 instant assigned to the signed marker. Only a synthetic birth has no commit instant.
    pub marker_commit: Option<Timestamp>,
    /// The version of the `Restored` record.
    pub at: u64,
    /// The log position the restored root covers, its object name. It is compared with versions as the root's coverage,
    /// which is its frontier once a stream's versions leave its log positions (engine audit A9); at one aligned stream
    /// they are equal.
    pub through: u64,
    pub root: [u8; 32],
    pub scope_change: Option<RestoreScopeChange>,
    pub previous_marker: Option<u64>,
}
