//! Evidence retained by a completed restore.

use super::*;
use rtdb_value::coord::Lsn;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreReceipt {
    pub predecessor: ServingScope,
    pub successor: ServingScope,
    pub restored: Option<RestoredCut>,
    /// Physical position of a stamped no-op restore.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker_home_lsn: Option<rtdb_value::coord::Lsn>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoredCut {
    pub mark: crate::lifecycle::restore_points::RestoreMark,
    pub source_through: Lsn,
    pub source_root: [u8; 32],
    pub proof: rtdb_history::lineage::restore::RestoreCutProof,
    pub marker: rtdb_history::lineage::restore::RestoredCutSeal,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sealed_restore: Vec<u8>,
}

impl RestoredCut {
    /// The physical successor of the authenticated source checkpoint.
    pub(crate) fn marker_lsn(&self) -> rtdb_value::error::Result<Lsn> {
        rtdb_log::segment_log::next(logkeeper_contract::Lsn(self.source_through.0)).map(|lsn| Lsn(lsn.0))
    }
}
