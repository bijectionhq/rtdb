//! Evidence retained by a completed restore.

use super::*;
use rtdb_value::coord::Lsn;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreReceipt {
    pub predecessor: ServingScope,
    pub successor: ServingScope,
    pub restored: Option<RestoredCut>,
    /// The cut `C` of a restore in place of a database of more than one shard, and its time (SHARD-v2 R60 S7). Absent for a
    /// database of one shard, whose receipt keeps its bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut: Option<LossCut>,
    /// The interval of the version line the restore undid, and the owners with a write in it (R60 S7). Absent at one shard.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undone: Option<UndoneInterval>,
    /// Every cause of the one procedure that fixed the cut (R60 L7, S7): a restore to a time, or a named lost owner with its
    /// durable frontier and successor. Empty, and absent, at one shard.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cause: Vec<rtdb_history::lineage::Cause>,
    /// Physical LSN of the committed home marker of a restore of shards.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker_home_lsn: Option<rtdb_value::coord::Lsn>,
    /// The opening of the retained cut `C`, by the topology at `C` (SHARD decision 11.1): Home's frame at a cut before the
    /// first Place, the durable home Mark's certificate of the full cut from it on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub certificate: Option<rtdb_history::certificate::CutOpening>,
}

impl RestoreReceipt {
    /// Renders the keeper-confirmed receipt and physical marker of an in-place restore.
    pub fn from_in_place(scope: ServingScope, restored: rtdb_shard::RestoredShards) -> (Self, u64) {
        let marker = restored.marker.or(restored.stamped_head);
        let receipt = Self {
            predecessor: scope.clone(),
            successor: scope,
            restored: None,
            cut: restored.cut.map(|(cut, time)| LossCut { version: cut.0, time_micros: Some(time.0) }),
            undone: restored.undone.map(|(after, through, owners)| UndoneInterval { after: after.0, through: through.0, owners }),
            cause: restored.causes,
            marker_home_lsn: marker.map(|marker| Lsn(marker.0)),
            certificate: restored.certificate,
        };
        (receipt, marker.map_or(restored.restored.at, |marker| marker.0))
    }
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
