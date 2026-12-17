use rtdb_value::{coord::Cut as Basis, error::{Anomaly, Result}};

use crate::replica::PushBatchNotification;

pub struct MultiFollowerProgress {
    pub applied_position: u64,
    pub retained_from: Basis,
    pub writer_head: Basis,
    pub writer_head_position: u64,
}

impl MultiFollowerProgress {
    pub fn selected(cut: Basis, writer_head: Basis, writer_head_position: u64) -> Result<Self> {
        let applied_position = cut.position();
        let retained_from = Basis::new(cut.database_id(), 0);
        if writer_head.database_id() != cut.database_id() || writer_head_position < applied_position {
            return Err(Anomaly::from_code(
                crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE,
                "The writer head does not cover the selected follower cut",
            ));
        }
        Ok(Self { applied_position, retained_from, writer_head, writer_head_position })
    }

    /// Selects follower progress directly from a quorum-authenticated [`PushBatchNotification`]
    /// once the follower has verified and applied `applied_cut` from Logkeeper.
    pub fn from_push(applied_cut: Basis, notification: &PushBatchNotification) -> Result<Self> {
        if !notification.proof.is_well_formed() {
            return Err(Anomaly::from_code(
                crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE,
                "Follower progress requires a quorum-authenticated push notification",
            ));
        }
        Self::selected(applied_cut, notification.cut, notification.cut.position())
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{Lsn, SegmentId};
    use rtdb_value::coord::{DatabaseId, WriterEpoch};

    use super::*;
    use crate::replica::QuorumProofRef;

    #[test]
    fn follower_progress_accepts_verified_push_covering_applied_cut() {
        let db = DatabaseId::from_log_number(17);
        let proof = QuorumProofRef::verified(SegmentId(4), WriterEpoch(2), [7; 32], 3).unwrap();
        let notif = PushBatchNotification::new(db, Lsn(9), Basis::new(db.0, 9), proof).unwrap();

        let progress = MultiFollowerProgress::from_push(Basis::new(db.0, 7), &notif).unwrap();
        assert_eq!(progress.applied_position, 7);
        assert_eq!(progress.writer_head_position, 9);
        assert_eq!(progress.writer_head, notif.cut);

        let err = MultiFollowerProgress::from_push(Basis::new(db.0, 10), &notif).err().unwrap();
        assert_eq!(err.code, crate::errors::FOLLOWER_PROGRESS_UNAVAILABLE);
    }
}
