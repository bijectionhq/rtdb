use std::num::NonZeroU64;

use rtdb_types::{Anomaly, Result, Timestamp, kernel::Coord};

use crate::{Lsn, ResumeToken};

#[derive(Clone, Copy)]
pub(crate) enum IntakeStage {
    SnapshotRows(NonZeroU64),
    SnapshotEnd,
    Streaming,
}

impl IntakeStage {
    pub(crate) fn submission(self, lsn: Lsn) -> Result<(Coord, ResumeToken)> {
        let (ord, complete) = match self {
            Self::SnapshotRows(batch) if batch.get() < u64::MAX => (batch.get(), false),
            Self::SnapshotRows(_) => {
                return Err(Anomaly::fault(
                    "xtdb.postgres/snapshot-intake-exhausted",
                    "The PostgreSQL snapshot has exhausted its intake positions",
                ));
            }
            Self::SnapshotEnd => (u64::MAX, true),
            Self::Streaming => (0, true),
        };
        Ok((
            Coord {
                t: wal_order(lsn),
                ord,
            },
            ResumeToken::new(lsn, complete),
        ))
    }
}

fn wal_order(lsn: Lsn) -> Timestamp {
    Timestamp(lsn.0.cast_signed() ^ i64::MIN)
}

pub(crate) fn resume_from_intake(applied: Coord, token: &ResumeToken) -> Result<Lsn> {
    let completed = matches!(applied.ord, 0 | u64::MAX);
    if applied.t != wal_order(token.lsn) || token.snapshot_completed != completed {
        return Err(Anomaly::fault(
            "xtdb.postgres/source-token-mismatch",
            "The PostgreSQL resume token does not describe the applied intake position",
        ));
    }
    token.require_complete()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resume_orders_snapshot_batches_before_completion_and_future_wal() {
        let lsn = Lsn(i64::MAX as u64);
        let snapshot = |batch| {
            IntakeStage::SnapshotRows(NonZeroU64::new(batch).unwrap())
                .submission(lsn)
                .unwrap()
        };
        let (first, partial) = snapshot(1);
        let (second, _) = snapshot(2);
        let (end, complete) = IntakeStage::SnapshotEnd.submission(lsn).unwrap();
        let (next, wal) = IntakeStage::Streaming.submission(Lsn(lsn.0 + 1)).unwrap();
        assert!(first < second && second < end && end < next);
        assert_eq!(resume_from_intake(end, &complete).unwrap(), lsn);
        assert_eq!(resume_from_intake(next, &wal).unwrap(), Lsn(lsn.0 + 1));
        assert_eq!(
            resume_from_intake(first, &partial).unwrap_err().code,
            "xtdb.postgres/incomplete-snapshot"
        );
    }

    #[test]
    fn resume_refuses_a_token_for_another_wal_or_snapshot_position() {
        let (first, token) = IntakeStage::Streaming.submission(Lsn(40)).unwrap();
        let (later, _) = IntakeStage::Streaming.submission(Lsn(41)).unwrap();
        let mismatched = Coord { ord: 1, ..first };
        for position in [later, mismatched] {
            assert_eq!(
                resume_from_intake(position, &token).unwrap_err().code,
                "xtdb.postgres/source-token-mismatch"
            );
        }
        let final_batch = IntakeStage::SnapshotRows(NonZeroU64::MAX).submission(Lsn(40));
        assert_eq!(
            final_batch.unwrap_err().code,
            "xtdb.postgres/snapshot-intake-exhausted"
        );
    }
}
