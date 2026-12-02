use std::num::NonZeroU64;

use rtdb_format::envelope::intake::ExternalResume;
use rtdb_types::{Anomaly, Result, Timestamp, kernel::Coord};

use crate::{Lsn, ResumeToken};

#[derive(Clone, Copy)]
pub(crate) enum IntakeStage {
    SnapshotRows(NonZeroU64),
    SnapshotEnd,
    Streaming,
}

impl IntakeStage {
    pub(crate) fn submission(self, source: String, lsn: Lsn) -> Result<ExternalResume> {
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
        ExternalResume::new(
            source,
            Coord {
                t: wal_order(lsn),
                ord,
            },
            ResumeToken::new(lsn, complete).encode(),
        )
    }
}

fn wal_order(lsn: Lsn) -> Timestamp {
    Timestamp(lsn.0.cast_signed() ^ i64::MIN)
}

pub(crate) fn resume_from_intake(expected_source: &str, resume: &ExternalResume) -> Result<Lsn> {
    let token = ResumeToken::decode(resume.token())?;
    let applied = resume.coordinate();
    let completed = matches!(applied.ord, 0 | u64::MAX);
    if resume.source() != expected_source
        || applied.t != wal_order(token.lsn)
        || token.snapshot_completed != completed
    {
        return Err(Anomaly::fault(
            "xtdb.postgres/source-token-mismatch",
            "The PostgreSQL resume token does not describe the configured source and applied intake position",
        ));
    }
    token.require_complete()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOURCE: &str = "pg-slot";

    #[test]
    fn resume_orders_snapshot_batches_before_completion_and_future_wal() {
        let lsn = Lsn(i64::MAX as u64);
        let snapshot = |batch| {
            IntakeStage::SnapshotRows(NonZeroU64::new(batch).unwrap())
                .submission(SOURCE.into(), lsn)
                .unwrap()
        };
        let first = snapshot(1);
        let second = snapshot(2);
        let end = IntakeStage::SnapshotEnd
            .submission(SOURCE.into(), lsn)
            .unwrap();
        let next = IntakeStage::Streaming
            .submission(SOURCE.into(), Lsn(lsn.0 + 1))
            .unwrap();
        assert!(
            first.coordinate() < second.coordinate()
                && second.coordinate() < end.coordinate()
                && end.coordinate() < next.coordinate()
        );
        assert_eq!(resume_from_intake(SOURCE, &end).unwrap(), lsn);
        assert_eq!(resume_from_intake(SOURCE, &next).unwrap(), Lsn(lsn.0 + 1));
        assert_eq!(
            resume_from_intake(SOURCE, &first).unwrap_err().code,
            "xtdb.postgres/incomplete-snapshot"
        );
    }

    #[test]
    fn resume_refuses_a_token_for_another_wal_or_snapshot_position() {
        let first = IntakeStage::Streaming
            .submission(SOURCE.into(), Lsn(40))
            .unwrap();
        let later = IntakeStage::Streaming
            .submission(SOURCE.into(), Lsn(41))
            .unwrap()
            .coordinate();
        let mismatched = Coord {
            ord: 1,
            ..first.coordinate()
        };
        for position in [later, mismatched] {
            let substituted =
                ExternalResume::new(SOURCE.into(), position, first.token().to_vec()).unwrap();
            assert_eq!(
                resume_from_intake(SOURCE, &substituted).unwrap_err().code,
                "xtdb.postgres/source-token-mismatch"
            );
        }
        assert_eq!(
            resume_from_intake("other-slot", &first).unwrap_err().code,
            "xtdb.postgres/source-token-mismatch"
        );
        let final_batch =
            IntakeStage::SnapshotRows(NonZeroU64::MAX).submission(SOURCE.into(), Lsn(40));
        assert_eq!(
            final_batch.unwrap_err().code,
            "xtdb.postgres/snapshot-intake-exhausted"
        );
    }
}
