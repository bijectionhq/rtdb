//! Resumes Home replay once the authenticated catalog selects the placed stream.

use std::time::Duration;

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::catalog::roots::Catalogs;
use rtdb_log::segment_log::{SegmentLog, log_record_regressed};
use rtdb_tx::replay::{Committed, ReplayError};

pub(super) async fn resume_home(
    log: &SegmentLog, catalogs: &Catalogs, retention: Duration, at: Lsn, through: Lsn, prefix: Committed,
) -> Result<Committed, ReplayError> {
    if !crate::catalog_admits_placement(&prefix.transactions.head().meta) {
        return Err(ReplayError::Extension { at, through, resume: Box::new(prefix) });
    }
    // The failed frame is the next unread position, or the applied position being reverified.
    if at > through || at != prefix.head && prefix.head.0.checked_add(1) != Some(at.0) {
        return Err(ReplayError::Regressed(log_record_regressed(at)));
    }
    Committed::read_through(log, catalogs, retention, through, Some(prefix)).await
}
