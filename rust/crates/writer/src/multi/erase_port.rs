//! What the erasure band's acts ask of the writer they run in, beside its own verbs (`refresh`, `head`, `transact`,
//! `tx_status`, `adapter_frame_digest`, `seal_predicate`): the handles they read and record through, and the log
//! scan a retry decides on.

use std::sync::Arc;

use rtdb_log::segment_log::{FindTxError, ScanError, segment_log_error};
use rtdb_fold_persisted::meta::erase_inflight::EraseInflight;
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::ObjectStore;
use rtdb_store::directory::{Cell, Db, registers::suspension::{SuspensionRecord, WriterAdmission}};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use rtdb_tx::log_entry::RecordLog;

use super::{erasure::ErasureView, flush::Publication};

/// The most log records a retry reads to learn whether an earlier attempt under its key committed; past it, the retry
/// cannot tell.
const ATTEMPT_SCAN_RECORDS: u64 = 1 << 16;

/// Passive: what an erase act reads of the database it runs in.
#[derive(Clone)]
pub struct EraseSite {
    pub store: Arc<dyn ObjectStore>,
    pub buffers: Arc<BufferPool>,
    pub domain: String,
    pub database: Uuid,
    /// How many of the database's erases may wait for their erase job before another is refused.
    pub erase_backlog: usize,
    pub erase_inflight: EraseInflight,
}

impl ErasureView<'_> {
    pub fn erase_site(&self) -> EraseSite {
        EraseSite {
            store: Arc::clone(&self.database.store),
            buffers: Arc::clone(&self.database.buffers),
            domain: self.database.options.domain.clone(),
            database: self.database.options.database,
            erase_backlog: self.database.options.erase_backlog,
            erase_inflight: self.database.options.erase_inflight,
        }
    }

    /// A new publication of this writer, which an erase act seals its own records in.
    pub fn erase_publication(&self) -> Publication {
        self.database.flush_read().publications().publication()
    }

    /// Checks `expected` against this writer's live cut under any held suspension before admitting an erase.
    pub async fn check_expected_head(&self, expected: Option<rtdb_tx::adapter_erase::ExpectedHead>) -> Result<()> {
        let cut = self.database.head().cut();
        let current_position = cut.basis.position();
        let current_time = (current_position > 0).then_some(cut.system_time.0);
        let db_bytes = self.database.options.database.into_bytes();
        let (head_version, placement, suspension_record) = match self.database.db_log.seat() {
            Some(seat) => {
                let head_version = seat.log.head().await.map_or(seat.epoch.0, |head| head.version.0);
                let cell = Cell::new(seat.log.db.cell.as_str());
                let pool = seat.log.db.pool.as_str().to_owned();
                let record = match self.database.options.domain_storage.directory_registers() {
                    Some(registers) => registers.suspensions().suspension(&cell, Db(self.database.options.database)).await?
                        .map(|record| record.value),
                    None => None,
                };
                (head_version, Some((pool, seat.log.db.cell.as_str().to_owned())), record)
            }
            None => (0, None, None),
        };
        let attach_placement = |mut error: Anomaly| {
            if let Some((pool, cell)) = &placement {
                error = error.with_context("pool", pool.as_str().into()).with_context("cell", cell.as_str().into());
            }
            error
        };
        let held = match &suspension_record {
            Some(SuspensionRecord::Suspending { scope, .. }) => {
                return Err(if expected.is_none() {
                    attach_placement(Anomaly::suspended(db_bytes, scope.writer_epoch, None))
                } else {
                    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/suspension-busy", "A suspension is deciding; retry")
                });
            }
            Some(record @ SuspensionRecord::Suspended { suspension, .. }) => {
                if expected.is_none() {
                    return Err(attach_placement(Anomaly::suspended(
                        db_bytes, suspension.scope.writer_epoch, Some((suspension.fence.position, suspension.fence.time_micros)),
                    )));
                }
                record.active_suspension_identity(Db(self.database.options.database))
            }
            Some(SuspensionRecord::Resuming { .. } | SuspensionRecord::Resumed { .. }) => None,
            None => match self.database.admission() {
                WriterAdmission::Suspended { scope, fence, .. } => {
                    if expected.is_none() {
                        return Err(attach_placement(Anomaly::suspended(
                            db_bytes, scope.writer_epoch, fence.map(|fence| (fence.position, fence.time_micros)),
                        )));
                    }
                    None
                }
                WriterAdmission::Serving { .. } => None,
            },
        };
        if let Some(expected) = expected
            && (expected.position != current_position || expected.time_micros != current_time)
        {
            let held = held.as_ref().zip(placement.as_ref()).map(|(held, (pool, cell))| {
                (held.scope.writer_epoch, held.retry_key.as_slice(), pool.as_str(), cell.as_str())
            });
            return Err(Anomaly::head_moved(db_bytes, current_position, current_time, head_version, held));
        }
        Ok(())
    }

    /// Whether the log holds a transaction under `key` committed above position `from`: `None` where it no longer holds
    /// every record above `from`, or more than [`ATTEMPT_SCAN_RECORDS`] lie above it.
    pub async fn committed_since(&self, key: &[u8], from: u64) -> Result<Option<bool>> {
        let (start, floor, head) = {
            let state = self.database.state();
            // Below the stream's first record, the log may not hold every record above `from`.
            let Some(start) = state.stream.lsn(rtdb_value::position::Version(from)) else { return Ok(None) };
            (start, state.log_floor, state.head)
        };
        if start < floor || head.0.saturating_sub(start.0) > ATTEMPT_SCAN_RECORDS { return Ok(None); }
        if start >= head { return Ok(Some(false)); }
        let first = logkeeper_contract::Lsn(start.0 + 1);
        let found = self.database.db_log.find_tx(first..=head, |at, bytes| {
            if let rtdb_format::log_record::Record::Tx { payload, .. } = self.database.db_log.decode(at, bytes)?.record
                && let rtdb_tx::transact::TransactionRecord::Tx(tx) = rtdb_tx::transact::TransactionRecord::decode(&payload)?
            {
                return Ok(tx.receipt().key == key);
            }
            Ok(false)
        }).await;
        committed_attempt(found)
    }
}

fn committed_attempt(found: std::result::Result<Option<logkeeper_contract::Lsn>, FindTxError>) -> Result<Option<bool>> {
    match found {
        Ok(at) => Ok(Some(at.is_some())),
        Err(FindTxError::Scan(ScanError::Trimmed { .. } | ScanError::Gap | ScanError::Regressed)) => Ok(None),
        Err(FindTxError::Scan(ScanError::Read(error))) => Err(segment_log_error(error)),
        Err(FindTxError::Predicate(error)) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::Lsn;
    use rtdb_log::SegmentLogError;

    use super::*;

    #[test]
    fn record_scan_erase_retry_requires_a_complete_absence() {
        assert_eq!(committed_attempt(Ok(Some(Lsn(3)))).unwrap(), Some(true));
        assert_eq!(committed_attempt(Ok(None)).unwrap(), Some(false));
        for error in [ScanError::Trimmed { floor: Lsn(3) }, ScanError::Gap, ScanError::Regressed] {
            assert_eq!(committed_attempt(Err(FindTxError::Scan(error))).unwrap(), None);
        }
        let read = committed_attempt(Err(FindTxError::Scan(ScanError::Read(SegmentLogError::Unavailable))));
        assert_eq!(read.unwrap_err().code, "rtdb/log-unavailable");
        let predicate = rtdb_value::error::Anomaly::fault("test/predicate", "A malformed transaction");
        assert_eq!(committed_attempt(Err(FindTxError::Predicate(predicate))).unwrap_err().code, "test/predicate");
    }
}
