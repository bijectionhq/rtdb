//! The adapter's submit and handoff: the entry points a route calls, over this database's ordered transaction pipeline.
//!
//! A submission is one adapter operation under its principal-scoped key, so an identical retry returns the original
//! receipt. It applies only while the writer binding's epoch is this database's writer epoch at the ordered append:
//! the check runs under the database's lock, and the append itself is fenced by the keepers under that writer epoch.

use rtdb_log::{fenced_end, no_writer};
use rtdb_log::write_anomaly;
use logkeeper_contract::Refusal;
use rtdb_log::writer_seal::WriterSeal;
use rtdb_tx::transact::{Receipt, Transact};
use rtdb_tx::adapter_request::AdapterHandoff;
use rtdb_tx::adapter_request::{self as adapter, AdapterWriter};
use rtdb_value::error::{ADAPTER_FENCED, Anomaly, AnomalyCategory, Result};


use super::{writer::{Writes, WriteView}, Role, seat::SeatLifecycle};

pub(super) fn fenced(current: Option<u64>) -> Anomaly {
    let error = Anomaly::new(AnomalyCategory::Conflict, ADAPTER_FENCED, "The adapter writer binding was superseded");
    match current {
        Some(epoch) => error.with_context("epoch", epoch.into()),
        None => error,
    }
}

fn frame_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.adapter/frame-unavailable", "The log no longer retains the frame at the cut")
}

impl SeatLifecycle<'_> {
    /// Hands the writer epoch off from `from_epoch`, or the current epoch when none is named: flushes and publishes
    /// the head, fences this writer's own segment as [`SeatLifecycle::fence_for_move`] does, then withdraws this
    /// database's writer so no submission bound to the departing epoch applies here again. The successor seals its
    /// epoch through the cell lifecycle, as [`AdapterHandoff`] describes; the fence lets its seal land at once rather
    /// than after the keepers find this writer silent. The database is then [`crate::SeatStatus::handed_off`].
    pub async fn adapter_handoff(&mut self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.database.refresh().await?;
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        let epoch = match self.database.role() {
            Role::Writer(current) => current.0,
            Role::Follower => return Err(no_writer()),
        };
        if from_epoch.is_some_and(|from| from != epoch) {
            return Err(fenced(Some(epoch)));
        }
        self.database.flush_writer().park().await?;
        let seat = self.database.db_log.seat().cloned().ok_or_else(no_writer)?;
        seat.stand().mark_fenced();
        fenced_end(seat.log.verifier.as_ref(), &seat.segment(),
            seat.log.maintenance.fence(&seat.segment()).await.map_err(write_anomaly)?)?;
        let cut = self.database.head().cut();
        let version = super::seat::seat_version(&seat).await?.0;
        let last_writer = seat.segment().genesis.writer;
        self.database.seat.epoch = None;
        self.database.writes().withdraw_writer();
        self.database.seat.mark_handed_off();
        Ok(AdapterHandoff { epoch, cut, version, last_writer })
    }
}

impl Writes<'_> {
    /// The writer this database appends as, for an exchange to bind; refuses `rtdb/no-writer` on a follower.
    /// The binding precedes every submit it carries and reads none of them, so it admits the erasure kind, the least a
    /// submit may be: a suspended database binds, and each submit is then admitted by the kind its own decoded
    /// operations make it (`transact_kind` at `WriteView::admit`), so a write is refused `rtdb/suspended` and an
    /// erase-only submit is recorded.
    pub async fn adapter_writer(&mut self) -> Result<AdapterWriter> {
        self.database.refresh().await?;
        self.database.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;
        match self.database.role() {
            Role::Writer(epoch) => Ok(AdapterWriter { db_log: rtdb_budget::kernel::log_database_id(self.database.database_id()), epoch: epoch.0 }),
            Role::Follower => Err(no_writer()),
        }
    }

    /// Resolves one submission by `principal` under the writer epoch its exchange bound.
    /// Refuses [`ADAPTER_FENCED`] once that epoch no longer holds this database's writer epoch.
    pub async fn adapter_submit(&mut self, epoch: u64, principal: [u8; 32], submit: adapter::Submit) -> Result<Receipt> {
        self.database.refresh().await?;
        self.database.write_view().require_adapter_epoch(epoch)?;
        self.transact(&Transact::adapter(principal, submit)).await
    }
}

impl WriteView<'_> {
    /// The authenticated hiding digest of the frame at this cut.
    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        let state = self.database.state();
        let at = state.stream.lsn(rtdb_value::coord::Version(position)).ok_or_else(frame_unavailable)?;
        if at > state.head { return Err(frame_unavailable()); }
        self.cut_evidence(at, None).await?.map(|(digest, _)| digest).ok_or_else(frame_unavailable)
    }

    /// The writer's seal of the committed tip, signed now under its segment's key: no keeper is asked. `None` on a
    /// database whose writer this node does not hold.
    pub async fn tip_seal(&self) -> Result<Option<WriterSeal>> {
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let genesis = seat.segment().genesis;
        let head = self.database.state().head;
        if head < genesis.base {
            return Ok(Some(WriterSeal { genesis, seal: None }));
        }
        let seal = seat.writer.committed_seal(head).await
            .map_err(|error| rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error)))?;
        Ok(Some(WriterSeal { genesis, seal: Some(seal) }))
    }

    /// The seal of the batch holding the cut at version `position`, with the genesis needed to verify it after a drop.
    pub async fn exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        let at = self.cut_lsn(position)?;
        let Some(seat) = self.database.db_log.seat() else { return Ok(self.kept_cut(at).await?.map(|(_, seal)| seal)); };
        if at > self.database.state().head {
            return Ok(None);
        }
        let stand = seat.stand();
        let Some(holding) = stand.newest_first().find(|segment| at >= segment.genesis.base) else { return Ok(self.kept_cut(at).await?.map(|(_, seal)| seal)); };
        let sealed = |seal| Ok(Some(WriterSeal { genesis: holding.genesis.clone(), seal: Some(seal) }));
        let failed = |error| Err(rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error)));
        match seat.writer.committed_seal_holding(at).await {
            Ok(seal) => return sealed(seal),
            Err(Refusal::NotFound | Refusal::Needed { .. } | Refusal::Uncommitted { .. } | Refusal::Fenced | Refusal::NotWriter) => {}
            Err(error) => return failed(error),
        }
        match seat.log.segments.seal_holding(holding, at).await {
            Ok(seal) => sealed(seal),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(self.kept_cut(at).await?.map(|(_, seal)| seal)),
            Err(error) => failed(error),
        }
    }

    /// The receipt supplies the original batch position for both the live lookup and the packed archive.
    pub(super) async fn adapter_exact_seal(&self, receipt: &Receipt) -> Result<Option<WriterSeal>> {
        if !matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })) {
            return Ok(None);
        }
        let seal = self.original_cut_seal(receipt.basis.position()).await?;
        if !receipt.replayed && seal.is_none() {
            return Err(Anomaly::fault("rtdb.adapter/submit-unsealed", "An adapter submit did not end its own batch, so its writer cannot seal it"));
        }
        Ok(seal)
    }

    fn require_adapter_epoch(&self, epoch: u64) -> Result<()> {
        match self.database.role() {
            Role::Writer(current) if current.0 == epoch => Ok(()),
            Role::Writer(current) => Err(fenced(Some(current.0))),
            Role::Follower => Err(fenced(None)),
        }
    }
}

/// The most log records a retry reads to learn whether an earlier attempt under its key committed; past it, the retry
/// cannot tell.
const ATTEMPT_SCAN_RECORDS: u64 = 1 << 16;

/// Passive: what an erase act reads of the database it runs in.
#[derive(Clone)]
pub struct EraseSite {
    pub store: std::sync::Arc<dyn rtdb_unit_store::ObjectStore>,
    pub buffers: std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    pub domain: String,
    pub database: uuid::Uuid,
    /// How many of the database's erases may wait for their erase job before another is refused.
    pub erase_backlog: usize,
    pub erase_inflight: rtdb_fold_core::erasure::EraseInflight,
}

impl super::erasure::ErasureView<'_> {
    pub fn erase_site(&self) -> EraseSite {
        EraseSite {
            store: std::sync::Arc::clone(&self.database.store),
            buffers: std::sync::Arc::clone(&self.database.buffers),
            domain: self.database.options.domain.clone(),
            database: self.database.options.database,
            erase_backlog: self.database.options.erase_backlog,
            erase_inflight: self.database.options.erase_inflight,
        }
    }

    /// A new publication of this writer, which an erase act seals its own records in.
    pub fn erase_publication(&self) -> super::flush::Publication {
        self.database.flush_read().publications().publication()
    }

    /// Checks `expected` against this writer's live cut under any held suspension before admitting an erase.
    pub async fn check_expected_head(&self, expected: Option<rtdb_tx::adapter_erase::ExpectedHead>) -> Result<()> {
        use super::grant::WriterAdmission;
        let cut = self.database.head().cut();
        let current_position = cut.basis.position();
        let current_time = (current_position > 0).then_some(cut.system_time.0);
        let db_bytes = self.database.options.database.into_bytes();
        let (head_version, placement) = match self.database.db_log.seat() {
            Some(seat) => {
                let head_version = seat.log.head().await.map_or(seat.epoch.0, |head| head.version.0);
                let pool = seat.log.db.pool.as_str().to_owned();
                (head_version, Some((pool, seat.log.db.cell.as_str().to_owned())))
            }
            None => (0, None),
        };
        let attach_placement = |mut error: Anomaly| {
            if let Some((pool, cell)) = &placement {
                error = error.with_context("pool", pool.as_str().into()).with_context("cell", cell.as_str().into());
            }
            error
        };
        match self.database.admission() {
            WriterAdmission::Suspended { scope, fence: None, .. } => {
                return Err(if expected.is_none() {
                    attach_placement(Anomaly::suspended(db_bytes, scope.writer_epoch, None))
                } else {
                    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/suspension-busy", "A suspension is deciding; retry")
                });
            }
            WriterAdmission::Suspended { scope, fence: Some(fence), .. } => {
                if expected.is_none() {
                    return Err(attach_placement(Anomaly::suspended(
                        db_bytes, scope.writer_epoch, Some((fence.position, fence.time_micros)),
                    )));
                }
            }
            WriterAdmission::Serving { .. } => {}
        }
        if let Some(expected) = expected
            && (expected.position != current_position || expected.time_micros != current_time)
        {
            return Err(Anomaly::head_moved(db_bytes, current_position, current_time, head_version, None));
        }
        Ok(())
    }

    /// Whether the log holds a transaction under `key` committed above position `from`: `None` where it no longer holds
    /// every record above `from`, or more than [`ATTEMPT_SCAN_RECORDS`] lie above it.
    pub async fn committed_since(&self, key: &[u8], from: u64) -> Result<Option<bool>> {
        use rtdb_tx::log_entry::RecordLog;
        let (start, floor, head) = {
            let state = self.database.state();
            // Below the stream's first record, the log may not hold every record above `from`.
            let Some(start) = state.stream.lsn(rtdb_value::coord::Version(from)) else { return Ok(None) };
            (start, state.log_floor, state.head)
        };
        if start < floor || head.0.saturating_sub(start.0) > ATTEMPT_SCAN_RECORDS { return Ok(None); }
        if start >= head { return Ok(Some(false)); }
        let first = logkeeper_contract::Lsn(start.0 + 1);
        let found = self.database.db_log.find_tx(first..=head, |at, bytes| {
            if let Some(batch) = self.database.db_log.decode(at, bytes)?.sections
                .decode_section::<rtdb_fold_persisted::sections::TxBatch>()?
                && let rtdb_tx::transact::TransactionRecord::Tx(tx) = rtdb_tx::transact::TransactionRecord::decode(&batch.payload)?
            {
                return Ok(tx.receipt().key == key);
            }
            Ok(false)
        }).await;
        committed_attempt(found)
    }
}

fn committed_attempt(
    found: std::result::Result<Option<logkeeper_contract::Lsn>, rtdb_log::segment_log::FindTxError>,
) -> Result<Option<bool>> {
    use rtdb_log::segment_log::{FindTxError, ScanError, segment_log_error};
    match found {
        Ok(at) => Ok(Some(at.is_some())),
        Err(FindTxError::Scan(ScanError::Trimmed { .. } | ScanError::Gap | ScanError::Regressed)) => Ok(None),
        Err(FindTxError::Scan(ScanError::Read(error))) => Err(segment_log_error(error)),
        Err(FindTxError::Predicate(error)) => Err(error),
    }
}

#[cfg(test)]
mod erase_attempt_tests {
    use logkeeper_contract::Lsn;
    use rtdb_log::{SegmentLogError, segment_log::{FindTxError, ScanError}};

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
