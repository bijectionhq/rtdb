//! The adapter's submit and handoff: the entry points a route calls, over this database's ordered transaction pipeline.
//!
//! A submission is one adapter operation under its principal-scoped key, so an identical retry returns the original
//! receipt. It applies only while the writer binding's epoch is this database's writer epoch at the ordered append:
//! the check runs under the database's lock, and the append itself is fenced by the keepers under that writer epoch.

use rtdb_log::{fenced_end, no_writer};
use rtdb_log::write_anomaly;
use logkeeper_contract::{Lsn, Refusal};
use rtdb_types::writer_seal::WriterSeal;
use rtdb_tx::transact::{Receipt, Transact};
use rtdb_types::adapter::AdapterHandoff;
use rtdb_types::adapter::{self, AdapterWriter};
use rtdb_types::{ADAPTER_FENCED, Anomaly, AnomalyCategory, Result};


use super::{pipeline::{Writes, WriteView}, Role, seat::{SeatLifecycle, Seating}};

fn fenced(current: Option<u64>) -> Anomaly {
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
        self.database.require_admitted(false)?;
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
        self.database.seat_state.epoch = None;
        self.database.writes().withdraw_writer();
        self.database.seat_state.seating = Seating::HandedOff;
        Ok(AdapterHandoff { epoch, cut, version, last_writer })
    }
}

impl Writes<'_> {
    /// The writer this database appends as, for an exchange to bind; refuses `rtdb/no-writer` on a follower, and
    /// `rtdb/suspended` while the database is suspended.
    pub async fn adapter_writer(&mut self) -> Result<AdapterWriter> {
        self.database.refresh().await?;
        self.database.require_admitted(false)?;
        match self.database.role() {
            Role::Writer(epoch) => Ok(AdapterWriter { db_log: adapter::log_database_id(self.database.database_id()), epoch: epoch.0 }),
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
    /// The digest named by the applied adapter receipt at `position`, or the stored frame for other cuts.
    /// Reads the archived digest when the segment has been dropped.
    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        let state = self.database.state();
        let lsn = state.coordinates.lsn(position)?;
        if lsn > state.head { return Err(frame_unavailable()); }
        if lsn < state.log_floor || self.database.db_log.seat().is_none() {
            return self.kept_cut(position).await?.map(|(digest, _)| digest).ok_or_else(frame_unavailable);
        }
        let page = self.database.db_log.read(lsn).await.map_err(rtdb_log::db_log::db_log_error)?;
        let (_, bytes) = page.records.into_iter().find(|(at, _)| *at == lsn).ok_or_else(frame_unavailable)?;
        self.frame_digest(lsn, &bytes)
    }

    pub(super) fn frame_digest(&self, _at: Lsn, bytes: &[u8]) -> Result<[u8; 32]> {
        rtdb_tx::log_entry::frame_evidence(bytes).map(|(digest, _)| digest)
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
            .map_err(|error| rtdb_log::db_log::db_log_error(rtdb_log::db_log::log_error(error)))?;
        Ok(Some(WriterSeal { genesis, seal: Some(seal) }))
    }

    /// The seal of the batch holding `position`, with the genesis needed to verify it after a drop.
    pub async fn exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        let Some(seat) = self.database.db_log.seat() else { return Ok(self.kept_cut(position).await?.map(|(_, seal)| seal)); };
        let at = Lsn(position);
        if at > self.database.state().head {
            return Ok(None);
        }
        let stand = seat.stand();
        let Some(holding) = stand.newest_first().find(|segment| at >= segment.genesis.base) else { return Ok(self.kept_cut(position).await?.map(|(_, seal)| seal)); };
        let sealed = |seal| Ok(Some(WriterSeal { genesis: holding.genesis.clone(), seal: Some(seal) }));
        let failed = |error| Err(rtdb_log::db_log::db_log_error(rtdb_log::db_log::log_error(error)));
        match seat.writer.committed_seal_holding(at).await {
            Ok(seal) => return sealed(seal),
            Err(Refusal::NotFound | Refusal::Needed { .. } | Refusal::Uncommitted { .. } | Refusal::Fenced | Refusal::NotWriter) => {}
            Err(error) => return failed(error),
        }
        match seat.log.reads.seal_holding(holding, at).await {
            Ok(seal) => sealed(seal),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(self.kept_cut(position).await?.map(|(_, seal)| seal)),
            Err(error) => failed(error),
        }
    }

    /// The receipt supplies the original batch position for both the live lookup and the packed archive.
    pub async fn adapter_seal(&self, receipt: &Receipt, exact: bool) -> Result<Option<WriterSeal>> {
        if !exact || !matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })) {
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
