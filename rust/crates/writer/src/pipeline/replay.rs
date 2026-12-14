//! Schedule replay under the writer's I/O class and install or withdraw the applied prefix.

use std::sync::Arc;

use logkeeper_contract::{Head, Lsn};
use rtdb_log::{DatabaseLog, segment_log::SegmentLog};
use rtdb_unit_store::{IoClass, ReadContext};
use rtdb_tx::replay::{Committed, ReplayError};
use rtdb_value::error::{Anomaly, ConflictKind, FaultKind, InterruptedKind, Kind, Result};

use super::{WriterCore, seat::{Health, WriterMode}};

/// What a refresh does when the keepers report this writer's segment fenced.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Refresh {
    /// Withdraws the writer: a successor fenced the seat.
    Read,
    /// Before a mutating serial transaction: a serving writer on an empty segment the head register still names keeps
    /// its seat, since `Query` cannot tell keeper expiry (`Slot::Tombstone`) from a successor's pre-CAS fence there.
    /// The upcoming append settles the cause: `Definite(Expired)` refuses `rtdb/segment-expired` without withdrawing
    /// the writer, `Definite(Fenced)` withdraws it.
    Write,
}

impl WriterCore {
    pub async fn refresh(&mut self) -> Result<()> {
        self.refresh_as(Refresh::Read).await
    }

    /// Refreshes before a mutating serial transaction ([`Refresh::Write`]).
    pub(crate) async fn refresh_for_write(&mut self) -> Result<()> {
        self.refresh_as(Refresh::Write).await
    }

    async fn refresh_as(&mut self, purpose: Refresh) -> Result<()> {
        Box::pin(async move {
        let purpose = if self.seat.phase.serving().is_some() { purpose } else { Refresh::Read };
        // Opened from a Cold head with no seat: its root is its whole state, and there is no tail to ask the log for.
        if self.db_log.seat().is_none() && self.seat.phase.ready().is_some() {
            return self.erasure_work().refresh_ledgers().await;
        }
        match self.replay(None).await {
            // A successor fenced the seat: this database keeps the prefix it has and no longer writes.
            Err(error) if error.is(&Kind::Conflict(ConflictKind::Fenced)) && self.seat.phase.prefix().is_some() => {
                if purpose == Refresh::Read || !self.seat_holds_empty_head().await {
                    self.writes().withdraw_writer();
                }
            }
            replayed => replayed?,
        }
        self.erasure_work().refresh_ledgers().await?;
        if self.seat.phase.writer().is_some_and(|writer| self.state().epoch > writer.writer_epoch.epoch) {
            self.writes().withdraw_writer();
        }
        Ok(())
        }).await
    }

    /// Whether the head register still names this seat's current segment and nothing was applied on it yet.
    async fn seat_holds_empty_head(&self) -> bool {
        let Some(seat) = self.db_log.seat() else { return false };
        let Some(state) = self.seat.phase.prefix() else { return false };
        let segment = seat.segment();
        if state.head >= segment.genesis.base {
            return false;
        }
        matches!(
            seat.log.head().await,
            Ok(head) if matches!(head.value, Head::Hot { segment: id, .. } if id == segment.id)
        )
    }

    pub(super) async fn catch_up(&mut self, end: Lsn) -> Result<()> {
        self.replay(Some(end)).await
    }




    async fn replay(&mut self, end: Option<Lsn>) -> Result<()> {
        Box::pin(async move {
        self.require_quarantine_clear().await?;
        if end.is_none()
            && self.seat.phase.serving().is_some()
            && let Some(state) = self.seat.phase.prefix()
        {
            match state.verify_unchanged_head(&self.db_log).await {
                Ok(true) => return Ok(()),
                Ok(false) => (),
                Err(error) if matches!(error.kind, Kind::Fault(FaultKind::Regressed) | Kind::Interrupted(InterruptedKind::Equivocated)) => return Err(self.fail_regressed(error)),
                Err(error) => return Err(error),
            }
        }
        // A cancelled replay drops the prefix and its writer together.
        let (previous, occupant) = self.seat.phase.take_prefix();
        let class = if occupant.as_ref().is_some_and(|occupant| occupant.mode == WriterMode::Serving) {
            IoClass::Foreground
        } else {
            IoClass::Replay
        };
        let mut catalogs = self.catalogs.clone();
        catalogs.store = std::sync::Arc::new(catalogs.store.with_read_context(&ReadContext::new(class)));
        let result = match end {
            Some(end) => Committed::read_through(&self.db_log, &catalogs, self.options.adapter_receipt_retention, end, previous).await,
            None => Committed::read_head(&self.db_log, &catalogs, self.options.adapter_receipt_retention, previous).await,
        };
        let replayed = match result {
            Ok(replayed) => replayed,
            Err(error) => {
                let error = self.keep_replayed(error);
                self.seat.phase.reoccupy(occupant);
                return Err(error);
            }
        };
        if let Err(error) = self.require_quarantine_clear().await {
            self.seat.phase.reoccupy(occupant);
            return Err(error);
        }
        self.install_committed(replayed);
        self.seat.phase.reoccupy(occupant);
        Ok(())
        }).await
    }

    fn keep_replayed(&mut self, error: ReplayError) -> Anomaly {
        match error {
            ReplayError::Extension { kind, resume, .. } => {
                self.seat.phase.install(*resume);
                self.publish_exact_mirror();
                kind.anomaly()
            }
            ReplayError::Failed { error, resume } => {
                // Without a resumable prefix the writer is not put back.
                self.seat.phase.fail(|_| resume.map_or(Health::Unloaded, |resume| Health::Ready(*resume)));
                self.publish_exact_mirror();
                if error.is(&Kind::Interrupted(InterruptedKind::Equivocated)) { return self.fail_regressed(error); }
                error
            }
            ReplayError::Regressed(error) => self.fail_regressed(error),
        }
    }

    /// Records that the log moved backwards, withdraws the writer and
    /// returns the fault. The fault is sticky.
    fn fail_regressed(&mut self, error: Anomaly) -> Anomaly {
        tracing::error!(database = %self.options.database, code = %error.code.name,
            "{}", error.message.as_deref().unwrap_or(""));
        self.seat.phase.fail(|prefix| Health::Regressed { error: error.clone(), prefix });
        self.clear_exact_mirror();
        error
    }
}
