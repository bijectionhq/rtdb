//! Schedule replay under the writer's I/O class and install or withdraw the applied prefix.

use logkeeper_contract::{Head, Lsn};
use rtdb_unit_store::{IoClass, ReadContext};
use rtdb_tx::replay::{Committed, ReplayError};
use rtdb_value::error::{Anomaly, ConflictKind, FaultKind, InterruptedKind, Kind, Result};

use super::{WriterCore, seat::Health};

impl WriterCore {
    pub async fn refresh(&mut self) -> Result<()> {
        Box::pin(async move {
        // Opened from a Cold head with no seat: its root is its whole state, and there is no tail to ask the log for.
        if self.db_log.seat().is_none() && self.seat.health.ready().is_some() {
            return self.erasure_work().refresh_ledgers().await;
        }
        match self.replay(None).await {
            // A successor fenced the seat: this database keeps the prefix it has and no longer writes.
            Err(error) if error.is(&Kind::Conflict(ConflictKind::Fenced)) && self.seat.health.prefix().is_some() => {
                self.seat.epoch = None;
                self.writes().withdraw_writer();
            }
            replayed => replayed?,
        }
        self.erasure_work().refresh_ledgers().await?;
        if self.write_state.writer.as_ref().is_some_and(|writer| self.state().epoch > writer.writer_epoch.epoch) {
            self.seat.epoch = None;
            self.writes().withdraw_writer();
        }
        Ok(())
        }).await
    }

    /// Refreshes before a mutating serial transaction.
    ///
    /// When an active, non-recovering writer sits on an empty segment that keepers report fenced
    /// while the head register still names that segment, `Query` cannot distinguish keeper expiry
    /// (`Slot::Tombstone`) from a successor's pre-CAS fence: keep the writer installed so the
    /// upcoming append settles the cause (`Definite(Expired)` refuses `rtdb/segment-expired`
    /// without withdrawing the writer; `Definite(Fenced)` withdraws it).
    pub(crate) async fn refresh_for_write(&mut self) -> Result<()> {
        Box::pin(async move {
        if self.write_state.writer.as_ref().is_none_or(|writer| writer.recovering) {
            return self.refresh().await;
        }
        if self.db_log.seat().is_none() && self.seat.health.ready().is_some() {
            return self.erasure_work().refresh_ledgers().await;
        }
        match self.replay(None).await {
            Err(error) if error.is(&Kind::Conflict(ConflictKind::Fenced)) && self.seat.health.prefix().is_some() => {
                if !self.seat_holds_empty_head().await {
                    self.seat.epoch = None;
                    self.writes().withdraw_writer();
                }
            }
            replayed => replayed?,
        }
        self.erasure_work().refresh_ledgers().await?;
        if self.write_state.writer.as_ref().is_some_and(|writer| self.state().epoch > writer.writer_epoch.epoch) {
            self.seat.epoch = None;
            self.writes().withdraw_writer();
        }
        Ok(())
        }).await
    }

    /// Whether the head register still names this seat's current segment and nothing was applied on it yet.
    async fn seat_holds_empty_head(&self) -> bool {
        let Some(seat) = self.db_log.seat() else { return false };
        let Some(state) = self.seat.health.prefix() else { return false };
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
            && self.write_state.writer.as_ref().is_some_and(|writer| !writer.recovering)
            && let Some(state) = self.seat.health.prefix()
        {
            match state.verify_unchanged_head(&self.db_log).await {
                Ok(true) => return Ok(()),
                Ok(false) => (),
                Err(error) if matches!(error.kind, Kind::Fault(FaultKind::Regressed) | Kind::Interrupted(InterruptedKind::Equivocated)) => return Err(self.fail_regressed(error)),
                Err(error) => return Err(error),
            }
        }
        let previous = self.seat.health.take_ready();
        // A cancelled replay drops the prefix and its writer together.
        let writer = self.write_state.writer.take();
        let class = if writer.as_ref().is_some_and(|writer| !writer.recovering) {
            IoClass::Foreground
        } else {
            IoClass::Replay
        };
        let mut catalogs = self.catalogs.clone();
        catalogs.store = std::sync::Arc::new(catalogs.store.with_read_context(&ReadContext::new(class)));
        let placed_replay = self.options.plane.placed_replay();
        let result = match end {
            Some(end) => Committed::read_through(&self.db_log, &catalogs, self.options.adapter_receipt_retention, end, previous, placed_replay).await,
            None => Committed::read_head(&self.db_log, &catalogs, self.options.adapter_receipt_retention, previous, placed_replay).await,
        };
        let result = match result {
            Err(ReplayError::Extension { at, through, kind, resume }) => {
                match self.options.plane.frame_agreement(&resume.transactions.head().meta) {
                    Some(_) => {
                        self.configure_frame_runtime(&resume.transactions.head().meta);
                        self.options.plane.continue_replay(&self.db_log, &catalogs, self.options.adapter_receipt_retention, at, through, kind, *resume).await
                    }
                    None => Err(ReplayError::Extension { at, through, kind, resume }),
                }
            }
            result => result,
        };
        self.write_state.writer = writer;
        let replayed = match result {
            Ok(replayed) => replayed,
            Err(error) => return Err(self.keep_replayed(error)),
        };
        self.require_quarantine_clear().await?;
        self.install_committed(replayed);
        Ok(())
        }).await
    }

    fn keep_replayed(&mut self, error: ReplayError) -> Anomaly {
        match error {
            ReplayError::Extension { kind, resume, .. } => {
                self.seat.health = Health::Ready(*resume);
                self.publish_exact_mirror();
                kind.anomaly()
            }
            ReplayError::Failed { error, resume } => {
                self.seat.health = resume.map_or(Health::Unloaded, |resume| Health::Ready(*resume));
                self.publish_exact_mirror();
                if error.is(&Kind::Interrupted(InterruptedKind::Equivocated)) { return self.fail_regressed(error); }
                if self.seat.health.prefix().is_none() { self.writes().withdraw_writer(); }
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
        self.seat.epoch = None;
        self.writes().withdraw_writer();
        let prefix = self.seat.health.take_ready();
        self.seat.health = Health::Regressed { error: error.clone(), prefix };
        self.clear_exact_mirror();
        error
    }
}

pub(super) struct FollowerReplay {
    pub(super) plane: std::sync::Arc<dyn crate::plane::Plane>,
    pub(super) protection: std::sync::Arc<crate::record_protection::LogRecordProtection>,
}

#[async_trait::async_trait]
impl rtdb_tx::follower::ReplayHandover for FollowerReplay {
    fn placed_replay(&self) -> Option<&'static dyn rtdb_tx::replay::PlacedReplay> {
        self.plane.placed_replay()
    }

    async fn resume(
        &self, log: &mut rtdb_log::segment_log::SegmentLog, catalogs: &rtdb_fold_persisted::catalog::roots::Catalogs,
        retention: std::time::Duration, at: Lsn, through: Lsn, kind: rtdb_log::segment_log::ExtensionKind, prefix: Committed,
    ) -> std::result::Result<Committed, ReplayError> {
        let Some(agreement) = self.plane.frame_agreement(&prefix.transactions.head().meta) else {
            return Err(ReplayError::Extension { at, through, kind, resume: Box::new(prefix) });
        };
        *log = log.clone().with_record_protection(std::sync::Arc::new(self.protection.with_agreement(agreement)));
        self.plane.continue_replay(log, catalogs, retention, at, through, kind, prefix).await
    }
}
