//! Schedule replay under the writer's I/O class and install or withdraw the applied prefix.

use std::sync::Arc;

use logkeeper_contract::{Head, Lsn};
use rtdb_log::{DatabaseLog, segment_log::SegmentLog};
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
        match self.replay(None, None).await {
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
        match self.replay(None, None).await {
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
        self.replay(Some(end), None).await
    }

    pub(super) async fn catch_up_first_open(&mut self, log: &DatabaseLog, end: Lsn) -> Result<()> {
        let aligned_opening = !self.state().transactions.head().meta.placed();
        self.replay(Some(end), aligned_opening.then_some(log)).await
    }

    pub(super) async fn check_placed_open(
        &self, log: &DatabaseLog, home: Option<&SegmentLog>, state: &Committed, through: Lsn,
    ) -> Result<()> {
        if state.transactions.head().meta.placed() {
            self.plane().scan_first_open(self, log, home, state, through).await?;
        }
        Ok(())
    }

    /// Aligned replay checks schema admissions as it folds the tail.
    /// Once the admitted runtime takes over, check the selected physical prefix before it replays the extension.
    pub(super) async fn check_opening_handoff(
        &self, log: &DatabaseLog, home: &SegmentLog, replay: &std::result::Result<Committed, ReplayError>,
    ) -> Result<()> {
        if let Err(ReplayError::Extension { through, resume, .. }) = replay {
            self.check_placed_open(log, Some(home), resume, *through).await?;
        }
        Ok(())
    }

    async fn replay(&mut self, end: Option<Lsn>, aligned_opening: Option<&DatabaseLog>) -> Result<()> {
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
        let placed_replay = Some(Arc::new(self.options.database_runtimes.clone()) as Arc<dyn rtdb_tx::replay::SelectPlacedReplay>);
        let result = match end {
            Some(end) => Committed::read_through(&self.db_log, &catalogs, self.options.adapter_receipt_retention, end, previous, placed_replay).await,
            None => Committed::read_head(&self.db_log, &catalogs, self.options.adapter_receipt_retention, previous, placed_replay).await,
        };
        if let Some(log) = aligned_opening {
            if let Err(error) = self.check_opening_handoff(log, &self.db_log, &result).await {
                self.write_state.writer = writer;
                return Err(error);
            }
        }
        let result = self.options.database_runtimes.resume_extension(
            &mut self.db_log, &self.base_protection, &catalogs, self.options.adapter_receipt_retention, result,
        ).await;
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
    pub(super) runtimes: crate::runtime::DatabaseRuntimes,
    pub(super) protection: std::sync::Arc<crate::record_protection::LogRecordProtection>,
}

#[async_trait::async_trait]
impl rtdb_tx::follower::ReplayHandover for FollowerReplay {
    fn replay_selector(&self) -> Option<Arc<dyn rtdb_tx::replay::SelectPlacedReplay>> {
        Some(Arc::new(self.runtimes.clone()))
    }

    async fn resume(
        &self, log: &mut rtdb_log::segment_log::SegmentLog, catalogs: &rtdb_fold_persisted::catalog::roots::Catalogs,
        retention: std::time::Duration, at: Lsn, through: Lsn, kind: rtdb_log::segment_log::ExtensionKind, prefix: Committed,
    ) -> std::result::Result<Committed, ReplayError> {
        self.runtimes.resume_extension(log, &self.protection, catalogs, retention,
            Err(ReplayError::Extension { at, through, kind, resume: Box::new(prefix) }),
        ).await
    }
}
