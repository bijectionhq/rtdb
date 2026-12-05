//! Schedule replay under the writer's I/O class and install or withdraw the applied prefix.

use logkeeper_contract::Lsn;
use rtdb_unit_store::{IoClass, IoRegion};
use rtdb_tx::replay::{Committed, ReplayError};
use rtdb_value::error::{Anomaly, Result};

use super::{MultiDatabase, seat::Health};

impl MultiDatabase {
    pub async fn refresh(&mut self) -> Result<()> {
        Box::pin(async move {
        // Opened from a Cold head with no seat: its root is its whole state, and there is no tail to ask the log for.
        if self.db_log.seat().is_none() && self.seat.health.ready().is_some() {
            return self.erasure_work().refresh_ledgers().await;
        }
        match self.replay(None).await {
            // A successor fenced the seat: this database keeps the prefix it has and no longer writes.
            Err(error) if error.code == "rtdb/writer-fenced" && self.seat.health.prefix().is_some() => {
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
            match IoRegion::in_class(IoClass::Foreground, state.verify_unchanged_head(&self.db_log)).await {
                Ok(true) => return Ok(()),
                Ok(false) => (),
                Err(error) if error.code == "rtdb/log-regressed" || error.code == rtdb_log::WRITER_EQUIVOCATED => return Err(self.fail_regressed(error)),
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
        let replay = async {
            match end {
                Some(end) => Committed::read_through(&self.db_log, &self.catalogs, self.options.adapter_receipt_retention, end, previous).await,
                None => Committed::read_head(&self.db_log, &self.catalogs, self.options.adapter_receipt_retention, previous).await,
            }
        };
        let result = IoRegion::in_class(class, replay).await;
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
            ReplayError::Failed { error, resume } => {
                self.seat.health = resume.map_or(Health::Unloaded, |resume| Health::Ready(*resume));
                self.publish_exact_mirror();
                if error.code == rtdb_log::WRITER_EQUIVOCATED { return self.fail_regressed(error); }
                if self.seat.health.prefix().is_none() { self.writes().withdraw_writer(); }
                error
            }
            ReplayError::Regressed(error) => self.fail_regressed(error),
        }
    }

    /// Records that the log moved backwards, withdraws the writer and
    /// returns the fault. The fault is sticky.
    fn fail_regressed(&mut self, error: Anomaly) -> Anomaly {
        tracing::error!(database = %self.options.database, code = %error.code,
            "{}", error.message.as_deref().unwrap_or(""));
        self.seat.epoch = None;
        self.writes().withdraw_writer();
        let prefix = self.seat.health.take_ready();
        self.seat.health = Health::Regressed { error: error.clone(), prefix };
        self.clear_exact_mirror();
        error
    }
}
