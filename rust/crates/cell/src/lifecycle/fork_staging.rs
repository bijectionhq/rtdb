use std::future::Future;

use rtdb_log::KeeperTime;
use rtdb_store::{register::Db, fork_upload::staging::{ForkStagingPhase, WritingForkStaging, staging_pending}, directory::registers::named::ForkDisposition};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::due_queue::DueKind;
use crate::timers::fresh_nonce;

use super::{CellLifecycle, Outcome};

impl CellLifecycle {
    /// The preparer publishes its own cleanup before admitting any storage writes.
    pub(super) async fn write_fork_staging<T, F: Future<Output = Result<T>>>(
        &self, child: Db, write: impl FnOnce(WritingForkStaging) -> F,
    ) -> Result<T> {
        let attempt = Uuid::new_v4();
        let token = attempt.simple().to_string();
        let pool = &self.options.pool;
        let stages = self.storage.forks.staging(child)?;
        let mut due = self.timer(DueKind::ForkStaging, child, self.options.timing.bind);
        due.id = format!("{child}.{token}");
        let preparing = stages.prepare(attempt, due.at).await?;
        self.arm(&due, Some(&token)).await?;
        let writing = stages.start(preparing).await?;

        // Check after publishing Writing. A disposer that closes the reservation before checking for writers
        // either sees this attempt or wins before it can touch storage.
        let admission = async {
            let disposition = self.registers.control_records().fork_disposition(pool, child).await?;
            if disposition.is_some() {
                return Err(Anomaly::gone("The fork reservation has a disposition"));
            }
            if self.head(child).await?.is_some() {
                return Err(staging_pending());
            }
            Ok(())
        }.await;
        if let Err(error) = admission {
            writing.finish().await?;
            return Err(error);
        }

        let staged = write(writing.clone()).await?;
        writing.finish().await?;
        Ok(staged)
    }

    pub(crate) async fn collect_fork_staging(&self, child: Db, attempt: Uuid) -> Result<()> {
        let pool = &self.options.pool;
        let stages = self.storage.forks.staging(child)?;
        let Some(mut observed) = stages.observe(attempt).await? else { return Ok(()); };
        if matches!(observed.value, ForkStagingPhase::Preparing { .. }) {
            // Deleting this version wins against the preparer's admission CAS.
            return stages.settle(attempt, &observed).await;
        }

        if observed.value.deadline().is_some() {
            let log = self.db_log(child);
            let time = KeeperTime::new(&log).witness(fresh_nonce()).await?;
            stages.close_expired(attempt, time.lower().0.div_euclid(1_000)).await?;
        }
        if !matches!(observed.value, ForkStagingPhase::Finished) {
            self.storage.forks.drain_staging(child, attempt).await?;
            let Some(settled) = stages.observe(attempt).await? else { return Ok(()); };
            observed = settled;
        }

        let records = self.registers.control_records();
        let disposition = records.fork_disposition(pool, child).await?.map(|state| state.value);

        match disposition {
            Some(ForkDisposition::Discarding { order, .. }) => {
                if !matches!(self.discard_fork(child, order).await?, (Outcome::Done, Some(_))) {
                    return Err(staging_pending());
                }
            }
            Some(ForkDisposition::Discarded { order, fence }) => {
                let named = records.named(self.cell(), child).await?.ok_or_else(staging_pending)?.value;
                let source = named.fork_source.ok_or_else(staging_pending)?;
                if !self.reclaim_fork_discard(child, source, &named.feed_key, order, &fence).await? {
                    return Err(staging_pending());
                }
            }
            Some(ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. }) | None => {}
        }

        stages.settle(attempt, &observed).await
    }
}
