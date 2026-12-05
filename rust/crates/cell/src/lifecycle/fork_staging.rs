use std::future::Future;

use rtdb_store::directory::{Db, registers::{fork_staging::{ForkStagingPhase, staging_pending}, named::ForkDisposition}};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::registers::due::DueKind;

use super::{CellLifecycle, Outcome};

impl CellLifecycle {
    /// The preparer publishes its own cleanup before admitting any storage writes.
    pub(super) async fn write_fork_staging<T>(&self, child: Db, write: impl Future<Output = Result<T>>) -> Result<T> {
        let attempt = Uuid::new_v4();
        let token = attempt.simple().to_string();
        let pool = &self.options.pool;
        let stages = self.storage.forks.staging(child)?;
        let preparing = stages.prepare(attempt).await?;
        let mut due = self.timer(DueKind::ForkStaging, child, self.options.timing.bind);
        due.id = format!("{child}.{token}");
        self.arm(&due, Some(&token)).await?;
        let writing = stages.start(preparing).await?;

        // Check after publishing Writing. A disposer that closes the reservation before checking for writers
        // either sees this attempt or wins before it can touch storage.
        let admission = async {
            let disposition = self.registers.shared().named_records().fork_disposition(pool, child).await?;
            if disposition.is_some() {
                return Err(Anomaly::gone("The fork reservation has a disposition"));
            }
            if self.head(child).await?.is_some() {
                return Err(staging_pending());
            }
            Ok(())
        }.await;
        if let Err(error) = admission {
            stages.finish(writing).await?;
            return Err(error);
        }

        let staged = write.await?;
        stages.finish(writing).await?;
        Ok(staged)
    }

    pub(crate) async fn collect_fork_staging(&self, child: Db, attempt: Uuid) -> Result<()> {
        let pool = &self.options.pool;
        let stages = self.storage.forks.staging(child)?;
        let Some(observed) = stages.observe(attempt).await? else { return Ok(()); };
        if observed.value == ForkStagingPhase::Preparing {
            // Deleting this version wins against the preparer's admission CAS.
            return stages.settle(attempt, &observed).await;
        }

        let records = self.registers.shared().named_records();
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

        // A sweep that started while the producer could still write cannot acknowledge the marker.
        stages.settle(attempt, &observed).await
    }
}
