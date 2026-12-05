use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{PutOutcome, Tag, directory::{Db, RegisterObjects, Tagged}};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use super::{cas_at, component, read_at};

const FORMAT: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkStagingPhase {
    Preparing,
    Writing,
    Finished,
}

pub struct PendingForkStaging {
    attempt: Uuid,
    tag: Tag,
}

pub struct WritingForkStaging {
    attempt: Uuid,
    tag: Tag,
}

pub struct ForkStaging {
    store: RegisterObjects,
    prefix: String,
}

impl ForkStaging {
    pub fn new(store: &RegisterObjects, domain: &str, child: Db) -> Result<Self> {
        component("domain", domain)?;
        Ok(Self { store: store.clone(), prefix: format!("placed-reclaim/{domain}/fork-staging/{child}/") })
    }

    fn key(&self, attempt: Uuid) -> String { format!("{}{}", self.prefix, attempt.simple()) }

    pub async fn prepare(&self, attempt: Uuid) -> Result<PendingForkStaging> {
        let PutOutcome::Applied(tag) = cas_at(&self.store, &self.key(attempt), None, &ForkStagingPhase::Preparing, FORMAT).await? else {
            return Err(staging_pending());
        };
        Ok(PendingForkStaging { attempt, tag })
    }

    pub async fn start(&self, prepared: PendingForkStaging) -> Result<WritingForkStaging> {
        let PutOutcome::Applied(tag) = cas_at(&self.store, &self.key(prepared.attempt), Some(&prepared.tag), &ForkStagingPhase::Writing, FORMAT).await? else {
            return Err(staging_pending());
        };
        Ok(WritingForkStaging { attempt: prepared.attempt, tag })
    }

    pub async fn finish(&self, writing: WritingForkStaging) -> Result<()> {
        match cas_at(&self.store, &self.key(writing.attempt), Some(&writing.tag), &ForkStagingPhase::Finished, FORMAT).await? {
            PutOutcome::Applied(_) => Ok(()),
            PutOutcome::Conflict => Err(staging_pending()),
        }
    }

    pub async fn observe(&self, attempt: Uuid) -> Result<Option<Tagged<ForkStagingPhase>>> {
        read_at(&self.store, &self.key(attempt), FORMAT).await
    }

    /// Once the reservation is closed to new writers, a negative result permits the final disposal pass.
    /// Only this child's attempts are read. A Writing row survives a lost provider response or producer.
    pub async fn has_writers(&self) -> Result<bool> {
        let mut after = None;
        loop {
            let page = self.store.list(&self.prefix, after.as_deref(), 128).await?;
            if page.is_empty() { return Ok(false); }
            for key in &page {
                if read_at::<ForkStagingPhase>(&self.store, key, FORMAT).await?
                    .is_some_and(|row| row.value == ForkStagingPhase::Writing)
                {
                    return Ok(true);
                }
            }
            after = page.into_iter().last();
        }
    }

    /// Cancel an unstarted attempt or acknowledge an observed completion after collection.
    pub async fn settle(&self, attempt: Uuid, observed: &Tagged<ForkStagingPhase>) -> Result<()> {
        if observed.value == ForkStagingPhase::Writing { return Err(staging_pending()); }
        if !self.store.delete_tagged(&self.key(attempt), &observed.tag).await? {
            return Err(staging_pending());
        }
        Ok(())
    }
}

pub fn staging_pending() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/fork-staging-pending", "Fork staging still has durable cleanup work")
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn a_collector_that_wins_before_admission_prevents_writes() {
        let registers = registers();
        let staging = ForkStaging::new(registers.objects(), "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let prepared = staging.prepare(attempt).await.unwrap();
        let observed = staging.observe(attempt).await.unwrap().unwrap();
        staging.settle(attempt, &observed).await.unwrap();
        assert!(staging.start(prepared).await.is_err());
        assert!(!staging.has_writers().await.unwrap());
    }

    #[tokio::test]
    async fn a_collector_can_only_acknowledge_completion_it_observed() {
        let registers = registers();
        let staging = ForkStaging::new(registers.objects(), "domain", db(1)).unwrap();
        let attempt = Uuid::from_u128(2);
        let prepared = staging.prepare(attempt).await.unwrap();
        let before = staging.observe(attempt).await.unwrap().unwrap();
        let writing = staging.start(prepared).await.unwrap();
        assert!(staging.has_writers().await.unwrap());
        assert!(staging.settle(attempt, &before).await.is_err());
        let during = staging.observe(attempt).await.unwrap().unwrap();
        staging.finish(writing).await.unwrap();
        assert!(staging.settle(attempt, &during).await.is_err());
        let finished = staging.observe(attempt).await.unwrap().unwrap();
        staging.settle(attempt, &finished).await.unwrap();
        assert!(staging.observe(attempt).await.unwrap().is_none());
    }
}
