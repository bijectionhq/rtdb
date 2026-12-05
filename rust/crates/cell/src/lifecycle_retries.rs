use std::{sync::Arc, time::Duration};

use futures::{StreamExt, stream};
use rtdb_identity::Clock as _;
use rtdb_store::directory::{Db, Millis, NodeId, Pool, Registers, Tagged};
use rtdb_store::{PutOutcome};
use rtdb_store::directory::registers::retry::{ForkRetry, RetryId, RetryRecord, RetryTimer};
use rtdb_store::directory::registers::route::Tier;
use rtdb_types::{Anomaly, AnomalyCategory, HostClock, Result};
use tokio_util::sync::CancellationToken;

use crate::control::{Acts, RETRY_KEY_REUSED};
use crate::lifecycle::millis;
use crate::membership::{Membership, PoolSnapshot};
use crate::wire::Act;

const EXPIRE_EVERY: Duration = Duration::from_secs(300);

#[derive(Clone, Copy)]
pub(super) enum Attempt {
    First,
    Retry,
}

/// A retry record as `begin` found or made it.
pub(super) enum Begun {
    /// The request finished before: its outcome, encoded.
    Recorded(String),
    Expired,
    Drive { record: Tagged<RetryRecord>, attempt: Attempt },
}

pub(super) struct LifecycleRetries {
    registers: Registers,
    retry_pool: Pool,
    acts: Arc<dyn Acts>,
    retry_for: Duration,
    armed_by: String,
    clock: &'static dyn HostClock,
}

impl LifecycleRetries {
    pub fn new(
        registers: Registers, retry_pool: Pool, acts: Arc<dyn Acts>, retry_for: Duration, armed_by: String,
        clock: &'static dyn HostClock,
    ) -> Self {
        Self { registers, retry_pool, acts, retry_for, armed_by, clock }
    }

    fn registers(&self) -> &Registers { &self.registers }

    pub fn pool(&self) -> &Pool { &self.retry_pool }

    pub async fn recorded(&self, id: &RetryId) -> Result<Option<Tagged<RetryRecord>>> {
        self.registers().retries().retry(&self.retry_pool, id).await
    }

    pub async fn record_outcome(
        &self, id: &RetryId, record: &Tagged<RetryRecord>, outcome: String,
    ) -> Result<PutOutcome> {
        let value = RetryRecord { outcome: Some(outcome), ..record.value.clone() };
        self.registers().retries().put_retry(&self.retry_pool, id, Some(&record.tag), &value).await
    }

    /// The retry record of `id`: the recorded outcome, an unfinished record to re-drive, or a new one, stored
    /// create-only after its expiry timer. Another request under the key refuses [`RETRY_KEY_REUSED`].
    pub async fn begin(&self, id: &RetryId, request: &str, planned: Option<Db>, fork_pool: Option<(Pool, Tier)>) -> Result<Begun> {
        for _ in 0..4 {
            match self.registers().retries().retry(&self.retry_pool, id).await? {
                Some(record) if record.value.request != request => {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, RETRY_KEY_REUSED,
                        "This retry key was used for another request by the same principal"));
                }
                Some(record) if record.value.fork.as_ref().is_some_and(|fork| fork.expired) => return Ok(Begun::Expired),
                Some(record) => return Ok(match record.value.outcome.clone() {
                    Some(outcome) => Begun::Recorded(outcome),
                    None => Begun::Drive { record, attempt: Attempt::Retry },
                }),
                None => {
                    let now = match &fork_pool {
                        Some((pool, _)) => self.fork_time(pool).await?.1.saturating_add(999).div_euclid(1_000),
                        None => self.clock.unix_millis(),
                    };
                    let expires_at = now.saturating_add(millis(self.retry_for));
                    // Timer before decision: a record never outlives its timer.
                    let timer = RetryTimer { pool: self.retry_pool.clone(), at: expires_at, id: id.clone() };
                    self.registers().retries().arm_retry(&timer, &self.armed_by).await?;
                    let fork = fork_pool.clone().map(|(pool, tier)| ForkRetry { pool, tier, expired: false });
                    let value = RetryRecord { request: request.to_owned(), planned, outcome: None, expires_at, fork };
                    match self.registers().retries().put_retry(&self.retry_pool, id, None, &value).await? {
                        PutOutcome::Applied(tag) => {
                            self.registers().retries().arm_retry(&timer, &self.armed_by).await?;
                            return Ok(Begun::Drive { record: Tagged { value, tag }, attempt: Attempt::First });
                        }
                        // A concurrent first attempt stored it: read it as a retry does.
                        PutOutcome::Conflict => continue,
                    }
                }
            }
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/retry-contended", "The retry record kept changing; retry"))
    }

    /// A new planned database for a record whose earlier attempt made nothing.
    pub async fn replan(&self, id: &RetryId, record: &Tagged<RetryRecord>) -> Result<Tagged<RetryRecord>> {
        let value = RetryRecord { planned: Some(Db(uuid::Uuid::new_v4())), ..record.value.clone() };
        match self.registers().retries().put_retry(&self.retry_pool, id, Some(&record.tag), &value).await? {
            PutOutcome::Applied(tag) => Ok(Tagged { value, tag }),
            PutOutcome::Conflict => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/retry-contended", "The retry record changed; retry")),
        }
    }

    async fn fork_time(&self, pool: &Pool) -> Result<(i64, i64)> {
        let acted = self.acts.act(pool, None, &Act::ReadForkTime).await?;
        acted.fork_time_micros.ok_or_else(|| {
            Anomaly::fault("rtdb.multi/unplanned", "A create or fork reached its act with no planned database")
        })
    }

    pub async fn fork_retry(&self, id: &RetryId) -> Result<Option<Tagged<RetryRecord>>> {
        for _ in 0..4 {
            let observed = self.registers().retries().retry(&self.retry_pool, id).await?;
            let Some(record) = &observed else { return Ok(None); };
            let Some(fork) = &record.value.fork else { return Ok(observed); };
            if fork.expired || self.fork_time(&fork.pool).await?.0.div_euclid(1_000) < record.value.expires_at {
                return Ok(observed);
            }
            let timer = RetryTimer { pool: self.retry_pool.clone(), at: record.value.expires_at, id: id.clone() };
            self.registers().retries().expire_retry(&timer, observed).await?;
        }
        Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/retry-contended", "The fork decision kept changing"))
    }

    async fn replay_fork(&self, timer: &RetryTimer, observed: Option<Tagged<RetryRecord>>) -> Result<bool> {
        if let Some(record) = observed.as_ref()
            && record.value.expires_at == timer.at
            && let Some(fork) = record.value.fork.as_ref()
            && !fork.expired
            && self.fork_time(&fork.pool).await?.0.div_euclid(1_000) < timer.at
        {
            return Ok(false);
        }
        self.registers().retries().expire_retry(timer, observed).await
    }

    async fn expire_prefix(&self, prefix: u8, now: Millis) -> Result<usize> {
        let retries = self.registers().retries();
        let mut expired = 0;
        for timer in retries.due_retries(&self.retry_pool, prefix, now, 1_000).await? {
            let observed = retries.retry(&self.retry_pool, &timer.id).await?;
            expired += usize::from(self.replay_fork(&timer, observed).await?);
        }
        Ok(expired)
    }

    pub async fn expire_due(&self, prefixes: impl IntoIterator<Item = u8>, now: Millis) -> Result<usize> {
        let pending = stream::iter(prefixes).map(|prefix| self.expire_prefix(prefix, now)).buffer_unordered(8);
        tokio::pin!(pending);
        let mut expired = 0;
        let mut failure = None;
        while let Some(result) = pending.next().await {
            match result {
                Ok(count) => expired += count,
                Err(error) => { failure.get_or_insert(error); }
            }
        }
        failure.map_or(Ok(expired), Err)
    }

    pub async fn run_expiry(
        &self, membership: &Membership, node: &NodeId, cancellation: CancellationToken,
    ) {
        loop {
            tokio::select! {
                () = cancellation.cancelled() => return,
                () = tokio::time::sleep(EXPIRE_EVERY) => {}
            }
            let now = self.clock.unix_millis();
            let Some(snapshot) = membership.pool(&self.retry_pool) else { continue; };
            let prefixes = retry_prefixes(&self.retry_pool, &snapshot, node, now);
            let result = tokio::select! {
                () = cancellation.cancelled() => return,
                result = self.expire_due(prefixes, now) => result,
            };
            if let Err(error) = result {
                tracing::warn!(target: "rtdb_multi::lifecycle", code = %error.code, "Retry expiry did not finish; the next pass tries again");
            }
        }
    }

}

pub(super) fn retry_prefixes(pool: &Pool, snapshot: &PoolSnapshot, node: &NodeId, now: Millis) -> Vec<u8> {
    (0..=u8::MAX).filter(|prefix| snapshot.ranks_first(node, &format!("due/{pool}/retry-v3/{prefix:02x}"), now)).collect()
}
