use std::{sync::Arc, time::Duration};

use rtdb_identity::Clock as _;
use rtdb_store::directory::{Db, Pool, Tagged};
use crate::registers::{Registers, due::DueMarker};
use rtdb_store::PutOutcome;
use crate::registers::retry::{ForkRetry, RetryId, RetryRecord, RetryTimer};
use crate::registers::route::Tier;
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_budget::runtime::HostClock};

use crate::control::{Acts, RETRY_FOR, RETRY_KEY_REUSED};
use crate::lifecycle::millis;
use crate::wire::Act;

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

pub(super) enum ForkReceipt {
    Missing,
    Expired,
    Recorded(Tagged<RetryRecord>),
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
                Some(record) => return Ok(match record.value.outcome.clone() {
                    Some(outcome) => Begun::Recorded(outcome),
                    None => Begun::Drive { record, attempt: Attempt::Retry },
                }),
                None => {
                    let expires_at = match &fork_pool {
                        Some((pool, _)) => {
                            let issued = id.fork_issued_at()?;
                            if self.registers().retries().fork_retired(&self.retry_pool, id).await? {
                                return Ok(Begun::Expired);
                            }
                            let (lower, upper) = self.fork_time(pool).await?;
                            let expires_at = issued.saturating_add(millis(RETRY_FOR));
                            if lower.div_euclid(1_000) >= expires_at {
                                return Ok(Begun::Expired);
                            }
                            if issued > upper.saturating_add(999).div_euclid(1_000) {
                                return Err(Anomaly::incorrect("rtdb.multi/fork-retry-time", "The fork retry key was issued after witnessed time"));
                            }
                            expires_at
                        }
                        None => self.clock.unix_millis().saturating_add(millis(self.retry_for)),
                    };
                    // Timer before decision: a record never outlives its timer.
                    let timer = RetryTimer { pool: self.retry_pool.clone(), at: expires_at, id: id.clone() };
                    self.registers().timers().arm(&timer.marker(), &self.armed_by).await?;
                    let fork = fork_pool.clone().map(|(pool, tier)| ForkRetry { pool, tier });
                    let value = RetryRecord { request: request.to_owned(), planned, outcome: None, expires_at, fork };
                    match self.registers().retries().put_retry(&self.retry_pool, id, None, &value).await? {
                        PutOutcome::Applied(tag) => {
                            self.registers().timers().arm(&timer.marker(), &self.armed_by).await?;
                            if value.fork.is_some() && self.registers().retries().fork_retired(&self.retry_pool, id).await? {
                                return Ok(Begun::Expired);
                            }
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

    pub async fn fork_retry(&self, id: &RetryId) -> Result<ForkReceipt> {
        let retries = self.registers().retries();
        let observed = retries.retry(&self.retry_pool, id).await?;
        if retries.fork_retired(&self.retry_pool, id).await? {
            return Ok(ForkReceipt::Expired);
        }
        let Some(record) = observed else { return Ok(ForkReceipt::Missing); };
        if let Some(fork) = &record.value.fork
            && self.fork_time(&fork.pool).await?.0.div_euclid(1_000) >= record.value.expires_at
        {
            let timer = RetryTimer { pool: self.retry_pool.clone(), at: record.value.expires_at, id: id.clone() };
            retries.expire_retry(&timer, Some(record)).await?;
            return Ok(ForkReceipt::Expired);
        }
        Ok(ForkReceipt::Recorded(record))
    }

    pub async fn expire(&self, marker: &DueMarker) -> Result<()> {
        if marker.pool != self.retry_pool {
            return Err(Anomaly::fault("rtdb.multi/retry-pool", "A retry expiry reached the wrong pool"));
        }
        let at = self.registers().timers().marker_deadline(marker).await?;
        let timer = RetryTimer::from_marker(marker, at)?;
        let observed = self.recorded(&timer.id).await?;
        if let Some(record) = observed.as_ref()
            && record.value.expires_at == at
            && let Some(fork) = record.value.fork.as_ref()
            && self.fork_time(&fork.pool).await?.0.div_euclid(1_000) < at
        {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/fork-time-before-expiry",
                "The witnessed time is before fork retry expiry"));
        }
        if self.registers().retries().expire_retry(&timer, observed).await? {
            Ok(())
        } else {
            Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/retry-contended", "The retry record changed during expiry"))
        }
    }
}
