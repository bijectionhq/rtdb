use std::{sync::Arc, time::Duration};

use rtdb_store::directory::{Db, Millis, Pool, Tagged};
use crate::records::ControlFamily;
use crate::due_queue::{DueKind, DueMarker};
use crate::registers::Registers;
use rtdb_store::{PutOutcome, Tag};
use serde::{Deserialize, Serialize};
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_effects::WallClock};

pub use crate::records::RetryId;
use crate::control::{Acts, RETRY_FOR, RETRY_KEY_REUSED};
use crate::lifecycle::millis;
use crate::lifecycle_directory::serve::RecordedOutcome;
use crate::wire::Act;

const RETRY_FORMAT: u32 = ControlFamily::LifecycleRetry.declaration().format();

/// One lifecycle request under its retry key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryRecord {
    pub request: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned: Option<Db>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<RecordedOutcome>,
    pub expires_at: Millis,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<ForkRetry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkRetry {
    pub pool: Pool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryTimer {
    pub pool: Pool,
    pub at: Millis,
    pub id: RetryId,
}

impl RetryTimer {
    pub fn marker(&self) -> DueMarker {
        DueMarker {
            pool: self.pool.clone(),
            at: self.at,
            kind: DueKind::RetryExpiry,
            id: format!("{}-{}", self.id.principal, self.id.key),
        }
    }

    pub(crate) fn from_marker(marker: &DueMarker, expires_at: Millis) -> Result<Self> {
        let invalid = || Anomaly::incorrect("rtdb.directory/due-key", format!("Not a retry timer key: {}", marker.key()));
        if marker.kind != DueKind::RetryExpiry { return Err(invalid()); }
        let (principal, key) = marker.id.split_once('-').ok_or_else(invalid)?;
        Ok(Self {
            pool: marker.pool.clone(),
            at: expires_at,
            id: RetryId { principal: principal.to_owned(), key: key.to_owned() },
        })
    }
}

/// Reads one lifecycle request's retry record.
pub async fn retry_record(registers: &Registers, pool: &Pool, id: &RetryId) -> Result<Option<Tagged<RetryRecord>>> {
    let records = registers.control_records();
    let reg = records.store().family::<RetryRecord>(ControlFamily::LifecycleRetry.declaration());
    Ok(reg.read(&id.register_key(pool)?).await?.map(|tagged| Tagged { value: tagged.value, tag: tagged.tag }))
}

/// Conditional CAS on a lifecycle retry record.
pub async fn put_retry_record(
    registers: &Registers, pool: &Pool, id: &RetryId, observed: Option<&Tag>, record: &RetryRecord,
) -> Result<PutOutcome> {
    let records = registers.control_records();
    let reg = records.store().family::<RetryRecord>(ControlFamily::LifecycleRetry.declaration());
    reg.cas(&id.register_key(pool)?, observed, record).await
}

/// Checks whether a fork retry key's `issued_at` is at or below the pool's unified receipt watermark
/// (`ControlFamily::ReceiptWatermark`, replacing legacy `fork-retry-watermark/`).
pub async fn fork_retired(registers: &Registers, pool: &Pool, id: &RetryId) -> Result<bool> {
    let issued = id.fork_issued_at()?;
    let records = registers.control_records();
    let key = records.receipt_watermark_key(pool)?;
    let watermark = records.receipt_watermarks().read(&key).await?;
    Ok(watermark.is_some_and(|watermark| issued <= watermark.value))
}

async fn retire_forks_through(registers: &Registers, pool: &Pool, issued: Millis) -> Result<()> {
    let _ = registers.control_records().advance_receipt_watermark(pool, issued).await?;
    Ok(())
}

pub async fn expire_retry_record(
    registers: &Registers, timer: &RetryTimer, observed: Option<Tagged<RetryRecord>>,
) -> Result<bool> {
    if let Some(observed) = observed
        && observed.value.expires_at == timer.at
    {
        if observed.value.fork.is_some() {
            retire_forks_through(registers, &timer.pool, timer.id.fork_issued_at()?).await?;
        }
        let records = registers.control_records();
        let reg = records.store().family::<RetryRecord>(ControlFamily::LifecycleRetry.declaration());
        return reg.delete_tagged(&timer.id.register_key(&timer.pool)?, &observed.tag).await;
    }
    Ok(true)
}

#[derive(Clone, Copy)]
pub(super) enum Attempt {
    First,
    Retry,
}

/// A retry record as `begin` found or made it.
pub(super) enum Begun {
    /// The request finished before: its typed outcome.
    Recorded(RecordedOutcome),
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
    wall: Arc<dyn WallClock>,
}

impl LifecycleRetries {
    pub fn new(
        registers: Registers, retry_pool: Pool, acts: Arc<dyn Acts>, retry_for: Duration, armed_by: String,
        wall: Arc<dyn WallClock>,
    ) -> Self {
        Self { registers, retry_pool, acts, retry_for, armed_by, wall }
    }

    fn registers(&self) -> &Registers { &self.registers }

    pub fn pool(&self) -> &Pool { &self.retry_pool }

    pub async fn recorded(&self, id: &RetryId) -> Result<Option<Tagged<RetryRecord>>> {
        retry_record(self.registers(), &self.retry_pool, id).await
    }

    pub async fn record_outcome(
        &self, id: &RetryId, record: &Tagged<RetryRecord>, outcome: RecordedOutcome,
    ) -> Result<PutOutcome> {
        let value = RetryRecord { outcome: Some(outcome), ..record.value.clone() };
        put_retry_record(self.registers(), &self.retry_pool, id, Some(&record.tag), &value).await
    }

    /// The retry record of `id`: the recorded outcome, an unfinished record to re-drive, or a new one, stored
    /// create-only after its expiry timer. Another request under the key refuses [`RETRY_KEY_REUSED`].
    pub async fn begin(&self, id: &RetryId, request: &str, planned: Option<Db>, fork_pool: Option<Pool>) -> Result<Begun> {
        for _ in 0..4 {
            match retry_record(self.registers(), &self.retry_pool, id).await? {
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
                        Some(pool) => {
                            let issued = id.fork_issued_at()?;
                            if fork_retired(self.registers(), &self.retry_pool, id).await? {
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
                        None => crate::wall_millis(self.wall.as_ref()).saturating_add(millis(self.retry_for)),
                    };
                    // Timer before decision: a record never outlives its timer.
                    let timer = RetryTimer { pool: self.retry_pool.clone(), at: expires_at, id: id.clone() };
                    self.registers().timers().arm(&timer.marker(), &self.armed_by).await?;
                    let fork = fork_pool.clone().map(|pool| ForkRetry { pool });
                    let value = RetryRecord { request: request.to_owned(), planned, outcome: None, expires_at, fork };
                    match put_retry_record(self.registers(), &self.retry_pool, id, None, &value).await? {
                        PutOutcome::Applied(tag) => {
                            self.registers().timers().arm(&timer.marker(), &self.armed_by).await?;
                            if value.fork.is_some() && fork_retired(self.registers(), &self.retry_pool, id).await? {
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
        match put_retry_record(self.registers(), &self.retry_pool, id, Some(&record.tag), &value).await? {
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
        let observed = retry_record(self.registers(), &self.retry_pool, id).await?;
        if fork_retired(self.registers(), &self.retry_pool, id).await? {
            return Ok(ForkReceipt::Expired);
        }
        let Some(record) = observed else { return Ok(ForkReceipt::Missing); };
        if let Some(fork) = &record.value.fork
            && self.fork_time(&fork.pool).await?.0.div_euclid(1_000) >= record.value.expires_at
        {
            let timer = RetryTimer { pool: self.retry_pool.clone(), at: record.value.expires_at, id: id.clone() };
            expire_retry_record(self.registers(), &timer, Some(record)).await?;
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
        if expire_retry_record(self.registers(), &timer, observed).await? {
            Ok(())
        } else {
            Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/retry-contended", "The retry record changed during expiry"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::Condition;
    use rtdb_testkit::memory_store::MemoryStore;

    fn registers() -> Registers { Registers::new(Arc::new(MemoryStore::default())) }
    fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }

    #[tokio::test]
    async fn a_retry_record_is_scoped_per_principal_and_expires_with_its_timer() {
        let registers = registers();
        let pool = Pool::new("p");
        let alice = RetryId::new("alice", &[7; 16]);
        let bob = RetryId::new("bob", &[7; 16]);
        assert_ne!(alice.record_key(&pool).unwrap(), bob.record_key(&pool).unwrap());
        let timer = RetryTimer { pool: pool.clone(), at: 50, id: alice.clone() };
        let marker = timer.marker();
        assert_eq!(RetryTimer::from_marker(&marker, marker.at).unwrap(), timer);
        registers.timers().arm(&marker, "node").await.unwrap();
        let record = RetryRecord { request: "ab".into(), planned: Some(db(3)), outcome: None, expires_at: 50, fork: None };
        put_retry_record(&registers, &pool, &alice, None, &record).await.unwrap().applied().unwrap();
        assert_eq!(put_retry_record(&registers, &pool, &alice, None, &record).await.unwrap(), PutOutcome::Conflict);
        let observed = retry_record(&registers, &pool, &alice).await.unwrap().unwrap();
        let finished = RetryRecord {
            outcome: Some(RecordedOutcome::Ok(crate::lifecycle_directory::serve::StoredOutcome::SourceUnbound { db: db(3) })),
            ..record
        };
        put_retry_record(&registers, &pool, &alice, Some(&observed.tag), &finished).await.unwrap().applied().unwrap();
        assert_eq!(retry_record(&registers, &pool, &alice).await.unwrap().unwrap().value, finished);
        let work = registers.timers().due(&pool, &marker.prefix(), 50, 10).await.unwrap().pop().unwrap();
        let observed = retry_record(&registers, &pool, &timer.id).await.unwrap();
        assert!(expire_retry_record(&registers, &timer, observed).await.unwrap());
        assert!(retry_record(&registers, &pool, &alice).await.unwrap().is_none());
        registers.timers().settle(&work).await.unwrap();
    }

    #[tokio::test]
    async fn stale_expiry_cannot_delete_a_new_receipt_and_old_envelopes_are_refused() {
        let registers = registers();
        let pool = Pool::new("p");
        let id = RetryId::new("alice", &[8; 16]);
        let timer = RetryTimer { pool: pool.clone(), at: 50, id: id.clone() };
        let record = RetryRecord { request: "ab".into(), planned: None, outcome: None, expires_at: 50, fork: None };
        let tag = put_retry_record(&registers, &pool, &id, None, &record).await.unwrap().applied().unwrap();
        let observed = retry_record(&registers, &pool, &id).await.unwrap();
        let next = RetryRecord { expires_at: 100, ..record.clone() };
        put_retry_record(&registers, &pool, &id, Some(&tag), &next).await.unwrap().applied().unwrap();
        assert!(!expire_retry_record(&registers, &timer, observed).await.unwrap());
        assert_eq!(retry_record(&registers, &pool, &id).await.unwrap().unwrap().value, next);
        let old = RetryId::new("alice", &[9; 16]);
        registers.shared().objects().put_if(&old.record_key(&pool).unwrap(), rtdb_store::register::encode_envelope(RETRY_FORMAT - 1, &record).unwrap(), Condition::Absent).await.unwrap();
        assert_eq!(retry_record(&registers, &pool, &old).await.unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn fork_expiry_advances_unified_receipt_watermark_and_wins_against_stale_write() {
        let registers = registers();
        let pool = Pool::new("p");
        let id = RetryId::new("alice", &8_i64.to_be_bytes());
        let timer = RetryTimer { pool: pool.clone(), at: 50, id: id.clone() };
        let record = RetryRecord {
            request: "ab".into(), planned: Some(db(3)), outcome: None, expires_at: 50,
            fork: Some(ForkRetry { pool: Pool::new("p") }),
        };
        let tag = put_retry_record(&registers, &pool, &id, None, &record).await.unwrap().applied().unwrap();
        let observed = retry_record(&registers, &pool, &id).await.unwrap();
        assert!(expire_retry_record(&registers, &timer, observed).await.unwrap());
        let reply = RetryRecord {
            outcome: Some(RecordedOutcome::Ok(crate::lifecycle_directory::serve::StoredOutcome::SourceUnbound { db: db(3) })),
            ..record
        };
        assert_eq!(put_retry_record(&registers, &pool, &id, Some(&tag), &reply).await.unwrap(), PutOutcome::Conflict);
        assert!(retry_record(&registers, &pool, &id).await.unwrap().is_none());
        assert!(fork_retired(&registers, &pool, &id).await.unwrap());

        // Unified ControlFamily::ReceiptWatermark never decreases.
        retire_forks_through(&registers, &pool, 50).await.unwrap();
        retire_forks_through(&registers, &pool, 30).await.unwrap();
        let covered = RetryId::new("bob", &50_i64.to_be_bytes());
        let later = RetryId::new("bob", &51_i64.to_be_bytes());
        assert!(fork_retired(&registers, &pool, &covered).await.unwrap());
        assert!(!fork_retired(&registers, &pool, &later).await.unwrap());
        assert!(!fork_retired(&registers, &Pool::new("other"), &covered).await.unwrap());
    }
}
