//! Retry registers pair a lifecycle request with its expiry timer.

use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::due::due_prefix;
use super::route::Tier;
use super::{Db, Tagged, cas_at, component, read_at};
use rtdb_store::directory::{Millis, Pool};
use rtdb_store::directory::RegisterObjects;
use rtdb_store::{Condition, PutOutcome, Tag};


const RETRY_FORMAT: u32 = 3;

/// The subdivision of the pool's timer keys used for retry expiry.
pub const RETRY_KIND: &str = "retry-v3";

/// The identity of one lifecycle retry record: the hex SHA-256 of the authenticated principal, and the request's retry
/// key in hex. Retry keys are scoped per principal: two principals' equal keys are two records.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryId {
    pub principal: String,
    pub key: String,
}

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

impl RetryId {
    pub fn new(principal: &str, key: &[u8]) -> Self {
        Self { principal: hex(&Sha256::digest(principal.as_bytes())), key: hex(key) }
    }

    fn id(&self) -> String { format!("{}.{}", self.principal, self.key) }

    /// The hashed prefix the record and its timer share.
    pub fn prefix(&self) -> u8 { due_prefix(&self.id()) }

    pub fn record_key(&self, pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        component("principal", &self.principal)?;
        component("retry key", &self.key)?;
        Ok(format!("retry/{pool}/v3/{:02x}/{}/{}", self.prefix(), self.principal, self.key))
    }
}

/// `retry/<pool>/v3/<hh>/<principal>/<key>`: one lifecycle request under its retry key. Created (create-only) before the
/// request acts, after its expiry timer; rewritten once, by CAS, to add the outcome. A retry with the same request
/// reads the outcome back, or re-drives the request with what was `planned`; a retry with another request is refused.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryRecord {
    /// Hex SHA-256 of the request: its verb and fields.
    pub request: String,
    /// The database the request planned before it acted: a create's or a fork's new database, or a restore's kept
    /// fork. A re-drive acts with the same one, so it finds its own head and name rather than make another.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned: Option<Db>,
    /// The outcome once known, in the API's own encoding (hex). Absent while unfinished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    /// When the record's timer fires.
    pub expires_at: Millis,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<ForkRetry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkRetry {
    pub pool: Pool,
    pub tier: Tier,
    pub expired: bool,
}

/// A retry record's expiry timer: `due/<pool>/retry-v3/<hh>/<at>/<principal>.<key>`. Only nodes of the pool arm, list and fire these.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RetryTimer {
    pub pool: Pool,
    pub at: Millis,
    pub id: RetryId,
}

impl RetryTimer {
    pub fn key(&self) -> Result<String> {
        component("pool", self.pool.as_str())?;
        Ok(format!("due/{}/{RETRY_KIND}/{:02x}/{:016}/{}", self.pool, self.id.prefix(), self.at.max(0), self.id.id()))
    }

    pub fn parse(key: &str) -> Result<Self> {
        let invalid = || Anomaly::incorrect("rtdb.directory/due-key", format!("Not a retry timer key: {key}"));
        let parts: Vec<&str> = key.split('/').collect();
        let ["due", pool, kind, _, at, id] = parts.as_slice() else { return Err(invalid()) };
        if *kind != RETRY_KIND { return Err(invalid()); }
        let (principal, retry) = id.split_once('.').ok_or_else(invalid)?;
        let timer = Self {
            pool: Pool::new(*pool),
            at: at.parse().map_err(|_| invalid())?,
            id: RetryId { principal: principal.to_owned(), key: retry.to_owned() },
        };
        if timer.key()? != key { return Err(invalid()); }
        Ok(timer)
    }
}

pub struct RetryRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl RetryRegisters<'_> {
    /// One lifecycle request's retry record.
    pub async fn retry(&self, pool: &Pool, id: &RetryId) -> Result<Option<Tagged<RetryRecord>>> {
        read_at(self.store, &id.record_key(pool)?, RETRY_FORMAT).await
    }

    /// The pool's CAS on a retry record: create-only from absent, then once more to add the outcome.
    pub async fn put_retry(&self, pool: &Pool, id: &RetryId, observed: Option<&Tag>, record: &RetryRecord) -> Result<PutOutcome> {
        cas_at(self.store, &id.record_key(pool)?, observed, record, RETRY_FORMAT).await
    }

    /// Arms a retry record's expiry timer: create-only, so arming it again is success.
    pub async fn arm_retry(&self, timer: &RetryTimer, armed_by: &str) -> Result<()> {
        let body = serde_json::json!({ "format": RETRY_FORMAT, "kind": RETRY_KIND, "armed_by": armed_by });
        let bytes = serde_json::to_vec(&body).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
        match self.store.put_if(&timer.key()?, bytes, Condition::Absent).await? {
            PutOutcome::Applied(_) | PutOutcome::Conflict => Ok(()),
        }
    }

    /// `pool`'s retry timers under hashed prefix `prefix` due by `until`, earliest first, at most `limit`.
    pub async fn due_retries(&self, pool: &Pool, prefix: u8, until: Millis, limit: usize) -> Result<Vec<RetryTimer>> {
        component("pool", pool.as_str())?;
        let listing = format!("due/{pool}/{RETRY_KIND}/{prefix:02x}/");
        let mut due = Vec::new();
        for key in self.store.list(&listing, None, limit).await? {
            let timer = RetryTimer::parse(&key)?;
            if timer.at > until { break; }
            due.push(timer);
        }
        Ok(due)
    }

    /// Settles an expiry against the observed retry record before removing the timer.
    pub async fn expire_retry(&self, timer: &RetryTimer, observed: Option<Tagged<RetryRecord>>) -> Result<bool> {
        if let Some(mut observed) = observed
            && observed.value.expires_at == timer.at
        {
            match observed.value.fork.as_mut() {
                Some(fork) if !fork.expired => {
                    fork.expired = true;
                    observed.value.outcome = None;
                    if matches!(self.put_retry(&timer.pool, &timer.id, Some(&observed.tag), &observed.value).await?, PutOutcome::Conflict) {
                        return Ok(false);
                    }
                }
                Some(_) => {}
                None => {
                    if !self.store.delete_tagged(&timer.id.record_key(&timer.pool)?, &observed.tag).await? {
                        return Ok(false);
                    }
                }
            }
        }
        self.store.delete(&timer.key()?).await?;
        Ok(true)
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn a_retry_record_is_scoped_per_principal_and_expires_with_its_timer() {
        let registers = registers();
        let pool = Pool::new("p");
        let alice = RetryId::new("alice", &[7; 16]);
        let bob = RetryId::new("bob", &[7; 16]);
        assert_ne!(alice.record_key(&pool).unwrap(), bob.record_key(&pool).unwrap(), "equal keys of two principals are two records");
        let timer = RetryTimer { pool: pool.clone(), at: 50, id: alice.clone() };
        let key = timer.key().unwrap();
        assert_eq!(RetryTimer::parse(&key).unwrap(), timer);
        assert!(RetryTimer::parse(&key.replace("/retry-v3/", "/retry/")).is_err());
        registers.retries().arm_retry(&timer, "node").await.unwrap();
        registers.retries().arm_retry(&timer, "node").await.unwrap();
        let record = RetryRecord { request: "ab".into(), planned: Some(db(3)), outcome: None, expires_at: 50, fork: None };
        registers.retries().put_retry(&pool, &alice, None, &record).await.unwrap().applied().unwrap();
        assert_eq!(registers.retries().put_retry(&pool, &alice, None, &record).await.unwrap(), PutOutcome::Conflict, "create-only");
        let observed = registers.retries().retry(&pool, &alice).await.unwrap().unwrap();
        let finished = RetryRecord { outcome: Some("0a".into()), ..record };
        registers.retries().put_retry(&pool, &alice, Some(&observed.tag), &finished).await.unwrap().applied().unwrap();
        assert_eq!(registers.retries().retry(&pool, &alice).await.unwrap().unwrap().value, finished);
        assert!(registers.retries().due_retries(&pool, alice.prefix(), 49, 10).await.unwrap().is_empty(), "not due yet");
        let due = registers.retries().due_retries(&pool, alice.prefix(), 50, 10).await.unwrap();
        assert_eq!(due, vec![timer.clone()]);
        assert!(registers.timers().due(&pool, &super::super::due::DueShard::roots()[0], i64::MAX, 10).await.unwrap().is_empty(), "database timer queues exclude retry timers");
        let observed = registers.retries().retry(&pool, &timer.id).await.unwrap();
        assert!(registers.retries().expire_retry(&timer, observed).await.unwrap());
        assert!(registers.retries().retry(&pool, &alice).await.unwrap().is_none());
        assert!(registers.retries().due_retries(&pool, alice.prefix(), i64::MAX, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn stale_expiry_cannot_delete_a_new_receipt_and_old_envelopes_are_refused() {
        let registers = registers();
        let retries = registers.retries();
        let pool = Pool::new("p");
        let id = RetryId::new("alice", &[8; 16]);
        let timer = RetryTimer { pool: pool.clone(), at: 50, id: id.clone() };
        let record = RetryRecord { request: "ab".into(), planned: None, outcome: None, expires_at: 50, fork: None };
        let tag = retries.put_retry(&pool, &id, None, &record).await.unwrap().applied().unwrap();
        let observed = retries.retry(&pool, &id).await.unwrap();
        let next = RetryRecord { expires_at: 100, ..record.clone() };
        retries.put_retry(&pool, &id, Some(&tag), &next).await.unwrap().applied().unwrap();
        assert!(!retries.expire_retry(&timer, observed).await.unwrap());
        assert_eq!(retries.retry(&pool, &id).await.unwrap().unwrap().value, next);
        let old = RetryId::new("alice", &[9; 16]);
        retries.store.put_if(&old.record_key(&pool).unwrap(), super::super::encode_at(2, &record).unwrap(), Condition::Absent).await.unwrap();
        assert_eq!(retries.retry(&pool, &old).await.unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn fork_expiry_wins_against_a_stale_receipt_write() {
        let registers = registers();
        let pool = Pool::new("p");
        let id = RetryId::new("alice", &[8; 16]);
        let timer = RetryTimer { pool: pool.clone(), at: 50, id: id.clone() };
        registers.retries().arm_retry(&timer, "node").await.unwrap();
        let record = RetryRecord {
            request: "ab".into(), planned: Some(db(3)), outcome: None, expires_at: 50,
            fork: Some(ForkRetry { pool: Pool::new("p"), tier: Tier::Standard, expired: false }),
        };
        let tag = registers.retries().put_retry(&pool, &id, None, &record).await.unwrap().applied().unwrap();
        let observed = registers.retries().retry(&pool, &id).await.unwrap();
        assert!(registers.retries().expire_retry(&timer, observed).await.unwrap());
        let reply = RetryRecord { outcome: Some("0a".into()), ..record };
        assert_eq!(registers.retries().put_retry(&pool, &id, Some(&tag), &reply).await.unwrap(), PutOutcome::Conflict);
        assert!(registers.retries().retry(&pool, &id).await.unwrap().unwrap().value.fork.unwrap().expired);
        assert!(registers.retries().due_retries(&pool, id.prefix(), i64::MAX, 10).await.unwrap().is_empty());
    }
}
