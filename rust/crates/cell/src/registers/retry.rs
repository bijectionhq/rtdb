//! Retry registers pair a lifecycle request with its expiry timer.

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::due::{DueKind, DueMarker, due_prefix};
use super::route::Tier;
use super::{Db, Tagged, cas_at, component, read_at};
use rtdb_store::directory::{Millis, Pool};
use rtdb_store::directory::RegisterObjects;
use rtdb_store::{PutOutcome, Tag};


const RETRY_FORMAT: u32 = 4;
const FORK_WATERMARK_FORMAT: u32 = 1;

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

    pub fn same_fork_reservation(&self, other: &Self) -> bool {
        self.principal == other.principal && self.fork_nonce().is_some_and(|nonce| Some(nonce) == other.fork_nonce())
    }

    pub fn fork_nonce(&self) -> Option<&str> {
        self.key.get(16..).filter(|nonce| nonce.len() >= 16 && nonce.len() <= 112)
    }

    fn id(&self) -> String { format!("{}.{}", self.principal, self.key) }

    /// The hashed prefix the record and its timer share.
    pub fn prefix(&self) -> u8 { due_prefix(&self.id()) }

    pub fn record_key(&self, pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        component("principal", &self.principal)?;
        component("retry key", &self.key)?;
        Ok(format!("retry/{pool}/v4/{:02x}/{}/{}", self.prefix(), self.principal, self.key))
    }

    pub(crate) fn fork_issued_at(&self) -> Result<Millis> {
        self.key.get(..16).and_then(|prefix| i64::from_str_radix(prefix, 16).ok())
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/fork-retry-time", "A fork retry key begins with a Unix millisecond timestamp"))
    }
}

/// `retry/<pool>/v4/<hh>/<principal>/<key>`: one lifecycle request under its retry key. Created (create-only) before the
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
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetryTimer {
    pub pool: Pool,
    pub at: Millis,
    pub id: RetryId,
}

impl RetryTimer {
    pub fn marker(&self) -> DueMarker {
        DueMarker { pool: self.pool.clone(), at: self.at, kind: DueKind::RetryExpiry,
            id: format!("{}-{}", self.id.principal, self.id.key) }
    }

    pub(crate) fn from_marker(marker: &DueMarker, expires_at: Millis) -> Result<Self> {
        let invalid = || Anomaly::incorrect("rtdb.directory/due-key", format!("Not a retry timer key: {}", marker.key()));
        if marker.kind != DueKind::RetryExpiry { return Err(invalid()); }
        let (principal, key) = marker.id.split_once('-').ok_or_else(invalid)?;
        Ok(Self { pool: marker.pool.clone(), at: expires_at,
            id: RetryId { principal: principal.to_owned(), key: key.to_owned() } })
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

    fn watermark_key(pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("fork-retry-watermark/{pool}/through"))
    }

    pub(crate) async fn fork_retired(&self, pool: &Pool, id: &RetryId) -> Result<bool> {
        let issued = id.fork_issued_at()?;
        let watermark = read_at::<Millis>(self.store, &Self::watermark_key(pool)?, FORK_WATERMARK_FORMAT).await?;
        Ok(watermark.is_some_and(|watermark| issued <= watermark.value))
    }

    async fn retire_forks_through(&self, pool: &Pool, issued: Millis) -> Result<()> {
        let key = Self::watermark_key(pool)?;
        loop {
            let current = read_at::<Millis>(self.store, &key, FORK_WATERMARK_FORMAT).await?;
            if current.as_ref().is_some_and(|current| current.value >= issued) {
                return Ok(());
            }
            if let PutOutcome::Applied(_) = cas_at(self.store, &key, current.as_ref().map(|current| &current.tag),
                &issued, FORK_WATERMARK_FORMAT).await?
            {
                return Ok(());
            }
        }
    }

    pub(crate) async fn expire_retry(&self, timer: &RetryTimer, observed: Option<Tagged<RetryRecord>>) -> Result<bool> {
        if let Some(observed) = observed
            && observed.value.expires_at == timer.at
        {
            if observed.value.fork.is_some() {
                self.retire_forks_through(&timer.pool, timer.id.fork_issued_at()?).await?;
            }
            return self.store.delete_tagged(&timer.id.record_key(&timer.pool)?, &observed.tag).await;
        }
        Ok(true)
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::Condition;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn a_retry_record_is_scoped_per_principal_and_expires_with_its_timer() {
        let registers = registers();
        let pool = Pool::new("p");
        let alice = RetryId::new("alice", &[7; 16]);
        let bob = RetryId::new("bob", &[7; 16]);
        assert_ne!(alice.record_key(&pool).unwrap(), bob.record_key(&pool).unwrap(), "equal keys of two principals are two records");
        let timer = RetryTimer { pool: pool.clone(), at: 50, id: alice.clone() };
        let marker = timer.marker();
        assert_eq!(RetryTimer::from_marker(&marker, marker.at).unwrap(), timer);
        registers.timers().arm(&marker, "node").await.unwrap();
        registers.timers().arm(&marker, "node").await.unwrap();
        let record = RetryRecord { request: "ab".into(), planned: Some(db(3)), outcome: None, expires_at: 50, fork: None };
        registers.retries().put_retry(&pool, &alice, None, &record).await.unwrap().applied().unwrap();
        assert_eq!(registers.retries().put_retry(&pool, &alice, None, &record).await.unwrap(), PutOutcome::Conflict, "create-only");
        let observed = registers.retries().retry(&pool, &alice).await.unwrap().unwrap();
        let finished = RetryRecord { outcome: Some("0a".into()), ..record };
        registers.retries().put_retry(&pool, &alice, Some(&observed.tag), &finished).await.unwrap().applied().unwrap();
        assert_eq!(registers.retries().retry(&pool, &alice).await.unwrap().unwrap().value, finished);
        assert!(registers.timers().due(&pool, &marker.prefix(), 49, 10).await.unwrap().is_empty());
        let work = registers.timers().due(&pool, &marker.prefix(), 50, 10).await.unwrap().pop().unwrap();
        assert_eq!(work.marker, marker);
        let observed = registers.retries().retry(&pool, &timer.id).await.unwrap();
        assert!(registers.retries().expire_retry(&timer, observed).await.unwrap());
        assert!(registers.retries().retry(&pool, &alice).await.unwrap().is_none());
        registers.timers().settle(&work).await.unwrap();
        assert!(registers.timers().markers_of(&pool, &marker.id).await.unwrap().is_empty());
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
        retries.store.put_if(&old.record_key(&pool).unwrap(), super::super::encode_at(3, &record).unwrap(), Condition::Absent).await.unwrap();
        assert_eq!(retries.retry(&pool, &old).await.unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn fork_expiry_wins_against_a_stale_receipt_write() {
        let registers = registers();
        let pool = Pool::new("p");
        let id = RetryId::new("alice", &8_i64.to_be_bytes());
        let timer = RetryTimer { pool: pool.clone(), at: 50, id: id.clone() };
        let record = RetryRecord {
            request: "ab".into(), planned: Some(db(3)), outcome: None, expires_at: 50,
            fork: Some(ForkRetry { pool: Pool::new("p"), tier: Tier::Standard }),
        };
        let tag = registers.retries().put_retry(&pool, &id, None, &record).await.unwrap().applied().unwrap();
        let observed = registers.retries().retry(&pool, &id).await.unwrap();
        assert!(registers.retries().expire_retry(&timer, observed).await.unwrap());
        let reply = RetryRecord { outcome: Some("0a".into()), ..record };
        assert_eq!(registers.retries().put_retry(&pool, &id, Some(&tag), &reply).await.unwrap(), PutOutcome::Conflict);
        assert!(registers.retries().retry(&pool, &id).await.unwrap().is_none());
        assert!(registers.retries().fork_retired(&pool, &id).await.unwrap());
    }

    #[tokio::test]
    async fn the_fork_retry_watermark_never_decreases() {
        let registers = registers();
        let retries = registers.retries();
        let pool = Pool::new("p");
        retries.retire_forks_through(&pool, 50).await.unwrap();
        retries.retire_forks_through(&pool, 30).await.unwrap();

        let covered = RetryId::new("bob", &50_i64.to_be_bytes());
        let later = RetryId::new("bob", &51_i64.to_be_bytes());
        assert!(retries.fork_retired(&pool, &covered).await.unwrap());
        assert!(!retries.fork_retired(&pool, &later).await.unwrap());
        assert!(retries.retry(&pool, &covered).await.unwrap().is_none());
        assert!(!retries.fork_retired(&Pool::new("other"), &covered).await.unwrap());
    }
}
