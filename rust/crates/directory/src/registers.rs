//! The draft-4 registers on the object store (IDEAL §7, §8, §9), replacing the P4 table's `name#`, `route#`,
//! `member#`, `worker#` and `due#` key classes.
//!
//! | Key | Value | Only writer | Write |
//! | --- | --- | --- | --- |
//! | `route/<cell>/<name>` | [`RouteRecord`](route::RouteRecord): the name's pool and [`Tier`](route::Tier) | the control plane | CAS (`If-None-Match` / `If-Match`) |
//! | `name/<pool>/<name>` | [`NameRecord`](name::NameRecord): `Bound{db}`, `Dropped{db}` or `Moved{pool}` | a node of that pool | create-only to bind, CAS to change |
//! | `member/<pool>/<ring>/<node>` | [`MemberRecord`](member::MemberRecord): a hint, of a node or a worker | that node or worker | its own key; delete on drain |
//! | `domain/<pool>/domain` | [`PoolDomainRecord`](pool_domain::PoolDomainRecord): the storage domain the pool's nodes serve | a node of that pool | create-only, never changed |
//! | `due/<pool>/<hh>/<at>/<kind>/<id>` | [`DueMarker`](due::DueMarker): a timer | a node of that pool | create only; delete once done |
//! | `named/<cell>/<db>` | [`NamedRecord`](named::NamedRecord): the name a database was born under, and its declared-loss successor | the control plane | create-only, then CAS |
//! | `retry/<cell>/<hh>/<principal>/<key>` | [`RetryRecord`]: one lifecycle request under its retry key | the control plane | create-only, then one CAS; delete on expiry unless kept |
//! | `due/<cell>/retry/<hh>/<at>/<principal>.<key>` | [`RetryTimer`]: a retry record's expiry | the control plane | create only, before the record; delete once done |
//!
//! Layout as SPEC revision 4 (`docs/endgame/SPEC-r4-authority.md` in Logkeeper) §5.1. The pool leads every pool-written
//! prefix so IAM confines a pool's nodes to `name/<pool>/`, `member/<pool>/` and `due/<pool>/` (§5.2).
//!
//! Who writes a database is decided by `head/<pool>/<db>` alone, through Logkeeper's seal
//! (`logkeeper_contract::Heads::seal`); nothing here does. Routes, members and timers are inert (T9): every
//! theorem holds with their values replaced arbitrarily. A stale route or member costs a redirect; a stale, early or
//! duplicate timer wakes a database that then owes nothing.
//!
//! Every record carries a format number (L8). A reader refuses a format it does not know.

use std::fmt;
use std::sync::Arc;

use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::store::{ConditionalStore, Expect, Put, Tag};
use crate::{Cell, Millis, Pool};

pub mod route;
pub mod name;
pub mod pool_domain;
pub mod member;
pub mod masking_mark;
pub mod named;
pub mod due;
pub mod terminal;

use due::due_prefix;

/// The format every record this module writes carries (L8).
pub const FORMAT: u32 = 1;

/// A database id: one history, never reused. The RTDB id `rtdb_log::address::db_ref` addresses Logkeeper by, as text in keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Db(pub uuid::Uuid);

impl fmt::Display for Db {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}", self.0.simple()) }
}

/// A register as read, with the tag a CAS over it expects.
#[derive(Clone, Debug, PartialEq)]
pub struct Tagged<T> {
    pub value: T,
    pub tag: Tag,
}

/// The ring position of any key: the first eight bytes of its SHA-256, as sixteen hex digits. Members sit at the
/// position of their rank id, a database at the position of its id, a timer prefix at its own.
pub fn ring_position(key: &str) -> String {
    let digest = Sha256::digest(key.as_bytes());
    digest[..8].iter().map(|byte| format!("{byte:02x}")).collect()
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<T> {
    format: u32,
    value: T,
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(&Envelope { format: FORMAT, value }).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    #[derive(Deserialize)]
    struct Format {
        format: u32,
    }
    let format: Format = serde_json::from_slice(bytes).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
    if format.format != FORMAT {
        return Err(Anomaly::incorrect("rtdb.directory/format-unsupported", format!("Register format {} is not readable here", format.format)));
    }
    let envelope: Envelope<T> = serde_json::from_slice(bytes).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
    Ok(envelope.value)
}

fn component(what: &str, value: &str) -> Result<()> {
    if value.contains('/') {
        return Err(Anomaly::incorrect("rtdb.directory/key", format!("A {what} cannot contain '/'")));
    }
    crate::store::check_key(value)
}

async fn read<T: DeserializeOwned>(store: &dyn ConditionalStore, key: &str) -> Result<Option<Tagged<T>>> {
    match store.get(key).await? {
        None => Ok(None),
        Some((bytes, tag)) => Ok(Some(Tagged { value: decode(&bytes)?, tag })),
    }
}

async fn cas<T: Serialize>(store: &dyn ConditionalStore, key: &str, observed: Option<&Tag>, value: &T) -> Result<Put> {
    let expect = observed.map_or(Expect::Absent, |tag| Expect::Tag(tag.clone()));
    store.put(key, encode(value)?, expect).await
}

/// Every key under `prefix`, paging through the listing.
async fn list_all(store: &dyn ConditionalStore, prefix: &str) -> Result<Vec<String>> {
    let mut keys = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = store.list(prefix, after.as_deref(), 1_000).await?;
        let done = page.len() < 1_000;
        after = page.last().cloned();
        keys.extend(page);
        if done { return Ok(keys); }
    }
}

/// The typed registers over one conditional store. Only this module issues puts under `route/`, `name/`, `member/`,
/// `masking-mark/` and `due/` (SPEC r4 §9 Q18).
#[derive(Clone)]
pub struct Registers {
    store: Arc<dyn ConditionalStore>,
}

impl Registers {
    pub fn new(store: Arc<dyn ConditionalStore>) -> Self { Self { store } }

    pub fn store(&self) -> &Arc<dyn ConditionalStore> { &self.store }

    pub fn timers(&self) -> due::DueRegisters<'_> {
        due::DueRegisters { store: self.store.as_ref() }
    }

    pub fn named_records(&self) -> named::NamedRegisters<'_> {
        named::NamedRegisters { store: self.store.as_ref() }
    }

    pub fn masking_marks(&self) -> masking_mark::MaskingMarkRegisters<'_> {
        masking_mark::MaskingMarkRegisters { store: self.store.as_ref() }
    }

    pub fn members(&self) -> member::MemberRegisters<'_> {
        member::MemberRegisters { store: self.store.as_ref() }
    }

    pub fn pool_domains(&self) -> pool_domain::PoolDomainRegisters<'_> {
        pool_domain::PoolDomainRegisters { store: self.store.as_ref() }
    }

    pub fn names(&self) -> name::NameRegisters<'_> {
        name::NameRegisters { store: self.store.as_ref() }
    }

    pub fn routes(&self) -> route::RouteRegisters<'_> {
        route::RouteRegisters { store: self.store.as_ref() }
    }

    pub fn terminals(&self) -> terminal::TerminalRegisters<'_> {
        terminal::TerminalRegisters { store: self.store.as_ref() }
    }

    // retry/<cell>/<hh>/<principal>/<key>

    /// One lifecycle request's retry record.
    pub async fn retry(&self, cell: &Cell, id: &RetryId) -> Result<Option<Tagged<RetryRecord>>> {
        read(self.store.as_ref(), &id.record_key(cell)?).await
    }

    /// The control plane's CAS on a retry record: create-only from absent, then once more to add the outcome.
    pub async fn put_retry(&self, cell: &Cell, id: &RetryId, observed: Option<&Tag>, record: &RetryRecord) -> Result<Put> {
        cas(self.store.as_ref(), &id.record_key(cell)?, observed, record).await
    }

    /// Arms a retry record's expiry timer: create-only, so arming it again is success.
    pub async fn arm_retry(&self, timer: &RetryTimer, armed_by: &str) -> Result<()> {
        let body = serde_json::json!({ "format": FORMAT, "kind": RETRY_KIND, "armed_by": armed_by });
        let bytes = serde_json::to_vec(&body).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
        match self.store.put(&timer.key()?, bytes, Expect::Absent).await? {
            Put::Applied(_) | Put::Conflict => Ok(()),
        }
    }

    /// `cell`'s retry timers under hashed prefix `prefix` due by `until`, earliest first, at most `limit`.
    pub async fn due_retries(&self, cell: &Cell, prefix: u8, until: Millis, limit: usize) -> Result<Vec<RetryTimer>> {
        component("cell", cell.as_str())?;
        let listing = format!("due/{cell}/{RETRY_KIND}/{prefix:02x}/");
        let mut due = Vec::new();
        for key in self.store.list(&listing, None, limit).await? {
            let timer = RetryTimer::parse(&key)?;
            if timer.at > until { break; }
            due.push(timer);
        }
        Ok(due)
    }

    /// Deletes a retry record whatever it holds: a kept fork decision once its child is dropped.
    pub async fn forget_retry(&self, cell: &Cell, id: &RetryId) -> Result<()> {
        self.store.delete(&id.record_key(cell)?).await
    }

    /// A fired retry timer: the record first, unless it is [`RetryRecord::kept`], then the timer. A crash between
    /// leaves the timer, which deletes nothing the next time.
    pub async fn expire_retry(&self, timer: &RetryTimer) -> Result<()> {
        let record = timer.id.record_key(&timer.cell)?;
        if !read::<RetryRecord>(self.store.as_ref(), &record).await?.is_some_and(|observed| observed.value.kept) {
            self.store.delete(&record).await?;
        }
        self.store.delete(&timer.key()?).await
    }
}

/// The kind component of a retry record's expiry timer, `due/<cell>/retry/<hh>/<at>/<principal>.<key>`. Pool timers
/// are listed under `due/<pool>/<hh>/` with two hex digits, so a pool named like the cell never lists these.
pub const RETRY_KIND: &str = "retry";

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

    pub fn record_key(&self, cell: &Cell) -> Result<String> {
        component("cell", cell.as_str())?;
        component("principal", &self.principal)?;
        component("retry key", &self.key)?;
        Ok(format!("retry/{cell}/{:02x}/{}/{}", self.prefix(), self.principal, self.key))
    }
}

/// `retry/<cell>/<hh>/<principal>/<key>`: one lifecycle request under its retry key. Created (create-only) before the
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
    /// The outcome is a decision kept for as long as what it made can exist: the timer leaves the record, and the drop
    /// of the database it made deletes it ([`NamedRecord::fork_decision`] names it). Set in the same write as the
    /// outcome.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub kept: bool,
}

/// A retry record's expiry timer: `due/<cell>/retry/<hh>/<at>/<principal>.<key>`. Only the control process arms,
/// lists and fires these.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RetryTimer {
    pub cell: Cell,
    pub at: Millis,
    pub id: RetryId,
}

impl RetryTimer {
    pub fn key(&self) -> Result<String> {
        component("cell", self.cell.as_str())?;
        Ok(format!("due/{}/{RETRY_KIND}/{:02x}/{:016}/{}", self.cell, self.id.prefix(), self.at.max(0), self.id.id()))
    }

    pub fn parse(key: &str) -> Result<Self> {
        let invalid = || Anomaly::incorrect("rtdb.directory/due-key", format!("Not a retry timer key: {key}"));
        let parts: Vec<&str> = key.split('/').collect();
        let ["due", cell, kind, _, at, id] = parts.as_slice() else { return Err(invalid()) };
        if *kind != RETRY_KIND { return Err(invalid()); }
        let (principal, retry) = id.split_once('.').ok_or_else(invalid)?;
        let timer = Self {
            cell: Cell::new(*cell),
            at: at.parse().map_err(|_| invalid())?,
            id: RetryId { principal: principal.to_owned(), key: retry.to_owned() },
        };
        if timer.key()? != key { return Err(invalid()); }
        Ok(timer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::FileStore;

    pub(super) fn registers() -> Registers { Registers::new(Arc::new(FileStore::in_memory())) }

    pub(super) fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }

    #[tokio::test]
    async fn a_retry_record_is_scoped_per_principal_and_expires_with_its_timer() {
        let registers = registers();
        let cell = Cell::new("c");
        let alice = RetryId::new("alice", &[7; 16]);
        let bob = RetryId::new("bob", &[7; 16]);
        assert_ne!(alice.record_key(&cell).unwrap(), bob.record_key(&cell).unwrap(), "equal keys of two principals are two records");
        let timer = RetryTimer { cell: cell.clone(), at: 50, id: alice.clone() };
        assert_eq!(RetryTimer::parse(&timer.key().unwrap()).unwrap(), timer);
        registers.arm_retry(&timer, "control").await.unwrap();
        registers.arm_retry(&timer, "control").await.unwrap();
        let record = RetryRecord { request: "ab".into(), planned: Some(db(3)), outcome: None, expires_at: 50, kept: false };
        registers.put_retry(&cell, &alice, None, &record).await.unwrap().applied().unwrap();
        assert_eq!(registers.put_retry(&cell, &alice, None, &record).await.unwrap(), Put::Conflict, "create-only");
        let observed = registers.retry(&cell, &alice).await.unwrap().unwrap();
        let finished = RetryRecord { outcome: Some("0a".into()), ..record };
        registers.put_retry(&cell, &alice, Some(&observed.tag), &finished).await.unwrap().applied().unwrap();
        assert_eq!(registers.retry(&cell, &alice).await.unwrap().unwrap().value, finished);
        assert!(registers.due_retries(&cell, alice.prefix(), 49, 10).await.unwrap().is_empty(), "not due yet");
        let due = registers.due_retries(&cell, alice.prefix(), 50, 10).await.unwrap();
        assert_eq!(due, vec![timer.clone()]);
        assert!(registers.timers().due(&Pool::new("c"), alice.prefix(), i64::MAX, 10).await.unwrap().is_empty(), "a pool named like the cell lists none");
        registers.expire_retry(&timer).await.unwrap();
        assert!(registers.retry(&cell, &alice).await.unwrap().is_none());
        assert!(registers.due_retries(&cell, alice.prefix(), i64::MAX, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_kept_retry_record_outlives_its_timer() {
        let registers = registers();
        let cell = Cell::new("c");
        let id = RetryId::new("alice", &[8; 16]);
        let timer = RetryTimer { cell: cell.clone(), at: 50, id: id.clone() };
        registers.arm_retry(&timer, "control").await.unwrap();
        let kept = RetryRecord { request: "ab".into(), planned: Some(db(3)), outcome: Some("0a".into()), expires_at: 50, kept: true };
        registers.put_retry(&cell, &id, None, &kept).await.unwrap().applied().unwrap();
        registers.expire_retry(&timer).await.unwrap();
        assert_eq!(registers.retry(&cell, &id).await.unwrap().unwrap().value, kept, "the decision stays");
        assert!(registers.due_retries(&cell, id.prefix(), i64::MAX, 10).await.unwrap().is_empty(), "the timer is gone");
    }
}
