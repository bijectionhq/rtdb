//! The draft-4 registers on the object store (IDEAL §7, §8, §9), replacing the P4 table's `name#`, `route#`,
//! `member#`, `worker#` and `due#` key classes.
//!
//! | Key | Value | Only writer | Write |
//! | --- | --- | --- | --- |
//! | `headfeed/<pool>/<range>/<seq>` | Evidence of one public head transition | that pool's nodes | create-only, then delete below the retained floor |
//! | `headfeed-state/<pool>/<range>` | The feed tail and an unfinished head transition | that pool's nodes | create-only, then CAS |
//! | `route/<cell>/v2/<hh>/<name>` | [`RouteRecord`](route::RouteRecord): the name's pool and [`Tier`](route::Tier) | pool nodes and operators | nodes create-only, operators CAS or delete |
//! | `name/<pool>/v2/<hh>/<name>` | [`NameRecord`](name::NameRecord): `Bound{db}`, `Dropped{db}` or `Moved{pool}` | a node of that pool | create-only to bind, CAS to change |
//! | `membership/<pool>/snapshot` | One versioned view of pool members | a node of that pool | CAS |
//! | `member/<pool>/<ring>/<node>` | [`MemberRecord`](member::MemberRecord): a hint, of a node or a worker | that node or worker | overwrite its own key and delete on drain |
//! | `alias/<pool>/<kind>/<id>` | `MemberAlias`, a pointer to a node's member key | that node | CAS and delete on drain |
//! | `domain/<pool>/domain` | [`PoolDomainRecord`](pool_domain::PoolDomainRecord): the storage domain the pool's nodes serve | a node of that pool | create-only, never changed |
//! | `due/<pool>/queue/<shard>/<at>/<kind>/<id>/<generation>` | An invitation to fire a timer | a node of that pool | create only; delete once done |
//! | `due/<pool>/by-db/<id>` | The subject's pending timers and their queue locations | a node of that pool | CAS |
//! | `due/<pool>/split/<shard>` | The shard has two children | a node of that pool | create only |
//! | `grant-roots/<pool>/current` | trust roots | one per pool | control CAS through the head feed |
//! | `deadline/<pool>/slots/<db>` | Named deadline slots and pending changes | a node of that pool | CAS |
//! | `deadline-receipt/<cell>/<db>/<operation>` | An immutable deadline edit receipt | the cell's nodes | create only |
//! | `source-watch/<pool>/streams/<source>` | A pool's upstream binding | a node of that pool | create only |
//! | `source-watch/<pool>/observed/<source>` | The durable upstream offset | a node of that pool | CAS |
//! | `source-watch/<pool>/waiting/<source>/<cursor>/<db>/<epoch>` | A parked database's subscription | a node of that pool | create only, then delete |
//! | `dropped/<pool>/<db>` | [`DropRecord`](dropped::DropRecord): the first Drop receipt and its legal erasure deadline | the pool's nodes | create-only, then delete |
//! | `named/<cell>/<db>` | [`NamedRecord`](named::NamedRecord): the name a database was born under, and its declared-loss successor | pool nodes and operators | nodes create-only, operators CAS or delete |
//! | `fork-attachment/<pool>/<db>` | [`ForkAttachment`](named::ForkAttachment): a reserved fork's attached name and tenant grants | that pool's nodes | create-only |
//! | `retry/<pool>/v3/<hh>/<principal>/<key>` | [`RetryRecord`](retry::RetryRecord): one lifecycle request under its retry key | that pool's nodes | create-only, then CAS; retain an expired fork key |
//! | `due/<pool>/retry-v3/<hh>/<at>/<principal>.<key>` | [`RetryTimer`](retry::RetryTimer): a retry record's expiry | that pool's nodes | create only, before the record; delete once done |
//! | `parked-seal/<cell>/<db>` | [`ParkedSeal`](parked_seal::ParkedSeal): evidence of the newest parked end | the node that parks it | CAS, before it drops the segment |
//! | `suspension/<cell>/<db>` | [`SuspensionRecord`](suspension::SuspensionRecord): a database's hard suspension and its resume, which every wake reads before it seals `Hot` | the node that suspends, parks or resumes the database | create-only, then CAS |
//! | `quarantine/<cell>/<db>` | [`QuarantineRecord`](quarantine::QuarantineRecord): writer equivocation, its seals and its resolution | the cell's nodes | create-only, then CAS |
//! | `terminal/<cell>/<db>` | [`TerminalRecord`](terminal::TerminalRecord): a terminal seal decision and its later drop | the node serving the lifecycle operation | CAS |
//! | `terminal-seal/<cell>/<db>` | [`TerminalEvidence`](terminal::TerminalEvidence): evidence of the terminal decision's cut | the node sealing the database | create-only |
//! | `masking-mark/<domain>/<db>` | [`MaskingMark`](masking_mark::MaskingMark): the acknowledged positions of the erase and revocation ledgers | the database's writer | CAS |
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

use crate::directory::RegisterObjects;
use crate::{Condition, PutOutcome, Tag};


pub mod route;
pub mod name;
pub mod pool_domain;
pub mod member;
pub mod masking_mark;
pub mod named;
pub mod due;
pub mod deadline;
pub mod grant_roots;
pub mod source_watch;
pub mod retry;
pub mod terminal;
pub mod suspension;
pub mod quarantine;
pub mod dropped;
pub mod parked_seal;

/// The format every record this module writes carries (L8).
pub const FORMAT: u32 = 1;
const ROUTING_FORMAT: u32 = 2;
#[cfg(test)]
const PROVISIONING_FORMAT: u32 = 2;
const SEAL_REGISTER_FORMAT: u32 = 2;

/// A database id: one history, never reused. The RTDB id `rtdb_types::log_address::db_ref` addresses Logkeeper by, as text in keys.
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

fn routing_hash(name: &str) -> u8 { Sha256::digest(name.as_bytes())[0] }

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

#[cfg(test)]
fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    encode_at(FORMAT, value)
}

fn encode_at<T: Serialize>(format: u32, value: &T) -> Result<Vec<u8>> {
    serde_json::to_vec(&Envelope { format, value }).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))
}

#[cfg(test)]
fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    decode_at(FORMAT, bytes)
}

fn decode_at<T: DeserializeOwned>(expected: u32, bytes: &[u8]) -> Result<T> {
    #[derive(Deserialize)]
    struct Format {
        format: u32,
    }
    let format: Format = serde_json::from_slice(bytes).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
    if format.format != expected {
        return Err(Anomaly::incorrect("rtdb.directory/format-unsupported", format!("Register format {} is not readable here", format.format)));
    }
    let envelope: Envelope<T> = serde_json::from_slice(bytes).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
    Ok(envelope.value)
}

fn component(what: &str, value: &str) -> Result<()> {
    if value.contains('/') {
        return Err(Anomaly::incorrect("rtdb.directory/key", format!("A {what} cannot contain '/'")));
    }
    crate::directory::objects::register_key(value).map(drop)
}

async fn read<T: DeserializeOwned>(store: &RegisterObjects, key: &str) -> Result<Option<Tagged<T>>> {
    read_at(store, key, FORMAT).await
}

async fn read_at<T: DeserializeOwned>(store: &RegisterObjects, key: &str, format: u32) -> Result<Option<Tagged<T>>> {
    match store.get_tagged(key).await? {
        None => Ok(None),
        Some((bytes, tag)) => Ok(Some(Tagged { value: decode_at(format, &bytes)?, tag })),
    }
}

async fn cas<T: Serialize>(store: &RegisterObjects, key: &str, observed: Option<&Tag>, value: &T) -> Result<PutOutcome> {
    cas_at(store, key, observed, value, FORMAT).await
}

async fn cas_at<T: Serialize>(store: &RegisterObjects, key: &str, observed: Option<&Tag>, value: &T, format: u32) -> Result<PutOutcome> {
    let expect = observed.map_or(Condition::Absent, |tag| Condition::Matches(tag.clone()));
    store.put_if(key, encode_at(format, value)?, expect).await
}

/// Every key under `prefix`, paging through the listing.
async fn list_all(store: &RegisterObjects, prefix: &str) -> Result<Vec<String>> {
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
    store: RegisterObjects,
}

impl Registers {
    pub fn new(store: Arc<dyn crate::ObjectStore>) -> Self { Self::on(RegisterObjects::new(store)) }

    pub fn on(store: RegisterObjects) -> Self { Self { store } }

    pub fn objects(&self) -> &RegisterObjects { &self.store }

    pub fn retries(&self) -> retry::RetryRegisters<'_> {
        retry::RetryRegisters { store: &self.store }
    }

    pub fn source_watches(&self) -> source_watch::SourceWatchRegisters<'_> {
        source_watch::SourceWatchRegisters { store: &self.store }
    }

    pub fn grant_roots(&self) -> grant_roots::GrantRootRegisters<'_> {
        grant_roots::GrantRootRegisters { store: &self.store }
    }

    pub fn deadlines(&self) -> deadline::DeadlineRegisters<'_> {
        deadline::DeadlineRegisters { store: &self.store }
    }

    pub fn timers(&self) -> due::DueRegisters<'_> {
        due::DueRegisters { store: &self.store }
    }

    pub fn named_records(&self) -> named::NamedRegisters<'_> {
        named::NamedRegisters { store: &self.store }
    }

    pub fn masking_marks(&self) -> masking_mark::MaskingMarkRegisters<'_> {
        masking_mark::MaskingMarkRegisters { store: &self.store }
    }

    pub fn members(&self) -> member::MemberRegisters<'_> {
        member::MemberRegisters { store: &self.store }
    }

    pub fn pool_domains(&self) -> pool_domain::PoolDomainRegisters<'_> {
        pool_domain::PoolDomainRegisters { store: &self.store }
    }

    pub fn names(&self) -> name::NameRegisters<'_> {
        name::NameRegisters { store: &self.store }
    }

    pub fn routes(&self) -> route::RouteRegisters<'_> {
        route::RouteRegisters { store: &self.store }
    }

    pub fn terminals(&self) -> terminal::TerminalRegisters<'_> {
        terminal::TerminalRegisters { store: &self.store }
    }

    pub fn suspensions(&self) -> suspension::SuspensionRegisters<'_> {
        suspension::SuspensionRegisters { store: &self.store }
    }

    pub fn quarantines(&self) -> quarantine::QuarantineRegisters<'_> {
        quarantine::QuarantineRegisters { store: &self.store }
    }

    pub fn drops(&self) -> dropped::DropRegisters<'_> {
        dropped::DropRegisters { store: &self.store }
    }

    pub fn parked_seals(&self) -> parked_seal::ParkedSealRegisters<'_> {
        parked_seal::ParkedSealRegisters { store: &self.store }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_register_from_before_reserved_provisioning_is_refused() {
        let bytes = br#"{"format":1,"value":{"name":"orders"}}"#;
        assert_eq!(super::decode_at::<super::named::NamedRecord>(super::PROVISIONING_FORMAT, bytes).unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    use super::*;
    use crate::directory::test_store::MemoryStore;

    pub(super) fn registers() -> Registers { Registers::new(Arc::new(MemoryStore::default())) }

    pub(super) fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }
}
