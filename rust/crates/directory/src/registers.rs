//! The draft-4 registers on the object store (IDEAL §7, §8, §9), replacing the P4 table's `name#`, `route#`,
//! `member#`, `worker#` and `due#` key classes.
//!
//! | Key | Value | Only writer | Write |
//! | --- | --- | --- | --- |
//! | `route/<cell>/<name>` | [`RouteRecord`](route::RouteRecord): the name's pool and [`Tier`](route::Tier) | the control plane | CAS (`If-None-Match` / `If-Match`) |
//! | `name/<pool>/<name>` | [`NameRecord`](name::NameRecord): `Bound{db}`, `Dropped{db}` or `Moved{pool}` | a node of that pool | create-only to bind, CAS to change |
//! | `member/<pool>/<ring>/<node>` | [`MemberRecord`](member::MemberRecord): a hint, of a node or a worker | that node or worker | its own key; delete on drain |
//! | `domain/<pool>/domain` | [`PoolDomainRecord`](pool_domain::PoolDomainRecord): the storage domain the pool's nodes serve | a node of that pool | create-only, never changed |
//! | `due/<pool>/<hh>/<at>/<kind>/<id>` | [`DueMarker`]: a timer | a node of that pool | create only; delete once done |
//! | `named/<cell>/<db>` | [`NamedRecord`]: the name a database was born under, and its declared-loss successor | the control plane | create-only, then CAS |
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
//!
//! ## Timers
//!
//! A timer is a create-only marker. Its key is its whole meaning: the pool, the time it is due, the reason and the
//! database or segment it is about. `<hh>` is two hex digits of the id's hash, so 256 prefixes spread the listing and
//! S3's request rate per prefix; the runner of `hh` is `rank(hh, members)[0]` (SPEC r4 §5.5). `<at>` is zero-padded
//! milliseconds, so a listing returns a prefix's markers earliest first and stops at the first not yet due. A pool node
//! never lists, fires or deletes another pool's timers.
//!
//! A marker is never moved or overwritten, so two arms never race: arming the same `(db, kind, at)` twice is one
//! marker, and arming another `at` is another marker. The P4 table needed a fold-position rank (`owed_rank`) because
//! its due item was one mutable cell per `(db_id, reason)` that a newer fold and an older one could both overwrite; with
//! create-only markers no write can displace another, so no rank is kept. What replaces it is the fire rule: a fired
//! marker wakes or acts on its database, whose own folded obligations then decide what is owed, and only after that is
//! the marker deleted. An obsolete marker therefore costs one wake, never a missed deadline.

use std::fmt;
use std::sync::Arc;

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::store::{ConditionalStore, Expect, Put, Tag};
use crate::{Cell, Millis, Pool};

pub mod route;
pub mod name;
pub mod pool_domain;
pub mod member;
pub mod terminal;

/// The format every record this module writes carries (L8).
pub const FORMAT: u32 = 1;

/// The number of hashed timer prefixes: two hex digits.
pub const DUE_PREFIXES: u16 = 256;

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

/// Why a timer fires (SPEC r4 §5.5, and the storage lane's kinds).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DueKind {
    /// `orphan/<S>`: armed before a failover's or planned move's CAS for the segment `S` the CAS fences, its subject in
    /// the body. Fence `S`; if the head still names it, its writer is silent: fail it over.
    Orphan,
    /// `awake/<db>`: armed on winning a wake. Head still `Hot` and its writer silent: request failover, then park.
    Awake,
    /// `unbound/<db>`: armed before a create. No name binds the head: end it.
    Unbound,
    /// `fork/<C>`: armed before a fork. Edge still pending, or no name binds `C`: end it.
    Fork,
    /// `fork_edge/<C>`: armed before a fork opens its edge, naming the parent. Close the edge and release its hold:
    /// by then `C` never bound, ended, or bound and only the edge's own close failed.
    ForkEdge,
    /// `dispose/<db>`: armed before a drop; drives disposal by reachability.
    Dispose,
    /// `fence/<S>`: a declared loss retries `fence(S)`.
    Fence,
    /// An erasure's puncture deadline, `erase_by − L_key`. Armed before the erase is acknowledged.
    Erasure,
    /// Collection of retired files (GC by reachability).
    Collect,
    /// The erasure-verification sample.
    Sweep,
    /// `pin_expiry/<db>`: a history pin's folded expiry. Reach the database's writer, waking it if parked, so that a
    /// fold past the expiry drops the pin and the next root and collection let its history go.
    PinExpiry,
    /// `source/<db>`: a parked database's external source poll. Ask upstream for its offsets or high-water mark only,
    /// never a payload; wake the database if upstream is past the folded cursor, else poll again later.
    Source,
}

impl DueKind {
    pub const ALL: [Self; 12] = [
        Self::Orphan, Self::Awake, Self::Unbound, Self::Fork, Self::ForkEdge, Self::Dispose, Self::Fence, Self::Erasure,
        Self::Collect, Self::Sweep, Self::PinExpiry, Self::Source,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Orphan => "orphan",
            Self::Awake => "awake",
            Self::Unbound => "unbound",
            Self::Fork => "fork",
            Self::ForkEdge => "fork_edge",
            Self::Dispose => "dispose",
            Self::Fence => "fence",
            Self::Erasure => "erasure",
            Self::Collect => "collect",
            Self::Sweep => "sweep",
            Self::PinExpiry => "pin_expiry",
            Self::Source => "source",
        }
    }

    fn parse(text: &str) -> Option<Self> { Self::ALL.into_iter().find(|kind| kind.as_str() == text) }

    /// `orphan` and `fence`: the id is a segment's, and the body carries the [`SegmentSubject`] it fences.
    pub fn is_segment(self) -> bool { matches!(self, Self::Orphan | Self::Fence) }
}

/// One timer: `due/<pool>/<hh>/<at>/<kind>/<id>`. The key is the whole marker; `id` is a database id (`Db`'s simple
/// form) or, for `orphan` and `fence`, a segment id in hex.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DueMarker {
    pub pool: Pool,
    /// Milliseconds since the Unix epoch.
    pub at: Millis,
    pub kind: DueKind,
    pub id: String,
}

/// The hashed timer prefix of an id: the first byte of SHA-256 over it.
pub fn due_prefix(id: &str) -> u8 {
    Sha256::digest(id.as_bytes())[0]
}

impl DueMarker {
    /// A marker about database `db`.
    pub fn of_db(pool: Pool, at: Millis, kind: DueKind, db: Db) -> Self { Self { pool, at, kind, id: db.to_string() } }

    /// A marker about segment `segment`.
    pub fn of_segment(pool: Pool, at: Millis, kind: DueKind, segment: u128) -> Self {
        Self { pool, at, kind, id: format!("{segment:032x}") }
    }

    /// The database this marker is about, when it is about one. A segment timer's id is a segment's, never a database's,
    /// although both are 32 hex digits.
    pub fn db(&self) -> Option<Db> {
        if self.kind.is_segment() { return None; }
        uuid::Uuid::try_parse(&self.id).ok().filter(|_| self.id.len() == 32).map(Db)
    }

    pub fn prefix(&self) -> u8 { due_prefix(&self.id) }

    pub fn key(&self) -> String {
        format!("due/{}/{:02x}/{:016}/{}/{}", self.pool, self.prefix(), self.at.max(0), self.kind.as_str(), self.id)
    }

    pub fn parse(key: &str) -> Result<Self> {
        let invalid = || Anomaly::incorrect("rtdb.directory/due-key", format!("Not a timer key: {key}"));
        let parts: Vec<&str> = key.split('/').collect();
        let ["due", pool, _, at, kind, id] = parts.as_slice() else { return Err(invalid()) };
        let marker = Self {
            pool: Pool::new(*pool),
            at: at.parse().map_err(|_| invalid())?,
            kind: DueKind::parse(kind).ok_or_else(invalid)?,
            id: (*id).to_owned(),
        };
        if marker.key() != key { return Err(invalid()); }
        Ok(marker)
    }
}

/// What a segment timer (`orphan`, `fence`) fences, written into its body when it is armed, before the CAS it covers.
/// An r4 fence addresses a segment by its genesis, and the key names only the segment id: the members are where the
/// runner asks for that genesis, which they return checked against the id (`Log::genesis(id, members)`), and `db` is
/// the database whose head the runner re-reads after the fence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentSubject {
    pub db: Db,
    pub members: Vec<SubjectMember>,
}

/// One member of a [`SegmentSubject`]'s segment: the keeper's id (its certificate's UUID, in hex) and its zone, as the
/// genesis names them. It names no key: a keeper's fence replies verify under its cell-CA identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "SubjectMemberBody")]
pub struct SubjectMember {
    pub keeper: String,
    pub zone: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubjectMemberBody {
    keeper: String,
    zone: String,
    #[serde(default, rename = "key")]
    _legacy_key: Option<String>,
}

impl From<SubjectMemberBody> for SubjectMember {
    fn from(body: SubjectMemberBody) -> Self {
        Self {
            keeper: body.keeper,
            zone: body.zone,
        }
    }
}

/// The body of a timer object (SPEC r4 §5.1). Readers act on the key; the name and the segment subject are the only
/// parts a fired timer reads.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkerBody {
    format: u32,
    kind: DueKind,
    armed_by: String,
    /// The name an `unbound` or `fork` timer checks the binding of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    /// The segment an `orphan` or `fence` timer fences.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    segment: Option<SegmentSubject>,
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

/// `masking-mark/<domain>/<db>`: the newest position of each of a database's erase ledgers, which a descendant reads
/// in place of listing them. Its writer advances it before acknowledging the erase or revocation at that position, so
/// a ledger listing that ends past the mark holds only what was never acknowledged.
///
/// Wire shape (format 1): `{"erase": <position> | null, "revocation": <position> | null}`, positions as the ledgers
/// name their entries and records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaskingMark {
    /// The newest entry of the database's erase ledger.
    pub erase: Option<u64>,
    /// The newest custody revocation record of the database.
    pub revocation: Option<u64>,
}

impl MaskingMark {
    /// The newer of each position of `self` and `other`.
    pub fn joined(self, other: Self) -> Self {
        Self { erase: self.erase.max(other.erase), revocation: self.revocation.max(other.revocation) }
    }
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

    // masking-mark/<domain>/<db>

    pub fn masking_mark_key(domain: &str, db: Db) -> Result<String> {
        component("domain", domain)?;
        Ok(format!("masking-mark/{domain}/{db}"))
    }

    pub async fn masking_mark(&self, domain: &str, db: Db) -> Result<Option<Tagged<MaskingMark>>> {
        read(self.store.as_ref(), &Self::masking_mark_key(domain, db)?).await
    }

    /// Advances `db`'s masking mark to at least `to`, by CAS from the mark as read; a mark already there is left as it
    /// is, so a mark never moves back.
    pub async fn advance_masking_mark(&self, domain: &str, db: Db, to: MaskingMark) -> Result<()> {
        let key = Self::masking_mark_key(domain, db)?;
        for _ in 0..16 {
            let observed = read::<MaskingMark>(self.store.as_ref(), &key).await?;
            let joined = observed.as_ref().map_or(to, |observed| observed.value.joined(to));
            if observed.as_ref().is_some_and(|observed| observed.value == joined) { return Ok(()) }
            if cas(self.store.as_ref(), &key, observed.as_ref().map(|observed| &observed.tag), &joined).await?.applied().is_some() { return Ok(()) }
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.directory/masking-mark-contended",
            format!("{key} kept changing under its advance")))
    }

    // due/<pool>/<hh>/<at>/<kind>/<id>

    /// Arms a timer: a create-only put, durable when this returns. Arming one that exists is success, so every arm
    /// is idempotent and a retry after an unknown outcome is safe.
    pub async fn arm(&self, marker: &DueMarker, armed_by: &str) -> Result<()> {
        self.arm_named(marker, armed_by, None).await
    }

    /// [`Registers::arm`] with the name an `unbound` or `fork` timer checks when it fires, or the parent database a
    /// `fork_edge` timer closes the edge of.
    pub async fn arm_named(&self, marker: &DueMarker, armed_by: &str, name: Option<&str>) -> Result<()> {
        self.arm_body(marker, MarkerBody { format: FORMAT, kind: marker.kind, armed_by: armed_by.to_owned(), name: name.map(str::to_owned), segment: None }).await
    }

    /// [`Registers::arm`] for a segment timer (`orphan`, `fence`), with the subject it fences. The subject is in the
    /// marker's body from its create-only put, so a runner never finds the marker without it.
    pub async fn arm_segment(&self, marker: &DueMarker, armed_by: &str, subject: &SegmentSubject) -> Result<()> {
        if !marker.kind.is_segment() {
            return Err(Anomaly::incorrect("rtdb.directory/due-key", format!("{} is not a segment timer", marker.key())));
        }
        self.arm_body(marker, MarkerBody {
            format: FORMAT, kind: marker.kind, armed_by: armed_by.to_owned(), name: None, segment: Some(subject.clone()),
        }).await
    }

    async fn arm_body(&self, marker: &DueMarker, body: MarkerBody) -> Result<()> {
        component("pool", marker.pool.as_str())?;
        component("timer id", &marker.id)?;
        let bytes = serde_json::to_vec(&body).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
        match self.store.put(&marker.key(), bytes, Expect::Absent).await? {
            Put::Applied(_) | Put::Conflict => Ok(()),
        }
    }

    /// The name a marker was armed with, if it exists and carries one.
    pub async fn marker_name(&self, marker: &DueMarker) -> Result<Option<String>> {
        Ok(self.marker_body(marker).await?.and_then(|body| body.name))
    }

    /// The segment a segment timer was armed with, if it exists and carries one.
    pub async fn marker_segment(&self, marker: &DueMarker) -> Result<Option<SegmentSubject>> {
        Ok(self.marker_body(marker).await?.and_then(|body| body.segment))
    }

    async fn marker_body(&self, marker: &DueMarker) -> Result<Option<MarkerBody>> {
        let Some((bytes, _)) = self.store.get(&marker.key()).await? else { return Ok(None) };
        serde_json::from_slice(&bytes).map(Some).map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))
    }

        /// Whether a marker exists.
    pub async fn armed(&self, marker: &DueMarker) -> Result<bool> {
        Ok(self.store.get(&marker.key()).await?.is_some())
    }

    /// `pool`'s markers under hashed prefix `prefix` due by `until`, earliest first, at most `limit`.
    pub async fn due(&self, pool: &Pool, prefix: u8, until: Millis, limit: usize) -> Result<Vec<DueMarker>> {
        component("pool", pool.as_str())?;
        let listing = format!("due/{pool}/{prefix:02x}/");
        let mut due = Vec::new();
        for key in self.store.list(&listing, None, limit).await? {
            let marker = DueMarker::parse(&key)?;
            // Keys sort by `at`: the first one not yet due ends the listing.
            if marker.at > until { break; }
            due.push(marker);
        }
        Ok(due)
    }

    /// Every marker about `id` in `pool`, of any kind and time.
    pub async fn markers_of(&self, pool: &Pool, id: &str) -> Result<Vec<DueMarker>> {
        component("pool", pool.as_str())?;
        let listing = format!("due/{pool}/{:02x}/", due_prefix(id));
        let mut found = Vec::new();
        for key in list_all(self.store.as_ref(), &listing).await? {
            let marker = DueMarker::parse(&key)?;
            if marker.id == id { found.push(marker); }
        }
        Ok(found)
    }

    /// Deletes a marker once its work ran, or its subject showed nothing is owed.
    pub async fn clear(&self, marker: &DueMarker) -> Result<()> {
        self.store.delete(&marker.key()).await
    }

    // named/<cell>/<db>

    pub fn named_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("named/{cell}/{db}"))
    }

    /// The name `db` was born under, as the control plane recorded it.
    pub async fn named(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<NamedRecord>>> {
        read(self.store.as_ref(), &Self::named_key(cell, db)?).await
    }

    /// The control plane's CAS on `named/<cell>/<db>` (absent `observed`: create-only).
    pub async fn put_named(&self, cell: &Cell, db: Db, observed: Option<&Tag>, record: &NamedRecord) -> Result<Put> {
        component("name", &record.name)?;
        cas(self.store.as_ref(), &Self::named_key(cell, db)?, observed, record).await
    }

    /// Deletes `db`'s `named/` record: a loss successor whose declaration was refused, which no name ever bound.
    pub async fn forget_named(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&Self::named_key(cell, db)?).await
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

/// `named/<cell>/<db>`: the name a database was born under, written by the control plane when it plans a create or a
/// fork, and when a restore's kept fork or a declared loss's successor is born. A hint, like a route (T9): the
/// adapter's lifecycle API names databases by id, and resolves the id through this record to a name whose
/// `name/<pool>/<name>` it then reads; only that name record says whether the name still binds the database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedRecord {
    pub name: String,
    /// The declared loss of this database, recorded before the seal that decides it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss: Option<LossRecord>,
    /// The kept retry record of the fork that made this database, which its drop deletes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_decision: Option<RetryId>,
    /// For a loss successor, the lost database whose `loss` names it: a declaration retried once the name binds this
    /// database finds the loss to complete through it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub succeeds: Option<Db>,
}

impl NamedRecord {
    pub fn new(name: impl Into<String>) -> Self { Self { name: name.into(), loss: None, fork_decision: None, succeeds: None } }
}

/// A declared loss: the successor that continues the history, and the prefix the lost database and the successor
/// share, fixed by the successor's birth root before the seal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossRecord {
    pub successor: Db,
    pub surviving: SurvivingCut,
    pub stage: LossStage,
}

/// Whether the `End{successor, lost}` that decides a [`LossRecord`] is known to be sealed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LossStage {
    /// Recorded before the seal, which may or may not have happened.
    Pending,
    /// The seal happened, and the name moved to the successor.
    Decided,
}

/// The highest commit position a lost database and its successor share, and the system time of its last batch at or
/// below it. Position zero is the empty prefix, with no time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SurvivingCut {
    pub position: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_micros: Option<i64>,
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
    async fn a_masking_mark_only_moves_forward() {
        let registers = registers();
        assert_eq!(registers.masking_mark("blue", db(1)).await.unwrap(), None);
        registers.advance_masking_mark("blue", db(1), MaskingMark { erase: Some(7), revocation: None }).await.unwrap();
        registers.advance_masking_mark("blue", db(1), MaskingMark { erase: Some(3), revocation: Some(5) }).await.unwrap();
        assert_eq!(registers.masking_mark("blue", db(1)).await.unwrap().unwrap().value, MaskingMark { erase: Some(7), revocation: Some(5) });
    }

    #[test]
    fn a_source_marker_round_trips_as_a_database_timer() {
        let poll = DueMarker::of_db(Pool::new("p"), 9, DueKind::Source, db(3));
        assert!(poll.key().contains("/source/"));
        assert_eq!(DueMarker::parse(&poll.key()).unwrap(), poll);
        assert_eq!(poll.db(), Some(db(3)));
    }

    #[test]
    fn a_pin_expiry_marker_round_trips_as_a_database_timer() {
        let expiry = DueMarker::of_db(Pool::new("p"), 9, DueKind::PinExpiry, db(3));
        assert!(expiry.key().contains("/pin_expiry/"));
        assert_eq!(DueMarker::parse(&expiry.key()).unwrap(), expiry);
        assert_eq!(expiry.db(), Some(db(3)));
    }

    #[test]
    fn a_marker_key_round_trips_and_sorts_by_time_within_its_prefix() {
        let early = DueMarker::of_db(Pool::new("p"), 5, DueKind::Erasure, db(7));
        let late = DueMarker { at: 50, ..early.clone() };
        assert_eq!(DueMarker::parse(&early.key()).unwrap(), early);
        assert_eq!(early.db(), Some(db(7)));
        assert!(early.key() < late.key());
        assert!(early.key().starts_with(&format!("due/p/{:02x}/", early.prefix())));
        let orphan = DueMarker::of_segment(Pool::new("p"), 5, DueKind::Orphan, 0xabc);
        assert_eq!(DueMarker::parse(&orphan.key()).unwrap(), orphan);
        assert_eq!(orphan.db(), None, "a segment id is not a database id");
    }

    #[tokio::test]
    async fn a_segment_timer_carries_its_subject_from_its_create() {
        let registers = registers();
        let fence = DueMarker::of_segment(Pool::new("p"), 5, DueKind::Fence, u128::MAX - 7);
        let subject = SegmentSubject {
            db: db(9),
            members: vec![SubjectMember { keeper: format!("{:x}", 3u128), zone: "a".into() }],
        };
        registers.arm_segment(&fence, "x", &subject).await.unwrap();
        assert_eq!(registers.marker_segment(&fence).await.unwrap(), Some(subject.clone()));
        // Create-only: a second arm keeps the first body.
        registers.arm_segment(&fence, "y", &SegmentSubject { db: db(10), ..subject.clone() }).await.unwrap();
        assert_eq!(registers.marker_segment(&fence).await.unwrap(), Some(subject));
        assert!(registers.arm_segment(&DueMarker::of_db(Pool::new("p"), 5, DueKind::Awake, db(9)), "x", &SegmentSubject {
            db: db(9), members: Vec::new(),
        }).await.is_err());
    }

    #[tokio::test]
    async fn a_segment_timer_reopens_with_legacy_member_keys() {
        let registers = registers();
        let fence = DueMarker::of_segment(Pool::new("p"), 5, DueKind::Fence, 7);
        let body = serde_json::json!({
            "format": 1,
            "kind": "fence",
            "armed_by": "x",
            "segment": {
                "db": db(9),
                "members": [{"keeper": "3", "zone": "a", "key": "0a".repeat(32)}],
            },
        });
        let bytes = serde_json::to_vec(&body).unwrap();
        registers
            .store
            .put(&fence.key(), bytes, Expect::Absent)
            .await
            .unwrap()
            .applied()
            .unwrap();

        let subject = registers.marker_segment(&fence).await.unwrap().unwrap();
        assert_eq!(subject.db, db(9));
        assert_eq!(
            serde_json::to_value(subject.members).unwrap(),
            serde_json::json!([{"keeper": "3", "zone": "a"}]),
        );
        assert!(
            serde_json::from_value::<SubjectMember>(serde_json::json!({
                "keeper": "3",
                "zone": "a",
                "unknown": true,
            }))
            .is_err()
        );
    }

    #[tokio::test]
    async fn timers_are_create_only_idempotent_pool_scoped_and_listed_earliest_first() {
        let registers = registers();
        let pool = Pool::new("p");
        let marker = |at, kind| DueMarker::of_db(pool.clone(), at, kind, db(9));
        registers.arm(&marker(30, DueKind::Erasure), "n").await.unwrap();
        registers.arm(&marker(30, DueKind::Erasure), "n").await.unwrap();
        registers.arm(&marker(10, DueKind::Collect), "n").await.unwrap();
        registers.arm(&marker(90, DueKind::Dispose), "n").await.unwrap();
        let prefix = marker(0, DueKind::Erasure).prefix();
        assert_eq!(registers.due(&pool, prefix, 50, 10).await.unwrap(), vec![marker(10, DueKind::Collect), marker(30, DueKind::Erasure)]);
        assert!(registers.due(&Pool::new("q"), prefix, 100, 10).await.unwrap().is_empty());
        registers.clear(&marker(10, DueKind::Collect)).await.unwrap();
        assert_eq!(registers.markers_of(&pool, &db(9).to_string()).await.unwrap().len(), 2);
    }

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
        assert!(registers.due(&Pool::new("c"), alice.prefix(), i64::MAX, 10).await.unwrap().is_empty(), "a pool named like the cell lists none");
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

    #[tokio::test]
    async fn a_named_record_is_created_once_and_carries_a_loss() {
        let registers = registers();
        let cell = Cell::new("c");
        registers.put_named(&cell, db(1), None, &NamedRecord::new("orders")).await.unwrap().applied().unwrap();
        assert_eq!(registers.put_named(&cell, db(1), None, &NamedRecord::new("other")).await.unwrap(), Put::Conflict);
        let observed = registers.named(&cell, db(1)).await.unwrap().unwrap();
        let loss = LossRecord { successor: db(2), surviving: SurvivingCut { position: 7, time_micros: Some(70) }, stage: LossStage::Decided };
        let lost = NamedRecord { loss: Some(loss), ..observed.value.clone() };
        registers.put_named(&cell, db(1), Some(&observed.tag), &lost).await.unwrap().applied().unwrap();
        assert_eq!(registers.named(&cell, db(1)).await.unwrap().unwrap().value, lost);
    }
}
