//! The draft-4 registers on the object store (IDEAL §7, §8, §9), replacing the P4 table's `name#`, `route#`,
//! `member#`, `worker#` and `due#` key classes.
//!
//! | Key | Value | Only writer | Write |
//! | --- | --- | --- | --- |
//! | `route/<cell>/<name>` | [`RouteRecord`]: the name's pool and [`Tier`] | the control plane | CAS (`If-None-Match` / `If-Match`) |
//! | `name/<pool>/<name>` | [`NameRecord`]: `Bound{db}`, `Dropped{db}` or `Moved{pool}` | a node of that pool | create-only to bind, CAS to change |
//! | `member/<pool>/<ring>/<node>` | [`MemberRecord`]: a hint, of a node or a worker | that node or worker | its own key; delete on drain |
//! | `domain/<pool>/domain` | [`PoolDomainRecord`]: the storage domain the pool's nodes serve | a node of that pool | create-only, never changed |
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
use std::time::Duration;

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::store::{ConditionalStore, Expect, Put, Tag};
use crate::{Cell, Domain, FormatVersion, Millis, NodeId, Pool};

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

/// `route/<cell>/<name>`: the pool a name lives in, and its tier. Written only by the control plane, read-only for
/// nodes, cached by the edge.
///
/// Wire shape (format 1): `{"pool": "<pool>", "tier": "free" | "standard"}`. Every route is written with its tier,
/// `Standard` included (a hard cutover: no reader that predates the field is kept). A route with no `tier` decodes as
/// `Standard`, for robustness only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteRecord {
    pub pool: Pool,
    #[serde(default)]
    pub tier: Tier,
}

impl RouteRecord {
    pub fn new(pool: Pool, tier: Tier) -> Self { Self { pool, tier } }
}

const DAY: Duration = Duration::from_secs(86_400);

/// A name's service tier (owner decision O7), carried on its route. It bounds the history window: `Free` keeps at most
/// one day of superseded versions, `Standard` at most 35 days (storage's `MAX_HISTORY_WINDOW`). Only the control
/// process writes it; the node that applies a window re-reads it from the route.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    Free,
    #[default]
    Standard,
}

impl Tier {
    /// The widest history window the tier allows: 1 day for `Free`, 35 days for `Standard`.
    pub const fn max_history_window(self) -> Duration {
        match self {
            Self::Free => DAY,
            Self::Standard => Duration::from_secs(35 * 86_400),
        }
    }

    /// The window a new database of the tier keeps unless asked otherwise: 1 day for `Free`, 7 days for `Standard`.
    pub const fn default_history_window(self) -> Duration {
        match self {
            Self::Free => DAY,
            Self::Standard => Duration::from_secs(7 * 86_400),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Free => "free",
            Self::Standard => "standard",
        }
    }
}

impl fmt::Display for Tier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.as_str()) }
}

/// `name/<pool>/<name>`: what a name is in that pool. Three states, none an intent (SPEC r4 §5.1): every lifecycle step
/// is a seal on the database's head, and the name changes only around it (create-only bind after the head exists,
/// `Dropped` after `seal(End)`, `Moved` after a pool move's successor is bound). A crash between leaves an unnamed head,
/// which its `unbound` or `fork` timer ends, or a name whose head is `End`, which answers `Gone`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum NameRecord {
    Bound {
        /// The fork depth is not here: its only copy is the root encoding, which storage's `fork_cold` checks.
        db: Db,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        share: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read_fanout: Option<u32>,
    },
    Dropped { db: Db },
    /// The database moved to `pool`; the route says so too once the control plane updates it.
    Moved { pool: Pool },
}

impl NameRecord {
    pub fn bound(db: Db) -> Self { Self::Bound { db, share: None, read_fanout: None } }

    /// The database a bound name serves.
    pub fn serving(&self) -> Option<Db> {
        match self {
            Self::Bound { db, .. } => Some(*db),
            _ => None,
        }
    }
}

/// What a member of a pool is. Both write `member/<pool>/`; only nodes are routing, waking and timer candidates.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberRole {
    /// A writer of the pool's databases.
    #[default]
    Node,
    /// A compaction worker of the pool: the nodes' job dispatch targets, and a zone peer cache. Never a candidate.
    Worker,
}

impl MemberRole {
    pub fn is_node(&self) -> bool { *self == Self::Node }
}

/// `domain/<pool>/domain`: the storage domain a pool's nodes serve. Written once, by the pool's first node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolDomainRecord {
    pub domain: Domain,
}

/// `member/<pool>/<ring>/<node>`: one node's or worker's self-written hint.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberRecord {
    /// A node or a worker. Absent: a node.
    #[serde(default, skip_serializing_if = "MemberRole::is_node")]
    pub role: MemberRole,
    pub zone: String,
    /// The peer address the edge and other nodes dial.
    pub addr: String,
    /// The node's writer key digest (hex SHA-256 of its SPKI): a `Hot` head names its writer by it, and this maps it
    /// back to an address to redirect to.
    pub key_digest: String,
    /// Where the node serves its disk cache to its zone's peers, `IP:PORT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_cache: Option<String>,
    /// The lifetime of the node's disk cache: its rank id. Absent: the node id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<String>,
    /// The highest record and page format the node reads; it reads every format from the first up to it (L8).
    pub reads_up_to: FormatVersion,
    /// Draining: new wakes skip it, redirects still land.
    #[serde(default)]
    pub draining: bool,
    /// Load in `[0, 1]`.
    #[serde(default)]
    pub utilization: f64,
    /// The hint lapses here, by the reader's clock.
    pub expires_at: Millis,
}

impl MemberRecord {
    /// A node, serving, unexpired by the reader's clock, and able to read `format` when one is required.
    pub fn is_candidate(&self, now: Millis, format: Option<FormatVersion>) -> bool {
        self.role == MemberRole::Node && !self.draining && self.expires_at > now
            && format.is_none_or(|format| format <= self.reads_up_to)
    }

    /// A worker, serving and unexpired by the reader's clock: a job dispatch target.
    pub fn is_worker(&self, now: Millis) -> bool {
        self.role == MemberRole::Worker && !self.draining && self.expires_at > now
    }

    /// What the ring places this member by: its cache lifetime, else its node id.
    pub fn rank_id<'a>(&'a self, node: &'a NodeId) -> &'a str {
        self.cache.as_deref().unwrap_or(node.as_str())
    }
}

/// The pool's format gate (IDEAL L8): the highest format every unexpired member reads, node or worker, draining or
/// not. `None` when none is unexpired.
pub fn records_format_gate<'a>(members: impl IntoIterator<Item = &'a MemberRecord>, now: Millis) -> Option<FormatVersion> {
    members.into_iter().filter(|member| member.expires_at > now).map(|member| member.reads_up_to).min()
}

/// What a member alias is keyed by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AliasKind {
    /// The node's writer key digest, as a `Hot` head names it.
    Writer,
    /// The node id, as its certificate names it.
    Node,
}

impl AliasKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Writer => "writer",
            Self::Node => "node",
        }
    }
}

/// `alias/<pool>/<kind>/<id>`: a node's self-written pointer to its own member key, so a lookup by writer key or node
/// id reads two records rather than the pool. A hint like the member record it points at (T9).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberAlias {
    ring: String,
    node: String,
}

impl MemberAlias {
    fn points_at(&self, key: &MemberKey) -> bool { self.ring == key.ring && self.node == key.node.as_str() }
}

/// One member's place on its pool's ring, from a listing alone.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemberKey {
    pub ring: String,
    pub node: NodeId,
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

    pub fn terminals(&self) -> terminal::TerminalRegisters<'_> {
        terminal::TerminalRegisters { store: self.store.as_ref() }
    }

    // route/<cell>/<name>

    pub fn route_key(cell: &Cell, name: &str) -> Result<String> {
        component("cell", cell.as_str())?;
        component("name", name)?;
        Ok(format!("route/{cell}/{name}"))
    }

    pub async fn route(&self, cell: &Cell, name: &str) -> Result<Option<Tagged<RouteRecord>>> {
        read(self.store.as_ref(), &Self::route_key(cell, name)?).await
    }

    /// The control plane's CAS on a route. Nodes hold no IAM grant to write `route/`.
    pub async fn put_route(&self, cell: &Cell, name: &str, observed: Option<&Tag>, record: &RouteRecord) -> Result<Put> {
        component("pool", record.pool.as_str())?;
        cas(self.store.as_ref(), &Self::route_key(cell, name)?, observed, record).await
    }

    // name/<pool>/<name>

    pub fn name_key(pool: &Pool, name: &str) -> Result<String> {
        component("pool", pool.as_str())?;
        component("name", name)?;
        Ok(format!("name/{pool}/{name}"))
    }

    pub async fn name(&self, pool: &Pool, name: &str) -> Result<Option<Tagged<NameRecord>>> {
        read(self.store.as_ref(), &Self::name_key(pool, name)?).await
    }

    /// A CAS on a name by a node of `pool`, from `observed` (absent: create-only). The legal moves:
    /// - bind: absent, `Dropped` or `Moved` → `Bound{db}` with a database the name did not just drop;
    /// - drop: `Bound{db}` → `Dropped{db}`;
    /// - move: `Bound{db}` → `Moved{pool}`;
    /// - declared loss: `Bound{D}` → `Bound{D′}`.
    pub async fn put_name(&self, pool: &Pool, name: &str, observed: Option<&Tagged<NameRecord>>, record: &NameRecord) -> Result<Put> {
        use NameRecord::*;
        let legal = match (observed.map(|observed| &observed.value), record) {
            (None, Bound { .. }) => true,
            (Some(Dropped { db: was }), Bound { db, .. }) => was != db,
            (Some(Moved { .. }), Bound { .. }) => true,
            (Some(Bound { db: was, .. }), Dropped { db }) => was == db,
            (Some(Bound { .. }), Moved { pool: to }) => to != pool,
            (Some(Bound { db: was, .. }), Bound { db, .. }) => was != db,
            _ => false,
        };
        if !legal {
            return Err(Anomaly::incorrect(
                "rtdb.directory/name-transition",
                format!("A name cannot go from {:?} to {record:?}", observed.map(|observed| &observed.value)),
            ));
        }
        cas(self.store.as_ref(), &Self::name_key(pool, name)?, observed.map(|observed| &observed.tag), record).await
    }

    // member/<pool>/<ring>/<node>

    pub fn member_key(pool: &Pool, ring: &str, node: &NodeId) -> Result<String> {
        component("pool", pool.as_str())?;
        component("ring", ring)?;
        component("node", node.as_str())?;
        Ok(format!("member/{pool}/{ring}/{node}"))
    }

    fn member_from_key(pool: &Pool, key: &str) -> Option<MemberKey> {
        let rest = key.strip_prefix(&format!("member/{pool}/"))?;
        let (ring, node) = rest.split_once('/')?;
        Some(MemberKey { ring: ring.to_owned(), node: NodeId::new(node) })
    }

    pub async fn member(&self, pool: &Pool, key: &MemberKey) -> Result<Option<MemberRecord>> {
        Ok(read::<MemberRecord>(self.store.as_ref(), &Self::member_key(pool, &key.ring, &key.node)?).await?.map(|tagged| tagged.value))
    }

    /// The first `k` members clockwise from ring position `from` (SPEC r4 §5.3): one listing that starts after `from`,
    /// and a second from the start of the ring when it wraps. Strongly consistent, O(k), and no record is read.
    pub async fn ring_from(&self, pool: &Pool, from: &str, k: usize) -> Result<Vec<MemberKey>> {
        component("pool", pool.as_str())?;
        let prefix = format!("member/{pool}/");
        let start = format!("{prefix}{from}");
        let mut found: Vec<MemberKey> = self.store.list(&prefix, Some(&start), k).await?
            .iter().filter_map(|key| Self::member_from_key(pool, key)).collect();
        if found.len() < k {
            for key in self.store.list(&prefix, None, k).await? {
                if found.len() >= k { break; }
                let Some(member) = Self::member_from_key(pool, &key) else { continue };
                if found.contains(&member) { break; }
                found.push(member);
            }
        }
        Ok(found)
    }

    /// Every member key of `pool`. For a drain's successor and tests; routing uses [`Registers::ring_from`].
    pub async fn member_keys(&self, pool: &Pool) -> Result<Vec<MemberKey>> {
        component("pool", pool.as_str())?;
        Ok(list_all(self.store.as_ref(), &format!("member/{pool}/")).await?.iter().filter_map(|key| Self::member_from_key(pool, key)).collect())
    }

    /// Every member record of `pool`: the pool format gate's input ([`records_format_gate`]), and a drain's. Routing
    /// never reads this; it uses [`Registers::ring_from`].
    pub async fn members(&self, pool: &Pool) -> Result<Vec<(MemberKey, MemberRecord)>> {
        let mut members = Vec::new();
        for key in self.member_keys(pool).await? {
            if let Some(record) = self.member(pool, &key).await? {
                members.push((key, record));
            }
        }
        Ok(members)
    }

        /// A node or worker writes its own member record, at the ring position of its rank id. A node also writes its two
    /// aliases ([`Registers::member_by_writer`], [`Registers::member_by_node`]).
    pub async fn advertise_member(&self, pool: &Pool, node: &NodeId, record: &MemberRecord) -> Result<MemberKey> {
        let ring = ring_position(record.rank_id(node));
        let key = Self::member_key(pool, &ring, node)?;
        // One writer per key: put over whatever is there. A conflict is only this node racing itself; its next
        // refresh lands.
        self.put_over(&key, record).await?;
        let member = MemberKey { ring, node: node.clone() };
        if record.role == MemberRole::Node {
            let alias = MemberAlias { ring: member.ring.clone(), node: member.node.as_str().to_owned() };
            self.put_over(&Self::alias_key(pool, AliasKind::Writer, &record.key_digest)?, &alias).await?;
            self.put_over(&Self::alias_key(pool, AliasKind::Node, node.as_str())?, &alias).await?;
        }
        Ok(member)
    }

    async fn put_over<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        let observed = self.store.get(key).await?.map(|(_, tag)| tag);
        let _ = cas(self.store.as_ref(), key, observed.as_ref(), value).await?;
        Ok(())
    }

    /// A node removes its own member record as the last step of a drain, or when its rank id changes, and the aliases
    /// that still point at it.
    pub async fn withdraw_member(&self, pool: &Pool, key: &MemberKey) -> Result<()> {
        let record = self.member(pool, key).await?;
        self.store.delete(&Self::member_key(pool, &key.ring, &key.node)?).await?;
        let Some(record) = record.filter(|record| record.role == MemberRole::Node) else { return Ok(()) };
        for alias in [Self::alias_key(pool, AliasKind::Writer, &record.key_digest)?, Self::alias_key(pool, AliasKind::Node, key.node.as_str())?] {
            if read::<MemberAlias>(self.store.as_ref(), &alias).await?.is_some_and(|held| held.value.points_at(key)) {
                self.store.delete(&alias).await?;
            }
        }
        Ok(())
    }

    // alias/<pool>/writer/<key_digest>, alias/<pool>/node/<node>

    pub fn alias_key(pool: &Pool, kind: AliasKind, id: &str) -> Result<String> {
        component("pool", pool.as_str())?;
        component("alias", id)?;
        Ok(format!("alias/{pool}/{}/{id}", kind.as_str()))
    }

    async fn aliased(&self, pool: &Pool, kind: AliasKind, id: &str) -> Result<Option<(MemberKey, MemberRecord)>> {
        let Some(alias) = read::<MemberAlias>(self.store.as_ref(), &Self::alias_key(pool, kind, id)?).await? else { return Ok(None) };
        let key = MemberKey { ring: alias.value.ring, node: NodeId::new(alias.value.node) };
        Ok(self.member(pool, &key).await?.map(|record| (key, record)))
    }

    /// The node member whose writer key digest is `key_digest`: two reads, an alias and its member record, never a
    /// listing. A stale alias, one whose record names another digest, answers `None`.
    pub async fn member_by_writer(&self, pool: &Pool, key_digest: &str) -> Result<Option<(MemberKey, MemberRecord)>> {
        Ok(self.aliased(pool, AliasKind::Writer, key_digest).await?.filter(|(_, record)| record.key_digest == key_digest))
    }

    /// The node member whose node id is `node`: two reads, never a listing.
    pub async fn member_by_node(&self, pool: &Pool, node: &NodeId) -> Result<Option<(MemberKey, MemberRecord)>> {
        Ok(self.aliased(pool, AliasKind::Node, node.as_str()).await?.filter(|(key, _)| key.node == *node))
    }

    // domain/<pool>/domain

    pub fn pool_domain_key(pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("domain/{pool}/domain"))
    }

    /// The storage domain `pool`'s nodes serve, once one of them has started.
    pub async fn pool_domain(&self, pool: &Pool) -> Result<Option<Domain>> {
        Ok(read::<PoolDomainRecord>(self.store.as_ref(), &Self::pool_domain_key(pool)?).await?.map(|record| record.value.domain))
    }

    /// A node of `pool` binds the pool to the storage domain it serves before it advertises itself. The first node
    /// binds it; a node of another domain is refused `rtdb.directory/pool-domain`, so a pool never spans two.
    pub async fn bind_pool_domain(&self, pool: &Pool, domain: &Domain) -> Result<()> {
        let key = Self::pool_domain_key(pool)?;
        component("domain", domain.as_str())?;
        let bound = match read::<PoolDomainRecord>(self.store.as_ref(), &key).await? {
            Some(bound) => bound.value.domain,
            None => match cas(self.store.as_ref(), &key, None, &PoolDomainRecord { domain: domain.clone() }).await? {
                Put::Applied(_) => return Ok(()),
                Put::Conflict => self.pool_domain(pool).await?
                    .ok_or_else(|| crate::outcome_unknown(format!("{key} conflicted and then read as absent")))?,
            },
        };
        if bound == *domain { return Ok(()) }
        Err(Anomaly::incorrect("rtdb.directory/pool-domain", format!("Pool {pool} serves storage domain {bound}, not {domain}")))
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

    fn registers() -> Registers { Registers::new(Arc::new(FileStore::in_memory())) }

    fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }

    #[tokio::test]
    async fn a_masking_mark_only_moves_forward() {
        let registers = registers();
        assert_eq!(registers.masking_mark("blue", db(1)).await.unwrap(), None);
        registers.advance_masking_mark("blue", db(1), MaskingMark { erase: Some(7), revocation: None }).await.unwrap();
        registers.advance_masking_mark("blue", db(1), MaskingMark { erase: Some(3), revocation: Some(5) }).await.unwrap();
        assert_eq!(registers.masking_mark("blue", db(1)).await.unwrap().unwrap().value, MaskingMark { erase: Some(7), revocation: Some(5) });
    }

    #[tokio::test]
    async fn a_pool_binds_to_the_first_storage_domain_its_nodes_serve() {
        let registers = registers();
        let pool = Pool::new("p");
        assert_eq!(registers.pool_domain(&pool).await.unwrap(), None);
        registers.bind_pool_domain(&pool, &Domain::new("blue")).await.unwrap();
        registers.bind_pool_domain(&pool, &Domain::new("blue")).await.unwrap();
        assert_eq!(registers.pool_domain(&pool).await.unwrap(), Some(Domain::new("blue")));
        let refused = registers.bind_pool_domain(&pool, &Domain::new("green")).await.unwrap_err();
        assert_eq!(refused.code, "rtdb.directory/pool-domain");
        assert_eq!(registers.pool_domain(&pool).await.unwrap(), Some(Domain::new("blue")), "a refused bind leaves the pool's domain");
    }

    #[test]
    fn every_route_is_written_with_its_tier_and_one_without_reads_as_standard() {
        let old = br#"{"format":1,"value":{"pool":"p"}}"#;
        assert_eq!(decode::<RouteRecord>(old).unwrap(), RouteRecord::new(Pool::new("p"), Tier::Standard));
        let standard = encode(&RouteRecord::new(Pool::new("p"), Tier::Standard)).unwrap();
        assert_eq!(standard, br#"{"format":1,"value":{"pool":"p","tier":"standard"}}"#.to_vec(), "a standard route names its tier");
        let free = encode(&RouteRecord::new(Pool::new("p"), Tier::Free)).unwrap();
        assert_eq!(free, br#"{"format":1,"value":{"pool":"p","tier":"free"}}"#.to_vec());
        assert_eq!(decode::<RouteRecord>(&free).unwrap().tier, Tier::Free);
        assert_eq!(decode::<RouteRecord>(br#"{"format":1,"value":{"pool":"p","tier":"standard"}}"#).unwrap().tier, Tier::Standard);
        assert!(decode::<RouteRecord>(br#"{"format":1,"value":{"pool":"p","tier":"gold"}}"#).is_err());
        assert_eq!(Tier::Free.max_history_window(), Duration::from_secs(86_400));
        assert_eq!(Tier::Standard.max_history_window(), Duration::from_secs(35 * 86_400));
        assert_eq!(Tier::Free.default_history_window(), Duration::from_secs(86_400));
        assert_eq!(Tier::Standard.default_history_window(), Duration::from_secs(7 * 86_400));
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

    fn node_record(digest: &str, cache: Option<&str>) -> MemberRecord {
        MemberRecord {
            role: MemberRole::Node, zone: "a".into(), addr: "n:1".into(), key_digest: digest.into(), peer_cache: None,
            cache: cache.map(str::to_owned), reads_up_to: 1, draining: false, utilization: 0.0, expires_at: 10,
        }
    }

    #[tokio::test]
    async fn a_node_is_found_by_its_writer_key_or_its_id_without_listing_the_pool() {
        let registers = registers();
        let pool = Pool::new("p");
        let node = NodeId::new("n1");
        let key = registers.advertise_member(&pool, &node, &node_record("ab12", Some("cache-1"))).await.unwrap();
        assert_eq!(key.ring, ring_position("cache-1"), "the ring follows the cache's lifetime, not the node id");
        let (found, record) = registers.member_by_writer(&pool, "ab12").await.unwrap().unwrap();
        assert_eq!((found.clone(), record.key_digest.as_str()), (key.clone(), "ab12"));
        assert_eq!(registers.member_by_node(&pool, &node).await.unwrap().map(|(found, _)| found), Some(key.clone()));
        assert_eq!(registers.member_by_writer(&pool, "cd34").await.unwrap(), None);

        // A rank id change moves the member; the stale record goes and the aliases follow the new one.
        let moved = registers.advertise_member(&pool, &node, &node_record("ab12", None)).await.unwrap();
        registers.withdraw_member(&pool, &key).await.unwrap();
        assert_eq!(registers.member_by_node(&pool, &node).await.unwrap().map(|(found, _)| found), Some(moved.clone()),
            "withdrawing the old key leaves the aliases that point at the new one");
        registers.withdraw_member(&pool, &moved).await.unwrap();
        assert_eq!(registers.member_by_writer(&pool, "ab12").await.unwrap(), None);
        assert_eq!(registers.member_by_node(&pool, &node).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_worker_writes_no_alias() {
        let registers = registers();
        let pool = Pool::new("p");
        let worker = MemberRecord { role: MemberRole::Worker, ..node_record("ef56", None) };
        registers.advertise_member(&pool, &NodeId::new("w1"), &worker).await.unwrap();
        assert_eq!(registers.member_by_writer(&pool, "ef56").await.unwrap(), None);
        assert_eq!(registers.member_by_node(&pool, &NodeId::new("w1")).await.unwrap(), None);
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
    async fn names_bind_create_only_and_move_only_along_their_three_states() {
        let registers = registers();
        let pool = Pool::new("p");
        let first = NameRecord::bound(db(1));
        assert!(registers.put_name(&pool, "orders", None, &first).await.unwrap().applied().is_some());
        // A second create loses: the name is taken.
        assert_eq!(registers.put_name(&pool, "orders", None, &first).await.unwrap(), Put::Conflict);
        let bound = registers.name(&pool, "orders").await.unwrap().unwrap();
        assert!(registers.put_name(&pool, "orders", Some(&bound), &NameRecord::Dropped { db: db(2) }).await.is_err());
        registers.put_name(&pool, "orders", Some(&bound), &NameRecord::Dropped { db: db(1) }).await.unwrap().applied().unwrap();
        let dropped = registers.name(&pool, "orders").await.unwrap().unwrap();
        assert!(registers.put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db(1))).await.is_err(), "a dropped db is not rebound");
        registers.put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db(2))).await.unwrap().applied().unwrap();
        // A stale tag loses.
        assert_eq!(registers.put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db(3))).await.unwrap(), Put::Conflict);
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
    async fn format_gate_includes_draining_workers_until_their_record_expires() {
        let registers = registers();
        let pool = Pool::new("p");
        let writer = MemberRecord {
            role: MemberRole::Node,
            zone: "a".into(),
            addr: "x:1".into(),
            key_digest: "00".into(),
            peer_cache: None,
            cache: None,
            reads_up_to: 3,
            draining: false,
            utilization: 0.0,
            expires_at: 20,
        };
        let draining_worker = MemberRecord {
            role: MemberRole::Worker,
            reads_up_to: 2,
            draining: true,
            expires_at: 10,
            ..writer.clone()
        };
        let expiring_writer = MemberRecord {
            reads_up_to: 1,
            expires_at: 5,
            ..writer.clone()
        };
        for (node, record) in [
            ("writer", &writer),
            ("worker", &draining_worker),
            ("expiring", &expiring_writer),
        ] {
            registers
                .advertise_member(&pool, &NodeId::new(node), record)
                .await
                .unwrap();
        }

        let members = registers.members(&pool).await.unwrap();
        let gate = |now| records_format_gate(members.iter().map(|(_, record)| record), now);
        assert_eq!(gate(4), Some(1));
        assert_eq!(gate(5), Some(2));
        assert_eq!(gate(10), Some(3));
        assert_eq!(gate(20), None);

        assert!(writer.is_candidate(5, Some(2)));
        assert!(writer.is_candidate(5, Some(3)));
        assert!(!writer.is_candidate(5, Some(4)));
        assert!(!draining_worker.is_candidate(5, Some(2)));
        assert!(!expiring_writer.is_candidate(5, Some(1)));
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

    #[tokio::test]
    async fn the_ring_lists_k_members_clockwise_and_wraps() {
        let registers = registers();
        let pool = Pool::new("p");
        let record = |cache: &str| MemberRecord {
            role: MemberRole::Node, zone: "a".into(), addr: "x:1".into(), key_digest: "00".into(), peer_cache: None, cache: Some(cache.into()),
            reads_up_to: 1, draining: false, utilization: 0.0, expires_at: i64::MAX,
        };
        let mut placed = Vec::new();
        for n in 0..5 {
            placed.push(registers.advertise_member(&pool, &NodeId::new(format!("n{n}")), &record(&format!("c{n}"))).await.unwrap());
        }
        placed.sort();
        // From the fourth member's position: the fifth, then the first two from the start.
        let from = placed[3].ring.clone();
        let found = registers.ring_from(&pool, &from, 3).await.unwrap();
        assert_eq!(found, vec![placed[4].clone(), placed[0].clone(), placed[1].clone()]);
        assert_eq!(registers.ring_from(&pool, &from, 10).await.unwrap().len(), 5, "a short ring lists every member once");
    }
}
