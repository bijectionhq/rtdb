//! The P4 table of the endgame SPEC (§2 P4): one table, five key classes, each key a linearizable
//! compare-and-set register and nothing more.
//!
//! | Key | Value | Only writer | Condition |
//! | --- | --- | --- | --- |
//! | `name#<name>` | [`NameItem`] | lifecycle operations | version, plus the transitions of T7 and T13 ([`names`]) |
//! | `route#<pool>#<inc>` | [`RouteItem`] | the node holding the newest epoch of `inc` | `epoch ≥ stored.epoch` ([`Condition::Epoch`]) |
//! | `member#<pool>#<node>` | [`MemberItem`], with a TTL | that node | its own key |
//! | `worker#<domain>#<node>` | [`MemberItem`] of a worker, with a TTL | that worker | its own key |
//! | `due#<domain>#<bucket>#<inc>#<kind>` | [`DueItem`], in the due index | its armer | create; delete on clear; an `Owed` item only from a fold at least as new, exact before cover at one position ([`Condition::OwedRank`]) |
//!
//! `worker#` is the storage domain's worker roster, across every worker pool of the domain: holders dispatch
//! compaction jobs over it. It is a `member#` item in another partition, and the same kind of hint. Workers
//! never collect (OD-SP14); a pool's collector is ranked over its `member#` nodes.
//!
//! Only the name item carries authority (T7). Routes, members and deadlines are hints: every theorem
//! except T4 and T7 holds with their values replaced arbitrarily (T2). Nothing in this crate decides who
//! writes a database; that is P1's claim and release alone (R1).
//!
//! Backends: [`FileTable`] for development and simulation, and `DynamoTable` (feature `dynamodb`) for
//! production, on DynamoDB in one region.

use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

pub mod names;
mod file;
pub mod registers;
pub mod store;
#[cfg(feature = "s3")]
pub mod s3;
#[cfg(feature = "dynamodb")]
pub mod dynamo;

pub use file::FileTable;
pub use registers::{Db, DueKind, DueMarker, MemberKey, MemberRecord, NameRecord, Registers, RouteRecord, Tagged, records_format_gate};
pub use store::{ConditionalStore, Expect, FileStore, Put, Tag};
#[cfg(feature = "s3")]
pub use s3::S3Store;
#[cfg(feature = "dynamodb")]
pub use dynamo::DynamoTable;
pub use names::{Basis, LossEvidence, NameItem, NameState};

/// Bumped on every applied put of a key; the condition lifecycle writes are checked against.
pub type Version = u64;
/// A Logkeeper tenure epoch.
pub type Epoch = u64;
/// A position in a database's log.
pub type Position = u64;
/// A record or page format version (OD-SP22).
pub type FormatVersion = u32;
/// Milliseconds since the Unix epoch, by the writer's or the reader's clock.
pub type Millis = i64;

/// The number of due-index buckets per storage domain. A bucket is a function of the incarnation.
pub const DUE_BUCKETS: u16 = 16;

/// The code of an anomaly after which a write may or may not have applied: re-read before acting.
pub const OUTCOME_UNKNOWN: &str = "rtdb.directory/outcome-unknown";

pub fn now_ms() -> Millis {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|elapsed| elapsed.as_millis() as Millis).unwrap_or(0)
}

macro_rules! component {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self { Self(value.into()) }
            pub fn as_str(&self) -> &str { &self.0 }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(&self.0) }
        }
    };
}

component!(
    /// A pool: the unit of claim and compute isolation. Leads every route and member key.
    Pool
);
component!(
    /// A cell.
    Cell
);
component!(
    /// A storage domain: the unit of object and key isolation. Leads every due key.
    Domain
);
component!(
    /// A node id, as named by the node's certificate. Members are keyed by it, never by a key digest.
    NodeId
);

/// One incarnation of a database: one log, never reused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Incarnation(pub uuid::Uuid);

impl Incarnation {
    pub fn fresh() -> Self { Self(uuid::Uuid::new_v4()) }
}

impl fmt::Display for Incarnation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { write!(f, "{}", self.0.simple()) }
}

// ---------------------------------------------------------------------------------------------
// Keys

/// What a due item obliges, and the last component of its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DueKind {
    /// A multi-step lifecycle operation, re-run from the name's recorded state (R7).
    Lifecycle,
    /// A fork child's detach.
    Detach,
    /// A child's rewrite of inputs under an erased generation.
    ErasePull,
    /// Disposal of an ended incarnation.
    Dispose,
    /// A delayed key destroy, recomputed when it fires.
    Destroy,
    /// A flush deadline.
    Flush,
    /// An erasure deadline.
    Erase,
    /// A parked database's erase awaits its key rotation's retirement deadline record (`Owed`).
    FinishRotation,
    /// A parked database's descendant has not applied one of its erasure notices (`Owed`).
    WakeLaggards,
    /// A parked database's retired key generation reaches its retirement deadline (`Owed`).
    RetirementDeadline,
    /// A parked database's retired key generation reaches its legal erasure deadline δ_e (`Owed`).
    ErasureDeadline,
}

impl DueKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lifecycle => "lifecycle",
            Self::Detach => "detach",
            Self::ErasePull => "erase_pull",
            Self::Dispose => "dispose",
            Self::Destroy => "destroy",
            Self::Flush => "flush",
            Self::Erase => "erase",
            Self::FinishRotation => "finish_rotation",
            Self::WakeLaggards => "wake_laggards",
            Self::RetirementDeadline => "retirement_deadline",
            Self::ErasureDeadline => "erasure_deadline",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "lifecycle" => Self::Lifecycle,
            "detach" => Self::Detach,
            "erase_pull" => Self::ErasePull,
            "dispose" => Self::Dispose,
            "destroy" => Self::Destroy,
            "flush" => Self::Flush,
            "erase" => Self::Erase,
            "finish_rotation" => Self::FinishRotation,
            "wake_laggards" => Self::WakeLaggards,
            "retirement_deadline" => Self::RetirementDeadline,
            "erasure_deadline" => Self::ErasureDeadline,
            _ => return None,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DueKey {
    pub domain: Domain,
    pub bucket: u16,
    pub inc: Incarnation,
    pub kind: DueKind,
}

impl DueKey {
    /// The key of `inc`'s obligation `kind`, in the bucket its incarnation hashes to.
    pub fn new(domain: Domain, inc: Incarnation, kind: DueKind) -> Self {
        Self { domain, bucket: due_bucket(inc), inc, kind }
    }
}

/// The due-index bucket of an incarnation: FNV-1a over its id, so every process agrees.
pub fn due_bucket(inc: Incarnation) -> u16 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in inc.0.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (hash % u64::from(DUE_BUCKETS)) as u16
}

/// One key of the table.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Key {
    Name(String),
    Route { pool: Pool, inc: Incarnation },
    Member { pool: Pool, node: NodeId },
    /// A worker's entry in its storage domain's roster.
    Worker { domain: Domain, node: NodeId },
    Due(DueKey),
}

/// The class of a key, which fixes the class of its value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Class {
    Name,
    Route,
    Member,
    Due,
}

impl Key {
    pub fn name(name: impl Into<String>) -> Self { Self::Name(name.into()) }
    pub fn route(pool: Pool, inc: Incarnation) -> Self { Self::Route { pool, inc } }
    pub fn member(pool: Pool, node: NodeId) -> Self { Self::Member { pool, node } }
    pub fn worker(domain: Domain, node: NodeId) -> Self { Self::Worker { domain, node } }
    pub fn due(key: DueKey) -> Self { Self::Due(key) }

    pub fn class(&self) -> Class {
        match self {
            Self::Name(_) => Class::Name,
            Self::Route { .. } => Class::Route,
            // A roster entry is a member item in its domain's partition.
            Self::Member { .. } | Self::Worker { .. } => Class::Member,
            Self::Due(_) => Class::Due,
        }
    }

    /// The key as stored: `name#<name>`, `route#<pool>#<inc>`, `member#<pool>#<node>`,
    /// `worker#<domain>#<node>`, `due#<domain>#<bucket>#<inc>#<kind>`. Refuses components that are empty or contain `#`.
    pub fn encode(&self) -> Result<String> {
        Ok(match self {
            Self::Name(name) => format!("name#{}", component("name", name)?),
            Self::Route { pool, inc } => format!("route#{}#{inc}", component("pool", pool.as_str())?),
            Self::Member { pool, node } => format!("member#{}#{}", component("pool", pool.as_str())?, component("node", node.as_str())?),
            Self::Worker { domain, node } => format!("worker#{}#{}", component("domain", domain.as_str())?, component("node", node.as_str())?),
            Self::Due(due) => {
                if due.bucket >= DUE_BUCKETS || due.bucket != due_bucket(due.inc) {
                    return Err(Anomaly::incorrect("rtdb.directory/key", "A due key's bucket is not its incarnation's"));
                }
                format!("due#{}#{}#{}#{}", component("domain", due.domain.as_str())?, due.bucket, due.inc, due.kind.as_str())
            }
        })
    }

    pub fn parse(encoded: &str) -> Result<Self> {
        let invalid = || Anomaly::incorrect("rtdb.directory/key", format!("Not a table key: {encoded}"));
        let parts: Vec<&str> = encoded.split('#').collect();
        let inc = |value: &str| uuid::Uuid::parse_str(value).map(Incarnation).map_err(|_| invalid());
        let key = match parts.as_slice() {
            ["name", name] => Self::Name((*name).to_owned()),
            ["route", pool, id] => Self::Route { pool: Pool::new(*pool), inc: inc(id)? },
            ["member", pool, node] => Self::Member { pool: Pool::new(*pool), node: NodeId::new(*node) },
            ["worker", domain, node] => Self::Worker { domain: Domain::new(*domain), node: NodeId::new(*node) },
            ["due", domain, bucket, id, kind] => Self::Due(DueKey {
                domain: Domain::new(*domain),
                bucket: bucket.parse().map_err(|_| invalid())?,
                inc: inc(id)?,
                kind: DueKind::parse(kind).ok_or_else(invalid)?,
            }),
            _ => return Err(invalid()),
        };
        if key.encode()? != encoded { return Err(invalid()); }
        Ok(key)
    }
}

fn component<'a>(what: &str, value: &'a str) -> Result<&'a str> {
    if value.is_empty() || value.contains('#') {
        return Err(Anomaly::incorrect("rtdb.directory/key", format!("A table key's {what} must be non-empty and contain no '#': {value:?}")));
    }
    Ok(value)
}

// ---------------------------------------------------------------------------------------------
// Values

/// Whether the holder is serving or has parked and released.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteState {
    Awake,
    Parked,
}

/// A poison-record quarantine (SPEC 5.14), written by the claimer holding the newest epoch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Quarantine {
    pub position: Position,
    pub record: [u8; 32],
    /// The binary version whose fold refused the record. Other versions ignore the entry.
    pub binary: String,
    pub expires_at: Millis,
}

/// `route#<pool>#<inc>`: where the newest holder said it serves. A hint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteItem {
    /// The Logkeeper tenure epoch of the writer.
    pub epoch: Epoch,
    pub node: NodeId,
    pub zone: String,
    pub state: RouteState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quarantine: Option<Quarantine>,
}

impl RouteItem {
    /// An epoch above the log's own was never written by a holder: replace it under `Condition::Version`.
    pub fn is_forged(&self, head_epoch: Epoch) -> bool { self.epoch > head_epoch }

    /// Whether a node running `binary` must refuse to activate this incarnation at `now`.
    /// Readers cap the expiry at `now + ttl_max`, so a forged or wrong entry costs at most that much.
    pub fn quarantined(&self, binary: &str, now: Millis, ttl_max: Millis) -> bool {
        self.quarantine.as_ref().is_some_and(|quarantine| {
            quarantine.binary == binary && now < quarantine.expires_at.min(now.saturating_add(ttl_max))
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberState {
    /// Accepts activations.
    Serving,
    /// Releasing its holdings; new activations skip it. Its address stays so redirects still land.
    Draining,
}

/// What a member is, from its certificate's role.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberRole {
    /// Holds databases: an activation and ingress candidate.
    Node,
    /// Runs compaction jobs and the domain's collection; never a holder.
    Worker,
}

/// `member#<pool>#<node>`: one node's advertisement, written only by that node. A hint with a TTL.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberItem {
    /// The role the member's certificate names, written by the member itself.
    pub role: MemberRole,
    pub zone: String,
    pub addr: String,
    /// The binary revision. Informational: never a placement filter.
    pub revision: String,
    /// The highest record and page format this node reads; it reads every format from the first up to it.
    pub reads_up_to: FormatVersion,
    pub state: MemberState,
    /// Load in `[0, 1]`, an optional weight for `rank`.
    pub utilization: f64,
    /// The advertisement lapses here by the reader's clock; the table's TTL deletion is cleanup only.
    pub expires_at: Millis,
    /// The lifetime of the member's disk cache, a UUID kept next to the cache, so a restart that keeps the cache keeps
    /// it. `rank` orders members by it (see [`MemberItem::rank_id`]); authority never reads it. Absent: the node id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<String>,
    /// Where the member serves its disk cache to its zone's peers (`peerCache`), `IP:PORT`. Absent: it serves none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_cache: Option<String>,
}

impl MemberItem {
    /// The identity `rank` orders this member by: its cache lifetime when advertised, else `node`, the key it is
    /// stored under. Placement stays a hint either way; the keepers check the certificate's node id.
    pub fn rank_id<'a>(&'a self, node: &'a NodeId) -> &'a str {
        self.cache.as_deref().unwrap_or(node.as_str())
    }

    /// The two hard filters before `rank`: serving and unexpired, and able to read the format floor if known.
    pub fn is_candidate(&self, now: Millis, floor: Option<FormatVersion>) -> bool {
        self.state == MemberState::Serving && self.expires_at > now
            && floor.is_none_or(|floor| floor <= self.reads_up_to)
    }
}

/// The pool's format gate (IDEAL L8): the highest format every unexpired member reads, whatever its role or state, so
/// a writer of the pool emits a format above its log's floor only at or below it. `None` when no member is unexpired,
/// which opens nothing.
pub fn format_gate<'a>(members: impl IntoIterator<Item = &'a MemberItem>, now: Millis) -> Option<FormatVersion> {
    members.into_iter().filter(|member| member.expires_at > now).map(|member| member.reads_up_to).min()
}

/// What a due item obliges its handler to do when it fires.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Obligation {
    /// Re-run the lifecycle handler of `name` from its recorded state.
    Lifecycle { name: String },
    /// Wake a fork child so its compaction takes its ancestor-owned inputs.
    Detach { pool: Pool },
    /// Wake a child so it rewrites inputs wrapped under `generations` and applies the inherited erase.
    ErasePull { pool: Pool, generations: Vec<String> },
    /// Send `Dispose{inc}` to a node of `pool`.
    Dispose { pool: Pool },
    /// Recompute reachability, then destroy `generations` if still unreachable.
    Destroy { pool: Pool, generations: Vec<String> },
    /// Wake the incarnation to flush.
    Flush { pool: Pool },
    /// Wake the incarnation to finish an erasure.
    Erase { pool: Pool },
    /// Wake the incarnation by the time a storage obligation (`rtdb_db::Obligation`) falls due while it may be parked.
    /// Each reason has its own key, so one incarnation holds at most one item per reason; every reason wakes the same
    /// way. Its holder re-arms or clears the item; the reconciler only fires it.
    ///
    /// `through` is the journal position of the head the obligations were folded at (`rtdb_db::ObligationSet`). It
    /// grows across epochs, so the item is written and cleared only by a fold at least as new as the one that wrote it
    /// ([`Table::arm_owed`], [`Table::clear_owed`]). `exact` marks an idle arm at the obligation's exact time, which
    /// beats a serving holder's covering time at the same `through` ([`owed_rank`]), so a cover never delays an exact
    /// deadline. Items written before these existed read as 0 and `false`.
    Owed {
        pool: Pool,
        reason: OwedReason,
        #[serde(default)]
        through: u64,
        #[serde(default)]
        exact: bool,
    },
}

/// Why an `Owed` item wakes its incarnation: the reasons of `rtdb_db::ObligationReason`, one due kind each.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwedReason {
    FinishRotation,
    WakeLaggards,
    RetirementDeadline,
    ErasureDeadline,
}

impl OwedReason {
    pub const ALL: [Self; 4] = [Self::FinishRotation, Self::WakeLaggards, Self::RetirementDeadline, Self::ErasureDeadline];

    /// The due kind, and so the key, of this reason's item.
    pub fn kind(self) -> DueKind {
        match self {
            Self::FinishRotation => DueKind::FinishRotation,
            Self::WakeLaggards => DueKind::WakeLaggards,
            Self::RetirementDeadline => DueKind::RetirementDeadline,
            Self::ErasureDeadline => DueKind::ErasureDeadline,
        }
    }
}

/// The order of `Owed` writes: `(through, exact)` lexicographically, as one number, so a newer fold always wins and an
/// exact arm beats a cover at the same fold.
pub fn owed_rank(through: u64, exact: bool) -> u64 {
    through.saturating_mul(2).saturating_add(u64::from(exact))
}

impl Obligation {
    /// The [`owed_rank`] of an `Owed` item; `None` for any other obligation.
    pub fn owed_rank(&self) -> Option<u64> {
        match self {
            Self::Owed { through, exact, .. } => Some(owed_rank(*through, *exact)),
            _ => None,
        }
    }

    pub fn kind(&self) -> DueKind {
        match self {
            Self::Lifecycle { .. } => DueKind::Lifecycle,
            Self::Detach { .. } => DueKind::Detach,
            Self::ErasePull { .. } => DueKind::ErasePull,
            Self::Dispose { .. } => DueKind::Dispose,
            Self::Destroy { .. } => DueKind::Destroy,
            Self::Flush { .. } => DueKind::Flush,
            Self::Erase { .. } => DueKind::Erase,
            Self::Owed { reason, .. } => reason.kind(),
        }
    }
}

/// `due#<domain>#<bucket>#<inc>#<kind>`: an obligation and when it is due. Timeliness only (EA15).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DueItem {
    pub obligation: Obligation,
    pub due_at: Millis,
}

/// A value of the table. Its variant must match its key's class.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Value {
    Name(NameItem),
    Route(RouteItem),
    Member(MemberItem),
    Due(DueItem),
}

impl Value {
    pub fn class(&self) -> Class {
        match self {
            Self::Name(_) => Class::Name,
            Self::Route(_) => Class::Route,
            Self::Member(_) => Class::Member,
            Self::Due(_) => Class::Due,
        }
    }
}

/// A stored value and the version of the put that wrote it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Stored {
    pub value: Value,
    pub version: Version,
}

/// A typed stored value.
#[derive(Clone, Debug, PartialEq)]
pub struct Versioned<T> {
    pub value: T,
    pub version: Version,
}

// ---------------------------------------------------------------------------------------------
// The register interface

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Read {
    /// Linearizable. Every lifecycle read uses it.
    Consistent,
    /// May be stale. Ingress and other hint readers may use it.
    Eventual,
}

/// The condition a write is checked against, atomically with the write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    /// The key holds nothing.
    Absent,
    /// The key holds exactly this version.
    Version(Version),
    /// Routes only: the key holds nothing, or a route whose epoch is at most the new value's.
    Epoch,
    /// `Owed` due items only: the key holds nothing, or an `Owed` item whose [`owed_rank`] is at most this one. A put
    /// must carry the same rank. Equal ranks overwrite.
    OwedRank(u64),
    /// No condition. Members' own key and idempotent clears only.
    Always,
}

/// The outcome of a conditional write that reached a definite answer.
#[derive(Clone, Debug, PartialEq)]
pub enum Written {
    /// The put applied at this version, or the delete removed the item at this version
    /// (0 when an unconditional delete found nothing).
    Applied(Version),
    /// The condition failed; this is what the key held then.
    Conflict(Option<Stored>),
}

impl Written {
    pub fn applied(self) -> Option<Version> {
        match self {
            Self::Applied(version) => Some(version),
            Self::Conflict(_) => None,
        }
    }
}

/// One write of an atomic batch.
#[derive(Clone, Debug, PartialEq)]
pub enum Write {
    Put { key: Key, condition: Condition, value: Value },
    Delete { key: Key, condition: Condition },
}

impl Write {
    pub fn key(&self) -> &Key {
        match self {
            Self::Put { key, .. } | Self::Delete { key, .. } => key,
        }
    }
}

/// The outcome of an atomic batch.
#[derive(Clone, Debug, PartialEq)]
pub enum Transacted {
    Applied,
    /// The write at `index` failed its condition, so nothing applied.
    Conflict { index: usize, current: Option<Stored> },
}

/// The P4 table. Each key is a linearizable compare-and-set register.
///
/// Errors are definite refusals, except those with code [`OUTCOME_UNKNOWN`], after which the write
/// may have applied.
#[async_trait]
pub trait Table: Send + Sync {
    async fn get(&self, key: &Key, read: Read) -> Result<Option<Stored>>;

    /// Writes `value` at `key` if `condition` holds. A name write must go through [`names::transition`],
    /// which checks the T7 and T13 transition before it reaches here.
    async fn put_if(&self, key: &Key, condition: Condition, value: Value) -> Result<Written>;

    /// Deletes `key` if `condition` holds. `Absent` and `Epoch` are refused.
    async fn delete_if(&self, key: &Key, condition: Condition) -> Result<Written>;

    /// Applies every write or none, each under its own condition.
    async fn transact(&self, writes: Vec<Write>) -> Result<Transacted>;

    /// Due items of one bucket of `domain` with `due_at ≤ until`, earliest first, at most `limit`.
    /// Read from the due index, so possibly stale: a handler re-reads authority before acting.
    async fn query_due(&self, domain: &Domain, bucket: u16, until: Millis, limit: usize) -> Result<Vec<(DueKey, Versioned<DueItem>)>>;

    /// Every member item of `pool`, expired or not; callers filter with [`MemberItem::is_candidate`].
    async fn query_members(&self, pool: &Pool, read: Read) -> Result<Vec<(NodeId, Versioned<MemberItem>)>>;

    /// Every entry of `domain`'s worker roster, expired or not, across all its worker pools.
    async fn query_workers(&self, domain: &Domain, read: Read) -> Result<Vec<(NodeId, Versioned<MemberItem>)>>;

    // Typed reads.

    async fn name(&self, name: &str, read: Read) -> Result<Option<Versioned<NameItem>>> {
        match self.get(&Key::name(name), read).await? {
            None => Ok(None),
            Some(Stored { value: Value::Name(value), version }) => Ok(Some(Versioned { value, version })),
            Some(other) => Err(mismatch(Class::Name, &other)),
        }
    }

    async fn route(&self, pool: &Pool, inc: Incarnation, read: Read) -> Result<Option<Versioned<RouteItem>>> {
        match self.get(&Key::route(pool.clone(), inc), read).await? {
            None => Ok(None),
            Some(Stored { value: Value::Route(value), version }) => Ok(Some(Versioned { value, version })),
            Some(other) => Err(mismatch(Class::Route, &other)),
        }
    }

    async fn member(&self, pool: &Pool, node: &NodeId, read: Read) -> Result<Option<Versioned<MemberItem>>> {
        match self.get(&Key::member(pool.clone(), node.clone()), read).await? {
            None => Ok(None),
            Some(Stored { value: Value::Member(value), version }) => Ok(Some(Versioned { value, version })),
            Some(other) => Err(mismatch(Class::Member, &other)),
        }
    }

    async fn due(&self, key: &DueKey, read: Read) -> Result<Option<Versioned<DueItem>>> {
        match self.get(&Key::due(key.clone()), read).await? {
            None => Ok(None),
            Some(Stored { value: Value::Due(value), version }) => Ok(Some(Versioned { value, version })),
            Some(other) => Err(mismatch(Class::Due, &other)),
        }
    }

    // Typed writes, one per writer kind (R6).

    /// The holder of `route.epoch` advertises itself: applies only if no newer epoch is stored.
    async fn advertise_route(&self, pool: &Pool, inc: Incarnation, route: RouteItem) -> Result<Written> {
        self.put_if(&Key::route(pool.clone(), inc), Condition::Epoch, Value::Route(route)).await
    }

    /// Replaces a route item exactly as observed: the forged-epoch repair of SPEC §2 P4.
    async fn replace_route(&self, pool: &Pool, inc: Incarnation, observed: Version, route: RouteItem) -> Result<Written> {
        self.put_if(&Key::route(pool.clone(), inc), Condition::Version(observed), Value::Route(route)).await
    }

    /// A node writes its own member item.
    async fn advertise_member(&self, pool: &Pool, node: &NodeId, member: MemberItem) -> Result<Written> {
        self.put_if(&Key::member(pool.clone(), node.clone()), Condition::Always, Value::Member(member)).await
    }

    /// A node removes its own member item as the last step of a drain.
    async fn withdraw_member(&self, pool: &Pool, node: &NodeId) -> Result<Written> {
        self.delete_if(&Key::member(pool.clone(), node.clone()), Condition::Always).await
    }

    /// A worker writes its own entry in its storage domain's roster.
    async fn advertise_worker(&self, domain: &Domain, node: &NodeId, member: MemberItem) -> Result<Written> {
        self.put_if(&Key::worker(domain.clone(), node.clone()), Condition::Always, Value::Member(member)).await
    }

    /// A worker removes its own roster entry when it stops.
    async fn withdraw_worker(&self, domain: &Domain, node: &NodeId) -> Result<Written> {
        self.delete_if(&Key::worker(domain.clone(), node.clone()), Condition::Always).await
    }

    /// Arms a deadline. Re-arming the same obligation moves its due time.
    async fn arm(&self, key: &DueKey, item: DueItem) -> Result<Written> {
        check_due(key, &item)?;
        self.put_if(&Key::due(key.clone()), Condition::Always, Value::Due(item)).await
    }

    /// Clears a deadline once its obligation completed. Idempotent.
    async fn clear(&self, key: &DueKey) -> Result<Written> {
        self.delete_if(&Key::due(key.clone()), Condition::Always).await
    }

    /// Arms an `Owed` item at its [`owed_rank`]: applies when the key holds nothing or an item of the same rank or
    /// lower. `Conflict` means a newer fold, or an exact arm of the same fold, owns the item, which is not an error.
    async fn arm_owed(&self, key: &DueKey, item: DueItem) -> Result<Written> {
        let Some(rank) = item.obligation.owed_rank() else {
            return Err(Anomaly::incorrect("rtdb.directory/owed", "Only an Owed item is armed by its fold position"));
        };
        check_due(key, &item)?;
        self.put_if(&Key::due(key.clone()), Condition::OwedRank(rank), Value::Due(item)).await
    }

    /// Clears an `Owed` item for a fold at `through`, `exact` for an idle clear and not for a serving holder's: deletes
    /// it only when its [`owed_rank`] is at most this one. `Conflict` means a higher rank owns the item, not an error.
    async fn clear_owed(&self, key: &DueKey, through: u64, exact: bool) -> Result<Written> {
        self.delete_if(&Key::due(key.clone()), Condition::OwedRank(owed_rank(through, exact))).await
    }
}

fn mismatch(expected: Class, stored: &Stored) -> Anomaly {
    Anomaly::fault("rtdb.directory/class", format!("Expected a {expected:?} item, found a {:?} item", stored.value.class()))
}

fn check_due(key: &DueKey, item: &DueItem) -> Result<()> {
    if item.obligation.kind() != key.kind {
        return Err(Anomaly::incorrect("rtdb.directory/due-kind", "A due item's obligation does not match its key's kind"));
    }
    Ok(())
}

/// The checks every backend runs before a write: the value matches the key's class, and the
/// condition is one that class admits (SPEC §2 P4, "Condition").
pub(crate) fn check_write(key: &Key, condition: Condition, value: Option<&Value>) -> Result<()> {
    key.encode()?;
    if let Some(value) = value {
        if value.class() != key.class() {
            return Err(Anomaly::incorrect("rtdb.directory/class", format!("A {:?} value cannot be stored at a {:?} key", value.class(), key.class())));
        }
        if let (Key::Due(key), Value::Due(item)) = (key, value) { check_due(key, item)?; }
    }
    if let Condition::OwedRank(rank) = condition {
        let owed = match value {
            None => key.class() == Class::Due,
            Some(Value::Due(item)) => item.obligation.owed_rank() == Some(rank),
            Some(_) => false,
        };
        if !owed {
            return Err(Anomaly::incorrect("rtdb.directory/condition", "Only an Owed item at its own rank is written under OwedRank"));
        }
        return Ok(());
    }
    let admitted = match (key.class(), value.is_some(), condition) {
        (_, false, Condition::Absent | Condition::Epoch) => false,
        (Class::Name, true, Condition::Absent | Condition::Version(_)) => true,
        (Class::Name, _, _) => false,
        (Class::Route, true, Condition::Epoch | Condition::Version(_) | Condition::Absent) => true,
        (Class::Route, false, Condition::Version(_) | Condition::Always) => true,
        (Class::Route, _, _) => false,
        (_, true, Condition::Epoch) => false,
        (_, _, Condition::OwedRank(_)) => false,
        (Class::Member | Class::Due, _, _) => true,
    };
    if !admitted {
        return Err(Anomaly::incorrect("rtdb.directory/condition", format!("A {:?} key does not admit {condition:?}", key.class())));
    }
    Ok(())
}

pub(crate) fn outcome_unknown(message: impl Into<String>) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, OUTCOME_UNKNOWN, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(reads_up_to: FormatVersion, state: MemberState, expires_at: Millis) -> MemberItem {
        MemberItem {
            role: MemberRole::Node, zone: "z".into(), addr: "127.0.0.1:1".into(), revision: "r".into(), reads_up_to, state,
            utilization: 0.0, expires_at, cache: None, peer_cache: None,
        }
    }

    #[test]
    fn the_format_gate_opens_only_as_far_as_every_unexpired_member_reads() {
        let pool = [member(3, MemberState::Serving, 10), member(2, MemberState::Draining, 10), member(1, MemberState::Serving, 5)];
        assert_eq!(format_gate(&pool, 6), Some(2), "a draining member still counts, an expired one does not");
        assert_eq!(format_gate(&pool, 4), Some(1));
        assert_eq!(format_gate(&pool, 10), None, "a pool with no unexpired member opens nothing");
    }

    #[test]
    fn a_member_is_a_candidate_for_every_floor_up_to_what_it_reads() {
        let item = member(2, MemberState::Serving, 10);
        assert!(item.is_candidate(0, Some(1)));
        assert!(item.is_candidate(0, Some(2)));
        assert!(!item.is_candidate(0, Some(3)));
    }
}
