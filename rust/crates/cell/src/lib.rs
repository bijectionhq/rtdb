//! Module `cell` (IDEAL draft 4 §13): names, routes, members, timers and the lifecycle, as SPEC revision 4
//! (`docs/endgame/SPEC-r4-authority.md` in Logkeeper) §3.3 and §5 write them.
//!
//! Who writes a database is decided only by its head register, `head/<pool>/<hh>/<db>`, through Logkeeper's seal
//! (`logkeeper_contract::Heads::seal`). Every lifecycle event here is one seal with a different `next`, plus the
//! create-only and CAS writes on the registers of `rtdb_directory::registers` around it:
//!
//! | Event | Head | Around it |
//! | --- | --- | --- |
//! | create | `Heads::create` → `Cold{empty}` | `unbound` timer before; bind the name after; re-check the head |
//! | wake | `Cold → Hot{me}` | `awake` timer before the CAS; install and append only after it |
//! | park | `Hot → Cold{root, through = E}` | folded obligations armed before the CAS |
//! | planned move, failover | `Hot → Hot{other}` | the old writer fences first (move); `orphan` timer with the fenced segment's members and `awake` timer before the CAS |
//! | adapter handoff | `Hot{old}@v → Hot{successor}@v+1` | the old writer withdraws (storage); the successor's seal expects `v` and covers itself as a takeover does |
//! | self-seal | `Hot{S, me} → Hot{S′, me}` | the writer saw `Fenced` or lost a member; withdraw its capability, `Withdrawn::reseal`, fresh writer |
//! | drop | `→ End{Terminal, memo: empty}` | `dispose` timer before; name `Dropped` after |
//! | pool move | `→ End{root, Moved{to: B}}` | B adopts the head from the `End`, binds the name; control updates the route |
//! | fork | (parent's edge and root by storage) | `fork` timer before; child `Cold{ForkRoot}`; name; close the edge |
//! | restore | hot: an append under the writer; cold: `Cold{R} → Cold{R′}` | `keep_as` forks first |
//! | declared loss | `Hot → End{Lost{successor: D′}}` | operator evidence, `D′` as a `DeclaredLoss` fork before the CAS |
//!
//! Each event's decision is a pure function of the head and evidence it read ([`decide`]); [`lifecycle`] executes it.
//!
//! **Timer before decision:** any timer that covers a decision is created before that decision's CAS. Timers are
//! create-only, never seal, and never act outside their pool; a fired timer sends a request into its pool, where a
//! node does the act under the seal rules ([`timers`]).
//!
//! The registers and timers are inert (T9): every act re-reads the head it depends on, so a stale route, ring or timer
//! costs a redirect or a wasted wake, never safety.

#![recursion_limit = "256"]

pub mod admin;
pub mod databases;
pub mod decide;
pub mod due;
pub mod edge;
pub mod format_gate;
pub mod fresh;
pub mod lifecycle;
pub mod peer;
pub mod rank;
pub mod seam;
#[cfg(any(test, feature = "test-util"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
pub mod testing;
pub mod timers;
pub mod wire;
pub mod zone_peers;

use std::{
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};

use bytes::Bytes;
use rtdb_db::ParentRoots;
use logkeeper::{Condition, HintStore, KeeperPort, LogConfig, Objects, RegisterError, RegisterStore, Tag, TransportPort};
use logkeeper_contract::{BoxFuture, CellId, IdentityVerifier, Member, PoolId, Reads, RootFetch, Scope, SegmentKeys};
use logkeeper_net::Transport;
use rtdb_directory::{ConditionalStore, Expect, OUTCOME_UNKNOWN, Pool, Put};
use rtdb_identity::NodeIdentity;
use rtdb_log::{LogLimits, PoolLog};
use rtdb_logkeeper::{HintDiscovery, LogTier};
pub use rtdb_logkeeper::Scale;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

/// The head registers of every pool, as this node may use them: its own pool's to read and seal, any other pool's of
/// its domain to read (a pool move's successor reads the old pool's `End`, SPEC r4 §5.2). IAM enforces the split.
pub trait Logs: Send + Sync {
    fn of(&self, pool: &Pool) -> Result<PoolLog>;

    /// The root cache shared with the opened databases that read this log's forks.
    fn parent_roots(&self) -> Option<Arc<ParentRoots>> {
        None
    }
}

pub(crate) fn pool_id(pool: &Pool) -> Result<PoolId> {
    PoolId::new(pool.as_str()).ok_or_else(|| Anomaly::incorrect("rtdb.multi/pool", format!("{pool} is not a pool name")))
}

/// The node's keeper transport and its certificate name different keys (`LogkeeperLogs::connect`).
pub const WRITER_KEY_MISMATCH: &str = "rtdb.multi/writer-key-mismatch";

pub(crate) fn pool_of(id: &PoolId) -> Pool { Pool::new(id.as_str()) }

/// The production log tier, through Logkeeper: heads in the node's registers store, segments on the cell's keepers over
/// mTLS with the node's certificate, written under the cell's limits.
///
/// Keepers are chosen from the hints they advertise themselves at `hint/<cell>/<zone>/<bucket>/` in the registers store
/// ([`LogkeeperLogs::refresh_keepers`]), never from a configured list: a node reads its own few buckets of each zone,
/// a segment's members are the better loaded of two rendezvous candidates per zone among their eligible hints, and the
/// transport dials the address each hint names. A stale hint costs a failed genesis, never safety.
pub struct LogkeeperLogs {
    tier: Arc<LogTier>,
    cell_id: CellId,
    limits: LogLimits,
    verifier: Arc<dyn IdentityVerifier>,
    /// Every pool log's `RootFetch`: the domain's root objects once its opened databases give it their store
    /// (`DomainStorage::with_parent_roots`), and a database's current head for a root not yet written as an object.
    parent_roots: Arc<ParentRoots>,
    transport: Arc<dyn Transport>,
    discovery: Arc<HintDiscovery>,
}

/// How often a node re-reads the keeper hints.
pub const KEEPER_HINTS_EVERY: Duration = Duration::from_secs(10);

/// How long a root fetch waits on a read of a database's current head.
const ROOT_HEAD_BOUND: Duration = Duration::from_secs(5);

/// Keys listed per page of one hint bucket.
const HINT_PAGE: usize = 1_000;

impl LogkeeperLogs {
    /// The node's log tier, placing segments on the keepers its cell's hints advertise. `limits.quiet_ms` must be the
    /// keepers' own `q`, and `scale.hint_buckets` the keepers' `hints.buckets`. It reads the hints once before it
    /// returns, and [`LogkeeperLogs::run_keepers`] keeps them fresh. `segment_keys` is where the log client keeps each
    /// segment's data key (IDEAL §0.1).
    pub async fn connect(
        identity: &NodeIdentity, store: Arc<dyn ConditionalStore>, limits: LogLimits, scale: Scale,
        segment_keys: Arc<dyn SegmentKeys>,
    ) -> Result<Arc<Self>> {
        let hints = Arc::new(HintRegisters(Arc::clone(&store)));
        let discovery = Arc::new(HintDiscovery::new(hints, identity.scope().cell.to_string(), scale.hint_buckets));
        let transport = rtdb_logkeeper::connect(identity, Arc::clone(&discovery)).map_err(tier_error)?;
        let port = Arc::new(TransportPort::new(Arc::clone(&transport)));
        // Fence certificates verify under the cell CA of `--trust`, the anchors peer TLS and this node's own identity
        // chain to.
        let logs = Self::over(identity, transport, discovery, port, store, Vec::new(), limits, scale, rtdb_logkeeper::ca_verifier(identity.trust()), segment_keys)?;
        if let Err(error) = logs.refresh_keepers().await {
            tracing::warn!(code = %error.code, "The keeper hints could not be read at startup; the node retries before placing a segment");
        }
        Ok(logs)
    }

    /// Re-reads this node's buckets of the cell's keeper hints: the transport dials what they name, and new segments go
    /// on the eligible ones. Returns how many are eligible.
    pub async fn refresh_keepers(&self) -> Result<usize> {
        let now = u64::try_from(rtdb_directory::now_ms()).unwrap_or(0);
        self.tier.refresh_keepers(&self.discovery, now).await.map_err(|error| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/keeper-hints", format!("The keeper hints could not be read: {error:?}"))
        })
    }

    /// Refreshes the keeper hints every `every` until cancelled. A failed read keeps the last hints.
    pub async fn run_keepers(self: Arc<Self>, every: Duration, cancellation: tokio_util::sync::CancellationToken) {
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = tokio::time::sleep(every) => {}
            }
            if let Err(error) = self.refresh_keepers().await {
                tracing::warn!(code = %error.code, "The keeper hints could not be read; segments go on the last ones read");
            }
        }
    }

    /// The agent seals heads as `identity.key().digest()` and Logkeeper writes geneses as `port.key()`; a node whose
    /// two disagree would lose every head it won, so it refuses to start.
    #[allow(clippy::too_many_arguments)]
    fn over(
        identity: &NodeIdentity,
        transport: Arc<dyn Transport>,
        discovery: Arc<HintDiscovery>,
        port: Arc<dyn KeeperPort>,
        store: Arc<dyn ConditionalStore>,
        members: Vec<Member>,
        limits: LogLimits,
        scale: Scale,
        verifier: Arc<dyn IdentityVerifier>,
        segment_keys: Arc<dyn SegmentKeys>,
    ) -> Result<Arc<Self>> {
        if port.key() != identity.key().digest() {
            return Err(Anomaly::fault(
                WRITER_KEY_MISMATCH,
                "The keepers' transport presents a key digest other than the node certificate's",
            ));
        }
        let cell = CellId::new(identity.scope().cell)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/cell", "The node certificate names no valid cell"))?;
        // The tier takes its root fetch at construction (API-v1), and the root fetch reads a parent's head through the
        // tier: it reaches the tier through a cell set once the tier is built.
        let built: Arc<OnceLock<Weak<LogTier>>> = Arc::new(OnceLock::new());
        let parent_roots = Arc::new(match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let heads = Arc::clone(&built);
                let logs: rtdb_db::ParentLogs = Arc::new(move |db| {
                    let log = heads.get()?.upgrade()?.log(&db.pool).ok()?;
                    Some(log as Arc<dyn Reads>)
                });
                ParentRoots::reading(runtime, logs, Arc::clone(&verifier), ROOT_HEAD_BOUND)
            }
            Err(_) => ParentRoots::cached(),
        });
        let tier = LogTier::new(
            port,
            Arc::new(HeadRegisters(Arc::clone(&store))),
            members,
            cell.clone(),
            limits.quiet_ms,
            scale.log_config(LogConfig::new(Duration::from_millis(limits.quiet_ms))),
            Arc::clone(&verifier),
            segment_keys,
            Arc::clone(&parent_roots) as Arc<dyn RootFetch>,
        )
        .map_err(tier_error)?;
        let tier = Arc::new(tier);
        let _ = built.set(Arc::downgrade(&tier));
        Ok(Arc::new(Self {
            tier,
            cell_id: cell,
            limits,
            verifier,
            parent_roots,
            transport,
            discovery,
        }))
    }

    /// SPEC P6: installs a renewed certificate into the keepers' transport, for `Renewal::on_renew`.
    pub fn renew(&self, identity: &NodeIdentity) -> Result<()> {
        rtdb_logkeeper::renew(self.transport.as_ref(), identity).map_err(tier_error)?;
        Ok(())
    }
}

impl Logs for LogkeeperLogs {
    /// The handle on `pool`'s heads and segments, under the node certificate's `{cell, pool}` scope. Only the node's own
    /// pool is written through it (`CellLifecycle`'s `own`); another pool's handle is for reading its heads, as a pool
    /// move's successor reads the old pool's `End`: the keepers refuse its segment calls (`NotInScope`) and IAM its head
    /// writes.
    fn of(&self, pool: &Pool) -> Result<PoolLog> {
        let pool = pool_id(pool)?;
        let log = self.tier.log(&pool).map_err(tier_error)?;
        Ok(PoolLog::new(log, Arc::clone(&self.verifier), Some(self.limits), Scope { cell: self.cell_id.clone(), pool }))
    }

    fn parent_roots(&self) -> Option<Arc<ParentRoots>> {
        Some(Arc::clone(&self.parent_roots))
    }
}

/// The keepers' hints on the node's conditional store, `hint/<cell>/<zone>/<bucket>/<keeper>` beside its registers.
/// A zone listing is one single-key listing per zone, each starting past the zone before, so it never lists a hint.
struct HintRegisters(Arc<dyn ConditionalStore>);

/// Past every key under a directory: `~` sorts after each byte a register key may hold.
const PAST_DIRECTORY: &str = "/~";

impl HintStore for HintRegisters {
    /// Keepers write hints; the node writes one only in tests, as `HintStore::publish_in` does.
    fn put<'a>(&'a self, key: String, bytes: Vec<u8>) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
        Box::pin(async move {
            let expect = match self.0.get(&key).await.map_err(register_error)? {
                Some((_, tag)) => Expect::Tag(tag),
                None => Expect::Absent,
            };
            match self.0.put(&key, bytes, expect).await.map_err(register_error)? {
                Put::Applied(_) => Ok(()),
                Put::Conflict => Err(RegisterError::Lost),
            }
        })
    }

    fn get<'a>(&'a self, key: String) -> BoxFuture<'a, std::result::Result<Option<Vec<u8>>, RegisterError>> {
        Box::pin(async move { Ok(self.0.get(&key).await.map_err(register_error)?.map(|(bytes, _)| bytes)) })
    }

    fn get_prefix<'a>(&'a self, prefix: String) -> BoxFuture<'a, std::result::Result<Objects, RegisterError>> {
        Box::pin(async move {
            let mut objects = Vec::new();
            let mut after: Option<String> = None;
            loop {
                let keys = self.0.list(&prefix, after.as_deref(), HINT_PAGE).await.map_err(register_error)?;
                for key in &keys {
                    if let Some((bytes, _)) = self.0.get(key).await.map_err(register_error)? {
                        objects.push((key.clone(), bytes));
                    }
                }
                match keys.last() {
                    Some(last) if keys.len() >= HINT_PAGE => after = Some(last.clone()),
                    _ => return Ok(objects),
                }
            }
        })
    }

    fn children<'a>(&'a self, prefix: String) -> BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        Box::pin(async move {
            let mut names: Vec<String> = Vec::new();
            loop {
                let after = names.last().map(|name| format!("{prefix}{name}{PAST_DIRECTORY}"));
                let first = self.0.list(&prefix, after.as_deref(), 1).await.map_err(register_error)?;
                let Some(name) = first.first().and_then(|key| key.strip_prefix(&prefix)?.split('/').next()) else {
                    return Ok(names);
                };
                names.push(name.to_owned());
            }
        })
    }
}

fn tier_error(error: std::io::Error) -> Anomaly {
    let category = match error.kind() {
        std::io::ErrorKind::InvalidInput => AnomalyCategory::Incorrect,
        _ => AnomalyCategory::Unavailable,
    };
    Anomaly::new(category, "rtdb.multi/log-tier", error.to_string())
}

/// Logkeeper's head registers on the node's conditional store: `head/<pool>/<hh>/<db>` beside the directory's own
/// registers.
struct HeadRegisters(Arc<dyn ConditionalStore>);

fn register_error(error: Anomaly) -> RegisterError {
    if error.code == OUTCOME_UNKNOWN {
        RegisterError::Ambiguous
    } else if error.category == AnomalyCategory::Busy {
        RegisterError::Busy
    } else {
        RegisterError::Failed(format!("{}: {}", error.code, error.message.unwrap_or_default()))
    }
}

impl RegisterStore for HeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            let held = self.0.get(key).await.map_err(register_error)?;
            Ok(held.map(|(bytes, tag)| (Bytes::from(bytes), Tag(tag.0))))
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        Box::pin(async move {
            let expect = match condition {
                Condition::Absent => Expect::Absent,
                Condition::Matches(tag) => Expect::Tag(rtdb_directory::Tag(tag.0)),
            };
            match self.0.put(key, bytes.to_vec(), expect).await.map_err(register_error)? {
                Put::Applied(tag) => Ok(Tag(tag.0)),
                Put::Conflict => Err(RegisterError::Lost),
            }
        })
    }
}
