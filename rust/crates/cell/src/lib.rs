//! Module `cell` (IDEAL draft 4 §13): names, routes, members, timers and the lifecycle, as SPEC revision 4
//! (`docs/endgame/SPEC-r4-authority.md` in Logkeeper) §3.3 and §5 write them.
//!
//! Who writes a database is decided only by its head register, `head/<pool>/<hh>/<db>`, through Logkeeper's seal
//! (`logkeeper_contract::Heads::seal`). Every lifecycle event here is one seal with a different `next`, plus the
//! create-only and CAS writes on the registers of `rtdb_store::directory::registers` around it:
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

pub const DEFAULT_EXECUTION_MEMORY_BYTES: usize = 512 * 1024 * 1024;

pub mod admin;
pub mod agent;
pub mod control;
pub mod grant_roots;
pub mod custody_reads;
pub mod custody_provider;
pub mod custody_retirement;
pub mod database_handle;
pub mod databases;
pub mod decide;
pub mod decision_clock;
pub mod delivery;
pub mod due;
pub mod edge;
pub mod format_gate;
pub mod fresh;
pub mod history;
pub mod managed_workload;
pub mod ordered_reads;
pub mod head_access;
pub mod head_evidence;
pub mod handoff;
pub mod pool_watch;
pub mod seal_history;
pub mod read_capture;
pub mod read_files;
pub mod read_progress;
pub mod read_tokens;
pub mod retained_batches;
pub mod timed_store;
pub mod store_append;
pub mod store_writer;
pub mod store_reads;
pub mod transaction;
pub mod lifecycle;
pub mod lifecycle_directory;
mod lifecycle_retries;
pub use lifecycle::AdapterLifecycle;
mod local_catalog;
pub use local_catalog::{LocalAttachment, LocalCatalog, LocalCatalogDriver, LocalPlacement, PlacedOpenPermit, OpenDatabases, PlacementAt, PlacementToken, Reopen};
pub mod peer;
pub mod rank;
pub mod registers;
pub mod membership;
pub mod seam;
pub mod timers;
mod view_cache;
pub mod visibility;
pub mod source_watch;
pub mod wire;
pub mod work_gate;
pub mod zone_peers;

#[cfg(test)]
mod test_logkeeper;

use std::{
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};

use bytes::Bytes;
use rtdb_writer::parent_roots::ParentRoots;
use logkeeper::{Condition, HintStore, KeeperDirectory, KeeperPort, LogConfig, RegisterError, RegisterStore, Tag, TransportPort};
use logkeeper_contract::{BoxFuture, CellId, IdentityVerifier, Member, PoolId, Reads, RootFetch, Scope, SegmentKeys};
use logkeeper_net::Transport;
use rtdb_store::directory::{OUTCOME_UNKNOWN, Pool, RegisterObjects};
use rtdb_store::{ObjectStore, Condition as RegisterCondition, PutOutcome};
use rtdb_identity::NodeIdentity;
use rtdb_log::{LogLimits, PoolLog};
use rtdb_log::keeper::{LogTier, Scale, Zones};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

/// The head registers of every pool, as this node may use them: its own pool's to read and seal, any other pool's of
/// its domain to read (a pool move's successor reads the old pool's `End`, SPEC r4 §5.2). IAM enforces the split.
#[async_trait::async_trait]
pub trait Logs: Send + Sync {
    fn of(&self, pool: &Pool) -> Result<PoolLog>;

    fn pool_head_feed(&self, _pool: &Pool) -> Option<Arc<rtdb_log::head_feed::HeadFeed>> { None }

    async fn watch_keepers(&self, _now: u64) -> Result<Vec<pool_watch::PoolKeeperId>> { Ok(Vec::new()) }

    async fn watch_keeper_tail(&self, _scope: &Scope, _keeper: pool_watch::PoolKeeperId)
        -> logkeeper_contract::ReadResult<pool_watch::KeeperWatchCursor>
    {
        Err(logkeeper_contract::Refusal::Unreachable)
    }

    async fn watch_advances(
        &self, _scope: &Scope, _keeper: pool_watch::PoolKeeperId,
        _intervals: &[pool_watch::KeeperWatchInterval], _limit: usize,
    ) -> std::result::Result<Vec<pool_watch::KeeperWatchPage>, pool_watch::KeeperWatchError> {
        Err(pool_watch::KeeperWatchError::Refused(logkeeper_contract::Refusal::Unreachable))
    }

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

/// A node on keeper hints was told no zone, or an unnamed one, to read them in.
pub const NO_KEEPER_ZONES: &str = "rtdb.multi/no-keeper-zones";

/// The cell's zones a node reads keeper hints in: at least one, each named.
pub fn keeper_zones(zones: impl IntoIterator<Item = String>) -> Result<Zones> {
    Zones::new(zones).ok_or_else(|| Anomaly::incorrect(NO_KEEPER_ZONES, "A node on keeper hints needs the cell's zones, each named"))
}

/// The production log tier, through Logkeeper: heads in the node's registers store, segments on the cell's keepers over
/// mTLS with the node's certificate, written under the cell's limits.
///
/// Keepers are chosen from the hints they advertise themselves at `hint/<cell>/<zone>/b<prefix>/` in the registers
/// store ([`LogkeeperLogs::refresh_keepers`]), never from a configured list: a node reads the leaves of its own few hash
/// points in each of the cell's zones, a segment's members are the better loaded of two rendezvous candidates per zone
/// among their eligible hints, and the transport dials the address each hint names, learned by the cell's one
/// [`KeeperDirectory`] until its hint expires, or else looked up. A stale hint costs a failed genesis, never safety.
pub struct LogkeeperLogs {
    tier: Arc<LogTier>,
    cell_id: CellId,
    limits: LogLimits,
    verifier: Arc<dyn IdentityVerifier>,
    /// Every pool log's `RootFetch`: the domain's root objects once its opened databases give it their store
    /// (`DomainStorage::with_parent_roots`), and a database's current head for a root not yet written as an object.
    parent_roots: Arc<ParentRoots>,
    transport: Arc<dyn Transport>,
    /// The cell's one keeper directory, which every pool log of this node is refreshed through, over the discovery the
    /// transport locates keepers by.
    directory: Arc<KeeperDirectory>,
    hint_store: Arc<dyn HintStore>,
    zones: Zones,
    /// The pool this node writes, whose log places segments.
    own: PoolId,
}

/// How often a node re-reads the keeper hints.
pub const KEEPER_HINTS_EVERY: Duration = Duration::from_secs(10);

/// How long a root fetch waits on a read of a database's current head.
const ROOT_HEAD_BOUND: Duration = Duration::from_secs(5);

impl LogkeeperLogs {
    /// The node's log tier, placing segments on the keepers its cell's hints in `zones` advertise. `limits.quiet_ms`
    /// must be the keepers' own `q`. It reads the hints once before it returns, and [`LogkeeperLogs::run_keepers`] keeps
    /// them fresh. `segment_keys` is where the log client keeps each segment's data key (IDEAL §0.1).
    pub async fn connect(
        identity: &NodeIdentity, store: Arc<dyn ObjectStore>, limits: LogLimits, scale: Scale, zones: Zones,
        segment_keys: Arc<dyn SegmentKeys>,
    ) -> Result<Arc<Self>> {
        let hints: Arc<dyn HintStore> = Arc::new(HintRegisters(RegisterObjects::new(Arc::clone(&store))));
        let cell = identity.scope().cell.to_string();
        let discovery = rtdb_log::keeper::keeper_discovery(Arc::clone(&hints), &cell, &zones);
        let directory = rtdb_log::keeper::keeper_directory(Arc::clone(&hints), &cell, &zones, Arc::clone(&discovery));
        let transport = rtdb_log::keeper::connect(identity, discovery).map_err(tier_error)?;
        let port = Arc::new(TransportPort::new(Arc::clone(&transport)));
        // Fence certificates verify under the cell CA of `--trust`, the anchors peer TLS and this node's own identity
        // chain to.
        let logs = Self::over(identity, transport, directory, hints, zones, port, store, Vec::new(), limits, scale, rtdb_log::keeper::ca_verifier(identity.trust()), segment_keys)?;
        if let Err(error) = logs.refresh_keepers().await {
            tracing::warn!(code = %error.code, "The keeper hints could not be read at startup; the node retries before placing a segment");
        }
        Ok(logs)
    }

    /// Re-reads the leaves of this node's hash points in the cell's keeper hints for each pool log, its own pool's
    /// first: the transport dials what they name until their hints expire, and new segments go on the eligible ones.
    /// Returns how many are eligible.
    pub async fn refresh_keepers(&self) -> Result<usize> {
        self.tier.refresh_keepers(&self.directory, &self.own).await.map_err(|error| {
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
        directory: Arc<KeeperDirectory>,
        hint_store: Arc<dyn HintStore>,
        zones: Zones,
        port: Arc<dyn KeeperPort>,
        store: Arc<dyn ObjectStore>,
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
        let own = PoolId::new(identity.scope().pool)
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/pool", "The node certificate names no valid pool"))?;
        // The tier takes its root fetch at construction (API-v1), and the root fetch reads a parent's head through the
        // tier: it reaches the tier through a cell set once the tier is built.
        let built: Arc<OnceLock<Weak<LogTier>>> = Arc::new(OnceLock::new());
        let parent_roots = Arc::new(match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let heads = Arc::clone(&built);
                let logs: rtdb_writer::parent_roots::ParentLogs = Arc::new(move |db| {
                    let log = heads.get()?.upgrade()?.log(&db.pool).ok()?;
                    Some(log as Arc<dyn Reads>)
                });
                ParentRoots::reading(runtime, logs, Arc::clone(&verifier), ROOT_HEAD_BOUND)
            }
            Err(_) => ParentRoots::cached(),
        });
        let heads = Arc::new(HeadRegisters(RegisterObjects::new(store)));
        let tier = LogTier::new(
            port,
            heads.clone(),
            members,
            cell.clone(),
            limits.quiet_ms,
            scale.log_config(LogConfig::new(Duration::from_millis(limits.quiet_ms))),
            Arc::clone(&verifier),
            segment_keys,
            Arc::clone(&parent_roots) as Arc<dyn RootFetch>,
        )
        .map_err(tier_error)?
        .with_head_feed(Arc::new(rtdb_log::head_feed::HeadFeed::new(heads)))
        .with_cut_codec(rtdb_log::scoped_head::CutCodec {
            frame: rtdb_tx::log_entry::frame_evidence,
            root_time: head_evidence::cold_root_time,
        });
        let tier = Arc::new(tier);
        let _ = built.set(Arc::downgrade(&tier));
        Ok(Arc::new(Self {
            tier,
            cell_id: cell,
            limits,
            verifier,
            parent_roots,
            transport,
            directory,
            hint_store,
            zones,
            own,
        }))
    }

    /// SPEC P6: installs a renewed certificate into the keepers' transport, for `Renewal::on_renew`.
    pub fn renew(&self, identity: &NodeIdentity) -> Result<()> {
        rtdb_log::keeper::renew(self.transport.as_ref(), identity).map_err(tier_error)?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl Logs for LogkeeperLogs {
    /// The handle on `pool`'s heads and segments, under the node certificate's `{cell, pool}` scope. Only the node's own
    /// pool is written through it (`CellLifecycle`'s `own`); another pool's handle is for reading its heads, as a pool
    /// move's successor reads the old pool's `End`: the keepers refuse its segment calls (`NotInScope`) and IAM its head
    /// writes.
    fn of(&self, pool: &Pool) -> Result<PoolLog> {
        let pool = pool_id(pool)?;
        let log = self.tier.log(&pool).map_err(tier_error)?;
        Ok(PoolLog::new(Arc::clone(&log), Arc::clone(&self.verifier), Some(self.limits), Scope { cell: self.cell_id.clone(), pool })
            .with_scoped_heads(self.tier.scoped_heads()).with_keyed_heads(log))
    }

    fn pool_head_feed(&self, pool: &Pool) -> Option<Arc<rtdb_log::head_feed::HeadFeed>> {
        (pool.as_str() == self.own.as_str()).then(|| self.tier.head_feed()).flatten()
    }

    async fn watch_keepers(&self, now: u64) -> Result<Vec<pool_watch::PoolKeeperId>> {
        pool_watch::keepers(self.hint_store.as_ref(), self.directory.discovery(), self.cell_id.as_str(), &self.zones, now).await
    }

    async fn watch_keeper_tail(&self, scope: &Scope, keeper: pool_watch::PoolKeeperId)
        -> logkeeper_contract::ReadResult<pool_watch::KeeperWatchCursor>
    {
        let log = self.tier.log(&scope.pool).map_err(|_| logkeeper_contract::Refusal::Unreachable)?;
        pool_watch::keeper_tail(log.as_ref(), scope, keeper).await
    }

    async fn watch_advances(
        &self, scope: &Scope, keeper: pool_watch::PoolKeeperId,
        intervals: &[pool_watch::KeeperWatchInterval], limit: usize,
    ) -> std::result::Result<Vec<pool_watch::KeeperWatchPage>, pool_watch::KeeperWatchError> {
        let log = self.tier.log(&scope.pool).map_err(|_| pool_watch::KeeperWatchError::Refused(logkeeper_contract::Refusal::Unreachable))?;
        pool_watch::advances(log.as_ref(), scope, keeper, intervals, limit).await
    }

    fn parent_roots(&self) -> Option<Arc<ParentRoots>> {
        Some(Arc::clone(&self.parent_roots))
    }
}

/// The keepers' hints on the node's conditional store, `hint/<cell>/<zone>/b<prefix>/<keeper>` beside its registers.
/// Read by GETs only: nothing lists them.
struct HintRegisters(RegisterObjects);

impl HintStore for HintRegisters {
    /// Keepers write hints; the node writes one only in tests, as `HintStore::publish_at` does.
    fn put<'a>(&'a self, key: String, bytes: Vec<u8>) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
        Box::pin(async move {
            let expect = match self.0.get_tagged(&key).await.map_err(register_error)? {
                Some((_, tag)) => RegisterCondition::Matches(tag),
                None => RegisterCondition::Absent,
            };
            match self.0.put_if(&key, bytes, expect).await.map_err(register_error)? {
                PutOutcome::Applied(_) => Ok(()),
                PutOutcome::Conflict => Err(RegisterError::Lost),
            }
        })
    }

    fn get<'a>(&'a self, key: String) -> BoxFuture<'a, std::result::Result<Option<Vec<u8>>, RegisterError>> {
        Box::pin(async move { Ok(self.0.get_tagged(&key).await.map_err(register_error)?.map(|(bytes, _)| bytes.to_vec())) })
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
struct HeadRegisters(RegisterObjects);

fn keeper_tag(tag: rtdb_store::Tag) -> std::result::Result<Tag, RegisterError> {
    tag.entity_tag().map(|etag| Tag(etag.to_owned()))
        .ok_or_else(|| RegisterError::Failed("Logkeeper registers require an entity tag".into()))
}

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
            let held = self.0.get_tagged(key).await.map_err(register_error)?;
            held.map(|(bytes, tag)| Ok((bytes, keeper_tag(tag)?))).transpose()
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, std::result::Result<Tag, RegisterError>> {
        Box::pin(async move {
            let expect = match condition {
                Condition::Absent => RegisterCondition::Absent,
                Condition::Matches(tag) => RegisterCondition::Matches(rtdb_store::Tag::new(tag.0)),
            };
            match self.0.put_if(key, bytes, expect).await.map_err(register_error)? {
                PutOutcome::Applied(tag) => keeper_tag(tag),
                PutOutcome::Conflict => Err(RegisterError::Lost),
            }
        })
    }
}

impl rtdb_log::head_feed::FeedRegisters for HeadRegisters {
    fn feed_key<'a>(&'a self, db: &'a logkeeper_contract::DbRef) -> BoxFuture<'a, std::result::Result<Vec<u8>, RegisterError>> {
        Box::pin(async move {
            let id = rtdb_types::log_address::database(db);
            let registers = rtdb_store::directory::Registers::on(self.0.clone());
            let birth = registers.named_records().named(&rtdb_store::directory::Cell::new(db.cell.as_str()), rtdb_store::directory::Db(id))
                .await.map_err(register_error)?;
            Ok(birth.map_or_else(|| id.as_bytes().to_vec(), |record| record.value.feed_key))
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, std::result::Result<(), RegisterError>> {
        Box::pin(async move { self.0.delete(key).await.map_err(register_error) })
    }
}
