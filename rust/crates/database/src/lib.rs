//! Serving ports for a placed database and its captured reads.

#![recursion_limit = "256"]

pub mod attached;
pub mod errors;
pub mod feeds;
pub mod serving;
pub mod replica;

pub mod delivery;
pub mod held_read;
pub mod history;
pub mod ordered_reads;
mod place_census;
pub mod read_capture;
pub mod read_files;
pub mod read_progress;
pub mod read_selector;
pub mod read_tokens;
pub mod retained_batches;
pub mod sharded_read;
pub mod transaction;
pub mod visibility;

mod adapter;
pub use adapter::{SubmitProgress, purge_landed};
mod read;
pub use read::{MinCut, ReadAdmission, ReadConsistency, ReplicaCut, ReplicaRead};
#[cfg(test)]
mod read_residency_tests;
mod view_cache;
mod writes;

use std::sync::Arc;

use parking_lot::Mutex;

use rtdb_fold_persisted::exact_mirror::ExactQuorumMirror;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::error::{Anomaly, Kind, RouteRefusal, Result};
use rtdb_writer::{Role, WriterHandle, runtime::{BaseCapabilities, DatabaseRuntimes, RuntimeBundle, RuntimeSlot}};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use self::{
    read_capture::CapturedHead,
    read_progress::{AppliedProgress, MirrorEvidence},
    read_selector::{ReadPoint, ReadSelector},
    view_cache::FreshViewCoalescer,
};

/// Rechecks the current scope of a pool reader against its placement authority.
#[async_trait::async_trait]
pub trait ReaderScope: Send + Sync {
    async fn check(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()>;
}

/// A local database's monitor. The log-confirmed head and write pipeline refer to the same placement.
///
/// A serving client can use the database ports without acquiring its writer:
///
/// ```compile_fail,E0599
/// fn writer(database: &rtdb_database::DatabaseHandle) -> &rtdb_writer::WriterHandle {
///     database.writer()
/// }
/// ```
///
/// ```compile_fail,E0603
/// use rtdb_database::WriterHandle;
/// ```
pub struct DatabaseHandle {
    database_id: [u8; 16],
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    wall: Arc<dyn rtdb_effects::WallClock>,
    tokens: self::read_tokens::ReadTokens,
    features: &'static [&'static str],
    buffers: Arc<BufferPool>,
    exact_mirror: ExactQuorumMirror,
    heads: FreshViewCoalescer<Arc<CapturedHead>>,
    mark_rounds: rtdb_shard::CertifiedRounds,
    quorum_head: FreshViewCoalescer<MirrorEvidence>,
    bound: Mutex<BoundTasks>,
    writes: Arc<WriterHandle>,
    stream_runtime: Arc<tokio::sync::Mutex<RuntimeSlot>>,
    reader: Option<Arc<dyn ReaderScope>>,
    /// The replica this handle reads from when it follows the database rather than writing it.
    follower: Option<Followed>,
}

#[derive(Default)]
struct BoundTasks {
    jobs: Option<CancellationToken>,
}

/// A followed database: the replica its reads capture from, and the assignment that holds the read-only seat it was
/// opened from as that replica's follower, so the seat is never promoted under it.
struct Followed {
    owner: Arc<()>,
    replica: crate::replica::ReplicaHandle,
    runtimes: DatabaseRuntimes,
    runtime: Mutex<RuntimeSlot>,
    /// The port to home a read lease is taken through (SHARD-v2 ix-interface 2, A21): a follower pins what it reads of a placed
    /// table by one lease at home, which each owner's seat reads before it trims. `None` where the node reaches home by none, and
    /// its reads of a placed table's SQL sections then refuse `rtdb.shard/pin-missing`. Set at most once, so a handle opened before
    /// its database was sharded gains its port without being reopened ([`DatabaseHandle::attach_home_port`]).
    home: std::sync::OnceLock<Arc<dyn rtdb_shard::ShardPort>>,
}

/// What an attachment's database reports to the node's health checks.
#[derive(Clone, Debug, PartialEq)]
pub enum AttachmentHealth {
    /// This node writes the database under `writer_epoch`, with `unflushed_bytes` not yet in a flushed root.
    Writing { writer_epoch: u64, unflushed_bytes: u64 },
    /// This node only reads the database.
    Following,
    /// The database refuses to catch up again.
    Failed(Anomaly),
}

impl DatabaseHandle {
    pub fn open(writes: Arc<WriterHandle>) -> Self {
        Self::assembled(writes, None, None)
    }

    /// Shares the authenticated stream runtime with the seat that owns this handle.
    pub fn open_seated(writes: Arc<WriterHandle>, runtime: Arc<tokio::sync::Mutex<RuntimeSlot>>) -> Self {
        let mut handle = Self::open(writes);
        handle.stream_runtime = runtime;
        handle
    }

    /// Follows the database `writes` reads from a read-only seat: a replica it owns folds the database's log as the
    /// log grows, and every read of the handle captures the replica's applied head.
    pub async fn follow(writes: Arc<WriterHandle>) -> Result<Self> {
        let runtimes = writes.database_runtimes().clone();
        Self::followed(writes, None, runtimes).await
    }

    /// This follower reaching home through `port`, so its reads across shards hold their cut by a read lease there.
    pub fn with_home_port(self, port: Arc<dyn rtdb_shard::ShardPort>) -> Self {
        self.attach_home_port(port);
        self
    }

    /// Gives this follower its port to home, once: the first call wins and every later or concurrent call is a no-op, so a database
    /// holds one port however many reads or placement changes race to attach it. Whether this call attached it; `false` for a handle
    /// that follows none.
    pub fn attach_home_port(&self, port: Arc<dyn rtdb_shard::ShardPort>) -> bool {
        self.follower.as_ref().is_some_and(|followed| followed.home.set(port).is_ok())
    }

    /// Follows a pool database under the scope authority that must check every scoped read.
    pub async fn follow_pool(
        writes: Arc<WriterHandle>, scope: Arc<dyn ReaderScope>, runtimes: DatabaseRuntimes,
    ) -> Result<Self> {
        let followed = Self::followed(writes, Some(scope), runtimes).await?;
        followed.ensure_follower_runtime()?;
        Ok(followed)
    }

    async fn followed(
        writes: Arc<WriterHandle>, reader: Option<Arc<dyn ReaderScope>>, runtimes: DatabaseRuntimes,
    ) -> Result<Self> {
        let owner = Arc::new(());
        let seed = writes.assign_follower(&owner).await?;
        let replica = crate::replica::ReplicaHandle::spawn(seed, writes.monotonic());
        let follower = Followed { owner, replica, runtimes, runtime: Mutex::default(), home: std::sync::OnceLock::new() };
        Ok(Self::assembled(writes, reader, Some(follower)))
    }

    /// Opens the runtime for the replica prefix now, before admitting the attachment.
    pub fn ensure_follower_runtime(&self) -> Result<()> { self.follower_runtime().map(|_| ()) }

    /// The reader bundle of the existing follower. Catalog admission replaces the bundle as a unit.
    pub fn follower_runtime(&self) -> Result<Option<RuntimeBundle>> {
        let Some(follower) = &self.follower else { return Ok(None) };
        let mut current = follower.runtime.lock();
        let opening = follower.replica.runtime_opening()?;
        let reader = Arc::new(self::replica::FollowedRead {
            replica: follower.replica.clone(), placed: opening.admits_placed_family(),
        });
        let base = BaseCapabilities::followed(opening, self.writes.clone(), reader)?;
        current.open(&follower.runtimes, base).map(Some)
    }

    /// Reads feed placement through the same installation used by this attachment.
    pub async fn feed_placement(
        &self, head: &CapturedHead, after: u64,
    ) -> Result<rtdb_writer::runtime::FeedPlacement> {
        let runtime = match self.follower_runtime()? {
            Some(runtime) => runtime,
            None => {
                let mut runtime = self.stream_runtime.lock().await;
                let base = BaseCapabilities::authenticated(self.writes.clone()).await?;
                runtime.open(self.writes.database_runtimes(), base)?
            }
        };
        Ok(runtime.read.feed_placement(&head.state().meta, rtdb_value::coord::Version(after)))
    }

    fn assembled(writes: Arc<WriterHandle>, reader: Option<Arc<dyn ReaderScope>>, follower: Option<Followed>) -> Self {
        let database_id = writes.database_id();
        let monotonic = writes.monotonic();
        let wall = writes.wall();
        let features = writes.write_features();
        let buffers = writes.buffers();
        let tokens = self::read_tokens::ReadTokens::new(
            Uuid::from_bytes(database_id), writes.token_keys(), Arc::clone(buffers.object_store()),
        );
        let tokens = match &follower {
            Some(followed) => tokens.following(&followed.owner),
            None => tokens,
        }.with_writer(&writes);
        let exact_mirror = writes.exact_mirror();
        Self {
            writes, database_id, tokens, features, buffers, monotonic, wall, exact_mirror, reader, follower,
            bound: Mutex::default(), stream_runtime: Arc::default(),
            mark_rounds: rtdb_shard::CertifiedRounds::new(),
            heads: FreshViewCoalescer::default(), quorum_head: FreshViewCoalescer::default(),
        }
    }

    pub fn database_id(&self) -> [u8; 16] { self.database_id }
    pub fn record_facts(&self) -> &'static dyn rtdb_format::log_record::RecordFacts { self.writes.record_facts() }
    pub fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { Arc::clone(&self.monotonic) }
    pub fn wall(&self) -> Arc<dyn rtdb_effects::WallClock> { Arc::clone(&self.wall) }
    pub fn files(&self) -> self::read_files::DatabaseFiles { Arc::clone(&self.buffers).into() }

    pub(crate) fn buffers(&self) -> Arc<BufferPool> { Arc::clone(&self.buffers) }
    pub fn read_tokens(&self) -> self::read_tokens::ReadTokens {
        self.tokens.clone()
    }
    pub fn write_features(&self) -> &'static [&'static str] { self.features }
    pub fn status(&self) -> AttachmentHealth {
        let status = self.writes.status();
        if let Some(failure) = status.failure { return AttachmentHealth::Failed(failure); }
        match status.role {
            Role::Writer(epoch) => AttachmentHealth::Writing {
                writer_epoch: epoch.0, unflushed_bytes: status.unflushed_bytes,
            },
            Role::Follower => AttachmentHealth::Following,
        }
    }

    pub async fn finish_block(&self) -> Result<bool> {
        if !self.is_writer().await { return Ok(false); }
        Ok(self.writes.flush().await?.is_some())
    }

    /// The writer's log-confirmed head, a followed database's replica's applied head, or a read-only seat's
    /// uncapped replay head.
    pub async fn current_head(&self) -> Result<CapturedHead> {
        if let Some(followed) = &self.follower {
            return followed.replica.head().map(CapturedHead::from);
        }
        match self.writes.confirmed_head().await {
            Err(error) if error.is(&Kind::Route(RouteRefusal::NoWriter)) => {
                self.writes.replayed_head().await.map(|(_, head)| CapturedHead::from(head))
            }
            reply => reply.map(CapturedHead::from),
        }
    }

    pub async fn coalesced_head(&self) -> Result<Arc<CapturedHead>> {
        Box::pin(self.heads.run(false, |_| {
            Box::pin(async move { self.current_head().await.map(Arc::new) })
        })).await
    }

    /// The committed head, read without the database lock, for an `Exactly` or `AtLeast` read whose basis it covers.
    /// Rows written or floors raised past it leave its cuts as they were, but an erase, a custody revocation or
    /// transfer there, by this writer or a successor, changes them, and so does an erase an ancestor's ledger gained
    /// since the head read it, so the read then takes the confirmed path however old its basis.
    pub async fn mirrored_head(&self, selector: ReadSelector) -> Result<Option<CapturedHead>> {
        if !matches!(selector.point, ReadPoint::Head | ReadPoint::Exact(_)) {
            return Ok(None);
        }
        let Some(basis) = selector.required_basis() else { return Ok(None) };
        let Some(mirrored) = self.exact_mirror.probe(basis) else { return Ok(None) };
        let live = self.quorum_head.run(false, |_| {
            let probe = mirrored.probe.clone();
            async move { MirrorEvidence::probe(&probe).await }
        }).await?;
        if !live.agrees_through(mirrored.committed_lsn)? || !mirrored.ledgers_unchanged().await? {
            return Ok(None);
        }
        Ok(Some(mirrored.head.into()))
    }

    pub async fn confirm_linearizable(&self) -> Result<()> {
        self.writes.confirm_read().await.map(drop).map_err(not_held)
    }

    pub async fn linearizable_head(&self) -> Result<CapturedHead> {
        self.writes.confirmed_head().await.map(CapturedHead::from).map_err(not_held)
    }

    pub async fn written_stream(&self) -> Option<u128> {
        matches!(self.writes.status().role, Role::Writer(_)).then(|| u128::from_be_bytes(self.database_id))
    }

    pub async fn local_writer_epoch(&self) -> Option<u64> {
        match self.writes.status().role {
            Role::Follower => None,
            Role::Writer(epoch) => Some(epoch.0),
        }
    }

    /// Wakes a waiter as the writer applies, or as a followed database's replica applies, a new log position.
    pub async fn watch_applied(&self) -> AppliedProgress {
        match &self.follower {
            Some(followed) => AppliedProgress::watch(followed.replica.watch_applied()),
            None => AppliedProgress::watch(self.writes.watch_applied()),
        }
    }

    /// Watches the restorable floor position the writer raises the head to; a followed database, whose floor its
    /// writer raises elsewhere, has none to watch here.
    pub fn watch_restorable_floor(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        self.follower.is_none().then(|| self.writes.watch_restorable_floor())
    }

    pub fn retained_log_bytes(&self) -> u64 {
        self.writes.status().retained_log_bytes
    }

    pub fn bind_jobs(&self, cancellation: CancellationToken) {
        if let Some(previous) = self.bound.lock().jobs.replace(cancellation) {
            previous.cancel();
        }
    }

    pub fn stop_tasks(&self) {
        let mut bound = self.bound.lock();
        if let Some(jobs) = bound.jobs.take() {
            jobs.cancel();
        }
    }

    pub async fn pin_time(
        &self, name: &str, time: rtdb_value::timestamp::Timestamp, expires: rtdb_value::timestamp::Timestamp,
    ) -> Result<rtdb_history::history_pin::HistoryPinState> {
        self.writes.pin_time(name, time, expires).await
    }

    pub async fn release_pin(&self, name: &str) -> Result<()> {
        self.writes.release_pin(name).await
    }

    pub async fn is_writer(&self) -> bool {
        matches!(self.writes.status().role, Role::Writer(_))
    }
}

impl Drop for DatabaseHandle {
    fn drop(&mut self) {
        self.stop_tasks();
    }
}

fn not_held(error: Anomaly) -> Anomaly {
    if error.is(&Kind::Route(RouteRefusal::NoWriter)) {
        Anomaly::from_code(crate::errors::DATABASE_NOT_HELD, "This node no longer holds the database")
    } else {
        error
    }
}
