//! Serving ports for a placed database and its captured reads.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod attached;
pub mod confirmed_head;
pub mod errors;
pub mod serving;
pub mod replica;

pub mod delivery;
pub mod held_read;
pub mod history;
pub mod read_progress;
pub use rtdb_tx::resolution;
pub mod transaction;

mod adapter;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod handle_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_choice;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_source;
mod read;
pub use read::MinCut;
#[cfg(test)]
mod read_residency_tests;
mod view_cache;
mod writes;

use std::sync::Arc;

use parking_lot::Mutex;

use rtdb_writer::exact_mirror::ExactQuorumMirror;
use rtdb_served::claims::ClaimKeeper;
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Kind, RouteRefusal, Result};
use rtdb_writer::{Role, WriterHandle, runtime::{BaseCapabilities, RuntimeBundle, RuntimeSlot}};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use self::{confirmed_head::ConfirmedHead, handle_step::SeatHead, head_choice::{Health, health, retained_cut}, head_source::Source, read_progress::{AppliedProgress, MirrorEvidence}, view_cache::FreshViewCoalescer};
use rtdb_adapter_feeds::read_capture::UnopenedHead;
use rtdb_history::attachment::read_selector::ReadSelector;

/// Rechecks the current scope of a pool reader against its placement authority.
#[async_trait::async_trait]
pub trait ScopeFilter: Send + Sync {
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
    lineage_keys: rtdb_keys::lineage::LineageKeys,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    wall: Arc<dyn bijection_effects::WallClock>,
    tokens: rtdb_adapter_feeds::read_tokens::ReadTokens,
    features: &'static [&'static str],
    buffers: Arc<BufferPool>,
    exact_mirror: ExactQuorumMirror,
    heads: FreshViewCoalescer<Arc<UnopenedHead>>,
    /// A replayed or follower head can never answer a writer confirmation.
    confirmed_heads: FreshViewCoalescer<ConfirmedHead>,
    log_end: FreshViewCoalescer<MirrorEvidence>,
    floor_in_force: FreshViewCoalescer<u64>,
    bound: Mutex<BoundTasks>,
    writes: Arc<WriterHandle>,
    reader: Option<Arc<dyn ScopeFilter>>,
    /// Where this handle's reads take their head from.
    source: Source<Followed, Viewed>,
}

struct Viewed {
    version: rtdb_storage_encoding::coord::Version,
    head: UnopenedHead,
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
    runtime: Mutex<RuntimeSlot>,
}

/// What an attachment's database reports to the node's health checks.
#[derive(Clone, Debug, PartialEq)]
pub enum AttachmentHealth {
    /// This node writes the database under `writer_epoch`, with `unflushed_bytes` not yet in a flushed root.
    Writing { writer_epoch: u64, unflushed_bytes: u64 },
    /// This node holds the writer, which can not finish its recovery and takes no write. `refused` says what stops it.
    WritesStopped { refused: Anomaly },
    /// This node only reads the database.
    Following,
    /// The database refuses to catch up again.
    Failed(Anomaly),
}

impl DatabaseHandle {
    pub fn open(writes: Arc<WriterHandle>) -> Self {
        Self::assembled(writes, None, Source::Seat)
    }

    /// Follows the database `writes` reads from a read-only seat: a replica it owns folds the database's log as the
    /// log grows, and every read of the handle captures the replica's applied head. `claims` keeps what the replica shows.
    pub async fn follow(writes: Arc<WriterHandle>, claims: ClaimKeeper) -> Result<Self> {
        Self::spawn_followed(writes, None, claims).await
    }

    /// Follows a pool database under the scope authority that must check every scoped read.
    pub async fn follow_pool(
        writes: Arc<WriterHandle>, scope: Arc<dyn ScopeFilter>, claims: ClaimKeeper,
    ) -> Result<Self> {
        let followed = Self::spawn_followed(writes, Some(scope), claims).await?;
        followed.ensure_follower_runtime()?;
        Ok(followed)
    }

    async fn spawn_followed(
        writes: Arc<WriterHandle>, reader: Option<Arc<dyn ScopeFilter>>, claims: ClaimKeeper,
    ) -> Result<Self> {
        let owner = Arc::new(());
        let seed = writes.assign_follower(&owner).await?;
        let replica = crate::replica::ReplicaHandle::spawn(seed, claims, writes.monotonic()).await?;
        let follower = Followed { owner, replica, runtime: Mutex::default() };
        Ok(Self::assembled(writes, reader, Source::Followed(follower)))
    }

    /// Opens a cut view over `writes`, a read-only seat a [`ScopeFilter`] authority opened at one checked head-register
    /// version: the head is captured once here and never advances, and no replica task follows the log for it
    /// (`CutView` CV2). A seat replayed to the log head it observed covers every commit acknowledged before it opened
    /// (CV3), so a cut above the view's head refuses `rtdb/basis-ahead` at once. Every scoped read rechecks `scope`; a
    /// view of a recorded, sealed or ended head has none and checks its seat's own pool scope.
    pub async fn view(writes: Arc<WriterHandle>, scope: Option<Arc<dyn ScopeFilter>>) -> Result<Self> {
        let (version, head) = writes.replayed_head().await?;
        Ok(Self::assembled(writes, scope, Source::Viewed(Viewed { version, head: UnopenedHead::from(head) })))
    }

    /// The stream version a cut view replayed to, including any non-transaction frames at the parked head.
    pub fn replayed_version(&self) -> Option<rtdb_storage_encoding::coord::Version> {
        match &self.source {
            Source::Viewed(viewed) => Some(viewed.version),
            Source::Seat | Source::Followed(_) => None,
        }
    }

    /// The replayed head of a seat that writes nothing, closed until a read admission opens it.
    pub(crate) async fn replayed(writes: &WriterHandle) -> Result<UnopenedHead> {
        writes.replayed_head().await.map(|(_, head)| UnopenedHead::from(head))
    }

    /// The replica this handle reads from, when it follows its database.
    pub(crate) fn followed(&self) -> Option<&Followed> {
        self.source.followed()
    }

    /// Resolves once the followed database's replica follows no further, or its last handle is gone. It holds no handle.
    pub fn follower_end(&self) -> impl Future<Output = ()> + Send + use<> {
        let applied = self.followed().map(|followed| followed.replica.watch_head());
        async move {
            if let Some(mut applied) = applied {
                let _ = applied.wait_for(|applied| handle_step::follower_finished(applied.ended, applied.fault.is_some())).await;
            }
        }
    }

    /// Opens the runtime for the replica prefix now, before admitting the attachment.
    pub fn ensure_follower_runtime(&self) -> Result<()> { self.follower_runtime().map(|_| ()) }

    /// The reader bundle of the existing follower. Catalog admission replaces the bundle as a unit.
    pub fn follower_runtime(&self) -> Result<Option<RuntimeBundle>> {
        let Some(follower) = self.followed() else { return Ok(None) };
        let mut current = follower.runtime.lock();
        let opening = follower.replica.runtime_opening()?;
        let reader = Arc::new(self::replica::FollowedRead { replica: follower.replica.clone() });
        let base = BaseCapabilities::followed(opening, self.writes.clone(), reader)?;
        current.open(base).map(Some)
    }


    fn assembled(writes: Arc<WriterHandle>, reader: Option<Arc<dyn ScopeFilter>>, source: Source<Followed, Viewed>) -> Self {
        let database_id = writes.database_id();
        let lineage_keys = writes.lineage_keys().clone();
        let monotonic = writes.monotonic();
        let wall = writes.wall();
        let features = writes.write_features();
        let buffers = writes.buffers();
        let tokens = rtdb_adapter_feeds::read_tokens::ReadTokens::new(
            Uuid::from_bytes(database_id), writes.token_keys(), buffers.object_store().ephemeral_custody(),
            Arc::clone(buffers.object_store().keys().entropy()), lineage_keys.object_names().clone(),
        );
        let tokens = if source.is_seat() { tokens.with_writer(writes.as_ref()) } else { tokens };
        let exact_mirror = writes.exact_mirror();
        Self {
            writes, database_id, lineage_keys, tokens, features, buffers, monotonic, wall, exact_mirror, reader, source,
            bound: Mutex::default(),
            confirmed_heads: FreshViewCoalescer::default(),
            heads: FreshViewCoalescer::default(), log_end: FreshViewCoalescer::default(),
            floor_in_force: FreshViewCoalescer::default(),
        }
    }

    pub fn database_id(&self) -> [u8; 16] { self.database_id }
    pub fn record_facts(&self) -> &'static dyn rtdb_format_keys::log_record::RecordFacts { self.writes.record_facts() }
    pub fn monotonic(&self) -> Arc<dyn bijection_effects::Monotonic> { Arc::clone(&self.monotonic) }
    pub fn wall(&self) -> Arc<dyn bijection_effects::WallClock> { Arc::clone(&self.wall) }
    pub fn files(&self) -> rtdb_adapter_feeds::read_files::DatabaseFiles { Arc::clone(&self.buffers).into() }

    pub(crate) fn buffers(&self) -> Arc<BufferPool> { Arc::clone(&self.buffers) }
    pub fn read_tokens(&self) -> rtdb_adapter_feeds::read_tokens::ReadTokens {
        self.tokens.clone()
    }
    pub fn write_features(&self) -> &'static [&'static str] { self.features }
    pub fn status(&self) -> AttachmentHealth {
        let status = self.writes.status();
        match health(status.failure.clone(), status.recovery_refused(), role_epoch(status.role)) {
            Health::Failed(failure) => AttachmentHealth::Failed(failure),
            Health::WritesStopped(refused) => AttachmentHealth::WritesStopped { refused },
            Health::Writing(writer_epoch) => AttachmentHealth::Writing { writer_epoch, unflushed_bytes: status.unflushed_bytes },
            Health::Following => AttachmentHealth::Following,
        }
    }

    /// What the loss of the region would cost this database now ([`rtdb_writer::WriterHandle::region_exposure`]).
    pub fn region_exposure(&self) -> Option<rtdb_writer::RegionExposure> { self.writes.region_exposure() }

    pub async fn finish_block(&self) -> Result<bool> {
        if !self.is_writer().await { return Ok(false); }
        Ok(self.writes.flush().await?.is_some())
    }

    /// The head this handle reads at: the writer's, a followed database's replica's, a cut view's, or what a seat without
    /// a writer replayed. A deposed writer's head lacks what its successor committed, so an answer from this head names
    /// its cut and claims nothing after it. A claim about the present takes [`Self::linearizable_head`].
    pub async fn applied_head(&self) -> Result<UnopenedHead> {
        match &self.source {
            Source::Followed(followed) => return followed.replica.head().map(UnopenedHead::from),
            Source::Viewed(viewed) => return Ok(viewed.head.clone()),
            Source::Seat => {}
        }
        let reply = ConfirmedHead::of(&self.writes).await;
        let no_writer = reply.as_ref().is_err_and(lost_writer);
        match handle_step::seat_head(reply, no_writer) {
            SeatHead::Confirmed(head) => Ok(head.into_head()),
            SeatHead::Replayed => Self::replayed(&self.writes).await,
            SeatHead::Refused(error) => Err(error),
        }
    }

    pub async fn coalesced_head(&self) -> Result<Arc<UnopenedHead>> {
        Box::pin(self.heads.run(false, |_| {
            Box::pin(async move { self.applied_head().await.map(Arc::new) })
        })).await
    }

    /// The committed head, read without the database lock, for an `Exactly` or `AtLeast` read whose basis it covers.
    /// Rows written or floors raised past it leave its cuts as they were, but an erase, a custody revocation or
    /// transfer there, by this writer or a successor, changes them, and so does an erase an ancestor's ledger gained
    /// since the head read it, so the read then takes the confirmed path however old its basis.
    pub async fn mirrored_head(&self, selector: ReadSelector) -> Result<Option<UnopenedHead>> {
        let Some(basis) = retained_cut(selector) else { return Ok(None) };
        let Some(mirrored) = self.exact_mirror.probe(basis) else { return Ok(None) };
        let live = self.log_end.run(false, |_| {
            let (log, database) = (Arc::clone(&mirrored.probe), DatabaseId(self.database_id));
            async move { MirrorEvidence::probe(log.as_ref(), database).await }
        }).await?;
        if !live.agrees_through(mirrored.committed_lsn)? || !mirrored.ledgers_unchanged().await? {
            return Ok(None);
        }
        Ok(Some(mirrored.head.into()))
    }

    pub async fn confirm_linearizable(&self) -> Result<()> {
        self.writes.confirm_read().await.map(drop).map_err(not_held)
    }

    /// The head a live feed waits at. A seat that lost its writer refuses, so the reader moves to the successor and does
    /// not wait for a log that no longer grows here.
    pub async fn feed_head(&self) -> Result<UnopenedHead> {
        if self.is_seat() {
            return self.linearizable_head().await.map(ConfirmedHead::into_head);
        }
        self.applied_head().await
    }

    /// A head that holds every commit acknowledged before the call. A writer confirms its own, and a deposed one refuses
    /// `DATABASE_NOT_HELD`. The seat of a followed database applies the log through the head that a quorum round found.
    pub async fn linearizable_head(&self) -> Result<ConfirmedHead> {
        let start = self.monotonic.now();
        let head = self.confirmed_heads.run(false, |_| async {
            ConfirmedHead::of(&self.writes).await.map_err(not_held)
        }).await;
        tracing::debug!(target: "rtdb::database::commit",
            writer_head_us = self.monotonic.now().saturating_duration_since(start).as_micros() as u64);
        head
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn written_stream(&self) -> Option<u128> {
        matches!(self.writes.status().role, Role::Writer(_)).then(|| u128::from_be_bytes(self.database_id))
    }

    pub async fn local_writer_epoch(&self) -> Option<u64> {
        role_epoch(self.writes.status().role)
    }

    /// Wakes a waiter as the writer applies, or as a followed database's replica applies, a new log position.
    pub async fn watch_applied(&self) -> AppliedProgress {
        match self.followed() {
            Some(followed) => AppliedProgress::follow(self.monotonic(), followed.replica.watch_head()),
            None => AppliedProgress::watch(self.writes.watch_applied()),
        }
    }

    /// Watches the restorable floor position the writer raises the head to; a followed database or a cut view, whose
    /// floor its writer raises elsewhere, has none to watch here.
    pub fn watch_restorable_floor(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        self.source.is_seat().then(|| self.writes.watch_restorable_floor())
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

    /// Settles the pins armed on the transaction keyed `transaction_key` as its definite refusal does, and fences the key.
    pub async fn refuse_pin_request(&self, transaction_key: &[u8]) -> Result<bool> {
        self.writes.refuse_pin_request(transaction_key).await
    }

    pub async fn is_writer(&self) -> bool {
        handle_step::holds_writer(role_epoch(self.writes.status().role))
    }
}

impl Drop for DatabaseHandle {
    fn drop(&mut self) {
        self.stop_tasks();
    }
}

fn role_epoch(role: Role) -> Option<u64> {
    match role {
        Role::Writer(epoch) => Some(epoch.0),
        Role::Follower => None,
    }
}

fn lost_writer(error: &Anomaly) -> bool { error.is(&Kind::Route(RouteRefusal::NoWriter)) }

fn not_held(error: Anomaly) -> Anomaly {
    let no_writer = lost_writer(&error);
    match handle_step::kept_refusal(error, no_writer) {
        Some(error) => error,
        None => Anomaly::from_code(rtdb_history::attachment::errors::DATABASE_NOT_HELD, "This node no longer holds the database"),
    }
}
