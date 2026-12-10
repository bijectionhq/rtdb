use rtdb_value::labels::ReaderScope;
mod work_gate;

use std::future::Future;
use std::{collections::BTreeSet, net::IpAddr, sync::{Arc, Weak}, time::Duration};

use async_trait::async_trait;
use crate::connection::Writer;
use crate::feeds::{
    ChangeGroup, ChangeOrder, ChangePage, ChangeSource, Changes, MultiFollowerProgress,
    StreamFeed, change_page, merged_change_page,
};
use rtdb_cell::database_handle::transaction::OrderedReceipt;
use rtdb_cell::database_handle::read_tokens::ReadTokens;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_cell::database_handle::{AttachmentHealth, DatabaseHandle, maintenance::DatabaseMaintenance, read_progress::InflightBasis};
use rtdb_cell::database_handle::{read_capture::CapturedHead, sharded_read, transaction::OrderedTransaction};
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::coord::TimedCut as Cut;
use {
    rtdb_value::{error::{Anomaly, BusyKind, Kind, Result}, id::{EntityId, TableRef}, timestamp::Timestamp, coord::Cut as Basis},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
    rtdb_cell::database_handle::read_selector::{ReadPoint, ReadSelector},
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use work_gate::{GateEntry, WritePermit, WriterWorkGate, closing_anomaly};

use rtdb_cell::database_handle::read_progress::AppliedProgress;
use crate::{AdmittedQuery, ServingScope, cut};
use rtdb_cell::database_handle::{MinCut, ReplicaCut, ReplicaRead, held_read::HeldRead, read_capture::DatabaseRead};


/// Where a typed read is answered: the head, an exact retained position, or the admitted cut at or above a min cut.
#[derive(Clone, Copy)]
/// The cut a typed read answers at.
enum TypedCut {
    /// The writer's head, confirmed linearizable before it is captured.
    Head,
    /// One exact applied position.
    Exact(u64),
    /// The admitted head at or above a min cut.
    AtLeast(MinCut),
    /// One exact position a followed replica answers once it has applied it.
    ExactApplied(MinCut),
}

/// Explicit attachment access policy: never an `Option` meaning admit-all.
#[derive(Clone, Debug)]
pub enum AttachmentAccess {
    Open,
    Granted(rtdb_cell::records::TenantAccess),
}

impl AttachmentAccess {
    pub fn from_option(access: Option<rtdb_cell::records::TenantAccess>) -> Self {
        match access {
            None => Self::Open,
            Some(access) => Self::Granted(access),
        }
    }

    pub fn admits(&self, principal: Option<&str>) -> bool {
        match self {
            Self::Open => true,
            Self::Granted(access) => access.admits(principal),
        }
    }
}

/// Live Monitor Object holding an attachment's current access policy; read on every admission.
pub struct AccessRegister {
    current: parking_lot::RwLock<AttachmentAccess>,
}

impl AccessRegister {
    pub fn open() -> Arc<Self> {
        Arc::new(Self {
            current: parking_lot::RwLock::new(AttachmentAccess::Open),
        })
    }

    pub fn new(access: AttachmentAccess) -> Arc<Self> {
        Arc::new(Self {
            current: parking_lot::RwLock::new(access),
        })
    }

    pub fn update(&self, access: AttachmentAccess) {
        *self.current.write() = access;
    }

    pub fn admits(&self, principal: Option<&str>) -> bool {
        self.current.read().admits(principal)
    }
}

pub struct Attachment {
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    handle: Arc<DatabaseHandle>,
    database_id: [u8; 16],
    capability_scope: Option<(String, Vec<u8>)>,
    access: Arc<AccessRegister>,
    tokens: ReadTokens,
    memory: Arc<MemoryBudget>,
    storage: DatabaseFiles,
    writer_gate: WriterGate,
}

enum WriterGate {
    Ungated,
    #[cfg_attr(not(test), allow(dead_code, reason = "Shared mode is exercised by the serving tests"))]
    Shared(Arc<WriterWorkGate>),
    Owned(WriterWorkGate),
}

impl WriterGate {
    fn enter(&self) -> Result<Option<WritePermit>> {
        let entry = match self {
            Self::Ungated => return Ok(None),
            Self::Shared(gate) => gate.enter(),
            Self::Owned(gate) => gate.enter(),
        };
        match entry {
            GateEntry::Admitted(permit) => Ok(Some(permit)),
            GateEntry::Closing => Err(closing_anomaly()),
        }
    }
}

/// The follower read API of an attachment whose database is followed: reads admitted at the replica's applied head.
pub struct MultiFollower {
    serving: Arc<Attachment>,
}

impl MultiFollower {
    pub fn matches_attachment(&self, attachment: &Attachment) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.serving), attachment)
    }

    fn follower_head(&self) -> Result<CapturedHead> {
        self.serving.handle.follower_head()
    }

    async fn progress(&self, cut: Cut, observe: bool, cancellation: &CancellationToken)
        -> Result<Option<MultiFollowerProgress>> {
        self.serving.serve(async {
            if !observe { return Ok(None); }
            cancellation.run_until_cancelled(async {
                let (writer_head, writer_head_position) = self.serving.handle.follower_progress().await?;
                Ok(Some(MultiFollowerProgress::selected(cut, writer_head, writer_head_position)?))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// A follower read held for any statement, admitted where every shard is complete, and the follower's progress
    /// against the writer where `observe_progress`. Its statements each open the tables they scan.
    pub async fn query(
        &self, at: ReadSelector, _now: Timestamp, observe_progress: bool, cancellation: &CancellationToken,
    ) -> Result<(HeldRead, Option<MultiFollowerProgress>)> {
        let read = self.admit(at, None, cancellation).await?;
        let progress = self.progress(read.cut(), observe_progress, cancellation).await?;
        Ok((read, progress))
    }

    /// A follower read for the statements of `sql` against `database`, admitted where every shard they route to is
    /// complete (SHARD-v1 §4).
    pub async fn query_sql(
        &self, at: ReadSelector, database: &str, sql: &str, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<HeldRead> {
        self.admit(at, Some((database, sql)), cancellation).await
    }

    async fn admit(
        &self, at: ReadSelector, statements: Option<(&str, &str)>, cancellation: &CancellationToken,
    ) -> Result<HeldRead> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(self.admitted(at, statements)).await.ok_or_else(interrupted)?
        }).await
    }

    /// What `at` admits at the follower: a cut of home's head at one shard. Across shards (SHARD-v1 §4) home's
    /// multiplexed log holds every shard's stream, so the follower folds each shard's head from it beside home's, routes
    /// `statements` as the writer does, every shard for a read held for any statement, and admits where every touched
    /// shard is complete ([`sharded_read::complete_cuts`]).
    async fn admitted(&self, at: ReadSelector, statements: Option<(&str, &str)>) -> Result<HeldRead> {
        let at = self.confirmed(at).await?;
        if !matches!(at.point, ReadPoint::Head | ReadPoint::Exact(_)) {
            return Err(Anomaly::from_code(crate::errors::FOLLOWER_SOURCE, "The follower selects Latest, AtLeast or Exactly"));
        }
        let admission = self.serving.handle.admit_replica_read(at.required_basis().map(|basis| basis.position())).await?;
        let head = admission.mask(&self.follower_head()?);
        let placement = head.shard_placement();
        if placement.shards().any(|shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty()) {
            let parts = self.serving.handle.follower_shard_heads().await?;
            let every: BTreeSet<ShardId> = parts.iter().map(|part| part.shard).collect();
            let touched = match statements {
                Some((database, sql)) => cut::statement_shards(&head, database, sql, &every, &self.serving.memory)?,
                None => every,
            };
            let parts = parts.into_iter().filter(|part| touched.contains(&part.shard)).map(|mut part| {
                part.head = admission.mask(&part.head);
                part
            }).collect();
            let cuts = sharded_read::complete_cuts(parts, &self.serving.storage, at, &admission).await?;
            admission.require_cut(cuts.cut.basis.position())?;
            return cuts.admitted().map(HeldRead::from);
        }
        let selected = rtdb_cell::database_handle::read_capture::resolve(&head, &self.serving.storage, at).await?;
        admission.require_cut(selected.basis.position())?;
        HeldRead::at(&head, selected)
    }

    /// Whether the follower can read exactly at `basis`. Across shards (SHARD-v1 §4) a basis is a version of the
    /// shared order, which may be another shard's write above home's head, so it is delivered once every shard is
    /// complete through it (V5, [`sharded_read::complete_cuts`]) and refused `rtdb.shard/incomplete` until then.
    pub async fn check_delivery(&self, basis: Basis, _now: Timestamp, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let admission = self.serving.handle.admit_replica_read(Some(basis.position())).await?;
                let head = admission.mask(&self.follower_head()?);
                let placement = head.shard_placement();
                if placement.shards().any(|shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty()) {
                    let mut parts = self.serving.handle.follower_shard_heads().await?;
                    for part in &mut parts {
                        part.head = admission.mask(&part.head);
                    }
                    return sharded_read::complete_cuts(parts, &self.serving.storage, ReadSelector::exact(basis), &admission).await.map(drop);
                }
                rtdb_cell::database_handle::read_capture::exact(&head, &self.serving.storage, basis).await.map(drop)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn check_retained_delivery(&self, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                self.follower_head().map(drop)
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl Attachment {
    async fn serve<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let _admitted = self.writer_gate.enter()?;
        operation.await
    }

    /// The follower read API of this attachment, whose database must be followed ([`DatabaseHandle::follow`]).
    pub fn follower(self: &Arc<Self>) -> Result<MultiFollower> {
        self.handle.require_follows()?;
        Ok(MultiFollower { serving: Arc::clone(self) })
    }

    /// The writer this serves; the control plane drives its writer epoch through it.
    pub fn maintenance(&self) -> DatabaseMaintenance<'_> { self.handle.maintenance() }

    pub fn handle(&self) -> &DatabaseHandle { &self.handle }

    fn runtime_now(&self) -> Instant { self.monotonic.now().into_tokio() }

    /// Serves `database`, reading its files through the database's own pool, confined to its fork family.
    pub fn new(handle: impl Into<Arc<DatabaseHandle>>, memory: Arc<MemoryBudget>) -> Self {
        let handle = handle.into();
        let monotonic = handle.monotonic();
        let buffers = handle.files();
        let database_id = handle.database_id();
        let tokens = handle.read_tokens();
        Self {
            monotonic,
            database_id,
            tokens,
            handle,
            storage: buffers,
            capability_scope: None,
            access: AccessRegister::open(),
            memory,
            writer_gate: WriterGate::Ungated,
        }
    }

    pub fn with_capability_scope(mut self, pool: String, feed_key: Vec<u8>) -> Self {
        self.capability_scope = Some((pool, feed_key));
        self
    }

    pub fn with_tenant_access(mut self, access: Option<rtdb_cell::records::TenantAccess>) -> Self {
        self.access = AccessRegister::new(AttachmentAccess::from_option(access));
        self
    }

    pub fn with_access_register(mut self, register: Arc<AccessRegister>) -> Self {
        self.access = register;
        self
    }

    pub fn with_writer_gate(mut self) -> Self {
        self.writer_gate = WriterGate::Owned(WriterWorkGate::default());
        self
    }

    pub async fn drain_writer(&self) -> Result<()> {
        let WriterGate::Owned(gate) = &self.writer_gate else { return Err(interrupted()); };
        gate.close();
        gate.wait_drained().await;
        Ok(())
    }

    pub async fn close_writer(&self) -> Result<()> {
        self.drain_writer().await?;
        self.handle.shutdown_writer().await
    }

    async fn current_head(&self) -> Result<CapturedHead> {
        self.handle.current_head().await
    }

    async fn head_for(&self, at: ReadSelector) -> Result<CapturedHead> {
        if at.is_linearizable() {
            self.linearizable_head().await
        } else {
            self.current_head().await
        }
    }

    /// Flushed files keep every batch, so a change feed reads from position zero.
    fn change_source<'a>(&'a self, head: &'a CapturedHead) -> ChangeSource<'a> {
        ChangeSource { head, storage: &self.storage, memory: &self.memory, floor: 0, generation: None }
    }

    fn change_source_with<'a>(&'a self, head: &'a CapturedHead, storage: &'a DatabaseFiles) -> ChangeSource<'a> {
        ChangeSource { head, storage, memory: &self.memory, floor: 0, generation: None }
    }

    /// The read `at` admits for its statements (Pass J §3.1 stage 1): a cut of one head, or across shards (SHARD-v1 §4)
    /// the version `v_r` of the shards `statements` route to, every shard for a read held for any statement.
    async fn admit_query(
        &self, at: ReadSelector, statements: Option<(&str, &str)>, cancellation: &CancellationToken,
    ) -> Result<HeldRead> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                if let Some(read) = self.admit_sharded(at, statements).await? {
                    return Ok(read);
                }
                Ok(HeldRead::from(self.handle.admit_read(&self.storage, at).await?))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// A read of a database this node writes across shards (SHARD-v1 §4), `None` at one shard, whose reads take
    /// today's path. Routed against home's head, the shards it touches answer at one version `v_r`, each part at its
    /// own last batch at or below it, and their rows are unioned: one shard where `PLACE BY` predicates bound every
    /// scan to its places, every shard where none does or the statements are not yet known.
    async fn admit_sharded(&self, at: ReadSelector, statements: Option<(&str, &str)>) -> Result<Option<HeldRead>> {
        let Some(reads) = self.handle.shard_reads().await? else { return Ok(None) };
        let every = reads.every_shard();
        let shards = match statements {
            Some((database, sql)) => {
                let home = self.sharded_home(at).await?;
                cut::statement_shards(&home, database, sql, &every, &self.memory)?
            }
            None => every,
        };
        let cuts = sharded_read::select(&reads, &shards, &self.storage, at).await?;
        let admission = self.handle.admit_replica_read(Some(cuts.cut.basis.position())).await?;
        let mut cuts = cuts;
        for part in &mut cuts.parts {
            part.head = admission.mask(&part.head);
        }
        cuts.admitted().map(|read| Some(HeldRead::from(read)))
    }

    /// Home's head a read across shards routes and answers its catalog against: the writer's own for a linearizable
    /// read, the coalesced one otherwise.
    async fn sharded_home(&self, at: ReadSelector) -> Result<Arc<CapturedHead>> {
        if at.is_linearizable() {
            Ok(Arc::new(self.linearizable_head().await?))
        } else {
            self.handle.coalesced_head().await
        }
    }

    /// The read a session write resolves against (SHARD-v1 §3, §4): a linearizable read with every table resident under
    /// the residency budget of a read that names none, across shards every part at one version.
    async fn write_read(&self, cancellation: &CancellationToken) -> Result<DatabaseRead> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let at = ReadSelector::linearizable();
                if let Some(reads) = self.handle.shard_reads().await? {
                    let tables = self.sharded_home(at).await?.all_tables()?;
                    let cuts = sharded_read::select(&reads, &reads.every_shard(), &self.storage, at).await?;
                    return cuts.read(&tables).await;
                }
                let admitted = self.handle.admit_read(&self.storage, at).await?;
                let head = CapturedHead::from(admitted.head().clone());
                head.read(admitted.cut(), &head.all_tables()?).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn replay_follower(&self) -> Result<()> {
        self.current_head().await.map(drop)
    }

    /// The log stream number of this database when this node is its writer.
    pub async fn written_stream(&self) -> Option<u128> {
        self.handle.written_stream().await
    }

    pub async fn local_writer_epoch(&self) -> Option<u64> {
        self.handle.local_writer_epoch().await
    }

    pub async fn watch_applied(&self) -> AppliedProgress {
        self.handle.watch_applied().await
    }

    pub async fn is_writer(&self) -> bool {
        self.handle.is_writer().await
    }
}

impl Attachment {
    pub fn database_id(&self) -> [u8; 16] {
        self.database_id
    }

    pub fn capability_scope(&self) -> Option<(&str, &[u8])> {
        self.capability_scope.as_ref().map(|(pool, key)| (pool.as_str(), key.as_slice()))
    }

    pub fn authorize_provisioned(&self, principal: Option<&str>) -> Result<()> {
        if self.access.admits(principal) {
            return Ok(());
        }
        Err(Anomaly::from_code(
            crate::errors::DATABASE_NOT_GRANTED,
            "The authenticated principal has no grant for this database",
        ))
    }

    pub fn files(&self) -> &DatabaseFiles { &self.storage }

    pub fn read_tokens(&self) -> ReadTokens { self.tokens.clone() }

    pub fn query(&self) -> QueryPort<'_> { QueryPort(self) }

    pub fn write(&self) -> WritePort<'_> { WritePort(self) }

    pub fn feed(&self) -> FeedPort<'_> { FeedPort(self) }

    pub fn lifecycle(&self) -> LifecyclePort<'_> { LifecyclePort(self) }

    pub fn health(&self) -> HealthPort<'_> { HealthPort(self) }
}

#[derive(Clone, Copy)]
pub struct QueryPort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct WritePort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct FeedPort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct LifecyclePort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct HealthPort<'a>(&'a Attachment);

/// The adapter's lifecycle verbs on one catalog attachment: feed holds, pin release, floor raises and erase status. Only a catalog
/// attachment hands one out (`crate::node_runtime::Database::adapter_lifecycle`); a pool reader has none.
pub struct AdapterLifecyclePort<'a>(pub(crate) &'a Attachment);

impl AdapterLifecyclePort<'_> {
    /// The adapter's feed hold: a pin of the database's history from the batch at `after` until `until`.
    pub async fn hold_feed(&self, name: String, after: u64, until: Timestamp, cancellation: &CancellationToken) -> Result<rtdb_value::coord::TimedCut> {
        self.0.hold_feed(name, after, until, cancellation).await
    }

    /// Release a feed pin by its scoped name. Releasing an absent pin succeeds.
    pub async fn release_pin(&self, name: String, cancellation: &CancellationToken) -> Result<()> {
        self.0.release_pin(name, cancellation).await
    }

    /// Raises the database's history floor to the batch at `requested`, clamped below what still reads it.
    pub async fn raise_floor(&self, requested: u64, cancellation: &CancellationToken) -> Result<rtdb_cell::FloorRaise> {
        self.0.raise_floor(requested, cancellation).await
    }

    /// The state of the erase the batch at `position` recorded; a position not yet applied is refused not found.
    /// The held-copy count is read from the erase's own batch.
    pub async fn erase_status(&self, position: u64, cancellation: &CancellationToken) -> Result<rtdb_cell::ErasureState> {
        self.0.erase_status(position, cancellation).await
    }
}

impl QueryPort<'_> {
    pub async fn current_head(&self, cancellation: &CancellationToken) -> Result<CapturedHead> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.current_head().await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// A read held for any statement (Pass J §3.1 stage 1), across shards every shard's cut at one version.
    pub async fn admit(&self, at: ReadSelector, _now: Timestamp, cancellation: &CancellationToken) -> Result<HeldRead> {
        self.0.admit_query(at, None, cancellation).await
    }

    /// A read for the statements of `sql` against `database`: across shards (SHARD-v1 §4) the shards their bound scans'
    /// places route to, at one version.
    pub async fn admit_sql(
        &self, at: ReadSelector, database: &str, sql: &str, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<AdmittedQuery> {
        let read = self.0.admit_query(at, Some((database, sql)), cancellation).await?;
        Ok(AdmittedQuery::unscoped(read, None))
    }

    /// The read a session write resolves against ([`Attachment::write_read`]).
    pub async fn write_read(&self, cancellation: &CancellationToken) -> Result<DatabaseRead> {
        self.0.write_read(cancellation).await
    }

    pub async fn check_read_delivery(&self, _generation: Option<u64>, cancellation: &CancellationToken) -> Result<()> {
        self.release_read(None, cancellation).await.map(drop)
    }

    pub async fn check_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<()> {
        cancellation.run_until_cancelled(async {
            let head = self.0.current_head().await?;
            self.0.handle.check_erased_since(&head, basis).await
        }).await.ok_or_else(interrupted)?
    }

    pub async fn release_read(
        &self, _generation: Option<u64>, cancellation: &CancellationToken,
    ) -> Result<Option<rtdb_cell::database_handle::delivery::ReleasePermit>> {
        cancellation.run_until_cancelled(async {
            let admitted = self.0.writer_gate.enter()?;
            let monotonic = self.0.handle.monotonic();
            let started = monotonic.now();
            Ok(admitted.map(|permit| rtdb_cell::database_handle::delivery::release_permit(started, permit.into_guard(), monotonic)))
        }).await.ok_or_else(interrupted)?
    }
}

impl HealthPort<'_> {
    pub fn status(&self) -> AttachmentHealth {
        self.0.handle.status()
    }

    pub async fn finish_block(&self) -> Result<bool> {
        self.0.serve(self.0.handle.finish_block()).await
    }
}

impl FeedPort<'_> {
    pub async fn changes(
        &self,
        request: Changes,
        cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.0.serve(async {
            request.require_limit()?;
            let request = &request;
            if let Some(reads) = self.0.handle.shard_reads().await? {
                // Any shard's progress wakes the poll: home's applied position, or a shard writer applying a version.
                let reads = &reads;
                // SHARD-v2 §3: home writes its backstop Mark while this feed is registered; a feed that cannot reach home
                // is no worse off than one unregistered, which still asks for a Mark on demand.
                let _registered = reads.attach().await.ok();
                let watch = async move { self.0.watch_applied().await.with_shards(reads.readers.values().cloned()) };
                return request.poll_attachment(watch, || self.0.runtime_now(), cancellation, interrupted,
                    || async move { self.merged_changes(reads, request, &self.0.storage, &ReaderScope::Unrestricted).await }).await;
            }
            request.poll_attachment(self.0.watch_applied(), || self.0.runtime_now(), cancellation, interrupted, || async move {
                let head = self.0.current_head().await?;
                change_page(self.0.change_source(&head), request, &ReaderScope::Unrestricted).await
            }).await
        }).await
    }

    async fn changes_with_storage(
        &self,
        request: Changes,
        storage: &DatabaseFiles,
        scope: &ReaderScope,
        cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.0.serve(async {
            request.require_limit()?;
            let request = &request;
            if let Some(reads) = self.0.handle.shard_reads().await? {
                let reads = &reads;
                // SHARD-v2 §3: home writes its backstop Mark while this feed is registered; a feed that cannot reach home
                // is no worse off than one unregistered, which still asks for a Mark on demand.
                let _registered = reads.attach().await.ok();
                let watch = async move { self.0.watch_applied().await.with_shards(reads.readers.values().cloned()) };
                return request.poll_attachment(watch, || self.0.runtime_now(), cancellation, interrupted,
                    || async move { self.merged_changes(reads, request, storage, scope).await }).await;
            }
            request.poll_attachment(self.0.watch_applied(), || self.0.runtime_now(), cancellation, interrupted, || async move {
                let head = self.0.current_head().await?;
                change_page(self.0.change_source_with(&head, storage), request, scope).await
            }).await
        }).await
    }

    /// A page of the feed of a database this node writes across shards (SHARD-v1 §4): every shard's stream read at one
    /// version `v_r`, home's first, each contributing above the version it was born at, merged by version under
    /// version cursors, which resume across a split and a merge alike.
    async fn merged_changes(
        &self, reads: &sharded_read::ShardReads, request: &Changes, storage: &DatabaseFiles, scope: &ReaderScope,
    ) -> Result<ChangePage> {
        let fresh = reads.fresh(&reads.every_shard(), None).await?;
        let heads: Vec<(u64, CapturedHead)> = fresh.heads.into_iter()
            .map(|part| (reads.born(part.shard).0, CapturedHead::from(part.head))).collect();
        let streams: Vec<StreamFeed<'_>> = heads.iter()
            .map(|(born, head)| StreamFeed { source: self.0.change_source_with(head, storage), born: *born, complete: fresh.version.0 })
            .collect();
        merged_change_page(&streams, request, scope, |after, through| reads.placement.changes(after, through)).await
    }

    pub async fn changes_with_delivery(
        &self, request: Changes, context: crate::StatementRead, scope: &ReaderScope, cancellation: &CancellationToken,
    ) -> Result<(ChangePage, crate::StatementRead)> {
        let storage = self.0.storage.with_read_context_source(&context.0.read_context_source());
        let page = context.0.reading(self.changes_with_storage(request, &storage, scope, cancellation)).await?;
        Ok((page, context))
    }
}

impl WritePort<'_> {
    pub async fn transact(
        &self,
        request: OrderedTransaction,
        cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        cancellation.run_until_cancelled(self.0.serve(async {
            self.0.handle.transact(request).await
        })).await.ok_or_else(interrupted)?
    }

    pub async fn transact_at_epoch(
        &self, request: OrderedTransaction, epoch: u64, expiry: Timestamp, cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(self.0.handle.transact_at_epoch(request, epoch, expiry))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.tx_status(key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// The receipt under `key` its request anchored at `anchor`, read at the shard owning that place (SHARD-v1 §7).
    pub async fn tx_status_at(
        &self, key: &[u8], anchor: rtdb_value::id::Place, cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.tx_status_at(key, anchor).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// The receipt under `key` its request anchored at the place a client's `anchor` names (SHARD-v1 §7, native
    /// `TxStatus`): the place is keyed by the database's lineage, then read as [`Self::tx_status_at`].
    pub async fn tx_status_anchored(
        &self, key: &[u8], anchor: &rtdb_tx::transaction_api::request::Anchor, cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.tx_status_anchored(key, anchor).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub fn features(&self) -> &'static [&'static str] { self.0.handle.write_features() }
}

#[async_trait]
impl Writer for WritePort<'_> {
    async fn transact(&self, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.transact(request, cancellation).await
    }

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.tx_status(key, cancellation).await
    }

    async fn tx_status_at(&self, key: &[u8], anchor: rtdb_value::id::Place, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.tx_status_at(key, anchor, cancellation).await
    }
}

impl FeedPort<'_> {
    pub async fn watch_applied(&self) -> AppliedProgress {
        self.0.watch_applied().await
    }
}

/// The adapter's typed reads of this attachment's database: its queries at the head or at an applied position, the
/// row changes after a feed cursor, a table's definition, and the wait for a later applied position.
impl Attachment {
    /// The adapter's typed queries at the writer's head or at an applied position, with the plaintext view that
    /// fences their delivery. A head read is linearizable: it is captured only after the writer confirms its applied
    /// head holds every commit acknowledged before the call, and a followed attachment refuses it
    /// ([`DatabaseHandle::confirm_head_read`]).
    pub async fn adapter_read(
        &self, queries: Vec<rtdb_tx::typed::query::Query>, at: Option<u64>, evidence: crate::feeds::AdapterReadEvidence, scope: &ReaderScope, cancellation: &CancellationToken,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        let at = at.map_or(TypedCut::Head, TypedCut::Exact);
        self.typed_read(queries, at, evidence, scope, cancellation).await
    }

    /// Every query answered at the database's admitted cut, at or above `min_cut`: a followed database's applied head
    /// once its replica applied the cut, waiting for it until the cut's deadline, or the writer's head. Refused
    /// `rtdb/basis-ahead` when the head is still below the cut; never answered below it.
    pub async fn adapter_read_at_least(
        &self, queries: Vec<rtdb_tx::typed::query::Query>, min_cut: MinCut, evidence: crate::feeds::AdapterReadEvidence,
        scope: &ReaderScope, cancellation: &CancellationToken,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        self.typed_read(queries, TypedCut::AtLeast(min_cut), evidence, scope, cancellation).await
    }

    /// Every query of a bounded read a followed replica serves (`read`), answered at the replica's admitted cut at or
    /// above its min cut, or at its exact position, once the replica has applied that cut, waiting for it until
    /// `until`. Refused `rtdb/basis-ahead` while the replica is still below it; never answered at the replica's own head.
    pub async fn adapter_read_replica(
        &self, queries: Vec<rtdb_tx::typed::query::Query>, read: ReplicaRead, until: rtdb_effects::Tick,
        evidence: crate::feeds::AdapterReadEvidence, scope: &ReaderScope, cancellation: &CancellationToken,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        let min_cut = MinCut { position: read.applied_through(), until };
        let at = match read.cut() {
            ReplicaCut::AtLeast(_) => TypedCut::AtLeast(min_cut),
            ReplicaCut::Exact(_) => TypedCut::ExactApplied(min_cut),
        };
        self.typed_read(queries, at, evidence, scope, cancellation).await
    }

    async fn typed_read(
        &self, queries: Vec<rtdb_tx::typed::query::Query>, at: TypedCut, evidence: crate::feeds::AdapterReadEvidence,
        scope: &ReaderScope, cancellation: &CancellationToken,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        use crate::feeds::{AdapterReadEvidence::{self, Digest, Exact}, read_typed_at};
        self.serve(async {
            let (rows, view) = cancellation.run_until_cancelled(async {
                let admission = match at {
                    TypedCut::Head => None,
                    TypedCut::Exact(position) => Some(self.handle.admit_replica_read(Some(position)).await?),
                    TypedCut::AtLeast(min_cut) | TypedCut::ExactApplied(min_cut) =>
                        Some(self.handle.admit_replica_read(Some(min_cut.position)).await?),
                };
                let admission = admission.as_ref();
                match at {
                    TypedCut::Head => self.handle.confirm_head_read().await?,
                    TypedCut::AtLeast(min_cut) | TypedCut::ExactApplied(min_cut) => {
                        self.handle.admitted_head(min_cut.position, min_cut.until).await?;
                    }
                    TypedCut::Exact(_) => {}
                }
                self.handle.protected_answer(Arc::clone(&self.memory), admission, |head, read_ctx| async move {
                    let storage = self.storage.with_read_context(&read_ctx);
                    let exact = match at {
                        TypedCut::Head => None,
                        TypedCut::Exact(position) | TypedCut::ExactApplied(MinCut { position, .. }) => Some(position),
                        TypedCut::AtLeast(min_cut) => {
                            min_cut.admits(&head)?;
                            None
                        }
                    };
                    let cut = rtdb_cell::database_handle::ordered_reads::adapter_read_cut(&head, &storage, exact).await?;
                    let register = match exact {
                        Some(position) => head.census_register_at(position).clone(),
                        None => head.census_register().clone(),
                    };
                    let position = cut.basis.position();
                    if let Some(admitted) = admission {
                        admitted.require_cut(position)?;
                    }
                    let (frame_digest, exact_seal) = if position == 0 {
                        (None, None)
                    } else {
                        match evidence {
                            AdapterReadEvidence::None => (None, None),
                            Digest => (Some(self.handle.adapter_frame_digest(position).await?), None),
                            Exact => self.handle.adapter_cut_evidence(position).await?
                                .map_or((None, None), |cut| (Some(cut.digest()), Some(cut.witness))),
                        }
                    };
                    let rows = read_typed_at(&head, &storage, &queries, cut, register, scope).await?;
                    Ok::<_, Anomaly>(crate::feeds::AdapterRows { frame_digest, exact_seal, ..rows })
                }).await
            }).await.ok_or_else(interrupted)??;
            Ok((rows, view as Arc<dyn crate::feeds::AdapterReadDelivery>))
        }).await
    }

    /// The typed row changes of the selected tables after a feed cursor, or the marker of the restore the cursor sits
    /// in.
    pub async fn adapter_changes(
        &self, request: crate::feeds::AdapterChangesRequest, _cancellation: &CancellationToken,
    ) -> Result<crate::feeds::AdapterChanges> {
        self.serve(async {
            let head = self.current_head().await?;
            let head = self.handle.admit_replica_read(None).await?.mask(&head);
            crate::feeds::read_adapter_changes(&head, &self.storage, &request).await
        }).await
    }

    pub async fn adapter_witness_head(&self) -> Result<CapturedHead> {
        self.serve(async {
            let head = self.current_head().await?;
            Ok(self.handle.admit_replica_read(None).await?.mask(&head))
        }).await
    }

    pub async fn adapter_changes_progress(&self, head: &CapturedHead, after: u64) -> Result<crate::feeds::AdapterChanges> {
        self.serve(crate::feeds::adapter_changes::progress(head, &self.storage, after)).await
    }

    pub async fn adapter_live_witness(
        &self, head: &CapturedHead, witness: &rtdb_tx::typed::witness::WitnessEvidence,
        scope: &rtdb_value::labels::ReaderScope, now: Timestamp,
    ) -> Result<rtdb_tx::transact::LiveWitness> {
        self.serve(head.live_witness(&self.storage, witness, scope, now)).await
    }

    /// The definition of a typed table at the head; an undefined table is refused `UNKNOWN_TABLE`.
    pub async fn adapter_definition(
        &self, table: &rtdb_tx::typed::model::TableName, _cancellation: &CancellationToken,
    ) -> Result<rtdb_tx::typed::model::Defined> {
        self.serve(async {
            let head = self.current_head().await?;
            crate::feeds::read_definition(&head, &self.storage, table).await
        }).await
    }

    /// Waits until this database applies a position above `observed`, including one applied before the call.
    pub async fn adapter_wait_applied(&self, observed: u64, cancellation: &CancellationToken) -> Result<()> {
        cancellation.run_until_cancelled(async {
            let mut applied = self.handle.watch_applied().await;
            loop {
                applied.mark_seen();
                if self.current_head().await?.cut().basis.position() > observed { return Ok(()); }
                applied.changed(self.runtime_now() + Duration::from_secs(30)).await?;
            }
        }).await.unwrap_or_else(|| Err(Anomaly::from_code(crate::errors::OPERATION_CANCELLED, "Operation was cancelled")))
    }

    /// Waits until this database's writer raises the restorable floor above `observed`, including a raise before the
    /// call, and answers the raised floor position. A followed database's floor is raised by its writer elsewhere, so a
    /// wait here never ends; a writer that stops is refused as the writer is.
    pub async fn adapter_wait_floor_raised(&self, observed: u64, cancellation: &CancellationToken) -> Result<u64> {
        cancellation.run_until_cancelled(async {
            let Some(mut floor) = self.handle.watch_restorable_floor() else { return std::future::pending().await };
            loop {
                let raised = *floor.borrow_and_update();
                if raised > observed { return Ok(raised); }
                floor.changed().await.map_err(|_| rtdb_log::no_writer())?;
            }
        }).await.unwrap_or_else(|| Err(Anomaly::from_code(crate::errors::OPERATION_CANCELLED, "Operation was cancelled")))
    }
}

/// The byte-table adapter's exchange with this attachment's database: the writer an exchange binds, and submits and
/// handoffs under the writer epoch it bound.
impl Attachment {
    /// The database's immutable birth feed key, when this attachment knows it: a capability whose coverage is feed-key
    /// ranges admits the database only when the ranges contain it.
    pub fn feed_key(&self) -> Option<&[u8]> { self.capability_scope.as_ref().map(|(_, key)| key.as_slice()) }

    /// The writer an adapter exchange binds: the log and writer epoch this database appends under.
    pub async fn adapter_writer(&self, _cancellation: &CancellationToken) -> Result<rtdb_tx::adapter_request::AdapterWriter> {
        self.serve(async { self.handle.adapter_writer().await }).await
    }

    /// The adapter's submit, under the writer epoch its exchange bound. An Exact request returns its own frame with its
    /// inclusion proof under the original seal of its batch.
    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter_request::Submit, seal: rtdb_tx::adapter_request::SubmitSeal,
        grant: Option<rtdb_tx::adapter_request::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
        cancellation: &CancellationToken,
    ) -> Result<(rtdb_tx::adapter_request::AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.adapter_submit(epoch, principal, submit, seal, grant, visibility))
                .await.ok_or_else(interrupted)?
        }).await
    }

    /// The adapter's handoff of the writer epoch from `from_epoch`.
    pub async fn adapter_handoff(&self, from_epoch: Option<u64>, _cancellation: &CancellationToken) -> Result<rtdb_tx::adapter_request::AdapterHandoff> {
        self.serve(async { self.handle.adapter_handoff(from_epoch).await }).await
    }

    /// The writer's seal of its committed tip, with its segment's genesis; `None` where this node does not write the
    /// database.
    pub async fn adapter_tip_seal(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(async { self.handle.adapter_tip_seal().await })
                .await.ok_or_else(interrupted)?
        }).await
    }

    /// The exact seal of the batch holding `position`, from the writer, keepers or retained evidence. A position
    /// without a committed frame is refused `CUT_UNSEALABLE`.
    pub async fn adapter_exact_seal(&self, position: u64, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.adapter_exact_seal(position)).await.ok_or_else(interrupted)?
        }).await
    }

    /// Checks the exact writer epoch, reporting scope changes and suspensions before serving the call.
    pub async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.handle.adapter_scope(writer_epoch, pool).await
    }
}

/// The adapter's lifecycle verbs on this attachment's database, served only through a catalog attachment's
/// [`AdapterLifecyclePort`] (`crate::node_runtime::Database::adapter_lifecycle`), never on a pool reader.
impl Attachment {
    pub(crate) async fn hold_feed(&self, name: String, after: u64, until: Timestamp, _cancellation: &CancellationToken) -> Result<rtdb_value::coord::TimedCut> {
        self.serve(async { self.handle.hold_feed(&name, after, until).await }).await
    }

    pub(crate) async fn release_pin(&self, name: String, _cancellation: &CancellationToken) -> Result<()> {
        self.serve(async { self.maintenance().release_pin(&name).await }).await
    }

    pub(crate) async fn raise_floor(&self, requested: u64, _cancellation: &CancellationToken) -> Result<rtdb_cell::FloorRaise> {
        self.serve(async { self.handle.raise_floor(requested).await }).await
    }

    pub(crate) async fn erase_status(&self, position: u64, _cancellation: &CancellationToken) -> Result<rtdb_cell::ErasureState> {
        self.serve(async {
            let head = self.current_head().await?;
            let current = head.cut();
            if position == 0 || position > current.basis.position() {
                return Err(Anomaly::from_code(crate::errors::UNKNOWN_ERASURE, "No erase is recorded at this position"));
            }
            let erased = rtdb_value::coord::Cut::new(current.basis.database_id(), position);
            let held = self.erase_held(&head, position).await?;
            self.handle.erase_status(erased, &head, held).await
        }).await
    }

}

impl Attachment {
    /// The `sys.held` copies the batch at `position` put, or none once that batch is no longer retained.
    async fn erase_held(&self, head: &CapturedHead, position: u64) -> Result<Option<u64>> {
        let request = crate::feeds::AdapterChangesRequest {
            table: rtdb_tx::typed::model::held_table().table.table_ref(),
            ranges: Vec::new(),
            after: position - 1,
            through: Some(position),
            scope: ReaderScope::Unrestricted,
        };
        Ok(match crate::feeds::read_adapter_changes(head, &self.storage, &request).await? {
            crate::feeds::AdapterChanges::Touches { touches, .. } => Some(
                touches.iter().filter(|touch| touch.at == position && matches!(touch.change, crate::feeds::AdapterChange::Put { .. })).count() as u64,
            ),
            crate::feeds::AdapterChanges::Restored { .. } | crate::feeds::AdapterChanges::Expired { .. } => None,
        })
    }
}

impl LifecyclePort<'_> {
    pub async fn orders_writes(&self) -> bool {
        self.0.serve(async { Ok(self.0.is_writer().await) }).await.unwrap_or(false)
    }
}

impl QueryPort<'_> {
    pub async fn query_scoped(&self, at: ReadSelector, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<AdmittedQuery> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                let deadline = self.0.runtime_now() + Duration::from_secs(30);
                let mut applied = self.0.handle.watch_applied().await;
                loop {
                    applied.mark_seen();
                    let head = self.0.current_head().await?;
                    let admission = self.0.handle.admit_replica_read(None).await?;
                    let head = admission.mask(&head);
                    match scope.query(&head, &self.0.storage, &self.0.memory, at, now).await {
                        Ok((mut query, raw)) => {
                            admission.require_cut(raw.position())?;
                            if track {
                                query.claim = Some(self.0.tokens.seal_scoped_claim(raw, &scope.labels).await?);
                            }
                            return Ok(query);
                        }
                        Err(error) if error.is(&Kind::Busy(BusyKind::BasisAhead)) && self.0.runtime_now() < deadline => {
                            drop(head);
                            applied.changed(deadline).await?;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl WritePort<'_> {
    pub async fn transact_scoped(&self, request: OrderedTransaction, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        cancellation.run_until_cancelled(self.0.serve(async {
            self.0.handle.transact_scoped(request, scope.labels, scope.receipt_namespace).await
        })).await.ok_or_else(interrupted)?
    }

    pub async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.tx_status_scoped(key, &scope.labels, scope.receipt_namespace).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl FeedPort<'_> {
    pub async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage> {
        self.0.serve(async {
            let request = &request;
            request.poll_attachment(self.0.watch_applied(), || self.0.runtime_now(), cancellation, interrupted, || async move {
                let head = self.0.current_head().await?;
                scope.changes(self.0.change_source(&head), request).await
            }).await
        }).await
    }
}

fn interrupted() -> Anomaly {
    Anomaly::from_code(crate::errors::REQUEST_CANCELLED, "The request was cancelled")
}

impl Attachment {
    /// Refuses unless this node's state covers every commit now.
    pub async fn confirm_linearizable(&self) -> Result<()> {
        self.handle.confirm_linearizable().await
    }

    async fn linearizable_head(&self) -> Result<CapturedHead> {
        self.handle.linearizable_head().await
    }
}

impl MultiFollower {
    /// The selector a follower reads at: `Linearizable` waits for the follower to apply the committed head and then
    /// reads the latest cut.
    async fn confirmed(&self, at: ReadSelector) -> Result<ReadSelector> {
        if !at.is_linearizable() {
            return Ok(at);
        }
        self.serving.confirm_linearizable().await?;
        Ok(ReadSelector { point: ReadPoint::Head, ..at })
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shared_writer_gate_remains_open_until_its_owner_closes_it() {
        let gate = Arc::new(WriterWorkGate::default());
        let shared = WriterGate::Shared(Arc::clone(&gate));
        assert!(shared.enter().unwrap().is_some());
        gate.close();
        assert!(matches!(
            shared.enter(),
            Err(error) if matches!(error.kind, rtdb_value::error::Kind::Route(rtdb_value::error::RouteRefusal::WriterClosing))
        ));
    }
}
