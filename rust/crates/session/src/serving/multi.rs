mod work_gate;

use std::future::Future;
use std::{collections::BTreeSet, net::IpAddr, sync::{Arc, Weak}, time::Duration};

use async_trait::async_trait;
use crate::connection::Writer;
use crate::feeds::{
    AdapterReader, ChangeGroup, ChangeOrder, ChangePage, ChangeSource, Changes, MultiFollowerProgress,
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
    rtdb_value::{error::{Anomaly, AnomalyCategory, AnomalyKind, Result}, id::{EntityId, TableRef}, timestamp::Timestamp, coord::Cut as Basis},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
    rtdb_cell::database_handle::read_selector::{ReadPoint, ReadSelector},

};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use work_gate::{GateEntry, WritePermit, WriterWorkGate, closing_anomaly};

use rtdb_cell::database_handle::read_progress::AppliedProgress;
use rtdb_cell::AdapterLifecycle;
use crate::{Adapter, AdmittedQuery, ServingScope, cut};
use rtdb_cell::database_handle::read_capture::{DatabaseRead, admit_cut};
use rtdb_fold_persisted::read::{AdmittedCut, AdmittedRead};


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

pub struct MultiFollower {
    serving: Arc<Attachment>,
    owner: Arc<()>,
}

impl MultiFollower {
    pub fn matches_attachment(&self, attachment: &Attachment) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.serving), attachment)
    }

    async fn follower_head(&self) -> Result<CapturedHead> {
        self.serving.handle.follower_head(&self.owner).await
    }

    async fn progress(&self, cut: Cut, observe: bool, cancellation: &CancellationToken)
        -> Result<Option<MultiFollowerProgress>> {
        self.serving.serve(async {
            if !observe { return Ok(None); }
            cancellation.run_until_cancelled(async {
                let (writer_head, writer_head_position) = self.serving.handle.follower_progress(&self.owner).await?;
                Ok(Some(MultiFollowerProgress::selected(cut, writer_head, writer_head_position)?))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// A follower read held for any statement, admitted where every shard is complete, and the follower's progress
    /// against the writer where `observe_progress`. Its statements each open the tables they scan.
    pub async fn query(
        &self, at: ReadSelector, _now: Timestamp, observe_progress: bool, cancellation: &CancellationToken,
    ) -> Result<(AdmittedRead, Option<MultiFollowerProgress>)> {
        let read = self.admit(at, None, cancellation).await?;
        let progress = self.progress(read.cut(), observe_progress, cancellation).await?;
        Ok((read, progress))
    }

    /// A follower read for the statements of `sql` against `database`, admitted where every shard they route to is
    /// complete (SHARD-v1 §4).
    pub async fn query_sql(
        &self, at: ReadSelector, database: &str, sql: &str, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<AdmittedRead> {
        self.admit(at, Some((database, sql)), cancellation).await
    }

    async fn admit(
        &self, at: ReadSelector, statements: Option<(&str, &str)>, cancellation: &CancellationToken,
    ) -> Result<AdmittedRead> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(self.admitted(at, statements)).await.ok_or_else(interrupted)?
        }).await
    }

    /// What `at` admits at the follower: a cut of home's head at one shard. Across shards (SHARD-v1 §4) home's
    /// multiplexed log holds every shard's stream, so the follower folds each shard's head from it beside home's, routes
    /// `statements` as the writer does, every shard for a read held for any statement, and admits where every touched
    /// shard is complete ([`sharded_read::complete_cuts`]).
    async fn admitted(&self, at: ReadSelector, statements: Option<(&str, &str)>) -> Result<AdmittedRead> {
        let at = self.confirmed(at).await?;
        if !matches!(at.point, ReadPoint::Head | ReadPoint::Exact(_)) {
            return Err(Anomaly::unsupported("rtdb/follower-source", "The follower selects Latest, AtLeast or Exactly"));
        }
        let head = self.follower_head().await?;
        let placement = head.shard_placement();
        if placement.shards().any(|shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty()) {
            let parts = self.serving.handle.follower_shard_heads(&self.owner).await?;
            let every: BTreeSet<ShardId> = parts.iter().map(|part| part.shard).collect();
            let touched = match statements {
                Some((database, sql)) => cut::statement_shards(&head, database, sql, &every, &self.serving.memory)?,
                None => every,
            };
            let parts = parts.into_iter().filter(|part| touched.contains(&part.shard)).collect();
            return sharded_read::complete_cuts(parts, &self.serving.storage, at).await?.admitted();
        }
        let selected = rtdb_cell::database_handle::read_capture::resolve(&head, &self.serving.storage, at).await?;
        Ok(AdmittedRead::Cut(admit_cut(&head, selected)?))
    }

    /// Whether the follower can read exactly at `basis`. Across shards (SHARD-v1 §4) a basis is a version of the
    /// shared order, which may be another shard's write above home's head, so it is delivered once every shard is
    /// complete through it (V5, [`sharded_read::complete_cuts`]) and refused `rtdb.shard/incomplete` until then.
    pub async fn check_delivery(&self, basis: Basis, _now: Timestamp, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.follower_head().await?;
                let placement = head.shard_placement();
                if placement.shards().any(|shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty()) {
                    let parts = self.serving.handle.follower_shard_heads(&self.owner).await?;
                    return sharded_read::complete_cuts(parts, &self.serving.storage, ReadSelector::exact(basis)).await.map(drop);
                }
                rtdb_cell::database_handle::read_capture::exact(&head, &self.serving.storage, basis).await.map(drop)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn check_retained_delivery(&self, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                self.follower_head().await.map(drop)
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl Attachment {
    async fn serve<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let _admitted = self.writer_gate.enter()?;
        operation.await
    }

    pub async fn assign_follower(self: &Arc<Self>) -> Result<MultiFollower> {
        let owner = Arc::new(());
        self.handle.assign_follower(&owner).await?;
        Ok(MultiFollower { serving: Arc::clone(self), owner })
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

    /// The admitted cut an unscoped read is served from: the mirrored head's where it admits `at` as the confirmed head
    /// would, the history floor of the mirror's own image included, otherwise the confirmed one's. A floor raised past
    /// the mirror only makes a cut refusable from then on: the mirror's files still hold every version at it.
    async fn admitted_reply(&self, at: ReadSelector) -> Result<AdmittedCut> {
        if let Some(mirrored) = self.handle.mirrored_head(at).await? {
            return rtdb_cell::database_handle::read_capture::admit(&mirrored, &self.storage, at).await;
        }
        let reply = if at.is_linearizable() {
            Arc::new(self.linearizable_head().await?)
        } else {
            self.handle.coalesced_head().await?
        };
        rtdb_cell::database_handle::read_capture::admit(&reply, &self.storage, at).await
    }

    /// The read `at` admits for its statements (Pass J §3.1 stage 1): a cut of one head, or across shards (SHARD-v1 §4)
    /// the version `v_r` of the shards `statements` route to, every shard for a read held for any statement.
    async fn admit_query(
        &self, at: ReadSelector, statements: Option<(&str, &str)>, cancellation: &CancellationToken,
    ) -> Result<AdmittedRead> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                if let Some(read) = self.admit_sharded(at, statements).await? {
                    return Ok(read);
                }
                Ok(AdmittedRead::Cut(self.admitted_reply(at).await?))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// A read of a database this node writes across shards (SHARD-v1 §4), `None` at one shard, whose reads take
    /// today's path. Routed against home's head, the shards it touches answer at one version `v_r`, each part at its
    /// own last batch at or below it, and their rows are unioned: one shard where `PLACE BY` predicates bound every
    /// scan to its places, every shard where none does or the statements are not yet known.
    async fn admit_sharded(&self, at: ReadSelector, statements: Option<(&str, &str)>) -> Result<Option<AdmittedRead>> {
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
        cuts.admitted().map(Some)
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
                let admitted = self.admitted_reply(at).await?;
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
            rtdb_value::error::Code::new(
                "rtdb.session/database-not-granted",
                rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied),
            ),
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

impl QueryPort<'_> {
    pub async fn current_head(&self, cancellation: &CancellationToken) -> Result<CapturedHead> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.current_head().await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// A read held for any statement (Pass J §3.1 stage 1), across shards every shard's cut at one version.
    pub async fn admit(&self, at: ReadSelector, _now: Timestamp, cancellation: &CancellationToken) -> Result<AdmittedRead> {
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
    ) -> Result<Option<rtdb_unit_store::delivery::ReleasePermit>> {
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
                let watch = async move { self.0.watch_applied().await.with_shards(reads.readers.values().cloned()) };
                return request.poll_attachment(watch, || self.0.runtime_now(), cancellation, interrupted,
                    || async move { self.merged_changes(reads, request, &self.0.storage).await }).await;
            }
            request.poll_attachment(self.0.watch_applied(), || self.0.runtime_now(), cancellation, interrupted, || async move {
                let head = self.0.current_head().await?;
                change_page(self.0.change_source(&head), request).await
            }).await
        }).await
    }

    async fn changes_with_storage(
        &self,
        request: Changes,
        storage: &DatabaseFiles,
        cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.0.serve(async {
            request.require_limit()?;
            let request = &request;
            if let Some(reads) = self.0.handle.shard_reads().await? {
                let reads = &reads;
                let watch = async move { self.0.watch_applied().await.with_shards(reads.readers.values().cloned()) };
                return request.poll_attachment(watch, || self.0.runtime_now(), cancellation, interrupted,
                    || async move { self.merged_changes(reads, request, storage).await }).await;
            }
            request.poll_attachment(self.0.watch_applied(), || self.0.runtime_now(), cancellation, interrupted, || async move {
                let head = self.0.current_head().await?;
                change_page(self.0.change_source_with(&head, storage), request).await
            }).await
        }).await
    }

    /// A page of the feed of a database this node writes across shards (SHARD-v1 §4): every shard's stream read at one
    /// version `v_r`, home's first, each contributing above the version it was born at, merged by version under
    /// version cursors, which resume across a split and a merge alike.
    async fn merged_changes(
        &self, reads: &sharded_read::ShardReads, request: &Changes, storage: &DatabaseFiles,
    ) -> Result<ChangePage> {
        let fresh = reads.fresh(&reads.every_shard(), None).await?;
        let heads: Vec<(u64, CapturedHead)> = fresh.heads.into_iter()
            .map(|part| (reads.born(part.shard).0, CapturedHead::from(part.head))).collect();
        let streams: Vec<StreamFeed<'_>> = heads.iter()
            .map(|(born, head)| StreamFeed { source: self.0.change_source_with(head, storage), born: *born, complete: fresh.version.0 })
            .collect();
        merged_change_page(&streams, request).await
    }

    pub async fn changes_with_delivery(
        &self, request: Changes, context: crate::StatementRead, cancellation: &CancellationToken,
    ) -> Result<(ChangePage, crate::StatementRead)> {
        let storage = self.0.storage.with_read_context_source(&context.0.read_context_source());
        let page = context.0.reading(self.changes_with_storage(request, &storage, cancellation)).await?;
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

#[async_trait]
impl AdapterReader for Attachment {
    async fn adapter_read(
        &self, queries: Vec<rtdb_tx::typed::query::Query>, at: Option<u64>, evidence: crate::feeds::AdapterReadEvidence, cancellation: &CancellationToken,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        use crate::feeds::{AdapterReadEvidence::{self, Digest, Exact}, read_typed_at};
        self.serve(async {
            let (rows, view) = cancellation.run_until_cancelled(
                self.handle.protected_answer(Arc::clone(&self.memory), |head, read_ctx| async move {
                    let storage = self.storage.with_read_context(&read_ctx);
                    let cut = rtdb_cell::database_handle::ordered_reads::adapter_read_cut(&head, &storage, at).await?;
                    let register = match at {
                        Some(position) => head.census_register_at(position).clone(),
                        None => head.census_register().clone(),
                    };
                    let position = cut.basis.position();
                    let (frame_digest, exact_seal) = if position == 0 {
                        (None, None)
                    } else {
                        match evidence {
                            AdapterReadEvidence::None => (None, None),
                            Digest => (Some(self.handle.adapter_frame_digest(position).await?), None),
                            Exact => self.handle.adapter_cut_evidence(position).await?
                                .map_or((None, None), |(digest, seal)| (Some(digest), Some(seal))),
                        }
                    };
                    let rows = read_typed_at(&head, &storage, &queries, cut, register).await?;
                    Ok::<_, Anomaly>(crate::feeds::AdapterRows { frame_digest, exact_seal, ..rows })
                }),
            ).await.ok_or_else(interrupted)??;
            Ok((rows, view as Arc<dyn crate::feeds::AdapterReadDelivery>))
        }).await
    }

    async fn adapter_changes(
        &self, request: crate::feeds::AdapterChangesRequest, _cancellation: &CancellationToken,
    ) -> Result<crate::feeds::AdapterChanges> {
        self.serve(async {
            let head = self.current_head().await?;
            crate::feeds::read_adapter_changes(&head, &self.storage, &request).await
        }).await
    }

    async fn adapter_definition(
        &self, table: &rtdb_tx::typed::model::TableName, _cancellation: &CancellationToken,
    ) -> Result<rtdb_tx::typed::model::Defined> {
        self.serve(async {
            let head = self.current_head().await?;
            crate::feeds::read_definition(&head, &self.storage, table).await
        }).await
    }

    async fn adapter_wait_applied(&self, observed: u64, cancellation: &CancellationToken) -> Result<()> {
        cancellation.run_until_cancelled(async {
            let mut applied = self.handle.watch_applied().await;
            loop {
                applied.mark_seen();
                if self.current_head().await?.cut().basis.position() > observed { return Ok(()); }
                applied.changed(self.runtime_now() + Duration::from_secs(30)).await?;
            }
        }).await.unwrap_or_else(|| Err(Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled")))
    }
}

impl crate::AdapterAttachment for Attachment {
    fn database_id(&self) -> [u8; 16] { self.database_id }
    fn adapter(&self) -> &dyn Adapter { self }
    fn feed_key(&self) -> Option<&[u8]> { self.capability_scope.as_ref().map(|(_, key)| key.as_slice()) }
}

#[async_trait]
impl Adapter for Attachment {
    async fn adapter_writer(&self, _cancellation: &CancellationToken) -> Result<rtdb_tx::adapter_request::AdapterWriter> {
        self.serve(async { self.handle.adapter_writer().await }).await
    }

    async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter_request::Submit, seal: rtdb_tx::adapter_request::SubmitSeal,
        grant: Option<rtdb_tx::adapter_request::SubmitGrant>, cancellation: &CancellationToken,
    ) -> Result<(rtdb_tx::adapter_request::AdapterReceipt, Option<rtdb_log::writer_seal::WriterSeal>)> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.adapter_submit(epoch, principal, submit, seal, grant))
                .await.ok_or_else(interrupted)?
        }).await
    }

    async fn adapter_handoff(&self, from_epoch: Option<u64>, _cancellation: &CancellationToken) -> Result<rtdb_tx::adapter_request::AdapterHandoff> {
        self.serve(async { self.handle.adapter_handoff(from_epoch).await }).await
    }

    async fn adapter_tip_seal(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(async { self.handle.adapter_tip_seal().await })
                .await.ok_or_else(interrupted)?
        }).await
    }

    async fn adapter_exact_seal(&self, position: u64, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.adapter_exact_seal(position)).await.ok_or_else(interrupted)?
        }).await
    }

    async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.handle.adapter_scope(writer_epoch, pool).await
    }
}

#[async_trait]
impl AdapterLifecycle for Attachment {
    async fn hold_feed(&self, name: String, after: u64, until: Timestamp, _cancellation: &CancellationToken) -> Result<rtdb_value::coord::TimedCut> {
        self.serve(async { self.handle.hold_feed(&name, after, until).await }).await
    }

    async fn release_pin(&self, name: String, _cancellation: &CancellationToken) -> Result<()> {
        self.serve(async { self.maintenance().release_pin(&name).await }).await
    }

    async fn erase_status(&self, position: u64, _cancellation: &CancellationToken) -> Result<rtdb_cell::ErasureState> {
        self.serve(async {
            let head = self.current_head().await?;
            let current = head.cut();
            if position == 0 || position > current.basis.position() {
                return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.adapter/unknown-erasure", "No erase is recorded at this position"));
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
            scope: None,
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
                    match scope.query(&head, &self.0.storage, &self.0.memory, at, now).await {
                        Ok((mut query, raw)) => {
                            if track {
                                query.claim = Some(self.0.tokens.seal_scoped_claim(raw, &scope.labels).await?);
                            }
                            return Ok(query);
                        }
                        Err(error) if error.is(AnomalyKind::BasisAhead) && self.0.runtime_now() < deadline => {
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
    Anomaly::new(
        AnomalyCategory::Interrupted,
        "rtdb/request-cancelled",
        "The request was cancelled",
    )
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
    use rtdb_fold_core::erasure::ERASED_SINCE_BASIS;
    use rtdb_store::ObjectStore as _;
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_writer::{JobDispatcher, JobPacing, WriterHandle};

    use rtdb_tx::transaction_api::TRANSACT_REQUIRES;
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
    use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
    use rtdb_tx::transaction_api::settlement::Outcome;
    use rtdb_value::{id::EntityId, time::Interval, ordered::StructFields, value::Value};
    use uuid::Uuid;

    use super::*;
    use rtdb_testkit::placed::TestCell;
    use crate::{feeds::{ChangeImages, ChangeKind}};

    fn write(key: u8, title: &str, before: Option<Timestamp>) -> Transact {
        Transact {
            request_digest: None,
            request_memory: None, anchor: Default::default(),
            key: vec![key; 16],
            require: vec![],
            window: Window {
                not_before: None,
                before,
                not_after: None,
            },
            guards: vec![],
            requires: vec![],
            ops: vec![Op::Put {
                table: TableRef::new("public", "notes"),
                rows: vec![Row {
                    id: EntityId::Integer(1),
                    valid: None,
                    cells: StructFields::from([(
                        "title".into(),
                        Cell::Value(Value::Utf8(title.into())),
                    )]),
                }],
                if_absent: false,
            }],
            otherwise: vec![],
        }
    }

    fn latest() -> ReadSelector { ReadSelector::latest() }

    /// The titles a statement over `read` reads, opening the table it scans.
    async fn titles(read: AdmittedRead, cell: &TestCell) -> Vec<Value> {
        let cut = read.cut();
        let snapshot = DatabaseSnapshot::admitted(read, Arc::clone(&cell.buffers), rtdb_query::open_source).unwrap();
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), snapshot)])).unwrap();
        let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory).unwrap();
        let context = QueryContext::new(catalog, Arc::clone(&cell.memory), cut.system_time, "UTC", QueryOptions::default(), &CancellationToken::new())
            .unwrap();
        let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory).unwrap().execute(context, Vec::new()).await.unwrap();
        let mut values = Vec::new();
        while let Some(result) = rows.next_batch().await.unwrap() {
            let batch = result.as_record_batch();
            for index in 0..batch.num_rows() {
                values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index).unwrap());
            }
        }
        values
    }

    #[tokio::test]
    async fn an_owned_writer_gate_drains_after_read_delivery() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory))
            .with_writer_gate();
        let cancellation = CancellationToken::new();
        let permit = writer.query().release_read(None, &cancellation).await.unwrap().unwrap();

        let drain = writer.drain_writer();
        tokio::pin!(drain);
        assert!(futures::poll!(drain.as_mut()).is_pending());
        assert!(matches!(writer.query().release_read(None, &cancellation).await,
            Err(error) if matches!(error.typed_kind(), rtdb_value::error::Kind::Route(rtdb_value::error::RouteRefusal::WriterClosing))));

        drop(permit);
        drain.await.unwrap();
    }

    #[tokio::test]
    async fn a_shared_writer_gate_remains_open_until_its_owner_closes_it() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        assert!(writer.query().release_read(None, &cancellation).await.unwrap().is_none());

        let gate = Arc::new(WriterWorkGate::default());
        let writer = Attachment { writer_gate: WriterGate::Shared(Arc::clone(&gate)), ..writer };
        assert!(writer.drain_writer().await.is_err());
        assert!(writer.query().release_read(None, &cancellation).await.unwrap().is_some());

        gate.close();
        assert!(matches!(writer.query().release_read(None, &cancellation).await,
            Err(error) if matches!(error.typed_kind(), rtdb_value::error::Kind::Route(rtdb_value::error::RouteRefusal::WriterClosing))));
    }

    #[tokio::test]
    async fn a_scratch_database_stays_idle_through_its_derived_pass_and_refuses_writes() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let cancellation = CancellationToken::new();
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        let scratch = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));

        scratch.handle().build_derived(&[], &cancellation).await.unwrap();
        assert_eq!(scratch.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap_err().code, "rtdb/no-writer");
        scratch.handle().build_derived(&[], &cancellation).await.unwrap();
    }

    struct NoWorkers;

    #[async_trait]
    impl rtdb_writer::WorkerDirectory for NoWorkers {
        async fn workers(&self, _: &rtdb_writer::DomainId) -> Result<Vec<(rtdb_value::names::NodeId, std::net::SocketAddr)>> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn a_scratch_database_refuses_to_run_jobs() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let scratch = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap().with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
        let dispatcher = Arc::new(JobDispatcher::new(cell.storage().clone(), Arc::new(NoWorkers), Arc::new(tls)));
        let pacing = JobPacing { every: Duration::from_secs(30), backstop: Duration::from_secs(600) };
        assert_eq!(scratch.handle().run_jobs(dispatcher, pacing, Default::default()).await.unwrap_err().code, "rtdb/no-writer");
    }

    #[tokio::test]
    async fn assigned_query_uses_the_local_cut_and_reports_a_separate_writer_head() {
        async fn titles(context: &Arc<QueryContext>, sql: &str) -> Vec<Value> {
            let prepared = rtdb_sql::prepare_in(sql, &context.catalog, &Default::default(), &context.memory).unwrap();
            let mut rows = PreparedQuery::from_prepared(prepared, &context.memory).unwrap()
                .execute(Arc::clone(context), Vec::new()).await.unwrap();
            let mut values = Vec::new();
            while let Some(result) = rows.next_batch().await.unwrap() {
                let batch = result.as_record_batch();
                for index in 0..batch.num_rows() {
                    values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index).unwrap());
                }
            }
            values
        }

        let id = Uuid::from_u128(1);
        let clock = Arc::new(AtomicI64::new(10));
        let node_clock = {
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::Relaxed)))
        };
        let cell = TestCell::new(node_clock);
        let (memory, buffers) = (Arc::clone(&cell.memory), Arc::clone(&cell.buffers));
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let mut initial = write(1, "one", None);
        let Op::Put { rows, .. } = &mut initial.ops[0] else { panic!() };
        rows.push(Row {
            id: EntityId::Integer(2),
            cells: StructFields::from([("title".into(), Cell::Value(Value::Utf8("other".into())))]),
            ..rows[0].clone()
        });
        let first = writer.transact(initial).await.unwrap();
        let head = CapturedHead::from(writer.applied_head().await.unwrap());
        let original = head.read(head.cut(), &[TableRef::new("public", "notes")]).await.unwrap();
        let follower = Arc::new(Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&memory)));
        let reader = follower.assign_follower().await.unwrap();
        let second = writer.transact(write(2, "two", Some(Timestamp(20)))).await.unwrap();
        let cancellation = CancellationToken::new();
        let select = |at, progress| reader.query(at, Timestamp(10), progress, &cancellation);

        for selector in [ReadSelector::at_least(second.basis), ReadSelector::exact(second.basis)] {
            assert_eq!(select(selector, false).await.err().unwrap().code, "rtdb/basis-ahead");
        }
        let (local, evidence) = select(ReadSelector::latest(), true).await.unwrap();
        assert_eq!(local.cut().basis, first.basis);
        let evidence = evidence.unwrap();
        assert_eq!(evidence.writer_head, second.basis);
        assert_eq!(evidence.writer_head_position, evidence.applied_position + 2);
        assert_eq!(select(ReadSelector::at_least(first.basis), false).await.unwrap().0.cut().basis, second.basis);
        assert_eq!(select(ReadSelector::exact(first.basis), false).await.unwrap().0.cut().basis, first.basis);
        let unretained = Basis::new(*id.as_bytes(), evidence.applied_position + 1);
        assert_eq!(select(ReadSelector::exact(unretained), false).await.err().unwrap().code, "rtdb/cursor-expired");
        assert_eq!(select(ReadSelector::exact(Basis::new([5; 16], 0)), false).await.err().unwrap().code, "rtdb/foreign-basis");

        clock.store(200, Ordering::Relaxed);
        assert_eq!(
            select(ReadSelector::latest(), true).await.err().unwrap().code,
            "rtdb/follower-progress-unavailable",
        );
        let (scope, _) = reader.query(ReadSelector::exact(first.basis), Timestamp(200), false, &cancellation).await.unwrap();
        assert_eq!(scope.cut().basis, first.basis);
        reader.check_retained_delivery(&cancellation).await.unwrap();
        let context = |snapshot: DatabaseSnapshot| {
            let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), snapshot)])).unwrap();
            let settings = rtdb_query::ReadSettings { system_time_cap: Some(first.system_time), ..rtdb_query::ReadSettings::at(first.system_time, "UTC") };
            QueryContext::hosted(catalog, rtdb_query::QueryHost::detached(), rtdb_query::Observation::unobserved(), settings, Arc::clone(&memory), QueryOptions::default(), &cancellation, &cancellation).unwrap()
        };
        let original = context(DatabaseSnapshot::new(vec![original.into_engine_read()], Arc::clone(&buffers), rtdb_query::open_source));
        let retained = context(DatabaseSnapshot::admitted(scope, Arc::clone(&buffers), rtdb_query::open_source).unwrap());
        retained.retain_wire_scope(rtdb_effects::system::monotonic().now().saturating_add(Duration::from_secs(2))).await.unwrap();
        for (sql, expected) in [
            ("SELECT title FROM notes WHERE _id = 1", vec![Value::Utf8("one".into())]),
            ("SELECT title FROM notes WHERE _id = 3", vec![]),
            ("SELECT title FROM notes ORDER BY _id LIMIT 1", vec![Value::Utf8("one".into())]),
            ("SELECT title FROM notes ORDER BY _id LIMIT 1 OFFSET 1", vec![Value::Utf8("other".into())]),
        ] {
            let page = retained.for_wire_scope_page(&cancellation);
            assert_eq!(titles(&original, sql).await, expected);
            assert_eq!(titles(&page, sql).await, expected);
        }

    }

    #[tokio::test]
    async fn multi_serving_uses_the_settled_cut_for_queries_and_change_pages() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let buffers = Arc::clone(&cell.buffers);
        cell.create(id).await;
        let driver = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let first = driver
            .write().transact(write(1, "one", None).into(), &cancel)
            .await
            .unwrap();
        let second = driver
            .write().transact(write(2, "two", Some(Timestamp(20))).into(), &cancel)
            .await
            .unwrap();
        assert_eq!(second.outcome, Outcome::Then);
        assert_eq!(second.basis.position(), first.basis.position() + 2);
        assert!(driver.write().tx_status(&[2; 16], &cancel).await.unwrap().replayed);

        let view = driver.query().admit(ReadSelector::linearizable(), Timestamp(11), &cancel).await.unwrap();
        assert_eq!(view.cut().basis, second.basis);
        let catalog = CatalogSnapshot::new(
            "xtdb",
            std::collections::BTreeMap::from([(
                "xtdb".into(),
                DatabaseSnapshot::admitted(view, buffers, rtdb_query::open_source).unwrap(),
            )]))
        .unwrap();
        let prepared = rtdb_sql::prepare_in(
            "SELECT title FROM notes",
            &catalog,
            &Default::default(),
            &driver.memory,
        )
        .unwrap();
        let context = QueryContext::new(
            catalog,
            Arc::clone(&driver.memory),
            Timestamp(11),
            "UTC",
            QueryOptions::default(),
            &cancel,
        )
        .unwrap();
        let mut cursor = PreparedQuery::from_prepared(prepared, &driver.memory)
            .unwrap()
            .execute(context, Vec::new())
            .await
            .unwrap();
        let result = cursor.next_batch().await.unwrap().unwrap();
        let batch = result.as_record_batch();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), 0)
                .unwrap(),
            Value::Utf8("two".into())
        );

        let changes = || Changes {
            tables: BTreeSet::new(),
            after: Some(first.basis),
            until: Some(second.basis),
            order: ChangeOrder::Ascending,
            images: ChangeImages::Both,
            limit: 1,
            wait: Duration::ZERO,
        };
        let page = driver.feed().changes(changes(), &cancel).await.unwrap();
        assert!(page.complete);
        assert_eq!(page.through, second.basis);
        assert_eq!(page.groups.len(), 1);
        let [closed, opened] = page.groups[0].rows.as_slice() else { panic!("expected a closure and an opening"); };
        assert!(matches!(closed.kind, ChangeKind::Closed));
        assert!(matches!(opened.kind, ChangeKind::Opened));
        assert_eq!(
            closed.before.as_ref().unwrap()["title"],
            Value::Utf8("one".into())
        );
        assert_eq!(
            opened.after.as_ref().unwrap()["title"],
            Value::Utf8("two".into())
        );

    }

    #[tokio::test]
    async fn a_waiting_change_page_answers_when_the_next_write_applies() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let driver = Arc::new(Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory)));
        let cancel = CancellationToken::new();
        let first = driver.write().transact(write(1, "one", None).into(), &cancel).await.unwrap();
        let wait = Duration::from_secs(30);
        let request = Changes {
            tables: BTreeSet::new(), after: Some(first.basis), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait,
        };
        let waiting = tokio::spawn({
            let (driver, cancel) = (Arc::clone(&driver), cancel.clone());
            async move { driver.feed().changes(request, &cancel).await }
        });
        tokio::task::yield_now().await;
        let second = driver.write().transact(write(2, "two", None).into(), &cancel).await.unwrap();
        let page = tokio::time::timeout(Duration::from_secs(10), waiting).await
            .expect("the page answers when the write applies, not when the wait runs out").unwrap().unwrap();
        assert_eq!(page.groups.len(), 1);
        assert_eq!(page.through, second.basis);
    }

    #[tokio::test]
    async fn multi_serving_scoped_requires_preserves_projected_coordinates() {
        use rtdb_tx::transact::{Declaration, Guard, Version};
        use rtdb_tx::transaction_api::REQUIREMENT_FAILED;
        use rtdb_fold_persisted::meta::Visibility;
        use rtdb_value::labels::LabelScope;

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let driver = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        assert!(driver.write().features().contains(&TRANSACT_REQUIRES));
        let cancel = CancellationToken::new();
        let mut declared = write(1, "declaration", None);
        declared.ops = vec![Op::Declare {
            table: TableRef::new("public", "notes"), change: Declaration::Visibility(Visibility { column: "label".into() }),
        }];
        assert_eq!(driver.write().transact(declared.into(), &cancel).await.unwrap().outcome, Outcome::Then);
        let labelled = |key, label, id| {
            let mut submission = write(key, "row", None);
            let Op::Put { rows, .. } = &mut submission.ops[0] else { unreachable!() };
            rows[0].id = EntityId::Integer(id);
            rows[0].valid = Some(Interval::ALL.into());
            rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![label])));
            submission
        };
        let scope = ServingScope {
            labels: LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) },
            receipt_namespace: [7; 32], hold: None,
        };
        let receipt = driver.write().transact_scoped(labelled(2, 1, 1).into(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);
        let raw = driver.write().transact(labelled(3, 2, 2).into(), &cancel).await.unwrap();
        let view = driver.query().query_scoped(ReadSelector::linearizable(), true, Timestamp(11), &scope, &cancel).await.unwrap();
        assert_eq!(view.cut().basis, receipt.basis);
        assert_ne!(view.cut().basis.database_id(), raw.basis.database_id());
        let claim = view.claim.unwrap();
        let changes = || Changes {
            tables: BTreeSet::new(), after: Some(receipt.basis), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait: Duration::ZERO,
        };
        let page = driver.feed().changes_scoped(changes(), &scope, &cancel).await.unwrap();
        assert_eq!(page.through, receipt.basis);
        assert!(page.groups.is_empty());
        let status = driver.write().tx_status_scoped(&[2; 16], &scope, &cancel).await.unwrap();
        assert_eq!(status.basis, receipt.basis);
        assert!(status.replayed);
        assert!(driver.write().tx_status(&[2; 16], &cancel).await.is_err());

        let version = |id, expect| Guard::Version {
            table: TableRef::new("public", "notes"),
            id: EntityId::Integer(id), valid_at: None, expect,
        };
        let mut transaction = labelled(4, 1, 3);
        transaction.require.push(TRANSACT_REQUIRES.into());
        transaction.requires = vec![
            Guard::Unchanged(claim),
            version(1, Version::Written(receipt.basis)),
            version(2, Version::Absent),
        ];
        transaction.guards = vec![version(3, Version::Present)];
        transaction.otherwise = labelled(5, 1, 4).ops;

        let refused = driver.write().transact_scoped(transaction.clone().into(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(refused.outcome, Outcome::Refused {
            error: Anomaly::new(AnomalyCategory::Conflict, REQUIREMENT_FAILED, "Requirement 2 failed"),
        });
        assert_eq!(refused.basis, receipt.basis);
        assert_eq!(refused.system_time, receipt.system_time);
        assert!(driver.feed().changes_scoped(changes(), &scope, &cancel).await.unwrap().groups.is_empty());
        let mut replayed = refused;
        replayed.replayed = true;
        let retry = driver.write().transact_scoped(transaction.clone().into(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(retry, replayed);
        assert_eq!(driver.write().tx_status_scoped(&transaction.key, &scope, &cancel).await.unwrap(), replayed);
        assert_eq!(driver.write().tx_status(&transaction.key, &cancel).await.unwrap_err().code, "rtdb/unknown-transaction");

        transaction.key = vec![5; 16];
        transaction.requires.truncate(2);
        let selected = driver.write().transact_scoped(transaction.into(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(selected.outcome, Outcome::Otherwise { failed: vec![0] });
        let page = driver.feed().changes_scoped(changes(), &scope, &cancel).await.unwrap();
        assert_eq!(page.through, selected.basis);
        let [group] = page.groups.as_slice() else { panic!("expected one change group"); };
        let [row] = group.rows.as_slice() else { panic!("expected one changed row"); };
        assert_eq!(row.id, EntityId::Integer(4));
    }

    #[tokio::test]
    async fn a_writer_reports_its_epoch_and_unflushed_bytes_and_a_reader_reports_that_it_follows() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let AttachmentHealth::Writing { unflushed_bytes: before, .. } = writer.health().status() else { panic!("{:?}", writer.health().status()) };
        writer.write().transact(write(1, "one", None).into(), &CancellationToken::new()).await.unwrap();
        let AttachmentHealth::Writing { writer_epoch, unflushed_bytes } = writer.health().status() else { panic!("{:?}", writer.health().status()) };
        assert_eq!(Some(writer_epoch), writer.local_writer_epoch().await);
        assert!(unflushed_bytes > before, "a write is unflushed until a cut covers it");
        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        assert_eq!(reader.health().status(), AttachmentHealth::Following);
        assert!(!reader.health().finish_block().await.unwrap(), "a follower has no flush to run");
    }

    #[tokio::test]
    async fn a_requested_block_flushes_a_writer_whose_policy_calls_for_a_cut() {
        let (_cell, clock, writer) = clocked_writer().await;
        writer.write().transact(write(1, "one", None).into(), &CancellationToken::new()).await.unwrap();
        let AttachmentHealth::Writing { unflushed_bytes: before, .. } = writer.health().status() else { panic!("{:?}", writer.health().status()) };
        clock.fetch_add(61_000_000, Ordering::Relaxed);
        assert!(writer.health().finish_block().await.unwrap(), "a write past the flush age is cut");
        let AttachmentHealth::Writing { unflushed_bytes, .. } = writer.health().status() else { panic!("{:?}", writer.health().status()) };
        assert!(unflushed_bytes < before, "the cut absorbs the write");
    }

    async fn clocked_writer() -> (TestCell, Arc<AtomicI64>, Attachment) {
        let clock = Arc::new(AtomicI64::new(10));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::Relaxed)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        (cell, clock, writer)
    }

    #[tokio::test]
    async fn a_historical_read_is_served_from_the_history_floor_on_and_refused_below_it() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let second = writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
        writer.maintenance().set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        let floor = writer.maintenance().history_floor().await.unwrap();
        assert!(first.system_time < floor && floor <= second.system_time, "the floor trails the root by the window");
        clock.store(30, Ordering::Relaxed);
        writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();
        clock.store(40, Ordering::Relaxed);

        let view = writer.query().admit(ReadSelector::exact(second.basis), now(), &cancellation).await.unwrap();
        assert_eq!(view.cut().basis, second.basis);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("two".into())]);
        for at in [ReadSelector::exact(first.basis), ReadSelector::as_of(first.system_time)] {
            let refused = writer.query().admit(at, now(), &cancellation).await.err().unwrap();
            assert_eq!(refused.code, "rtdb/history-window");
            assert_eq!(refused.category, AnomalyCategory::Incorrect);
            assert_eq!(refused.context["earliest-system-time"], floor.0);
        }
    }

    #[tokio::test]
    async fn a_read_six_days_back_is_served_under_the_default_seven_day_window() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        let six_days = i64::try_from(Duration::from_secs(6 * 24 * 60 * 60).as_micros()).unwrap();
        clock.store(first.system_time.0 + six_days, Ordering::Relaxed);
        writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        assert!(writer.maintenance().history_floor().await.unwrap() <= first.system_time);

        for at in [ReadSelector::exact(first.basis), ReadSelector::as_of(first.system_time)] {
            let view = writer.query().admit(at, now(), &cancellation).await.unwrap();
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    #[tokio::test]
    async fn a_later_page_below_a_raised_history_floor_is_refused_as_a_fresh_read_is() {
        let (_cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();

        let opened = writer.query().admit(ReadSelector::exact(first.basis), now(), &cancellation).await.unwrap();
        let page = rtdb_value::coord::PageToken { basis: opened.cut().basis, clock: first.system_time, offset: 1, request: [7; 32] };
        clock.store(20, Ordering::Relaxed);
        writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
        writer.maintenance().set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        assert!(writer.maintenance().history_floor().await.unwrap() > first.system_time);

        let refused = writer.query().admit(ReadSelector::exact(page.basis), now(), &cancellation).await.err().unwrap();
        assert_eq!(refused.code, "rtdb/history-window");
    }

    #[tokio::test]
    async fn a_historical_read_across_a_definition_change_is_served_at_its_cut() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let mut altered = write(2, "declaration", None);
        altered.ops = vec![Op::Declare {
            table: TableRef::new("public", "notes"), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)),
        }];
        assert_eq!(writer.write().transact(altered.into(), &cancellation).await.unwrap().outcome, Outcome::Then);
        clock.store(30, Ordering::Relaxed);
        writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();
        clock.store(40, Ordering::Relaxed);

        for at in [ReadSelector::exact(first.basis), ReadSelector::as_of(first.system_time)] {
            let view = writer.query().admit(at, now(), &cancellation).await.unwrap();
            assert_eq!(view.cut().basis, first.basis);
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    fn single(key: u8, op: Op) -> Transact {
        Transact { ops: vec![op], ..write(key, "", None) }
    }

    /// The read `reply` admits at `at`, whose statements each open the tables they scan.
    async fn admit_from(writer: &Attachment, reply: Arc<CapturedHead>, at: ReadSelector) -> Result<AdmittedRead> {
        Ok(AdmittedRead::Cut(rtdb_cell::database_handle::read_capture::admit(&reply, &writer.storage, at).await?))
    }

    /// The mirrored head a quiet writer serves `at` from, then the confirmed head.
    async fn both_heads(writer: &Attachment, at: ReadSelector) -> [Arc<CapturedHead>; 2] {
        let mirrored = writer.handle.mirrored_head(at).await.unwrap().expect("a quiet writer's mirror covers the basis");
        [Arc::new(mirrored), writer.handle.coalesced_head().await.unwrap()]
    }

    #[tokio::test]
    async fn a_quiet_writer_serves_exact_and_at_least_reads_from_its_mirrored_head_and_nothing_else() {
        let (_cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        let ahead = Basis::new(first.basis.database_id(), first.basis.position() + 1);
        for at in [ReadSelector::latest(), ReadSelector::linearizable(), ReadSelector::as_of(first.system_time), ReadSelector::exact(ahead), ReadSelector::at_least(ahead)] {
            assert!(writer.handle.mirrored_head(at).await.unwrap().is_none(), "{at:?}");
        }
        let [mirrored, confirmed] = both_heads(&writer, ReadSelector::at_least(first.basis)).await;
        assert_eq!(mirrored.cut(), confirmed.cut());
    }

    #[tokio::test]
    async fn both_heads_refuse_a_cut_below_the_history_floor_and_serve_one_above_it() {
        let (cell, clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let second = writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
        writer.maintenance().set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        clock.store(30, Ordering::Relaxed);
        writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();

        for reply in both_heads(&writer, ReadSelector::exact(first.basis)).await {
            let refused = admit_from(&writer, reply, ReadSelector::exact(first.basis)).await.err().unwrap();
            assert_eq!(refused.code, "rtdb/history-window");
        }
        for reply in both_heads(&writer, ReadSelector::exact(second.basis)).await {
            let view = admit_from(&writer, reply, ReadSelector::exact(second.basis)).await.unwrap();
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("two".into())]);
        }
    }

    #[tokio::test]
    async fn both_heads_serve_an_old_cut_under_the_definition_in_force_there() {
        let (cell, clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let altered = single(2, Op::Declare {
            table: TableRef::new("public", "notes"), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)),
        });
        assert_eq!(writer.write().transact(altered.into(), &cancellation).await.unwrap().outcome, Outcome::Then);
        clock.store(30, Ordering::Relaxed);
        writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();

        for reply in both_heads(&writer, ReadSelector::exact(first.basis)).await {
            let view = admit_from(&writer, reply, ReadSelector::exact(first.basis)).await.unwrap();
            assert_eq!(view.cut().basis, first.basis);
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    fn note(key: u8, id: i64, title: &str) -> Transact {
        let mut transact = write(key, title, None);
        if let Op::Put { rows, .. } = &mut transact.ops[0] { rows[0].id = EntityId::Integer(id); }
        transact
    }

    fn erase_note(key: u8, id: i64) -> Transact {
        single(key, Op::Erase { table: TableRef::new("public", "notes"), ids: vec![EntityId::Integer(id)], permit_digest: None })
    }

    fn no_workers(cell: &TestCell) -> JobDispatcher {
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap().with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
        JobDispatcher::new(cell.storage().clone(), Arc::new(NoWorkers), Arc::new(tls))
    }

    async fn notes_tainted(writer: &Attachment) -> bool {
        writer.handle.coalesced_head().await.unwrap();
        let reply = writer.maintenance().applied_head().await.unwrap();
        reply.catalog().tries(&TableRef::new("public", "notes")).await.unwrap().tainted().any(|tainted| tainted)
    }

    /// Runs, in this process, every compaction the writer's newest root offers, which includes the erasure rewrite.
    async fn rewrite_erasures(cell: &TestCell, id: Uuid, writer: &Attachment) {
        let dispatcher = no_workers(cell);
        let maintenance = writer.maintenance();
        maintenance.retained_root(None).await.unwrap();
        let root = maintenance.job_root().await.unwrap();
        for request in cell.storage().compaction_requests(id, root).await.unwrap() {
            if let Some(reply @ rtdb_maintenance::jobs::JobReply::Built(_)) = dispatcher.dispatch(request.clone()).await.unwrap() {
                maintenance.accept_job(request, reply).await.unwrap();
            }
        }
    }

    /// A writer that flushed rows 1 ("erased") and 2 ("kept") into a file and then erased row 1, which that file still
    /// holds: the basis of the first write and of the erase.
    async fn erased_in_a_flushed_file() -> (TestCell, Uuid, Attachment, Basis, Basis) {
        let (cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let written = writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap().basis;
        writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        let erased = writer.write().transact(erase_note(3, 1).into(), &cancellation).await.unwrap().basis;
        assert!(notes_tainted(&writer).await, "the flushed file still holds the erased row");
        (cell, Uuid::from_u128(1), writer, written, erased)
    }

    #[tokio::test]
    async fn a_head_read_masks_an_erased_row_its_unrewritten_file_still_holds() {
        let (cell, _, writer, _, _) = erased_in_a_flushed_file().await;
        let view = writer.query().admit(latest(), Timestamp(10), &CancellationToken::new()).await.unwrap();
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("kept".into())]);
    }

    #[tokio::test]
    async fn an_exact_read_at_or_after_an_erase_masks_the_row_its_unrewritten_file_still_holds() {
        let (cell, _, writer, _, erased) = erased_in_a_flushed_file().await;
        let later = writer.write().transact(note(4, 3, "later").into(), &CancellationToken::new()).await.unwrap().basis;
        for basis in [erased, later] {
            for reply in both_heads(&writer, ReadSelector::exact(basis)).await {
                let view = admit_from(&writer, reply, ReadSelector::exact(basis)).await.unwrap();
                let read = titles(view, &cell).await;
                assert!(!read.contains(&Value::Utf8("erased".into())), "{basis:?}: {read:?}");
                assert!(read.contains(&Value::Utf8("kept".into())), "{basis:?}: {read:?}");
            }
        }
    }

    #[tokio::test]
    async fn a_read_before_an_erase_reads_the_row_absent_before_its_rewrite() {
        let (cell, _, writer, written, _) = erased_in_a_flushed_file().await;
        for reply in both_heads(&writer, ReadSelector::exact(written)).await {
            let view = admit_from(&writer, reply, ReadSelector::exact(written)).await.unwrap();
            assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
        }
        assert!(notes_tainted(&writer).await, "the rewrite has not run");
    }

    #[tokio::test]
    async fn a_read_before_an_erase_its_masks_do_not_hold_is_refused_while_a_file_holds_the_row() {
        let (_cell, _, writer, written, _) = erased_in_a_flushed_file().await;
        let head = writer.handle.coalesced_head().await.unwrap();
        let notes = [TableRef::new("public", "notes")];
        let below = rtdb_cell::database_handle::read_capture::exact(&head, &writer.storage, written).await.unwrap();
        head.read(below, &notes).await.unwrap();
        let unread = CapturedHead::from(writer.maintenance().applied_head().await.unwrap().with_lineage_erasures(rtdb_fold_core::erasure::LineageErasures::none()));
        assert_eq!(unread.read(below, &notes).await.unwrap_err().code, rtdb_fold_core::erasure::ERASED_SINCE_BASIS);
        unread.read(unread.cut(), &notes).await.unwrap();
    }

    /// Keeper witnesses signing `[lower, lower + 1]`, with `lower` moved by the test.
    struct MovingWitnesses(Arc<AtomicI64>);

    #[async_trait]
    impl rtdb_log::WitnessSource for MovingWitnesses {
        async fn time_witness(&self, challenge: [u8; 32]) -> Result<rtdb_log::SignedTime> {
            let lower = Timestamp(self.0.load(Ordering::Relaxed));
            Ok(rtdb_log::SignedTime { challenge, lower, upper: Timestamp(lower.0 + 1) })
        }
    }

    #[tokio::test]
    async fn a_stream_crossing_an_erases_in_flight_deadline_is_refused_and_then_re_bases() {
        let cell = TestCell::over(
            Arc::new(rtdb_store::memory::MemoryStore::default()), Arc::new(|| Timestamp(10)),
        );
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
        let streaming = writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
        let basis = InflightBasis::of(&streaming);
        writer.query().check_erased_since(&basis, &cancellation).await.unwrap();

        let t_e = writer.write().transact(erase_note(2, 1).into(), &cancellation).await.unwrap().system_time;
        let deadline = rtdb_fold_core::erasure::EraseInflight::DEFAULT.deadline(t_e);
        cell.set_keeper_interval(deadline.0, deadline.0 + 1);
        writer.query().check_erased_since(&basis, &cancellation).await.expect("a read finishing within the deadline is served");
        cell.set_keeper_interval(deadline.0 + 1, deadline.0 + 2);
        let refused = writer.query().check_erased_since(&basis, &cancellation).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy));

        let rebased = writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
        writer.query().check_erased_since(&InflightBasis::of(&rebased), &cancellation).await
            .expect("a stream re-based past the erase holds it");
        assert_eq!(titles(rebased, &cell).await, Vec::<Value>::new());
    }

    #[tokio::test]
    async fn a_read_of_a_transactions_own_writes_is_held_to_the_in_flight_bound_of_the_snapshot_it_opened_at() {
        let cell = TestCell::over(
            Arc::new(rtdb_store::memory::MemoryStore::default()), Arc::new(|| Timestamp(10)),
        );
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
        let opened = writer.query().write_read(&cancellation).await.unwrap();
        let predecessor = opened.tx_basis().unwrap();
        let own = rtdb_value::position::TransactionKey { tx_id: rtdb_value::position::TxId(predecessor.tx_id.0 + 1), system_time: Timestamp(predecessor.system_time.0 + 1) };
        let buffer = rtdb_fold_persisted::live::TransactionBuffer::new(opened.engine_read().snapshot().clone(), own, Arc::clone(&cell.memory)).unwrap();
        let basis = InflightBasis::of(&rtdb_fold_persisted::read::with_own_writes(opened.engine_read(), &buffer).unwrap());

        let t_e = writer.write().transact(erase_note(2, 1).into(), &cancellation).await.unwrap().system_time;
        let deadline = rtdb_fold_core::erasure::EraseInflight::DEFAULT.deadline(t_e);
        cell.set_keeper_interval(deadline.0, deadline.0 + 1);
        writer.query().check_erased_since(&basis, &cancellation).await.expect("a transaction read delivered within the deadline is served");
        cell.set_keeper_interval(deadline.0 + 1, deadline.0 + 2);
        let refused = writer.query().check_erased_since(&basis, &cancellation).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy));
    }

    #[tokio::test]
    async fn an_erase_is_held_to_the_in_flight_bound_it_recorded_after_the_cell_raises_it() {
        use rtdb_fold_core::erasure::{ERASE_REWRITE_BOUND, EraseInflight};
        let cell = TestCell::over(
            Arc::new(rtdb_store::memory::MemoryStore::default()), Arc::new(|| Timestamp(10)),
        );
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
        let streaming = writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
        let basis = InflightBasis::of(&streaming);
        let t_e = writer.write().transact(erase_note(2, 1).into(), &cancellation).await.unwrap().system_time;

        let raised = cell.with_erase_inflight(EraseInflight::new(EraseInflight::MAX, ERASE_REWRITE_BOUND).unwrap());
        let failed_over = Attachment::new(DatabaseHandle::open(raised.writer(id, 2).await), Arc::clone(&cell.memory));
        let recorded = EraseInflight::DEFAULT.deadline(t_e);
        cell.set_keeper_interval(recorded.0, recorded.0 + 1);
        failed_over.query().check_erased_since(&basis, &cancellation).await.expect("work within the recorded bound is served");
        cell.set_keeper_interval(recorded.0 + 1, recorded.0 + 2);
        let refused = failed_over.query().check_erased_since(&basis, &cancellation).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy),
            "a later raise of the cell's bound does not extend an erase recorded before it");
    }

    /// Every title a change page over all of `driver`'s history shows, in its before and after images.
    async fn imaged_titles(driver: &Attachment) -> Result<Vec<Value>> {
        let request = Changes {
            tables: BTreeSet::new(), after: None, until: None, order: ChangeOrder::Ascending,
            images: ChangeImages::Both, limit: 64, wait: Duration::ZERO,
        };
        let page = driver.feed().changes(request, &CancellationToken::new()).await?;
        Ok(page.groups.iter().flat_map(|group| &group.rows)
            .flat_map(|row| row.before.iter().chain(&row.after))
            .filter_map(|image| image.get("title").cloned())
            .collect())
    }

    #[tokio::test]
    async fn a_change_page_shows_no_image_of_an_erased_row() {
        let (_cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        writer.write().transact(note(1, 1, "pii").into(), &cancellation).await.unwrap();
        writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        writer.write().transact(erase_note(3, 1).into(), &cancellation).await.unwrap();
        assert_eq!(imaged_titles(&writer).await.unwrap(), vec![Value::Utf8("kept".into())]);
    }

    #[tokio::test]
    async fn a_change_page_from_before_an_erase_shows_no_image_of_the_row_before_its_rewrite() {
        let (_cell, _, writer, _, _) = erased_in_a_flushed_file().await;
        assert_eq!(imaged_titles(&writer).await.unwrap(), vec![Value::Utf8("kept".into())]);
        assert!(notes_tainted(&writer).await, "the rewrite has not run");
    }

    #[tokio::test]
    async fn a_fork_childs_read_from_before_its_parents_erase_reads_the_row_absent() {
        let (cell, clock, parent) = clocked_writer().await;
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let cancellation = CancellationToken::new();
        let shared = parent.write().transact(note(1, 1, "pii").into(), &cancellation).await.unwrap().basis;
        parent.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::coord::DatabaseId::from(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await), Arc::clone(&cell.memory));
        clock.store(20, Ordering::Relaxed);
        let own = child.write().transact(note(3, 3, "own").into(), &cancellation).await.unwrap().basis;

        clock.store(30, Ordering::Relaxed);
        parent.handle.transact(erase_note(4, 1).into()).await.unwrap();
        cell.past_lease();
        child.write().transact(note(5, 4, "later").into(), &cancellation).await.unwrap();
        child.handle.coalesced_head().await.unwrap();
        for reply in both_heads(&child, ReadSelector::exact(own)).await {
            let view = admit_from(&child, reply, ReadSelector::exact(own)).await.unwrap();
            let mut read = titles(view, &cell).await;
            read.sort_by_key(|title| format!("{title:?}"));
            assert_eq!(read, vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
        }
        let before_fork = Basis::new(own.database_id(), shared.position());
        for reply in both_heads(&child, ReadSelector::exact(before_fork)).await {
            let view = admit_from(&child, reply, ReadSelector::exact(before_fork)).await.unwrap();
            assert_eq!(titles(view, &cell).await, Vec::<Value>::new(), "the parent's row, as of the write that put it");
        }
        let imaged = imaged_titles(&child).await.unwrap();
        assert!(!imaged.contains(&Value::Utf8("pii".into())), "{imaged:?}");
    }

    #[tokio::test]
    async fn a_fork_childs_change_page_shows_no_image_of_a_row_its_parent_erased_after_the_fork() {
        let (cell, clock, parent) = clocked_writer().await;
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let cancellation = CancellationToken::new();
        parent.write().transact(note(1, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::coord::DatabaseId::from(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await), Arc::clone(&cell.memory));
        clock.store(20, Ordering::Relaxed);
        child.write().transact(note(2, 1, "pii").into(), &cancellation).await.unwrap();
        let pii = Value::Utf8("pii".into());
        assert!(imaged_titles(&child).await.unwrap().contains(&pii), "the child's own row before the erase");

        clock.store(30, Ordering::Relaxed);
        parent.handle.transact(erase_note(3, 1).into()).await.unwrap();
        cell.past_lease();
        let titles = imaged_titles(&child).await.unwrap();
        assert!(!titles.contains(&pii), "{titles:?}");
    }

    #[tokio::test]
    async fn a_fork_childs_mirror_reads_a_row_its_parent_erased_after_the_fork_as_absent() {
        let (cell, clock, parent) = clocked_writer().await;
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let cancellation = CancellationToken::new();
        parent.write().transact(note(1, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::coord::DatabaseId::from(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await), Arc::clone(&cell.memory));
        clock.store(20, Ordering::Relaxed);
        let written = child.write().transact(note(2, 1, "pii").into(), &cancellation).await.unwrap().basis;
        let mirrored = child.handle.mirrored_head(ReadSelector::exact(written)).await.unwrap().expect("a quiet writer's mirror covers the basis");
        let view = admit_from(&child, Arc::new(mirrored), ReadSelector::exact(written)).await.unwrap();
        assert!(titles(view, &cell).await.contains(&Value::Utf8("pii".into())));

        clock.store(30, Ordering::Relaxed);
        parent.handle.transact(erase_note(3, 1).into()).await.unwrap();
        cell.past_lease();
        assert!(child.handle.mirrored_head(ReadSelector::exact(written)).await.unwrap().is_none(), "the parent's erase counts as masking past the mirror");
        let view = child.query().admit(ReadSelector::exact(written), Timestamp(30), &cancellation).await.unwrap();
        assert!(!titles(view, &cell).await.contains(&Value::Utf8("pii".into())));
        let mirrored = child.handle.mirrored_head(ReadSelector::exact(written)).await.unwrap().expect("the confirmed read refreshed the mirror's ledgers");
        let view = admit_from(&child, Arc::new(mirrored), ReadSelector::exact(written)).await.unwrap();
        assert!(!titles(view, &cell).await.contains(&Value::Utf8("pii".into())));
    }

    /// A parent and its fork child, whose leases on the parent's masking mark start half a key lease after its leases on
    /// the keys of the rows it inherits: the child reads the rows, then re-reads the parent's mark afresh with a flush.
    async fn a_child_whose_key_leases_end_before_its_mark_lease()
        -> (TestCell, Attachment, Attachment) {
        use rtdb_unit_store::keyrings::L_KEY;
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        cell.create(parent_id).await;
        let parent = Attachment::new(DatabaseHandle::open(cell.writer(parent_id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        parent.write().transact(note(1, 1, "pii").into(), &cancellation).await.unwrap();
        parent.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::coord::DatabaseId::from(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await), Arc::clone(&cell.memory));
        child.write().transact(note(4, 3, "own").into(), &cancellation).await.unwrap();
        let view = child.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap().len(), 3, "the child leases the keys of every row it reads");
        cell.advance_lease(L_KEY / 2);
        child.maintenance().retained_root(None).await.unwrap();
        (cell, parent, child)
    }

    /// The titles `view` reads through a buffer pool of its own.
    async fn opened_titles(view: AdmittedRead, cell: &TestCell) -> Result<Vec<Value>> {
        let cut = view.cut();
        let snapshot = DatabaseSnapshot::admitted(view, cell.storage().unshared_buffers(1 << 20), rtdb_query::open_source)?;
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), snapshot)]))?;
        let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory)?;
        let context = QueryContext::new(catalog, Arc::clone(&cell.memory), cut.system_time, "UTC", QueryOptions::default(), &CancellationToken::new())?;
        let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory)?.execute(context, Vec::new()).await?;
        let mut values = Vec::new();
        while let Some(result) = rows.next_batch().await? {
            let batch = result.as_record_batch();
            for index in 0..batch.num_rows() {
                values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index)?);
            }
        }
        values.sort_by_key(|title| format!("{title:?}"));
        Ok(values)
    }

    #[tokio::test]
    async fn a_child_whose_key_lease_ends_before_its_mark_lease_reads_a_row_its_parent_erased_and_punctured_as_absent() {
        use rtdb_unit_store::keyrings::L_KEY;
        let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease().await;
        let cancellation = CancellationToken::new();
        parent.write().transact(erase_note(5, 1).into(), &cancellation).await.unwrap();
        let outcome = cell.collector().run_erasures(Uuid::from_u128(1)).await.unwrap().into_values().next().unwrap();
        assert!(outcome.punctured > 0, "the erase punctured the file the child inherits: {outcome:?}");
        cell.advance_lease(L_KEY / 2);
        let view = child.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap(), vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
    }

    /// Scans through a buffer pool of its own, so that no page an earlier read cached hides a deleted file.
    async fn scanned_titles(view: AdmittedRead, cell: &TestCell) -> Result<Vec<Value>> {
        let cut = view.cut();
        let snapshot = DatabaseSnapshot::admitted(view, cell.storage().unshared_buffers(1 << 20), rtdb_query::open_source)?;
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), snapshot)]))?;
        let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory)?;
        let context = QueryContext::new(catalog, Arc::clone(&cell.memory), cut.system_time, "UTC", QueryOptions::default(), &CancellationToken::new())?;
        let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory)?.execute(context, Vec::new()).await?;
        let mut values = Vec::new();
        while let Some(result) = rows.next_batch().await? {
            let batch = result.as_record_batch();
            for index in 0..batch.num_rows() {
                values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index)?);
            }
        }
        Ok(values)
    }

    #[tokio::test]
    async fn a_scan_whose_file_is_deleted_mid_read_restarts_on_the_newer_root_and_returns_the_exact_answer() {
        let raw: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_store::memory::MemoryStore::default());
        let cell = TestCell::over(Arc::clone(&raw), Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let cancellation = CancellationToken::new();
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
        writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        writer.write().transact(erase_note(3, 1).into(), &cancellation).await.unwrap();
        let objects = || async {
            raw.list(Some(&rtdb_blob::key::ObjectKey::new("~objects").unwrap())).await.unwrap().into_iter().map(|object| object.key)
                .collect::<BTreeSet<_>>()
        };
        let mut stale = Some(writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap());
        let superseded = objects().await;

        rewrite_erasures(&cell, id, &writer).await;
        for key in &superseded {
            raw.delete(key).await.unwrap();
        }
        let mut attempts = 0;
        let read = crate::restart::on_newest_root(|| {
            attempts += 1;
            let stale = stale.take();
            let (writer, cell, cancellation) = (&writer, &cell, &cancellation);
            async move {
                let view = match stale {
                    Some(view) => view,
                    None => writer.query().admit(latest(), Timestamp(10), cancellation).await?,
                };
                scanned_titles(view, cell).await
            }
        }).await.unwrap();

        assert_eq!(read, vec![Value::Utf8("kept".into())], "the restarted read answers exactly, from the rewritten file");
        assert_eq!(attempts, 2, "the read on the superseded root lost its file and restarted once");
    }

    #[tokio::test]
    async fn both_heads_give_a_scoped_read_the_same_label_filter() {
        use rtdb_tx::transact::Declaration;
        use rtdb_fold_persisted::meta::Visibility;
        use rtdb_value::labels::LabelScope;

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let declared = single(1, Op::Declare {
            table: TableRef::new("public", "notes"), change: Declaration::Visibility(Visibility { column: "label".into() }),
        });
        assert_eq!(writer.write().transact(declared.into(), &cancel).await.unwrap().outcome, Outcome::Then);
        let mut labelled = write(2, "row", None);
        let Op::Put { rows, .. } = &mut labelled.ops[0] else { unreachable!() };
        rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![1])));
        let raw = writer.write().transact(labelled.into(), &cancel).await.unwrap();
        let scope = ServingScope {
            labels: LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) },
            receipt_namespace: [7; 32], hold: None,
        };

        let mut columns = Vec::new();
        for reply in both_heads(&writer, ReadSelector::exact(raw.basis)).await {
            let (view, basis) = scope.query(&reply, &writer.storage, &writer.memory, ReadSelector::latest(), Timestamp(11)).await.unwrap();
            assert_eq!(basis, raw.basis);
            assert_eq!(view.reader_scope, rtdb_query_scan::ReaderScope::scoped(scope.labels.clone()));
            let unloaded = view.read.unloaded(Arc::clone(&cell.buffers)).unwrap();
            columns.push(unloaded.partitions().first().read().snapshot().label_column(&TableRef::new("public", "notes")).map(str::to_owned));
        }
        assert_eq!(columns[0], Some("label".to_owned()));
        assert_eq!(columns[0], columns[1]);
    }

    /// A writer that committed row 1 ("one") and was then superseded by a successor on another node, which writes on while
    /// the first writer's mirror stays where it was: the first writer, the successor and the basis of row 1.
    async fn superseded_writer() -> (TestCell, Attachment, WriterHandle, Basis) {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let written = writer.write().transact(note(1, 1, "one").into(), &CancellationToken::new()).await.unwrap().basis;
        let successor = cell.writer(id, 2).await;
        (cell, writer, successor, written)
    }

    #[tokio::test]
    async fn an_exact_read_at_an_old_cut_is_served_from_the_mirror_while_the_log_runs_ahead_with_row_writes() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        for key in 2..6 {
            successor.transact(note(key, i64::from(key), "later")).await.unwrap();
        }

        let mirrored = writer.handle.mirrored_head(ReadSelector::exact(written)).await.unwrap().expect("row writes leave the mirror serving");
        assert!(mirrored.cut().basis < successor.applied_head().await.unwrap().cut().basis, "the log ran ahead of the mirror");
        let view = admit_from(&writer, Arc::new(mirrored), ReadSelector::exact(written)).await.unwrap();
        assert_eq!(view.cut().basis, written);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }

    #[tokio::test]
    async fn an_old_exact_cut_is_served_from_the_mirror_past_flushes_and_a_history_window_narrowing_in_the_tail() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        successor.set_history_window(Duration::from_micros(1)).await.unwrap();
        for key in 2..6 {
            successor.transact(note(key, i64::from(key), "later")).await.unwrap();
            successor.flush().await.unwrap();
        }

        let at = ReadSelector::exact(written);
        let reply = writer.handle.mirrored_head(at).await.unwrap().expect("floor raises past the mirror leave it serving");
        assert!(reply.cut().basis < successor.applied_head().await.unwrap().cut().basis, "the log ran ahead of the mirror");
        let view = admit_from(&writer, Arc::new(reply), at).await.unwrap();
        assert_eq!(view.cut().basis, written);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }

    #[tokio::test]
    async fn an_exact_cut_the_mirror_still_covers_is_served_from_it_however_far_the_clock_has_run_past_the_window() {
        let (cell, clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        writer.maintenance().set_history_window(Duration::from_micros(100)).await.unwrap();
        clock.store(first.system_time.0 + 1_000_000, Ordering::Relaxed);
        writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();

        let at = ReadSelector::exact(first.basis);
        let reply = writer.handle.mirrored_head(at).await.unwrap().expect("a quiet writer's mirror serves");
        let view = admit_from(&writer, Arc::new(reply), at).await.unwrap();
        assert_eq!(view.cut().basis, first.basis);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }

    #[tokio::test]
    async fn an_exact_read_at_an_old_cut_takes_the_confirmed_path_past_an_erase_and_reads_the_row_erased() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        successor.transact(erase_note(2, 1)).await.unwrap();
        successor.transact(note(3, 3, "later")).await.unwrap();

        assert!(writer.handle.mirrored_head(ReadSelector::exact(written)).await.unwrap().is_none());
        let view = writer.query().admit(ReadSelector::exact(written), Timestamp(10), &CancellationToken::new()).await.unwrap();
        assert_eq!(view.cut().basis, written);
        assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
    }

    fn linearizable() -> ReadSelector { ReadSelector::linearizable() }

    /// Node 1 writes `id`, then node 2 takes it over and writes too: the deposed writer and its successor.
    async fn deposed_writer(cell: &TestCell, id: Uuid) -> (Attachment, Attachment, Basis) {
        let serving = |database| Attachment::new(DatabaseHandle::open(database), Arc::clone(&cell.memory));
        cell.create(id).await;
        let cancellation = CancellationToken::new();
        let db_writer = serving(cell.writer(id, 1).await);
        let first = db_writer.write().transact(note(1, 1, "one").into(), &cancellation).await.unwrap().basis;
        let view = db_writer.query().admit(linearizable(), Timestamp(1000), &cancellation).await.unwrap();
        assert_eq!(view.cut().basis, first, "a linearizable read is served while the writer holds");
        let successor = serving(cell.writer(id, 2).await);
        let second = successor.write().transact(note(2, 2, "two").into(), &cancellation).await.unwrap().basis;
        (db_writer, successor, second)
    }

    #[tokio::test]
    async fn a_resend_to_the_writer_with_the_same_fingerprint_returns_the_decided_outcome() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(9);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let fingerprinted = |title: &str, fingerprint: [u8; 32]| Transact { request_digest: Some(fingerprint), ..note(3, 1, title) };
        let decided = writer.write().transact(fingerprinted("first", [5; 32]).into(), &cancellation).await.unwrap();
        assert_eq!(decided.outcome, Outcome::Then);
        let answered = writer.write().transact(fingerprinted("resolved again", [5; 32]).into(), &cancellation).await.unwrap();
        assert_eq!((answered.basis, &answered.outcome, answered.replayed), (decided.basis, &Outcome::Then, true),
            "a resend resolved afresh under the same key and fingerprint is answered the decided outcome");
        let refused = writer.write().transact(fingerprinted("another", [6; 32]).into(), &cancellation).await.unwrap_err();
        assert_eq!(refused.code, "rtdb/idempotency-key", "another fingerprint under the key is refused");
    }

    #[tokio::test]
    async fn a_deposed_writer_refuses_a_linearizable_read_instead_of_serving_it_stale() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let cancellation = CancellationToken::new();
        let (db_writer, successor, second) = deposed_writer(&cell, Uuid::from_u128(7)).await;
        let refusal = db_writer.query().admit(linearizable(), Timestamp(1000), &cancellation).await.err().unwrap();
        assert_eq!(refusal.code, rtdb_value::error::NOT_HELD, "the deposed writer does not answer from its stale state");
        let view = successor.query().admit(linearizable(), Timestamp(1000), &cancellation).await.unwrap();
        assert_eq!(view.cut().basis, second, "the new writer serves its own commit");
    }

    #[tokio::test]
    async fn a_deposed_writer_cannot_commit_once_another_member_takes_over() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let cancellation = CancellationToken::new();
        let (db_writer, successor, second) = deposed_writer(&cell, Uuid::from_u128(7)).await;
        let refused = db_writer.write().transact(note(99, 99, "deposed").into(), &cancellation).await;
        assert!(refused.is_err(), "a deposed writer's write does not commit: {refused:?}");
        let view = successor.query().admit(linearizable(), Timestamp(1000), &cancellation).await.unwrap();
        assert_eq!(view.cut().basis, second, "the deposed writer's writes are visible nowhere");
    }

    #[tokio::test]
    async fn adapter_empty_read_keeps_a_bounded_delivery_view() {
        let cell = TestCell::new(Arc::new(|| Timestamp(100)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let driver = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let (read, view) = driver.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::Digest, &CancellationToken::new()).await.unwrap();
        assert_eq!(read.cut.basis.database_id(), *id.as_bytes());
        assert!(read.answers.is_empty(), "a read that names no query reads the cut alone");
        let grant = view.grant(&CancellationToken::new()).await.unwrap();
        assert!(grant.is_bounded());
        grant.transport().check().unwrap();
    }

    fn notes() -> rtdb_tx::typed::model::TableName {
        rtdb_tx::typed::model::TableName { schema: "public".into(), name: "notes".into() }
    }

    fn notes_definition() -> rtdb_tx::adapter_request::Op {
        use rtdb_tx::typed::model::{ColumnDef, ColumnType, TableDef};
        rtdb_tx::adapter_request::Op::Define(TableDef {
            table: notes(),
            columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: Vec::new(),
            valid_time: false,
            expires: false,
        })
    }

    /// A put of the note `id` at the place `public`, or its delete when `text` is `None`.
    fn note_write(id: &[u8], text: Option<&str>) -> rtdb_tx::adapter_request::Op {
        use rtdb_tx::adapter_request::{Op, PutRow, Term};
        match text {
            Some(text) => Op::Put {
                table: notes(),
                row: PutRow {
                    id: id.to_vec(),
                    place: b"public".to_vec(),
                    units: BTreeSet::new(),
                    valid_from: None,
                    valid_to: None,
                    expires: None,
                    columns: [("text".to_owned(), Term::Value(rtdb_tx::typed::model::Value::Utf8(text.into())))].into(),
                },
            },
            None => Op::Delete { table: notes(), place: b"public".to_vec(), id: id.to_vec() },
        }
    }

    fn typed_submit(writer: &WriterHandle, retry: u8, ops: Vec<rtdb_tx::adapter_request::Op>) -> rtdb_tx::adapter_request::Submit {
        rtdb_tx::adapter_request::Submit {
            database_id: rtdb_budget::kernel::log_database_id(writer.database_id()).0,
            retry_key: vec![retry; 16],
            guards: vec![],
            ops,
            alternative: None,
            within: None,
        }
    }

    async fn submit_typed(writer: &WriterHandle, epoch: u64, retry: u8, ops: Vec<rtdb_tx::adapter_request::Op>) -> rtdb_tx::transact::Receipt {
        let submit = typed_submit(writer, retry, ops);
        writer.adapter_submit(epoch, [4; 32], submit, rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly, None).await.unwrap().0
    }

    /// One query over `public.notes` at the place `public`.
    fn notes_query(shape: rtdb_tx::typed::query::Shape) -> rtdb_tx::typed::query::Query {
        use rtdb_tx::typed::filter::{Predicate, ValidSelect};
        rtdb_tx::typed::query::Query {
            predicate: Predicate {
                table: notes(),
                places: BTreeSet::from([b"public".to_vec()]),
                families: BTreeSet::new(),
                valid: ValidSelect::All,
                filter: None,
            },
            shape,
        }
    }

    fn notes_rows(limit: u32, descending: bool, after: Option<rtdb_tx::typed::filter::Keyset>) -> rtdb_tx::typed::query::Query {
        use rtdb_tx::typed::filter::{Column, OrderKey};
        notes_query(rtdb_tx::typed::query::Shape::Rows {
            project: rtdb_tx::typed::query::Projection::All,
            order: vec![OrderKey { column: Column::Id, descending }],
            limit,
            after,
        })
    }

    /// The rows of the read's one answer, with their origins.
    fn answered_rows(read: &crate::feeds::AdapterRows) -> (Vec<crate::feeds::AdapterRow>, Option<rtdb_tx::typed::filter::Keyset>) {
        match &read.answers[..] {
            [crate::feeds::TypedAnswer { answer: rtdb_tx::typed::query::Answer::Rows { rows, resume }, .. }] => (rows.clone(), resume.clone()),
            other => panic!("expected one rows answer: {other:?}"),
        }
    }

    fn note_text(row: &rtdb_tx::typed::model::Row) -> Option<&str> {
        match row.columns.get("text") {
            Some(rtdb_tx::typed::model::Value::Utf8(text)) => Some(text),
            _ => None,
        }
    }

    /// A typed-table writer that defines `public.notes`, then flushes after each of its writes but the last, so that
    /// each earlier write lands in a file of its own and the last stays live. The clock passes the cell's flush age
    /// before each flush, so every flush cuts, and nothing compacts: the cell runs no compaction job.
    async fn notes_table(writes: &[(&[u8], Option<&str>)]) -> (TestCell, Attachment) {
        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        submit_typed(&writer, epoch, 0, vec![notes_definition()]).await;
        for (index, (key, text)) in writes.iter().enumerate() {
            clock.fetch_add(10, Ordering::SeqCst);
            submit_typed(&writer, epoch, index as u8 + 1, vec![note_write(key, *text)]).await;
            if index + 1 < writes.len() {
                clock.fetch_add(61_000_000, Ordering::SeqCst);
                assert!(writer.flush().await.unwrap().is_some(), "a write past the flush age is flushed");
            }
        }
        let driver = Attachment::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
        (cell, driver)
    }

    #[tokio::test]
    async fn a_typed_read_answers_the_live_rows_across_flushed_files_and_reports_one_scan_of_the_table() {
        let mut writes = Vec::<(&[u8], Option<&str>)>::new();
        for (index, key) in [b"a" as &[u8], b"ab", b"b", b"ba", b"bb", b"c", b"ca", b"d"].into_iter().enumerate() {
            writes.push((key, Some(if index % 2 == 0 { "even" } else { "odd" })));
        }
        writes.push((b"ba", None));
        writes.push((b"c", Some("again")));
        writes.push((b"ab", None));
        writes.push((b"e", Some("live")));
        let (_cell, driver) = notes_table(&writes).await;
        let cancel = CancellationToken::new();
        let (whole, _) = driver.adapter_read(vec![notes_rows(0, false, None)], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        let (rows, resume) = answered_rows(&whole);
        assert_eq!(resume, None);
        let live = rows.iter().map(|(row, _)| (row.id.clone(), note_text(row).map(str::to_owned))).collect::<Vec<_>>();
        let expected: Vec<(Vec<u8>, Option<String>)> = [
            (&b"a"[..], "even"), (b"b", "even"), (b"bb", "odd"), (b"c", "again"), (b"ca", "even"), (b"d", "odd"), (b"e", "live"),
        ].into_iter().map(|(id, text)| (id.to_vec(), Some(text.to_owned()))).collect();
        assert_eq!(live, expected, "eight keys and a live one, two of them deleted and one put again");
        let work = whole.work[&notes().table_ref()];
        assert_eq!(work.scan.map(|scan| scan.files), Some(writes.len() as u64 - 1), "each flushed write is a file of its own");

        let (count, _) = driver.adapter_read(
            vec![notes_query(rtdb_tx::typed::query::Shape::Count)], None, crate::feeds::AdapterReadEvidence::None, &cancel,
        ).await.unwrap();
        assert!(matches!(count.answers[0].answer, rtdb_tx::typed::query::Answer::Count(7)));
    }

    #[tokio::test]
    async fn a_typed_rows_page_resumes_after_its_last_row_in_either_direction() {
        let keys: [&[u8]; 5] = [b"a", b"b", b"c", b"d", b"e"];
        let (_cell, driver) = notes_table(&keys.map(|key| (key, Some("v")))).await;
        let cancel = CancellationToken::new();
        for descending in [false, true] {
            let mut after = None;
            let mut seen = Vec::new();
            loop {
                let (read, _) = driver.adapter_read(vec![notes_rows(2, descending, after.clone())], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
                let (rows, resume) = answered_rows(&read);
                assert!(rows.len() <= 2);
                seen.extend(rows.iter().map(|(row, _)| row.id.clone()));
                match resume {
                    Some(resume) => {
                        assert_eq!(resume.0.last(), seen.last().map(|id| rtdb_tx::typed::model::Value::Id(id.clone())).as_ref(),
                            "a page resumes after its last row");
                        after = Some(resume);
                    }
                    None => break,
                }
            }
            let mut expected = keys.map(<[u8]>::to_vec).to_vec();
            if descending { expected.reverse(); }
            assert_eq!(seen, expected, "the pages partition the table in order, descending: {descending}");
        }
    }

    #[tokio::test]
    async fn an_exact_adapter_read_proves_a_cold_restore_marker() {
        use crate::feeds::AdapterReadEvidence::Exact;

        let cell = TestCell::new(Arc::new(|| Timestamp(100)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let kept = writer.transact(note(1, 1, "kept")).await.unwrap();
        writer.transact(note(2, 2, "undone")).await.unwrap();
        let parked = writer.park_cold().await.unwrap();
        let cold = writer.seal_parked(parked).await.unwrap();
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), id);
        let restorer = cell.storage().reader_database(id).await.unwrap();
        let (restored, _) = restorer.restore_cold(&log, kept.system_time, cold.version).await.unwrap();
        let marker = restored.value.recorded().0;
        assert!(marker > cold.value.recorded().0);

        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let (read, _) = reader.adapter_read(vec![], Some(marker), Exact, &cancel).await.unwrap();
        let seal = read.exact_seal.unwrap();
        assert!(read.frame_digest.is_some());
        assert_eq!(seal.genesis.base.0, marker);
        assert!(seal.seal.unwrap().verifies_batch(&seal.genesis.header()));
        assert_eq!(reader.adapter_exact_seal(marker, &cancel).await.unwrap(), Some(seal));
        let (read, _) = reader.adapter_read(vec![], Some(kept.basis.position()), Exact, &cancel).await.unwrap();
        assert!(read.exact_seal.is_some());
    }

    #[tokio::test]
    async fn adapter_readback_keeps_exact_rows_and_receipt_across_a_pinned_segment_drop() {
        use crate::feeds::AdapterReadEvidence::Exact;
        use rtdb_tx::adapter_request::Evidence;

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        writer.set_history_window(Duration::from_micros(1)).await.unwrap();
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let request = |retry, text: &str| typed_submit(&writer, retry, vec![note_write(b"k", Some(text))]);
        let defined = typed_submit(&writer, 9, vec![notes_definition()]);
        let initial = request(1, "one");
        let second = request(2, "two");
        let third = request(3, "three");
        let driver = Attachment::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let principal = [4; 32];
        driver.adapter_submit(epoch, principal, defined, rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly, None, &cancel).await.unwrap();
        let (first, original) = driver.adapter_submit(epoch, principal, initial.clone(), rtdb_tx::adapter_request::SubmitSeal::Exact, None, &cancel).await.unwrap();
        let Some(Evidence::Applied { batch_digest, .. }) = &first.adapter else { panic!("the batch applied") };
        let position = first.basis.position();
        let query = || vec![notes_rows(1, false, None)];
        let (live, _) = driver.adapter_read(query(), Some(position), Exact, &cancel).await.unwrap();
        assert_eq!(first.system_time, live.cut.system_time);
        let live_digest = live.frame_digest.expect("the committed frame has a digest");
        assert_ne!(live_digest, *batch_digest);
        assert_eq!(driver.adapter_exact_seal(position, &cancel).await.unwrap(), original);
        assert_eq!(live.exact_seal, original);
        driver.maintenance().flush().await.unwrap();
        driver.maintenance().pin_time("original", first.system_time, Timestamp(10_000)).await.unwrap();

        clock.store(1_000, Ordering::SeqCst);
        driver.adapter_submit(epoch, principal, second, rtdb_tx::adapter_request::SubmitSeal::Exact, None, &cancel).await.unwrap();
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), id);
        let segment = log.head().await.unwrap().value.segment().unwrap();
        let cold = driver.maintenance().park_cold().await.unwrap();
        assert!(log.segments.read(&segment, segment.genesis.base, 1).await.is_ok());
        log.maintenance.drop_segment(&segment, cold.value.checkpoint().unwrap()).await.unwrap();
        assert!(log.segments.read(&segment, segment.genesis.base, 1).await.is_err());

        let mut writer = cell.writer(id, 2).await;
        let next_epoch = writer.adapter_writer().await.unwrap().epoch;
        let reopened = Attachment::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
        let (replay, seal) = reopened.adapter_submit(next_epoch, principal, initial, rtdb_tx::adapter_request::SubmitSeal::Exact, None, &cancel).await.unwrap();
        // The receipt no longer carries a replay flag: a replay is the first receipt again.
        assert_eq!((replay.basis, replay.adapter), (first.basis, first.adapter.clone()));
        assert_eq!(seal, original);

        let (read, _) = reopened.adapter_read(query(), Some(position), Exact, &cancel).await.unwrap();
        assert_eq!(read.frame_digest, Some(live_digest));
        assert_eq!(read.exact_seal, original);
        assert_eq!(note_text(&answered_rows(&read).0[0].0), Some("one"));

        reopened.maintenance().release_pin("original").await.unwrap();
        clock.store(2_000, Ordering::SeqCst);
        reopened.adapter_submit(next_epoch, principal, third, rtdb_tx::adapter_request::SubmitSeal::Exact, None, &cancel).await.unwrap();
        reopened.maintenance().flush().await.unwrap();
        let refused = reopened.adapter_read(query(), Some(position), Exact, &cancel).await.err().unwrap();
        assert_eq!(refused.code, rtdb_value::error::CUT_RETIRED);
    }

    #[tokio::test]
    async fn adapter_changes_page_across_a_flush_and_mark_a_cursor_inside_a_restore() {
        use crate::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let table = notes().table_ref();
        let defined = submit_typed(&writer, epoch, 9, vec![notes_definition()]).await;
        clock.fetch_add(10, Ordering::SeqCst);
        let first = submit_typed(&writer, epoch, 1, vec![note_write(b"k", Some("one"))]).await;
        writer.flush().await.unwrap();
        clock.fetch_add(10, Ordering::SeqCst);
        let second = submit_typed(&writer, epoch, 2, vec![note_write(b"k", Some("two"))]).await;
        writer.flush().await.unwrap();

        let driver = Attachment::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let request = |after, scope| AdapterChangesRequest { table: table.clone(), ranges: vec![], after, through: None, scope };
        let AdapterChanges::Touches { touches, through, .. } = driver.adapter_changes(request(defined.basis.position(), None), &cancel).await.unwrap() else {
            panic!("no restore lies under the cursor")
        };
        assert_eq!(through, second.basis.position());
        let key = rtdb_format::place::row_key(b"public", b"k");
        let texts = touches.iter().map(|touch| match &touch.change {
            AdapterChange::Put { cells, .. } => (touch.at, touch.key.clone(), cells.get("text").cloned()),
            other => panic!("only puts: {other:?}"),
        }).collect::<Vec<_>>();
        assert_eq!(texts, vec![
            (first.basis.position(), key.clone(), Some(rtdb_value::value::Value::Utf8("one".into()))),
            (second.basis.position(), key.clone(), Some(rtdb_value::value::Value::Utf8("two".into()))),
        ], "the flushed write and the live one, each at its position and under its place and id");
        assert!(touches.iter().all(|touch| touch.visible && !touch.withheld && touch.latest_erasure.is_none()));

        let outside = rtdb_value::labels::LabelScope { read: BTreeSet::from([vec![1]]), ..Default::default() };
        let AdapterChanges::Touches { touches: scoped, .. } = driver.adapter_changes(request(defined.basis.position(), Some(outside)), &cancel).await.unwrap() else {
            panic!("no restore lies under the cursor")
        };
        assert_eq!(scoped.len(), touches.len());
        assert!(scoped.iter().all(|touch| !touch.visible), "a scope that cannot read the unlabelled table sees none of its touches");

        let (read, _) = driver.adapter_read(vec![notes_rows(0, false, None)], None, crate::feeds::AdapterReadEvidence::Digest, &cancel).await.unwrap();
        assert!(read.frame_digest.is_some(), "the cut's frame digest is delivered as its evidence");
        let origins = answered_rows(&read).0.iter().map(|(row, origin)| (row.id.clone(), *origin)).collect::<Vec<_>>();
        assert_eq!(origins, vec![(b"k".to_vec(), crate::feeds::AdapterOrigin { database: None, position: second.basis.position() })],
            "the visible version's own write position");

        driver.maintenance().restore_to(first.system_time, None).await.unwrap();
        let restored = driver.adapter_changes(request(second.basis.position(), None), &cancel).await.unwrap();
        let AdapterChanges::Restored { cap, at, .. } = restored else { panic!("a cursor in the undone interval reads its marker: {restored:?}") };
        assert!(cap <= second.basis.position() && second.basis.position() < at, "{cap} {at}");

        clock.store(10_000, Ordering::SeqCst);
        driver.maintenance().set_history_window(std::time::Duration::from_micros(5)).await.unwrap();
        driver.maintenance().retained_root(None).await.unwrap();
        let expired = driver.adapter_changes(request(first.basis.position(), None), &cancel).await.unwrap();
        let AdapterChanges::Expired { floor, floor_time, last_restore } = expired else { panic!("a cursor below the floor expires: {expired:?}") };
        assert!(floor > first.basis.position());
        assert!(floor_time.is_none_or(|time| time > first.system_time), "the floor's batch time is above the expired cursor's");
        match last_restore {
            Some(restore) => assert_eq!((restore.cap, restore.at), (cap, at), "the restore whose record lies at or below the floor"),
            None => assert!(at > floor, "only a restore above the floor is left for the feed to report"),
        }
    }

    #[tokio::test]
    async fn adapter_changes_refuse_below_the_pinned_floor() {
        use crate::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, read_adapter_changes_from_floor};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(2);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let table = notes().table_ref();
        submit_typed(&writer, epoch, 9, vec![notes_definition()]).await;
        clock.store(110, Ordering::SeqCst);
        let put = submit_typed(&writer, epoch, 1, vec![note_write(b"gone", Some("old"))]).await.basis.position();
        clock.store(120, Ordering::SeqCst);
        let deleted = submit_typed(&writer, epoch, 2, vec![note_write(b"gone", None)]).await.basis.position();
        clock.store(130, Ordering::SeqCst);
        let kept_put = submit_typed(&writer, epoch, 3, vec![note_write(b"kept", Some("live"))]).await.basis.position();

        let handle = DatabaseHandle::open(writer);
        let head = handle.current_head().await.unwrap();
        let files = handle.files();
        let request = |after, through| AdapterChangesRequest {
            table: table.clone(), ranges: Vec::new(), after, through, scope: None,
        };
        let AdapterChanges::Expired { floor, .. } =
            read_adapter_changes_from_floor(&head, &files, &request(0, None), deleted).await.unwrap()
        else {
            panic!("cursor zero below a positive pinned floor must expire");
        };
        assert_eq!(floor, deleted);
        let AdapterChanges::Expired { floor, .. } =
            read_adapter_changes_from_floor(&head, &files, &request(put, None), deleted).await.unwrap()
        else {
            panic!("cursor strictly below the pinned floor must expire");
        };
        assert_eq!(floor, deleted);

        let AdapterChanges::Touches { touches, .. } =
            read_adapter_changes_from_floor(&head, &files, &request(deleted, Some(kept_put)), deleted).await.unwrap()
        else {
            panic!("a cursor at the pinned floor pages");
        };
        assert_eq!(
            touches.iter().map(|touch| (touch.at, touch.key.clone(), matches!(touch.change, AdapterChange::Put { .. }))).collect::<Vec<_>>(),
            vec![(kept_put, rtdb_format::place::row_key(b"public", b"kept"), true)],
        );
    }

    #[tokio::test]
    async fn adapter_read_reports_genesis_census_register_identity() {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::ColdImage};
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let cell = TestCell::new(Arc::new(|| Timestamp(100)));
        let id = Uuid::from_u128(101);
        let register = CensusRegister::new(3, vec![
            CensusGroup { name: "data".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"d".to_vec()) },
            CensusGroup { name: "search".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"s".to_vec()) },
        ]).unwrap();
        let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, None, register.clone()).unwrap();
        cell.logs().bear(id, &birth).await.unwrap();

        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        for at in [None, Some(0)] {
            let (read, _) = reader.adapter_read(vec![], at, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
            assert_eq!(read.cut.basis.position(), 0);
            assert_eq!(read.register.version(), register.version());
            assert_eq!(read.register.digest(), register.digest());
        }
    }

    #[tokio::test]
    async fn adapter_read_tracks_census_register_identity_across_edits_and_historical_cuts() {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::ColdImage};
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(102);
        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"a".to_vec()) }]).unwrap();
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"b".to_vec()) }]).unwrap();
        let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"c".to_vec()) }]).unwrap();
        let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, None, r1.clone()).unwrap();
        cell.logs().bear(id, &birth).await.unwrap();

        let mut writer = cell.writer(id, 1).await;
        let cut1 = writer.transact(note(1, 1, "before-edit")).await.unwrap();
        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();

        // Reader before the first edit observes R1 at head.
        let (before, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!(before.cut.basis.position(), cut1.basis.position());
        assert_eq!((before.register.version(), before.register.digest()), (r1.version(), r1.digest()));

        // Edit to R2: the same reader now sees R2 at head, and R1 at the pre-edit cut.
        writer.edit_census_register(r2.clone()).await.unwrap();
        let (after_edit_head, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((after_edit_head.register.version(), after_edit_head.register.digest()), (r2.version(), r2.digest()));
        let (at_cut1_before_tx2, _) = reader.adapter_read(vec![], Some(cut1.basis.position()), crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((at_cut1_before_tx2.register.version(), at_cut1_before_tx2.register.digest()), (r1.version(), r1.digest()));

        // Commit tx2 under R2, then edit to R3 and commit tx3 under R3.
        clock.store(200, Ordering::SeqCst);
        let cut2 = writer.transact(note(2, 2, "under-r2")).await.unwrap();
        writer.edit_census_register(r3.clone()).await.unwrap();
        clock.store(300, Ordering::SeqCst);
        let cut3 = writer.transact(note(3, 3, "under-r3")).await.unwrap();

        for (at, expected) in [
            (Some(cut1.basis.position()), &r1),
            (Some(cut2.basis.position()), &r2),
            (Some(cut3.basis.position()), &r3),
            (None, &r3),
        ] {
            let (read, _) = reader.adapter_read(vec![], at, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
            assert_eq!((read.register.version(), read.register.digest()), (expected.version(), expected.digest()));
        }
    }

    #[tokio::test]
    async fn adapter_read_inherits_census_register_identity_for_native_and_filtered_forks() {
        use rtdb_fold_persisted::{
            meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom, placed_roots::{ColdImage, put_birth_root},
        };
        use rtdb_format::census::{CensusGroup, CensusRegister};
        use rtdb_history::lineage::ForkFilter;

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let parent_id = Uuid::from_u128(103);
        let native_before_edit = Uuid::from_u128(104);
        let native_at_head = Uuid::from_u128(105);
        let filtered_before_edit = Uuid::from_u128(106);
        let filtered_after_edit = Uuid::from_u128(107);

        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"a".to_vec()) }]).unwrap();
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"b".to_vec()) }]).unwrap();
        let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, None, r1.clone()).unwrap();
        cell.logs().bear(parent_id, &birth).await.unwrap();

        let mut parent = cell.writer(parent_id, 1).await;
        let cut1 = parent.transact(note(1, 1, "first")).await.unwrap();
        parent.edit_census_register(r2.clone()).await.unwrap();
        clock.store(200, Ordering::SeqCst);
        let cut2 = parent.transact(note(2, 2, "second")).await.unwrap();
        let parked = parent.park_cold().await.unwrap();
        parent.seal_parked(parked).await.unwrap();

        let parent_reader = cell.storage().reader_database(parent_id).await.unwrap();
        let cancel = CancellationToken::new();

        // Native fork at the pre-edit cut inherits R1.
        let origin = parent_reader.cold_fork_point(native_before_edit, ForkFrom::Position(cut1.basis.position())).await.unwrap();
        let cold = parent_reader.shared_birth(native_before_edit, &origin, DEFAULT_HISTORY_WINDOW, None).await.unwrap();
        put_birth_root(cell.storage().store().as_ref(), native_before_edit, &cold).await.unwrap();
        cell.logs().database_log(Arc::new(cell.logs().handle(1)), native_before_edit)
            .adopt_fork(cold.root, cold.basis).await.unwrap();
        let reader = Attachment::new(DatabaseHandle::open(cell.reader(native_before_edit).await), Arc::clone(&cell.memory));
        let (read, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((read.register.version(), read.register.digest()), (r1.version(), r1.digest()));

        // Native fork at head inherits R2 and keeps R1 at the inherited pre-edit cut.
        let origin = parent_reader.cold_fork_point(native_at_head, ForkFrom::Head).await.unwrap();
        let cold = parent_reader.shared_birth(native_at_head, &origin, DEFAULT_HISTORY_WINDOW, None).await.unwrap();
        put_birth_root(cell.storage().store().as_ref(), native_at_head, &cold).await.unwrap();
        cell.logs().database_log(Arc::new(cell.logs().handle(1)), native_at_head)
            .adopt_fork(cold.root, cold.basis).await.unwrap();
        let reader = Attachment::new(DatabaseHandle::open(cell.reader(native_at_head).await), Arc::clone(&cell.memory));
        let (head_read, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((head_read.register.version(), head_read.register.digest()), (r2.version(), r2.digest()));
        let (past_read, _) = reader.adapter_read(vec![], Some(cut1.basis.position()), crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((past_read.register.version(), past_read.register.digest()), (r1.version(), r1.digest()));

        // Filtered fork at the pre-edit cut inherits R1; filtered fork at the post-edit cut inherits R2.
        let filter = ForkFilter::family(rtdb_value::id::TableRef::new("public", "kv"), b"a").unwrap();
        for (child, cut, expected) in [
            (filtered_before_edit, cut1, &r1),
            (filtered_after_edit, cut2, &r2),
        ] {
            let origin = parent_reader.cold_fork_point(child, ForkFrom::Position(cut.basis.position())).await.unwrap();
            let at = rtdb_value::coord::TimedCut { basis: cut.basis, system_time: cut.system_time };
            let birth = parent_reader.filtered_birth(child, &origin, DEFAULT_HISTORY_WINDOW, &filter, at, None).await.unwrap();
            put_birth_root(cell.storage().store().as_ref(), child, &birth).await.unwrap();
            cell.logs().database_log(Arc::new(cell.logs().handle(1)), child)
                .adopt_fork(birth.root, birth.basis).await.unwrap();
            let reader = Attachment::new(DatabaseHandle::open(cell.reader(child).await), Arc::clone(&cell.memory));
            let (read, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
            assert_eq!((read.register.version(), read.register.digest()), (expected.version(), expected.digest()));
        }
    }

    #[tokio::test]
    async fn adapter_read_preserves_census_register_identity_across_restores() {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::ColdImage};
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(108);
        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"a".to_vec()) }]).unwrap();
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"b".to_vec()) }]).unwrap();
        let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"c".to_vec()) }]).unwrap();
        let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, None, r1.clone()).unwrap();
        cell.logs().bear(id, &birth).await.unwrap();

        let mut writer = cell.writer(id, 1).await;
        let cut1 = writer.transact(note(1, 1, "first")).await.unwrap();
        writer.edit_census_register(r2.clone()).await.unwrap();
        clock.store(200, Ordering::SeqCst);
        let cut2 = writer.transact(note(2, 2, "second")).await.unwrap();
        writer.edit_census_register(r3.clone()).await.unwrap();
        clock.store(300, Ordering::SeqCst);
        writer.transact(note(3, 3, "third")).await.unwrap();

        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();

        writer.restore_to(cut2.system_time, None).await.unwrap();
        let (head_after_first, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((head_after_first.register.version(), head_after_first.register.digest()), (r3.version(), r3.digest()));
        let (at_cut1, _) = reader.adapter_read(vec![], Some(cut1.basis.position()), crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((at_cut1.register.version(), at_cut1.register.digest()), (r1.version(), r1.digest()));

        let parked = writer.park_cold().await.unwrap();
        let cold = writer.seal_parked(parked).await.unwrap();
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), id);
        let restorer = cell.storage().reader_database(id).await.unwrap();
        let (restored, _) = restorer.restore_cold(&log, cut1.system_time, cold.version).await.unwrap();
        let marker = restored.value.recorded().0;
        let cold_reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        for at in [None, Some(marker), Some(cut1.basis.position())] {
            let (read, _) = cold_reader.adapter_read(vec![], at, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
            let expected = if at == Some(cut1.basis.position()) { &r1 } else { &r3 };
            assert_eq!((read.register.version(), read.register.digest()), (expected.version(), expected.digest()));
        }
    }

    #[tokio::test]
    async fn undone_positions_refuse_cut_undone_across_reads_and_nested_restores() {
        use crate::feeds::AdapterReadEvidence;

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(91);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        submit_typed(&writer, epoch, 9, vec![notes_definition()]).await;
        async fn put(writer: &WriterHandle, clock: &AtomicI64, epoch: u64, retry: u8, value: &'static str) -> rtdb_tx::transact::Receipt {
            clock.fetch_add(100, Ordering::SeqCst);
            submit_typed(writer, epoch, retry, vec![note_write(b"k", Some(value))]).await
        }
        async fn value_at(reader: &Attachment, at: Option<u64>, cancel: &CancellationToken) -> rtdb_value::error::Result<String> {
            let (page, _) = reader.adapter_read(vec![notes_rows(1, false, None)], at, AdapterReadEvidence::None, cancel).await?;
            Ok(note_text(&answered_rows(&page).0[0].0).expect("the note has text").to_owned())
        }

        let first = put(&writer, &clock, epoch, 1, "one").await;
        writer.flush().await.unwrap();
        let second = put(&writer, &clock, epoch, 2, "two").await;
        writer.flush().await.unwrap();
        let third = put(&writer, &clock, epoch, 3, "three").await;
        writer.flush().await.unwrap();

        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();

        // Before any restore, reads at p1, p2, p3 each return S_p.
        assert_eq!(value_at(&reader, Some(first.basis.position()), &cancel).await.unwrap(), "one");
        assert_eq!(value_at(&reader, Some(second.basis.position()), &cancel).await.unwrap(), "two");
        assert_eq!(value_at(&reader, Some(third.basis.position()), &cancel).await.unwrap(), "three");

        // First in-place restore back to `second`: positions in (second, m1) become undone.
        writer.restore_to(second.system_time, None).await.unwrap();
        let m1 = writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
        assert_eq!(writer.applied_head().await.unwrap().meta.restores().last().unwrap().previous_marker, None);
        assert!(second.basis.position() < third.basis.position() && third.basis.position() < m1);

        let handle1 = DatabaseHandle::open(cell.reader(id).await);
        let head1 = handle1.coalesced_head().await.unwrap();
        let files1 = handle1.files();
        let exact_refused = rtdb_cell::database_handle::read_capture::exact(&head1, &files1, third.basis).await.unwrap_err();
        assert_eq!(exact_refused.code, rtdb_value::error::CUT_UNDONE);
        assert_eq!(rtdb_cell::database_handle::read_capture::resolve(&head1, &files1, ReadSelector::as_of(first.system_time)).await.unwrap().basis, first.basis);
        assert_eq!(rtdb_cell::database_handle::read_capture::resolve(&head1, &files1, ReadSelector::as_of(second.system_time)).await.unwrap().basis, second.basis);

        let reader_after_first = Attachment::new(handle1, Arc::clone(&cell.memory));
        let refused = value_at(&reader_after_first, Some(third.basis.position()), &cancel).await.unwrap_err();
        assert_eq!(refused.code, rtdb_value::error::CUT_UNDONE, "after restore, reading p in (cap, marker) refuses Undone and never returns S_cap");
        assert_eq!(refused.context["restored-marker"], m1);
        assert_eq!(refused.context["cap-position"], second.basis.position());

        // Positions at or below cap read the exact same state before and after, across exact and as-of reads.
        assert_eq!(value_at(&reader_after_first, Some(first.basis.position()), &cancel).await.unwrap(), "one");
        assert_eq!(value_at(&reader_after_first, Some(second.basis.position()), &cancel).await.unwrap(), "two");
        assert_eq!(value_at(&reader_after_first, None, &cancel).await.unwrap(), "two");
        assert_eq!(value_at(&reader_after_first, Some(m1), &cancel).await.unwrap(), "two");

        // Write above m1, then apply a second nested restore back to `first`.
        let fourth = put(&writer, &clock, epoch, 4, "four").await;
        writer.flush().await.unwrap();
        writer.restore_to(first.system_time, None).await.unwrap();
        let m2 = writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
        assert_eq!(writer.applied_head().await.unwrap().meta.restores().last().unwrap().previous_marker, Some(m1), "nested restore links its predecessor marker");

        let handle2 = DatabaseHandle::open(cell.reader(id).await);
        let head2 = handle2.coalesced_head().await.unwrap();
        let files2 = handle2.files();
        for undone_pos in [second.basis.position(), third.basis.position(), m1, fourth.basis.position()] {
            let exact_err = rtdb_cell::database_handle::read_capture::exact(
                &head2, &files2, Basis::new(first.basis.database_id(), undone_pos),
            ).await.unwrap_err();
            assert_eq!(exact_err.code, rtdb_value::error::CUT_UNDONE);
        }
        assert_eq!(rtdb_cell::database_handle::read_capture::resolve(&head2, &files2, ReadSelector::as_of(first.system_time)).await.unwrap().basis, first.basis);

        let reader_after_second = Attachment::new(handle2, Arc::clone(&cell.memory));
        for undone_pos in [second.basis.position(), third.basis.position(), m1, fourth.basis.position()] {
            let err = value_at(&reader_after_second, Some(undone_pos), &cancel).await.unwrap_err();
            assert_eq!(err.code, rtdb_value::error::CUT_UNDONE, "nested restore refuses pos {undone_pos}");
            assert_eq!(err.context["restored-marker"], m2);
            assert_eq!(err.context["cap-position"], first.basis.position());
        }
        assert_eq!(value_at(&reader_after_second, Some(first.basis.position()), &cancel).await.unwrap(), "one");
        assert_eq!(value_at(&reader_after_second, None, &cancel).await.unwrap(), "one");
        assert_eq!(value_at(&reader_after_second, Some(m2), &cancel).await.unwrap(), "one");
    }

}
