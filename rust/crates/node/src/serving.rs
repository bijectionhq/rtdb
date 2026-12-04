use rtdb_session::cut::QuerySource;
use rtdb_index::store::holds::{StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest};
use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_keys::storage::crypt::tokens::TokenAuthority;
use rtdb_index::{head::HeadState, read::Read};
use rtdb_index::store::{KeyRange, StorePage, StoreRead, sizes::StorageSizes};
use rtdb_index_meta::Cut;
use rtdb_fold::store_writer::{StoreWriterClaim, StoreWriterHandoff};
use rtdb_session::{AdapterReader, ChangePage, Changes, CustodyContributors, Feed, StoreWatch, StoreWatchResult, WorkloadFeed, WorkloadReadCut, Writer};
use rtdb_index::store::{StoreChangedKeys, StoreChanges};
use rtdb_keys::storage::cache::BufferPool;
use rtdb_tx::transact::{CustodyWriterFence, Receipt, Transact, TrustedCustodyCommand, workload};
use rtdb_index_meta::CustodyGroupId;
pub use rtdb_log::LogId;
pub use rtdb_writer::{TimedStoreAppend, TimedStoreAuthorizer, TimedStoreCommitment, TimedStoreReceipt};
use rtdb_types::{
    Anomaly, MemoryReservation, Result, Timestamp,
    rtdb_v1::{At, Basis, Claim, ClaimScope, Layer},
};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod batches;
pub(crate) mod custody;
pub mod custody_release;
#[cfg(test)]
mod reads;
pub mod ranked_ivf;
mod visibility;
pub use custody::{ConfirmedCustodyOccurrence, CustodyInventory, CustodyScan};
pub use visibility::{ScopedLabels, ServingScope, ROW_VISIBILITY};
pub(crate) use rtdb_index_meta::ScopedHold;

/// The head a session capture reads against and the cut it selected there: each of its statements makes its own tables
/// resident against the head.
pub struct QueryHead {
    pub head: HeadState,
    pub cut: Cut,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    /// Set where the head holds custody groups: a context reading `head` installs it to open the sealed rows.
    pub custody_scan: Option<CustodyScan>,
    pub key_generation: Option<u64>,
}

pub struct QueryView {
    /// The read law's filtered read: no serving path builds a view any other way.
    pub snapshot: Read,
    pub cut: Cut,
    pub claim: Option<Claim>,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    pub custody_contributors: Option<CustodyContributors>,
    pub scoped_source_basis: Option<Basis>,
    /// Set on a label-scoped read: the query context drops what the scope cannot read as it scans.
    pub label_filter: Option<visibility::ScopedLabels>,
    /// Set where the cut may hold custody-sealed rows: the query context opens them as it scans.
    pub custody_scan: Option<CustodyScan>,
    pub key_generation: Option<u64>,
}

/// A scope that names the whole database, the only read scope since in-database branches retired.
pub fn claim_scope(basis: Basis) -> ClaimScope {
    ClaimScope { branch: "main".into(), basis, layer: Layer::Merged }
}

pub use rtdb_writer::{StoreReadTurn};


/// The byte-table adapter's exchange with a database: ranged reads, the feed of touches after a cursor, and submits and
/// handoffs under the writer epoch an exchange binds.
#[async_trait]
pub trait Adapter: AdapterReader {
    /// The writer an adapter exchange binds: the log and writer epoch this database appends under.
    async fn adapter_writer(&self, cancellation: &CancellationToken) -> Result<rtdb_writer::AdapterWriter>;

    /// The adapter's submit, under the writer epoch its exchange bound.
    /// With `exact`, an applied submission's seal of the batch it ends, signed before any later write.
    async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter::Submit, exact: bool, cancellation: &CancellationToken,
    ) -> Result<(rtdb_tx::transact::Receipt, Option<rtdb_log::WriterSeal>)>;

    /// The adapter's handoff of the writer epoch from `from_epoch`.
    async fn adapter_handoff(&self, from_epoch: Option<u64>, cancellation: &CancellationToken) -> Result<rtdb_writer::AdapterHandoff>;

    /// The writer's seal of its committed tip, with its segment's genesis; `None` where this node does not write the
    /// database.
    async fn adapter_tip_seal(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_log::WriterSeal>>;

    /// The writer's seal of the batch that ends at `position`; `None` where this node cannot sign it.
    async fn adapter_exact_seal(&self, position: u64, cancellation: &CancellationToken) -> Result<Option<rtdb_log::WriterSeal>>;

    /// Admits a call bound to `writer_epoch`: refuses `Gone` for an epoch a resume retired, and `rtdb/suspended` for any
    /// while the database is suspended.
    async fn adapter_scope(&self, writer_epoch: u64) -> Result<()>;
}

/// Store appends decided before a deadline that the log's cell limits let a witness bound.
#[async_trait]
pub trait TimedStore: Send + Sync {
    /// Whether a timed append is ordered here now: the attachment holds the writer seat on a log with cell limits.
    async fn admits_timed_append(&self) -> bool;

    async fn append_timed_store(&self, request: TimedStoreAppend, cancellation: &CancellationToken) -> Result<TimedStoreReceipt>;
}

/// What a database's writer orders over its history: erasure, feed and Version holds, the purge floor and key reclamation.
#[async_trait]
pub trait Lifecycle: Send + Sync {
    /// Whether this attachment holds its database's writer seat now, which is where the purge floor and Version holds
    /// are ordered.
    async fn orders_writes(&self) -> bool;

    /// The adapter's feed hold: a pin of the database's history from the batch at `after` until `until`.
        async fn hold_feed(&self, name: String, after: u64, until: Timestamp, cancellation: &CancellationToken) -> Result<Cut>;

    /// The adapter's erase, through the database's one erase entry point.
        async fn erase_rows(&self, request: rtdb_tx::adapter::EraseRows, cancellation: &CancellationToken) -> Result<rtdb_tx::adapter::ErasedRows>;

        async fn store_version_hold(
        &self, reader: [u8; 32], request: StoreVersionHoldRequest, cancellation: &CancellationToken,
    ) -> Result<StoreVersionHoldReply>;

    /// Success confirms the durable floor after checking the retained basis, census time, guards and current writer claim.
    async fn publish_store_purge_floor(
        &self, since: Basis, keep_from: u64, retention_micros: i64, reads: Vec<KeyRange>, writer: StoreWriterClaim,
        memory: Arc<MemoryReservation>, cancellation: &CancellationToken,
    ) -> Result<()>;

    /// Runs one key reclamation pass: destroys, in the key home, the keys of the custody groups the database revoked.
        async fn reclaim_keys(&self, cancellation: &CancellationToken) -> Result<rtdb_writer::ReclaimedKeys>;
}

/// The refusal of a purge floor by an attachment without the Lifecycle capability.
pub fn purge_floor_unsupported() -> Anomaly {
    Anomaly::unsupported("rtdb.store/purge-unsupported", "This route cannot order a store purge floor")
}

/// The refusal of a Store Version hold by an attachment without the Lifecycle capability.
pub fn version_hold_unsupported() -> Anomaly {
    Anomaly::unsupported("rtdb.store/hold-unsupported", "This route cannot order a Store Version hold")
}

/// The ordered-bytes store: reads, watches, changed keys and sizes, and the turns that fence a reply.
#[async_trait]
pub trait StoreSurface: Send + Sync {
    /// One page of the ordered-bytes store at `at` (`rtdb.store.v1.Read`).
    async fn read_store(
        &self, read: StoreRead, at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<StorePage>;

    async fn read_store_batch(
        &self, reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
        mut at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<Vec<StorePage>> {
        let mut pages = Vec::with_capacity(reads.len());
        for read in reads {
            let page = self.read_store(read, at, now, cancellation).await?;
            at = At::Exactly(page.cut.basis);
            pages.push(page);
        }
        Ok(pages)
    }

        async fn read_store_batch_in_turn(
        &self, reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
        at: At, now: Timestamp, retained: Option<StoreReadTurn>, cancellation: &CancellationToken,
    ) -> Result<(Vec<StorePage>, Option<StoreReadTurn>)> {
        let hold = match retained {
            Some(turn) => Some(turn),
            None => self.enter_local_store_read(at, cancellation).await?,
        };
        let at = hold.as_ref().map_or(at, |hold| At::Exactly(hold.basis()));
        let pages = self.read_store_batch(reads, at, now, cancellation).await?;
        Ok((pages, hold))
    }

    /// Revalidate a materialized Store reply before release.
    async fn check_local_store_basis(
        &self, _basis: Basis, _ranges: &[KeyRange], _cancellation: &CancellationToken,
        _turn: Option<&StoreReadTurn>,
    ) -> Result<()> {
        Ok(())
    }

        async fn enter_local_store_read(&self, _at: At, _cancellation: &CancellationToken) -> Result<Option<StoreReadTurn>> {
        Ok(None)
    }

        async fn enter_local_store_watch(&self, _after: Basis, _cancellation: &CancellationToken) -> Result<Option<StoreReadTurn>> {
        Ok(None)
    }

        async fn enter_held_store_read(
        &self, _at: At, _retention_window: bool, _reader: [u8; 32], _hold: StoreVersionHoldKey, _receiver: rtdb_format::db_log::StoreWatchReceiver, _cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        Err(rtdb_types::Anomaly::unsupported("rtdb.store/hold-unsupported", "This route cannot admit an exact retained Store read"))
    }

        async fn enter_held_store_watch(
        &self, _after: Basis, _reader: [u8; 32], _hold: StoreVersionHoldKey, _receiver: rtdb_format::db_log::StoreWatchReceiver, _cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        Err(rtdb_types::Anomaly::unsupported("rtdb.store/hold-unsupported", "This route cannot admit an exact retained Store watch"))
    }

    async fn store_sizes(&self, epoch: Option<u64>, now: Timestamp, cancellation: &CancellationToken) -> Result<StorageSizes>;

    async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<StoreWatchResult>;

        async fn watch_store_in_turn(
        &self, watch: &mut StoreWatch, turn: Option<&StoreReadTurn>, cancellation: &CancellationToken,
    ) -> Result<StoreWatchResult> {
        if let Some(turn) = turn.filter(|turn| turn.delivery_deadline().is_some()) {
            self.check_local_store_basis(watch.after, &watch.ranges, cancellation, Some(turn)).await?;
            watch.deadline = turn.bound_watch_deadline(watch.deadline)?;
        }
        self.watch_store(watch, cancellation).await
    }

    async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<StoreChangedKeys>;
}

/// The ordered custody catalog: its current head, original receipts, and trusted releases.
#[async_trait]
pub trait Custody: Send + Sync {
    async fn current_custody(&self, cancellation: &CancellationToken) -> Result<HeadState>;

    fn custody_read_resources(&self) -> Option<(&Arc<BufferPool>, &Arc<rtdb_types::MemoryBudget>)>;

    async fn original_custody_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt>;

    async fn store_writer_handoff_receipt(&self, _handoff: StoreWriterHandoff, _cancellation: &CancellationToken) -> Result<Receipt> {
        Err(Anomaly::unsupported("rtdb.store/handoff-unsupported", "This route cannot confirm a writer handoff"))
    }

    async fn original_writer_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.original_custody_receipt(key, basis, cancellation).await
    }

    async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<Receipt>;

    async fn check_custody_release_delivery(&self, groups: &BTreeSet<CustodyGroupId>, writer: &CustodyWriterFence,
                                            generation: Option<u64>, cancellation: &CancellationToken) -> Result<()>;
}

/// The custody capability of `driver`, refused where the attachment has no ordered custody catalog.
pub fn custody(driver: &dyn ServingDriver) -> Result<&dyn Custody> {
    driver.custody().ok_or_else(|| Anomaly::unsupported("rtdb/custody-release", "The attachment has no ordered custody catalog"))
}

/// A managed workload's verbs: its writer's requests, its read root's queries and changes, and funded appointments.
#[async_trait]
pub trait Workload: WorkloadFeed {
    async fn managed_workload(&self, request: workload::Request, cancellation: &CancellationToken) -> Result<workload::Reply>;

    async fn query_workload_root(
        &self, source: QuerySource, cut: WorkloadReadCut, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView>;

    async fn managed_appointment_ready(&self, appointment: &workload::ManagedAppointment) -> Result<bool>;

    async fn managed_appointment_status(
        &self, appointment: &workload::ManagedAppointment, key: &[u8], cancellation: &CancellationToken,
    ) -> Result<Receipt>;
}

/// What an attachment's database reports to the node's health checks.
#[derive(Clone, Debug, PartialEq)]
pub enum AttachmentHealth {
    /// This node writes the database under `writer_epoch`, with `unflushed_bytes` not yet in a flushed root.
    Writing { writer_epoch: u64, unflushed_bytes: u64 },
    /// This node only reads the database.
    Following,
    /// Work that holds the database, such as a flush upload, is in progress.
    Busy,
    /// The database refuses to catch up again.
    Failed(Anomaly),
}

/// The attachment's liveness, flush lag and failure, and the flush an operator asks for.
#[async_trait]
pub trait Health: Send + Sync {
    /// Answers without waiting on work in progress, so a probe never queues behind a flush.
    fn status(&self) -> AttachmentHealth;

    /// Runs a flush cut on this node's writer if policy calls for one, and reports whether one published; a follower
    /// has none to run.
    async fn finish_block(&self) -> Result<bool>;
}

pub enum TransactionWriter<'a> {
    Unscoped(&'a dyn Writer),
    Scoped { visibility: &'a dyn RowVisibility, scope: ServingScope },
}

impl TransactionWriter<'_> {
    pub async fn transact(self, request: Transact, cancellation: &CancellationToken) -> Result<Receipt> {
        match self {
            Self::Unscoped(writer) => writer.transact(request, cancellation).await,
            Self::Scoped { visibility, scope } => visibility.transact_scoped(request, scope, cancellation).await,
        }
    }

    pub async fn tx_status(self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt> {
        match self {
            Self::Unscoped(writer) => writer.tx_status(key, cancellation).await,
            Self::Scoped { visibility, scope } => visibility.tx_status_scoped(key, &scope, cancellation).await,
        }
    }
}

/// Reads and writes under a caller's row-visibility labels.
#[async_trait]
pub trait RowVisibility: Send + Sync {
    async fn query_scoped(&self, source: QuerySource, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<QueryView>;

    async fn transact_scoped(&self, request: Transact, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<Receipt>;

    async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<Receipt>;

    async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage>;
}

/// Ranked IVF reads, served by an attachment whose catalog publishes ranked index files.
#[async_trait]
pub trait RankedIvf: Send + Sync {
    async fn query_ranked_ivf(
        &self, source: QuerySource, target: &ranked_ivf::Target, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(QueryView, ranked_ivf::Catalog)>;
}

/// An admitted database attachment. Each mode establishes its own barriers and publishes only applied state.
#[async_trait]
pub trait ServingDriver: Send + Sync {
    fn database_id(&self) -> [u8; 16];
    fn features(&self) -> &[&str];
    fn token_authority(&self) -> Option<TokenAuthority> { None }
    fn uses_database_tokens(&self) -> bool { false }
    /// The pool a query reads this attachment's files through, when its files live in storage of its own rather than
    /// the node database's.
    fn files(&self) -> Option<Arc<BufferPool>> { None }

        fn timed_store(&self) -> Option<&dyn TimedStore> { None }

        fn adapter(&self) -> Option<&dyn Adapter> { None }

    fn writer(&self) -> Option<&dyn Writer> { None }

    fn feed(&self) -> Option<&dyn Feed> { None }

    fn workload(&self) -> Option<&dyn Workload> { None }

    fn row_visibility(&self) -> Option<&dyn RowVisibility> { None }

    fn health(&self) -> Option<&dyn Health> { None }

    async fn check_custody_delivery(&self, groups: &BTreeSet<CustodyGroupId>, _cancellation: &CancellationToken) -> Result<()> {
        if groups.is_empty() { return Ok(()); }
        Err(rtdb_types::Anomaly::unsupported("rtdb/row-custody", "The query route has no protected delivery authority"))
    }

    async fn check_read_delivery(&self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()> {
        if generation.is_some() {
            return Err(rtdb_types::Anomaly::fault("rtdb/delivery-generation", "The serving route cannot verify its view generation"));
        }
        self.check_custody_delivery(groups, cancellation).await
    }

    async fn release_read(
        &self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken,
    ) -> Result<Option<rtdb_keys::storage::sealing::ReleasePermit>> {
        self.check_read_delivery(generation, groups, cancellation).await?;
        Ok(None)
    }

    /// Refuses `rtdb/erased-since-basis` once work opened under `basis` has outlived `T_INFLIGHT` past an erase its
    /// masks miss; a route over no erase ledger has none to miss.
    async fn check_erased_since(&self, _basis: &rtdb_index_meta::erase_inflight::InflightBasis, _cancellation: &CancellationToken) -> Result<()> {
        Ok(())
    }

    fn custody(&self) -> Option<&dyn Custody> { None }

    fn store(&self) -> Option<&dyn StoreSurface> { None }

    fn lifecycle(&self) -> Option<&dyn Lifecycle> { None }

    async fn query_sql(&self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken)
        -> Result<(QueryView, Option<Arc<rtdb_keys::storage::cache::BufferPool>>)> {
        Ok((self.query(source, false, now, cancellation).await?, None))
    }

    async fn query_head(&self, _at: At, _now: Timestamp, _cancellation: &CancellationToken) -> Result<QueryHead> {
        Err(Anomaly::unsupported("rtdb/query-head", "The attachment cannot capture a query head"))
    }

    async fn query(
        &self,
        source: QuerySource,
        track: bool,
        now: Timestamp,
        cancellation: &CancellationToken,
    ) -> Result<QueryView>;

    async fn query_ranked_artefacts(
        &self, _database: &str, source: QuerySource, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.query(source, false, now, cancellation).await
    }

    fn ranked_ivf(&self) -> Option<&dyn RankedIvf> { None }
}
