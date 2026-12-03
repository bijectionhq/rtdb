use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_columnar::MemoryBudget;
use rtdb_crypt::tokens::VerifiedClaims;
use rtdb_index::{Snapshot, fold_meta::{FoldMeta, RankedIndexKind}, head::{Cut, HeadState}, store::{StorePage, StoreRead, sizes::StorageSizes}};
use rtdb_index::store::{KeyRange, closure_fence::needs_closure_check};
use rtdb_replication::{NATIVE_READ_FEATURES, NativeServingHandle, NativeServingScope, NativeServingView};
use rtdb_tx::transact::{CustodyGroupId, CustodyWriterFence, ROW_CUSTODY, Receipt, Transact, TrustedCustodyCommand};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp, rtdb_v1::{At, Basis, ClaimEvidence}};
use tokio_util::sync::CancellationToken;

use super::{ChangePage, ChangeSource, Changes, QuerySource, QueryView, ServingDriver, ServingScope, StoreChangedKeys,
    StoreChanges, StoreWatch, StoreWatchResult, change_page, claim_scope, cut, ranked_ivf, require_unlabelled_store};
use crate::Clock;

pub(crate) struct DefaultServing {
    pub(crate) handle: NativeServingHandle,
    pub(crate) memory: Arc<MemoryBudget>,
    pub(crate) storage: Arc<rtdb_storage::cache::BufferPool>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) tokens: Arc<crate::database::tokens::DatabaseTokens>,
    pub(crate) writable: bool,
    pub(crate) write_features: Vec<&'static str>,
}

impl DefaultServing {
    async fn store_snapshot(&self, at: At, cancellation: &CancellationToken) -> Result<NativeServingView> {
        if self.handle.has_classic_read() || !self.handle.is_compatible() {
            return Err(Anomaly::unsupported("rtdb.store/unsupported", "This database does not serve the ordered-bytes store"));
        }
        let snapshot = self.handle.view(at, cancellation).await?;
        require_unlabelled_store(&snapshot.head.meta)?;
        Ok(snapshot)
    }

    fn change_source<'a>(&self, view: &'a NativeServingView) -> ChangeSource<'a> {
        ChangeSource {
            head: &view.head, storage: &self.storage, batches: &view.batches, floor: view.floor.position(),
            through: view.head.cut().basis.position(), generation: view.key_generation,
        }
    }

    fn open_change_page(&self, view: &NativeServingView, mut page: ChangePage) -> Result<ChangePage> {
        if view.head.meta.has_custody_groups() {
            return Err(super::custody::protected_scan_pending());
        }
        page.key_generation = view.key_generation;
        page.read_custody = view.read_custody.clone();
        Ok(page)
    }

    async fn ranked_snapshot(
        &self, database: &str, meta: &FoldMeta, cut: Cut, rows: Snapshot, physical: Snapshot, cancellation: &CancellationToken,
    ) -> Result<Snapshot> {
        use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions};

        // Collected so the awaiting loop below holds plain references, not a lifetime-generic closure
        // that the `Send` check of the async-trait query cannot prove general enough.
        let indexes = meta.tables().flat_map(|(table, definition)| definition.ranked_indexes.iter()
            .map(move |(name, declaration)| (table, name, declaration))).collect::<Vec<_>>();
        let count = indexes.len();
        if count == 0 {
            return Ok(rows);
        }
        let catalog = CatalogSnapshot::new(database, BTreeMap::from([(database.into(), DatabaseSnapshot {
            partitions: vec![physical], storage: Arc::clone(&self.storage),
        })]), false)?;
        let context = QueryContext::new(catalog, Arc::clone(&self.memory), cut.system_time,
            "UTC", QueryOptions::default(), cancellation)?;
        let _ready = self.memory.reserve(count.saturating_mul(128))?;
        let mut ready = BTreeSet::new();
        for (table, name, declaration) in indexes {
            let verified = match &declaration.definition.kind {
                RankedIndexKind::Spatial { .. } => rtdb_spatial::committed_native_ready(Arc::clone(&context), table, name, declaration).await,
                RankedIndexKind::Ivf { .. } => rtdb_vector::committed_native_ready(Arc::clone(&context), table, name, declaration).await,
                RankedIndexKind::Search { .. } => {
                    #[cfg(feature = "search")]
                    { rtdb_search::committed_native_ready(Arc::clone(&context), table, name, declaration).await }
                    #[cfg(not(feature = "search"))]
                    { continue; }
                }
            };
            match verified {
                Ok(true) => { ready.insert(name.clone()); }
                Ok(false) => {}
                Err(error) if error.category == AnomalyCategory::Interrupted => return Err(error),
                Err(_) => {}
            }
        }
        Ok(rows.with_ready_ranked_artefacts(ready))
    }

    async fn capture_query(
        &self, source: QuerySource, track: bool, cancellation: &CancellationToken, ranked_database: Option<&str>,
    ) -> Result<QueryView> {
        if self.handle.has_classic_read() {
            if self.handle.has_local_erasure_fence() { return Err(rtdb_crypt::erased_under_view()); }
            if track {
                return Err(Anomaly::unsupported("rtdb/classic-query-scope", "The Classic catalog only serves untracked queries"));
            }
            let (snapshot, cut) = self.handle.classic_read(source.at, cancellation).await?;
            return Ok(QueryView { snapshot, cut, claim: None, custody_groups: BTreeSet::new(), custody_contributors: None, scoped_source_basis: None, label_filter: None, key_generation: None });
        }
        let selected = self.handle.view(source.at, cancellation).await?;
        if selected.head.meta.has_custody_groups() {
            return Err(super::custody::protected_scan_pending());
        }
        let cut = cut::resolve(&selected.head, &self.storage, source.at).await?;
        let claim = if track {
            Some(self.tokens.authority().await?.seal_claim(&ClaimEvidence {
                scope: claim_scope(cut.basis),
                footprint: Default::default(),
            }).await?)
        } else {
            None
        };
        let rows = cut::snapshot(&selected.head, cut)?;
        let physical = ranked_database.filter(|_| matches!(source.at, At::Exactly(_)))
            .and_then(|database| self.handle.ranked_catalog(&selected, cut).map(|physical| (database, physical)));
        let snapshot = match physical {
            Some((database, physical)) => self.ranked_snapshot(database, &selected.head.meta, cut, rows, physical, cancellation).await?,
            None => rows,
        };
        let snapshot = match selected.read_custody.clone() {
            Some(custody) => {
                let deadline = custody.deadline();
                snapshot.with_read_custody(custody, deadline)
            }
            None => snapshot,
        };
        Ok(QueryView {
            snapshot, cut, claim, custody_groups: BTreeSet::new(), custody_contributors: Some(BTreeSet::new()),
            scoped_source_basis: None, label_filter: None, key_generation: selected.key_generation,
        })
    }
}

#[async_trait]
impl ServingDriver for DefaultServing {
    fn incarnation(&self) -> [u8; 16] { self.handle.authority().incarnation }
    fn uses_database_tokens(&self) -> bool { true }
    fn supports_query_tokens(&self) -> bool { self.handle.is_compatible() }
    fn supports_row_visibility(&self) -> bool { self.handle.is_compatible() && self.tokens.supported() }

    fn features(&self) -> &[&str] {
        if self.handle.has_classic_read() {
            return &["query", "query.linearizable", "sql.history", "sql.search", "sql.search-table", "sql.nearest-table", "sql.cosine-distance"];
        }
        if !self.handle.is_compatible() { return &[]; }
        if self.writable { &self.write_features } else { NATIVE_READ_FEATURES }
    }

    async fn query(
        &self, source: QuerySource, track: bool, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.capture_query(source, track, cancellation, None).await
    }

    async fn read_store(
        &self, read: StoreRead, at: At, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<StorePage> {
        let view = self.store_snapshot(at, cancellation).await?;
        let selected = cut::resolve(&view.head, &self.storage, at).await?;
        super::store_page(&view.head, &self.storage, selected, &read).await
    }

    async fn read_store_batch(
        &self, reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
        at: At, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<Vec<StorePage>> {
        if reads.len() == 0 { return Ok(Vec::new()); }
        let view = self.store_snapshot(at, cancellation).await?;
        let selected = cut::resolve(&view.head, &self.storage, at).await?;
        let mut pages = Vec::with_capacity(reads.len());
        for read in reads {
            pages.push(super::store_page(&view.head, &self.storage, selected, &read).await?);
        }
        Ok(pages)
    }

    async fn check_local_store_basis(
        &self, basis: Basis, ranges: &[KeyRange], cancellation: &CancellationToken,
        #[cfg(feature = "multi")] _turn: Option<&super::StoreReadTurn>,
    ) -> Result<()> {
        if ranges.iter().any(needs_closure_check) {
            self.store_snapshot(At::Latest, cancellation).await?.head.meta.require_store_closure_ready_at(ranges, basis)?;
        }
        Ok(())
    }

    async fn store_sizes(&self, epoch: Option<u64>, now: Timestamp, cancellation: &CancellationToken) -> Result<StorageSizes> {
        if self.handle.has_classic_read() || !self.handle.is_compatible() {
            return Err(Anomaly::unsupported("rtdb.store/unsupported", "This database does not serve the ordered-bytes store"));
        }
        let snapshot = self.handle.view(At::Latest, cancellation).await?;
        super::store_size_snapshot(&snapshot.head, &self.storage).await
    }

    async fn query_ranked_artefacts(
        &self, database: &str, source: QuerySource, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.capture_query(source, false, cancellation, Some(database)).await
    }

    fn supports_ranked_ivf(&self) -> bool {
        cfg!(feature = "search") && self.handle.supports_ranked_catalog()
    }

    async fn query_ranked_ivf(
        &self, source: QuerySource, target: &ranked_ivf::Target, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(QueryView, ranked_ivf::Catalog)> {
        if !self.supports_ranked_ivf() || !matches!(source.at, At::Exactly(_)) {
            return Err(ranked_ivf::unsupported());
        }
        let selected = self.handle.view(source.at, cancellation).await?;
        let meta = &selected.head.meta;
        if meta.has_custody_groups() || meta.has_visibility_history() {
            return Err(ranked_ivf::unsupported());
        }
        let cut = cut::resolve(&selected.head, &self.storage, source.at).await?;
        let declaration = meta.table(&target.table).and_then(|table| table.ranked_indexes.get(&target.index))
            .filter(|index| index.position == target.generation && matches!(index.definition.kind, RankedIndexKind::Ivf { .. }))
            .ok_or_else(ranked_ivf::uncovered)?;
        let physical = self.handle.ranked_catalog(&selected, cut).ok_or_else(ranked_ivf::uncovered)?;
        let catalog_cut = physical.catalog_cut().ok_or_else(ranked_ivf::uncovered)?;
        let view = QueryView { snapshot: physical, cut, claim: None, custody_groups: BTreeSet::new(),
            custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, label_filter: None, key_generation: selected.key_generation };
        let catalog = ranked_ivf::Catalog { target: target.clone(), declaration: declaration.clone(),
            physical: catalog_cut, storage: Arc::clone(&self.storage), mounted: false };
        Ok((view, catalog))
    }

    async fn transact(&self, mut request: Transact, cancellation: &CancellationToken) -> Result<Receipt> {
        if !self.writable {
            return Err(Anomaly::unsupported("rtdb/default-serving-read-only", "The default serving attachment is read-only"));
        }
        if request.uses_custody() && self.features().contains(&ROW_CUSTODY) {
            let vault = self.tokens.authority().await?.custody_vault();
            super::custody::prepare(&mut request, &vault).await?;
        }
        let claims = if request.claims().next().is_some() {
            self.tokens.authority().await?.verify_claims(request.claims()).await
        } else {
            VerifiedClaims::default()
        };
        self.handle.transact(request, claims, None, cancellation).await
    }

    async fn check_read_delivery(&self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()> {
        let Some(generation) = generation else {
            return if groups.is_empty() { Ok(()) } else { Err(super::custody_release::release_unavailable()) };
        };
        if !groups.is_empty() {
            let head = self.current_custody(cancellation).await?;
            let vault = self.tokens.authority().await?.custody_vault();
            super::custody::check_delivery(&head.meta, &vault, groups).await?;
        }
        self.handle.check_read_generation(generation).await
    }

    async fn current_custody(&self, cancellation: &CancellationToken) -> Result<HeadState> {
        if self.handle.has_classic_read() || self.handle.has_local_erasure_fence() { return Err(super::custody_release::release_unavailable()); }
        Ok(self.handle.view(At::Linearizable, cancellation).await?.head)
    }

    async fn original_custody_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.handle.original_custody_receipt(key.to_vec(), basis, cancellation).await
    }

    async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<Receipt> {
        if !self.writable || self.handle.has_classic_read() || self.handle.has_local_erasure_fence() { return Err(super::custody_release::release_unavailable()); }
        self.handle.submit_custody_release(command, cancellation).await
    }

    async fn check_custody_release_delivery(&self, groups: &BTreeSet<CustodyGroupId>, writer: &CustodyWriterFence,
                                            generation: Option<u64>, cancellation: &CancellationToken) -> Result<()> {
        if !groups.is_empty() {
            let vault = self.tokens.authority().await?.custody_vault();
            for &group in groups { vault.check_readable(group).await?; }
        }
        let head = self.current_custody(cancellation).await?;
        super::custody_release::check_release_cut(&head.meta, writer, groups, self.clock.now())?;
        if let Some(generation) = generation {
            self.handle.check_read_generation(generation).await?;
        }
        Ok(())
    }

    async fn reconcile_custody(&self, cancellation: &CancellationToken) -> Result<()> {
        if !self.writable { return Ok(()); }
        let view = self.handle.view(At::Linearizable, cancellation).await?;
        if !view.head.meta.has_custody_groups() { return Ok(()); }
        let vault = self.tokens.authority().await?.custody_vault();
        super::custody::reconcile_revocations(&view.head, &self.storage, &vault, self.clock.now()).await
    }

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt> {
        self.handle.tx_status(key.to_vec(), None, cancellation).await
    }

    async fn query_scoped(
        &self, source: QuerySource, track: bool, now: Timestamp, scope: &ServingScope,
        cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let at = if source.at == At::Linearizable { At::Linearizable } else { At::Latest };
        let mut snapshot = self.handle.view(at, cancellation).await?;
        loop {
            match scope.query(&snapshot.head, &self.storage, &self.memory, source, now).await {
                Ok((mut view, raw)) => {
                    view.key_generation = snapshot.key_generation;
                    if let Some(custody) = snapshot.read_custody.clone() {
                        let deadline = custody.deadline();
                        view.snapshot = view.snapshot.with_read_custody(custody, deadline);
                    }
                    if track {
                        view.claim = Some(self.tokens.authority().await?.issuer().await?
                            .seal_scoped_claim(raw, &scope.labels).await?);
                    }
                    return Ok(view);
                }
                Err(error) if matches!(source.at, At::AtLeast(_)) && error.is(rtdb_types::AnomalyKind::BasisAhead) => {
                    let wait = self.handle.after(snapshot.head.cut().basis, cancellation);
                    tokio::time::timeout_at(deadline, wait).await.map_err(|_| error)??;
                    snapshot = self.handle.view(At::Latest, cancellation).await?;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn transact_scoped(
        &self, request: Transact, scope: ServingScope, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        if !self.writable {
            return Err(Anomaly::unsupported("rtdb/default-serving-read-only", "The default serving attachment is read-only"));
        }
        let claims = if request.claims().next().is_some() {
            self.tokens.authority().await?
                .verify_claims_in(request.claims(), Some(&scope.labels)).await
        } else {
            VerifiedClaims::default()
        };
        let scope = NativeServingScope { labels: scope.labels, receipt_namespace: scope.receipt_namespace };
        self.handle.transact(request, claims, Some(scope), cancellation).await
    }

    async fn tx_status_scoped(
        &self, key: &[u8], scope: &ServingScope, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        let scope = NativeServingScope { labels: scope.labels.clone(), receipt_namespace: scope.receipt_namespace };
        self.handle.tx_status(key.to_vec(), Some(scope), cancellation).await
    }

    async fn changes_scoped(
        &self, request: Changes, scope: &ServingScope, cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        let deadline = tokio::time::Instant::now() + request.wait;
        loop {
            let view = self.handle.view(At::Latest, cancellation).await?;
            if view.head.meta.has_custody_groups() {
                return Err(super::custody::protected_scan_pending());
            }
            let page = scope.changes(self.change_source(&view), &request, &self.memory).await?;
            if !page.groups.is_empty() || request.until.is_some() && page.complete || tokio::time::Instant::now() >= deadline {
                return self.open_change_page(&view, page);
            }
            match tokio::time::timeout_at(deadline, self.handle.after(view.head.cut().basis, cancellation)).await {
                Ok(result) => result?,
                Err(_) => return self.open_change_page(&view, page),
            }
        }
    }

    async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<StoreWatchResult> {
        loop {
            let view = self.store_snapshot(At::Latest, cancellation).await?;
            let head = view.head.cut().basis;
            let floor = Basis::new(view.floor.incarnation(), super::store_watch_window::retained_floor(
                view.floor.position(), view.head.meta.store_history_floor(),
            ));
            view.head.meta.require_store_closure_ready_at(&watch.ranges, watch.after)?;
            let result = watch.inspect(&view.store_touches, floor, head)?;
            if result.touched.is_some() || tokio::time::Instant::now() >= watch.deadline {
                return Ok(result);
            }
            let _read_custody = view.read_custody.clone();
            drop(view);
            match tokio::time::timeout_at(watch.deadline, self.handle.after(head, cancellation)).await {
                Ok(result) => result?,
                Err(_) => continue,
            }
        }
    }

    async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<StoreChangedKeys> {
        let view = self.store_snapshot(At::Latest, cancellation).await?;
        view.head.meta.require_store_closure_ready_at(changes.ranges(), changes.after)?;
        let head = view.head.cut().basis;
        let floor = view.floor.max(Basis::new(head.incarnation(), view.head.meta.store_history_floor()));
        let start = view.batches.partition_point(|batch| batch.cut.basis <= changes.after);
        let groups = view.batches[start..].iter().map(|batch| (batch.cut.basis, batch.writes.len(), batch.store_keys()));
        changes.page(floor, head, groups)
    }

    async fn changes(&self, request: Changes, cancellation: &CancellationToken) -> Result<ChangePage> {
        let deadline = tokio::time::Instant::now() + request.wait;
        loop {
            let view = self.handle.view(At::Latest, cancellation).await?;
            let head = view.head.cut().basis;
            let page = change_page(self.change_source(&view), &request).await?;
            if !page.groups.is_empty()
                || request.until.is_some_and(|until| until <= head)
                || tokio::time::Instant::now() >= deadline
            {
                return self.open_change_page(&view, page);
            }
            match tokio::time::timeout_at(deadline, self.handle.after(head, cancellation)).await {
                Ok(result) => result?,
                Err(_) => return self.open_change_page(&view, page),
            }
        }
    }
}
