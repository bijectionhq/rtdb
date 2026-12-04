use std::{collections::BTreeSet, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_columnar::MemoryBudget;
use rtdb_crypt::tokens::VerifiedClaims;
use rtdb_index::{fold_meta::{FoldMeta, RankedIndexKind}, head::HeadState, store::{StorePage, StoreRead, sizes::StorageSizes}};
use rtdb_index::store::{KeyRange, closure_fence::needs_closure_check};
use rtdb_replication::{NATIVE_READ_FEATURES, NativeServingHandle, NativeServingScope, NativeServingView};
use rtdb_tx::transact::{CustodyGroupId, CustodyWriterFence, ROW_CUSTODY, Receipt, Transact, TrustedCustodyCommand};
use rtdb_types::{Anomaly, Result, Timestamp, rtdb_v1::{At, Basis, ClaimEvidence}};
use tokio_util::sync::CancellationToken;

use super::{ChangePage, ChangeSource, Changes, QueryHead, QuerySource, QueryView, Custody, Feed, RankedIvf, RowVisibility, ServingDriver, StoreSurface, Writer, ServingScope, StoreChangedKeys,
    StoreChanges, StoreWatch, StoreWatchResult, change_page, claim_scope, CustodyScan, cut::{self, Reads}, ranked_ivf, require_unlabelled_store};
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
        let snapshot = self.handle.view(at, cancellation).await?;
        require_unlabelled_store(&snapshot.head.meta)?;
        Ok(snapshot)
    }

    fn change_source<'a>(&'a self, view: &'a NativeServingView) -> ChangeSource<'a> {
        ChangeSource {
            head: &view.head, storage: &self.storage, memory: &self.memory, floor: view.floor.position(),
            generation: view.key_generation, recent: super::batches::Recent(&view.batches),
        }
    }

    async fn custody_scan(&self, head: &HeadState) -> Result<Option<CustodyScan>> {
        if !head.meta.custody().has_groups() { return Ok(None); }
        Ok(CustodyScan::at(head, self.tokens.authority().await?.custody_vault()))
    }

    async fn open_change_page(&self, view: &NativeServingView, mut page: ChangePage) -> Result<ChangePage> {
        if let Some(scan) = self.custody_scan(&view.head).await? {
            scan.open_changes(&mut page).await?;
        }
        page.key_generation = view.key_generation;
        Ok(page)
    }

    async fn capture_query(&self, source: QuerySource, track: bool, cancellation: &CancellationToken) -> Result<QueryView> {
        let selected = self.handle.view(source.at, cancellation).await?;
        let custody_scan = self.custody_scan(&selected.head).await?;
        let cut = cut::resolve(&selected.head, &self.storage, source.at).await?;
        let claim = if track {
            Some(self.tokens.authority().await?.seal_claim(&ClaimEvidence {
                scope: claim_scope(cut.basis),
                footprint: Default::default(),
            }).await?)
        } else {
            None
        };
        let snapshot = cut::read(&selected.head, cut, &source.reads).await?;
        Ok(QueryView {
            snapshot, cut, claim, custody_groups: BTreeSet::new(), custody_contributors: Some(BTreeSet::new()),
            scoped_source_basis: None, label_filter: None, custody_scan, key_generation: selected.key_generation,
        })
    }
}

#[async_trait]
impl ServingDriver for DefaultServing {
    fn database_id(&self) -> [u8; 16] { self.handle.authority().database_id }
    fn uses_database_tokens(&self) -> bool { true }
    fn custody(&self) -> Option<&dyn Custody> { Some(self) }
    fn store(&self) -> Option<&dyn StoreSurface> { Some(self) }
    fn writer(&self) -> Option<&dyn Writer> { Some(self) }
    fn feed(&self) -> Option<&dyn Feed> { Some(self) }
    fn row_visibility(&self) -> Option<&dyn RowVisibility> { self.tokens.supported().then_some(self as &dyn RowVisibility) }

    fn features(&self) -> &[&str] {
        if self.writable { &self.write_features } else { NATIVE_READ_FEATURES }
    }

    async fn query(
        &self, source: QuerySource, track: bool, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.capture_query(source, track, cancellation).await
    }

    async fn query_head(&self, at: At, _now: Timestamp, cancellation: &CancellationToken) -> Result<QueryHead> {
        let selected = self.handle.view(at, cancellation).await?;
        let custody_scan = self.custody_scan(&selected.head).await?;
        let cut = cut::resolve(&selected.head, &self.storage, at).await?;
        Ok(QueryHead {
            head: selected.head, cut, custody_groups: BTreeSet::new(), custody_scan, key_generation: selected.key_generation,
        })
    }

    fn ranked_ivf(&self) -> Option<&dyn RankedIvf> {
        (cfg!(feature = "search") && self.handle.supports_ranked_catalog()).then_some(self as &dyn RankedIvf)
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
}

#[async_trait]
impl Feed for DefaultServing {
    async fn changes(&self, request: Changes, cancellation: &CancellationToken) -> Result<ChangePage> {
        let deadline = tokio::time::Instant::now() + request.wait;
        loop {
            let view = self.handle.view(At::Latest, cancellation).await?;
            let head = view.head.cut().basis;
            let page = change_page(self.change_source(&view), &request).await?;
            if !page.groups.is_empty()
                || page.restored.is_some()
                || request.until.is_some_and(|until| until <= head)
                || tokio::time::Instant::now() >= deadline
            {
                return self.open_change_page(&view, page).await;
            }
            match tokio::time::timeout_at(deadline, self.handle.after(head, cancellation)).await {
                Ok(result) => result?,
                Err(_) => return self.open_change_page(&view, page).await,
            }
        }
    }
}

#[async_trait]
impl Writer for DefaultServing {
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

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt> {
        self.handle.tx_status(key.to_vec(), None, cancellation).await
    }
}

#[async_trait]
impl StoreSurface for DefaultServing {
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
            let view = self.store_snapshot(At::Latest, cancellation).await?;
            super::require_store_closure_ready(&view.head, &self.storage, ranges, basis).await?;
        }
        Ok(())
    }

    async fn store_sizes(&self, epoch: Option<u64>, now: Timestamp, cancellation: &CancellationToken) -> Result<StorageSizes> {
        let snapshot = self.handle.view(At::Latest, cancellation).await?;
        super::store_size_snapshot(&snapshot.head, &self.storage).await
    }

    async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<StoreWatchResult> {
        loop {
            let view = self.store_snapshot(At::Latest, cancellation).await?;
            let head = view.head.cut().basis;
            let floor = Basis::new(view.floor.database_id(), super::store_watch_window::retained_floor(
                view.floor.position(), view.head.meta.store().history_floor(),
            ));
            super::require_store_closure_ready(&view.head, &self.storage, &watch.ranges, watch.after).await?;
            let touches = super::store_touches(&view.head, &self.storage, &self.memory, super::batches::Recent(&view.batches), watch.after, head).await?;
            let result = watch.inspect_page(&touches, floor)?;
            if StoreWatch::answers(&result) || tokio::time::Instant::now() >= watch.deadline {
                return Ok(result);
            }
            drop(view);
            match tokio::time::timeout_at(watch.deadline, self.handle.after(head, cancellation)).await {
                Ok(result) => result?,
                Err(_) => continue,
            }
        }
    }

    async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<StoreChangedKeys> {
        let view = self.store_snapshot(At::Latest, cancellation).await?;
        let head = view.head.cut().basis;
        let floor = view.floor.max(Basis::new(head.database_id(), view.head.meta.store().history_floor()));
        super::changed_store_keys(&view.head, &self.storage, &self.memory, super::batches::Recent(&view.batches), changes, floor).await
    }
}

#[async_trait]
impl Custody for DefaultServing {
    async fn current_custody(&self, cancellation: &CancellationToken) -> Result<HeadState> {
        Ok(self.handle.view(At::Linearizable, cancellation).await?.head)
    }

    fn custody_read_resources(&self) -> Option<(&Arc<rtdb_storage::cache::BufferPool>, &Arc<MemoryBudget>)> {
        Some((&self.storage, &self.memory))
    }

    async fn original_custody_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.handle.original_custody_receipt(key.to_vec(), basis, cancellation).await
    }

    async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<Receipt> {
        if !self.writable { return Err(super::custody_release::release_unavailable()); }
        self.handle.submit_custody_release(command, cancellation).await
    }

    async fn check_custody_release_delivery(&self, groups: &BTreeSet<CustodyGroupId>, writer: &CustodyWriterFence,
                                            generation: Option<u64>, cancellation: &CancellationToken) -> Result<()> {
        if !groups.is_empty() {
            let vault = self.tokens.authority().await?.custody_vault();
            for &group in groups { vault.check_readable(group).await?; }
        }
        let head = self.current_custody(cancellation).await?;
        super::custody_release::check_release_cut(self, &head, writer, groups, self.clock.now(), cancellation).await?;
        if let Some(generation) = generation {
            self.handle.check_read_generation(generation).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl RowVisibility for DefaultServing {
    async fn query_scoped(
        &self, source: QuerySource, track: bool, now: Timestamp, scope: &ServingScope,
        cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let at = if source.at == At::Linearizable { At::Linearizable } else { At::Latest };
        let mut snapshot = self.handle.view(at, cancellation).await?;
        loop {
            match scope.query(&snapshot.head, &self.storage, &self.memory, source.clone(), now).await {
                Ok((mut view, raw)) => {
                    view.key_generation = snapshot.key_generation;
                    view.custody_scan = self.custody_scan(&snapshot.head).await?;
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
            let page = scope.changes(self.change_source(&view), &request).await?;
            if !page.groups.is_empty() || page.restored.is_some() || request.until.is_some() && page.complete || tokio::time::Instant::now() >= deadline {
                return self.open_change_page(&view, page).await;
            }
            match tokio::time::timeout_at(deadline, self.handle.after(view.head.cut().basis, cancellation)).await {
                Ok(result) => result?,
                Err(_) => return self.open_change_page(&view, page).await,
            }
        }
    }
}

#[async_trait]
impl RankedIvf for DefaultServing {
    async fn query_ranked_ivf(
        &self, source: QuerySource, target: &ranked_ivf::Target, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(QueryView, ranked_ivf::Catalog)> {
        if !matches!(source.at, At::Exactly(_)) {
            return Err(ranked_ivf::unsupported());
        }
        let selected = self.handle.view(source.at, cancellation).await?;
        let meta = &selected.head.meta;
        if meta.custody().has_groups() || meta.definitions().has_visibility_history() {
            return Err(ranked_ivf::unsupported());
        }
        let cut = cut::resolve(&selected.head, &self.storage, source.at).await?;
        if cut != selected.head.cut() { return Err(ranked_ivf::uncovered()); }
        let physical = cut::read(&selected.head, cut, &Reads::Tables(vec![target.table.clone()])).await?;
        let declaration = physical.definition(&target.table).and_then(|table| table.ranked_indexes.get(&target.index))
            .filter(|index| index.position == target.generation && matches!(index.definition.kind, RankedIndexKind::Ivf { .. }))
            .ok_or_else(ranked_ivf::uncovered)?.clone();
        let catalog_cut = physical.catalog_cut().ok_or_else(ranked_ivf::uncovered)?;
        let view = QueryView { snapshot: physical, cut, claim: None, custody_groups: BTreeSet::new(),
            custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, label_filter: None, custody_scan: None,
            key_generation: selected.key_generation };
        let catalog = ranked_ivf::Catalog { target: target.clone(), declaration,
            physical: catalog_cut, storage: Arc::clone(&self.storage), mounted: false };
        Ok((view, catalog))
    }
}
