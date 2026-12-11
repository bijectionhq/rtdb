//! Collects a legal-hold cut while the family admission fence is open.

use std::{collections::BTreeSet, sync::Arc};

use logkeeper_contract::Head;
use rtdb_fold_persisted::{
    catalog::Admission,
    ledger::erase_ledger::{AncestorMarks, ErasureReader},
    placed_roots::ColdImage,
};
use rtdb_tx::{
    replay::Committed,
    transact::{GuardedWrite, TransactState, read_until},
};
use rtdb_typed::submit::Mutation;
use rtdb_unit_store::crypt::{
    lineage::{
        self,
        hold_fence::{self, HoldFence},
    },
    lineage_secrets::lineage_of,
};
use rtdb_value::{error::Result, unit_digest::UnitDigest};
use uuid::Uuid;

use crate::multi::{AppendAuthority, WriterCore};

impl WriterCore {
    /// Also used by plain, SQL, grouped and placed writes, which need not name their units at admission.
    pub async fn require_family_hold_admission(&self) -> Result<()> {
        let store = self.store.as_ref();
        let root = lineage_of(store, self.options.database).await?;
        hold_fence::require_unfenced(store, root).await
    }

    pub(in crate::multi) async fn settle_previous_family_hold(
        &self,
        writer: AppendAuthority,
    ) -> Result<()> {
        let database = self.options.database;
        if let Some(fence) =
            HoldFence::previous_writer(self.store.as_ref(), database, writer.epoch.0).await?
        {
            self.close_family_hold(&fence).await?;
        }
        Ok(())
    }

    /// Opens the fence and reads the family's retained versions before the issuer decides its mask.
    pub(in crate::multi) async fn prepare_family_hold(
        &mut self,
        request: &GuardedWrite,
    ) -> Result<Option<(HoldFence, GuardedWrite, Admission)>> {
        let Some((_, submit)) = request.adapter_submit() else {
            return Ok(None);
        };
        let captures: BTreeSet<_> = submit
            .all_ops()
            .filter_map(|op| {
                let Mutation::Erase(erase) = op else {
                    return None;
                };
                let hold = erase.hold.as_ref()?;
                Some((
                    hold.id.clone(),
                    erase
                        .units
                        .iter()
                        .map(|unit| UnitDigest::of(unit).0)
                        .collect(),
                ))
            })
            .collect();
        if captures.is_empty() {
            return Ok(None);
        }

        let database = self.options.database;
        if self.is_sharded()
            || self
                .durable_transactions()
                .head()
                .meta
                .shard_placement()
                .registers_units()
            || lineage_of(self.store.as_ref(), database).await? != database
            || !self
                .durable_transactions()
                .head()
                .meta
                .ancestors()
                .is_empty()
        {
            return Ok(None);
        }
        self.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;
        let writer = self.authority()?;
        let mut admission = Admission::read(&self.options.memory)?;
        self.erasure_work().finish_owed_erasure().await?;
        let read = TransactState::anchored_receipt_read_key(&request.key, None, request.anchor);
        let (retry, _) = self
            .write_view()
            .durable_lookup(BTreeSet::from([read]), |state, reads| {
                state.has_adapter_receipt(reads, request)
            })
            .await?;
        let fence = HoldFence::new(request.logical_sha256()?, writer.epoch.0, captures);
        fence.open(self.store.as_ref(), database).await?;
        if retry {
            return Ok(Some((fence, request.clone(), admission)));
        }
        match self
            .capture_parked_family(&fence, &submit.erased_units(), &mut admission)
            .await
        {
            Ok(versions) => Ok(Some((
                fence,
                request.clone().with_hold_family(versions),
                admission,
            ))),
            Err(error) => {
                self.close_family_hold(&fence).await?;
                Err(error)
            }
        }
    }

    pub(in crate::multi) async fn close_family_hold(&self, fence: &HoldFence) -> Result<()> {
        fence
            .close(self.store.as_ref(), self.options.database)
            .await
    }

    async fn capture_parked_family(
        &self,
        fence: &HoldFence,
        units: &BTreeSet<Vec<u8>>,
        admission: &mut Admission,
    ) -> Result<Vec<rtdb_typed::submit::FamilyHoldVersion>> {
        let database = self.options.database;
        let store = self.store.as_ref();
        let log = &self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
        let mut captured = Vec::new();
        let mut visited = BTreeSet::new();
        let mut pending = vec![database];
        while let Some(member) = pending.pop() {
            if !visited.insert(member) {
                return Err(hold_fence::fenced());
            }
            let manifest = lineage::lineage(store, member).await?;
            let children = lineage::children(store, member).await?;
            if manifest.has_pending_child_edit()
                || manifest.edges.keys().any(|key| {
                    Uuid::try_parse(key).map_or(true, |child| !children.contains(&child))
                })
            {
                return Err(hold_fence::fenced());
            }
            pending.extend(children);
            if member == database {
                continue;
            }
            if lineage_of(store, member).await? != database {
                return Err(hold_fence::fenced());
            }
            let sibling = log.sibling(member);
            let observed = sibling.head().await.map_err(rtdb_log::log_error)?;
            sibling
                .check_head(&observed.value)
                .map_err(rtdb_log::log_error)?;
            let Head::Cold(_) = &observed.value else {
                return Err(hold_fence::fenced());
            };
            let root = ColdImage::of_cold_head(&observed.value)
                .ok_or_else(hold_fence::fenced)?
                .decode()?;
            let mut state = Committed::from_cold(
                member,
                &self.catalogs,
                self.options.adapter_receipt_retention,
                &root,
            )
            .await?;
            let head = state.transactions.head();
            if head.meta.shard_placement().registers_units()
                || head.meta.shard_placement().has_placed_owners()
                || !head.meta.hold_covered_by_current_definitions()
            {
                return Err(hold_fence::fenced());
            }
            let ancestors = head
                .meta
                .ancestors()
                .iter()
                .map(|ancestor| Uuid::from_bytes(ancestor.database_id))
                .collect();
            let chain = rtdb_maintenance::jobs::lineage_chain(
                self.options.domain_objects.as_ref(),
                member,
                ancestors,
            )
            .await?;
            let reader = ErasureReader::new(
                Arc::clone(&self.store),
                self.options.domain.clone(),
                member,
                self.options.masking_marks.clone(),
            );
            let masks = reader
                .refresh(
                    &chain,
                    self.options.erase_ledger_bytes,
                    AncestorMarks::Fresh,
                )
                .await?;
            let head = head.with_lineage_erasures(masks);
            state.transactions.rebase(head)?;
            let head = state.transactions.head();
            let (versions, _) = read_until(
                head,
                &self.buffers,
                admission,
                TransactState::staged_guard_reads(),
                |reads| state.transactions.hold_versions(reads, units),
            )
            .await?;
            if sibling.head().await.map_err(rtdb_log::log_error)?.version != observed.version {
                return Err(hold_fence::fenced());
            }
            captured.extend(versions);
        }
        fence.seal_capture(store, database, &visited).await?;
        Ok(captured)
    }
}
