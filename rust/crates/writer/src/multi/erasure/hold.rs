//! Collects a legal-hold cut while the family admission fence is open.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use logkeeper_contract::{EndCause, Head, Lsn};
use rtdb_fold_persisted::{
    catalog::{Admission, roots::Catalogs},
    ledger::erase_ledger::{AncestorMarks, ErasureReader, MaskingMarks},
    placed_roots::{ColdImage, ColdRoot, object_at, recovery::walk},
};
use rtdb_log::{
    DatabaseLog, FreshCut, FreshProbe,
    seat::Seat,
    segment_log::{SeatedLog, SegmentLog},
};
use rtdb_tx::{
    replay::{Committed, ReplayError},
    transact::{GuardedWrite, TransactState, read_until},
};
use rtdb_typed::submit::{FamilyHoldVersion, Mutation};
use rtdb_unit_store::crypt::{
    lineage::{
        self,
        hold_fence::{self, HoldFence},
    },
    lineage_secrets::lineage_of,
};
use rtdb_unit_store::{cache::BufferPool, unit_store::{LineageStore, UnitStore}};
use rtdb_value::{
    coord::WriterEpoch,
    error::{Kind, NotFoundKind, Result},
    unit_digest::UnitDigest,
};
use uuid::Uuid;

use crate::multi::{AppendAuthority, WriterCore};

/// Passive reader of the versions protected by a family hold.
pub struct FamilyCapture {
    database: Uuid,
    store: Arc<UnitStore>,
    domain_objects: Arc<UnitStore>,
    catalogs: Catalogs,
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    record_keys: crate::DomainRecordKeys,
    domain: String,
    units: LineageStore,
    adapter_receipt_retention: Duration,
    masking_marks: Option<MaskingMarks>,
    erase_ledger_bytes: u64,
    buffers: Arc<BufferPool>,
}

impl WriterCore {
    pub fn family_capture(&self) -> FamilyCapture {
        FamilyCapture {
            database: self.options.database,
            store: Arc::clone(&self.store),
            domain_objects: Arc::clone(&self.options.domain_objects),
            catalogs: self.catalogs.clone(),
            monotonic: Arc::clone(&self.options.monotonic),
            record_keys: self.options.record_keys.clone(),
            domain: self.options.domain.clone(),
            units: self.options.units.clone(),
            adapter_receipt_retention: self.options.adapter_receipt_retention,
            masking_marks: self.options.masking_marks.clone(),
            erase_ledger_bytes: self.options.erase_ledger_bytes,
            buffers: Arc::clone(&self.buffers),
        }
    }

    pub(in crate::multi) fn family_hold_mask_read(&self) -> Option<u64> {
        self.erasure_reader
            .mark()
            .newest(self.options.units.lineage().0)
    }

    pub fn family_hold_append_gate(&self, stream: Uuid) -> Option<hold_fence::AppendGate> {
        hold_fence::AppendGate::descendant(
            Arc::clone(&self.store),
            Uuid::from_bytes(self.options.units.lineage().0),
            self.options.database,
            stream,
        )
    }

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
        if self
            .durable_transactions()
            .head()
            .meta
            .shard_placement()
            .scopes_erasure()
        {
            return Ok(());
        }
        if let Some(fence) =
            HoldFence::previous_writer(self.store.as_ref(), self.options.database, writer.epoch.0)
                .await?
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
        let Some(units) = request.hold_units() else {
            return Ok(None);
        };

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
        self.erasure_work().finish_owed_erasure().await?;
        let read = TransactState::anchored_receipt_read_key(&request.key, None, request.anchor);
        let (retry, _) = self
            .write_view()
            .durable_lookup(BTreeSet::from([read]), |state, reads| {
                state.has_adapter_receipt(reads, request)
            })
            .await?;
        let head = self.durable_transactions().head();
        self.prepare_hold(request, head, units, retry, Some(self.authority()?))
            .await
            .map(Some)
    }

    /// The scoped decision captures the issuer's live owners at the granted predecessor.
    /// Home protects the descendants and the immutable pre-restore roots before dispatch.
    pub async fn prepare_scoped_family_hold(
        &self,
        request: &GuardedWrite,
        head: &rtdb_tx::transact::HeadState,
        units: BTreeSet<Vec<u8>>,
    ) -> Result<(HoldFence, GuardedWrite, Admission)> {
        if !head.meta.shard_placement().scopes_erasure()
            || !head.meta.ancestors().is_empty()
            || lineage_of(self.store.as_ref(), self.options.database).await?
                != self.options.database
        {
            return Err(hold_fence::fenced());
        }
        self.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;
        self.prepare_hold(request, head, units, false, None).await
    }

    async fn prepare_hold(
        &self,
        request: &GuardedWrite,
        head: &rtdb_tx::transact::HeadState,
        units: BTreeSet<Vec<u8>>,
        retry: bool,
        local_writer: Option<AppendAuthority>,
    ) -> Result<(HoldFence, GuardedWrite, Admission)> {
        let captures = request
            .adapter_submit()
            .ok_or_else(hold_fence::fenced)?
            .1
            .all_ops()
            .filter_map(|op| match op {
                Mutation::Erase(erase) => erase.hold.as_ref().map(|hold| {
                    (
                        hold.id.clone(),
                        erase
                            .units
                            .iter()
                            .map(|unit| UnitDigest::of(unit).0)
                            .collect(),
                    )
                }),
                _ => None,
            })
            .collect();
        let mut admission = Admission::read(&self.options.memory)?;
        let epoch = local_writer
            .or_else(|| self.seated_authority())
            .ok_or_else(rtdb_log::no_writer)?
            .epoch
            .0;
        let fence = HoldFence::new(request.logical_sha256()?, epoch, captures);
        fence
            .open(self.store.as_ref(), self.options.database)
            .await?;
        if retry {
            return Ok((fence, request.clone(), admission));
        }
        match self.family_capture()
            .capture_family(self, &fence, head, local_writer.is_some(), &units, &mut admission)
            .await
        {
            Ok(versions) => Ok((fence, request.clone().with_hold_family(versions), admission)),
            Err(error) => {
                self.close_family_hold(&fence).await?;
                Err(error)
            }
        }
    }

    pub async fn close_family_hold(&self, fence: &HoldFence) -> Result<()> {
        fence
            .close(self.store.as_ref(), self.options.database)
            .await
    }
}

impl FamilyCapture {
    /// The archive inputs are also used by the placed member's certified owner reader.
    pub fn archive_source(&self) -> crate::cut_evidence::ArchiveSource {
        crate::cut_evidence::ArchiveSource {
            store: Arc::clone(&self.store),
            domain: self.domain.clone(),
            units: self.units.clone(),
        }
    }

    async fn capture_family(
        &self,
        core: &WriterCore,
        fence: &HoldFence,
        issuer: &rtdb_tx::transact::HeadState,
        capture_issuer: bool,
        units: &BTreeSet<Vec<u8>>,
        admission: &mut Admission,
    ) -> Result<Vec<FamilyHoldVersion>> {
        let database = self.database;
        let store = self.store.as_ref();
        let log = &core.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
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
                let head = with_capture_masks(issuer, &core.erasure_reader.current());
                self.capture_undone_cuts(member, &head, units, admission, &mut captured)
                    .await?;
                if capture_issuer {
                    self.capture_hold_head(&head, units, admission, &mut captured)
                        .await?;
                }
                continue;
            }
            if lineage_of(store, member).await? != database {
                return Err(hold_fence::fenced());
            }
            let sibling = family_member_address(log.sibling(member)).await?;
            let (state, reader_log) = self.read_family_member(sibling, database).await?;
            let head = state.transactions.head();
            let ancestors = head
                .meta
                .ancestors()
                .iter()
                .map(|ancestor| Uuid::from_bytes(ancestor.database_id))
                .collect();
            let chain = rtdb_maintenance::jobs::lineage_chain(
                self.domain_objects.as_ref(),
                member,
                ancestors,
            )
            .await?;
            let reader = ErasureReader::new(
                Arc::clone(&self.store),
                self.domain.clone(),
                member,
                self.masking_marks.clone(),
            );
            let masks = reader
                .refresh(
                    &chain,
                    self.erase_ledger_bytes,
                    AncestorMarks::Fresh,
                )
                .await?;
            let head = with_capture_masks(head, &masks);
            self.capture_undone_cuts(member, &head, units, admission, &mut captured)
                .await?;
            if !head.meta.shard_placement().held_by_home() {
                let reader_log = reader_log.as_ref().ok_or_else(hold_fence::fenced)?;
                let owners = core
                    .plane()
                    .family_hold_owner_heads(core, reader_log, &head, state.head)
                    .await?;
                for owner in owners {
                    self.capture_hold_head(
                        &with_capture_masks(&owner, &masks),
                        units,
                        admission,
                        &mut captured,
                    )
                    .await?;
                }
            }
            self.capture_hold_head(&head, units, admission, &mut captured)
                .await?;
        }
        fence.seal_capture(store, database, &visited).await?;
        Ok(captured)
    }

    pub async fn capture_undone_cuts(
        &self,
        member: Uuid,
        head: &rtdb_tx::transact::HeadState,
        units: &BTreeSet<Vec<u8>>,
        admission: &mut Admission,
        captured: &mut Vec<FamilyHoldVersion>,
    ) -> Result<()> {
        let masks = head.snapshot().lineage_erasures();
        let mut previous = None;
        for restore in head.meta.restores() {
            if restore.previous_marker != previous {
                return Err(hold_fence::fenced());
            }
            previous = Some(restore.at);
            let image = object_at(self.store.as_ref(), member, Lsn(restore.through))
                .await
                .map_err(|error| {
                    if error.is(&Kind::NotFound(NotFoundKind::MissingObject)) {
                        hold_fence::fenced()
                    } else {
                        error
                    }
                })?;
            let ColdRoot::Root(root) = image.decode()? else {
                return Err(hold_fence::fenced());
            };
            if root.through.0 != restore.through
                || root.root_publish.root != restore.root
                || root.root_publish.frontier.0 >= restore.at
            {
                return Err(hold_fence::fenced());
            }
            let object = rtdb_fold_persisted::catalog::roots::root(member, &root.root_publish);
            let before = rtdb_fold_persisted::catalog::roots::open(
                object,
                &root.root_publish,
                &self.catalogs,
            )
            .await?;
            if before.meta.last_restore_marker().map(|marker| marker.0) != restore.previous_marker {
                return Err(hold_fence::fenced());
            }
            let mut undone = Vec::new();
            self.capture_hold_head(
                &with_capture_masks(&before, masks),
                units,
                admission,
                &mut undone,
            )
            .await?;
            let placement = before.meta.shard_placement();
            for shard in placement.independent_streams().map(|(shard, _)| shard) {
                let listed = before
                    .catalog()
                    .shard_roots()
                    .iter()
                    .find(|listed| listed.shard == shard)
                    .ok_or_else(hold_fence::fenced)?;
                if listed.frontier.0 >= restore.at
                    || listed.frontier.0 < placement.trail_floor()
                    || placement
                        .changes(listed.frontier.0, placement.version())
                        .iter()
                        .any(|change| change.to.shard == shard || change.from.contains(&shard))
                    || placement.last_grant(shard).is_some_and(|grant| {
                        grant > listed.frontier.0.max(placement.fenced_through(shard))
                    })
                {
                    return Err(hold_fence::fenced());
                }
                let owner = before.shard_root_head(listed).await?;
                self.capture_hold_head(
                    &with_capture_masks(&owner, masks),
                    units,
                    admission,
                    &mut undone,
                )
                .await?;
            }
            // Copies below the rewind cut belong to the surviving incarnation.
            captured.extend(undone.into_iter().filter(|version| {
                restore.position < version.source.version.version
                    && version.source.version.version < restore.at
            }));
        }
        Ok(())
    }

    async fn capture_hold_head(
        &self,
        head: &rtdb_tx::transact::HeadState,
        units: &BTreeSet<Vec<u8>>,
        admission: &mut Admission,
        captured: &mut Vec<FamilyHoldVersion>,
    ) -> Result<()> {
        captured.extend(
            rtdb_tx::transact::retained_hold_versions(head, &self.buffers, admission, units)
                .await?,
        );
        Ok(())
    }

    async fn read_family_member(
        &self,
        log: DatabaseLog,
        founder: Uuid,
    ) -> Result<(Committed, Option<SegmentLog>)> {
        let (head, epoch, through) = settled_family_cut(self.store.as_ref(), &log).await?;
        let member = log.database();
        let (image, reader) = match &head {
            Head::Cold(_) => (
                ColdImage::of_cold_head(&head).ok_or_else(hold_fence::fenced)?,
                None,
            ),
            Head::Hot { .. } => {
                let segment = head.segment().ok_or_else(hold_fence::fenced)?;
                let (image, tail) = walk(&log, self.store.as_ref(), &segment).await?;
                let monotonic = Arc::clone(&self.monotonic);
                let reader = SegmentLog::new(member)
                    .with_record_protection(Arc::new(
                        self.record_keys.protection(member, founder),
                    ))
                    .seated(SeatedLog {
                        log,
                        writer: Arc::new(Seat::reading(segment, tail, move || {
                            monotonic.now().into_std()
                        })),
                        epoch: WriterEpoch(epoch),
                        witnessed: Arc::new(rtdb_log::WitnessedTime::new()),
                    });
                (image, Some(reader))
            }
            Head::End { .. } => return Err(hold_fence::fenced()),
        };
        let mut state = Committed::from_cold(
            member,
            &self.catalogs,
            self.adapter_receipt_retention,
            &image.decode()?,
        )
        .await?;
        if let Some(reader) = &reader {
            state = Committed::read_through(
                reader,
                &self.catalogs,
                self.adapter_receipt_retention,
                through,
                Some(state),
            )
            .await
            .map_err(|error| match error {
                ReplayError::Regressed(error) | ReplayError::Failed { error, .. } => error,
            })?;
        }
        if state.head != through {
            return Err(hold_fence::fenced());
        }
        Ok((state, reader))
    }
}

fn with_capture_masks(
    head: &rtdb_tx::transact::HeadState,
    masks: &rtdb_fold_core::erasure::LineageErasures,
) -> rtdb_tx::transact::HeadState {
    let mut combined = masks.clone();
    combined.extend(head.snapshot().lineage_erasures());
    head.with_lineage_erasures(Arc::new(combined))
}

async fn family_member_address(mut log: DatabaseLog) -> Result<DatabaseLog> {
    let mut previous = None;
    loop {
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        log.check_head(&observed.value)
            .map_err(rtdb_log::log_error)?;
        if previous.is_some_and(|version| version >= observed.version) {
            return Err(hold_fence::fenced());
        }
        let Head::End {
            cause: EndCause::Moved { to, .. },
            ..
        } = observed.value
        else {
            return Ok(log);
        };
        if to.1 != log.db.db || to.0 == log.db.pool {
            return Err(hold_fence::fenced());
        }
        previous = Some(observed.version);
        log.db.pool = to.0;
    }
}

/// A fresh quorum position covers any potentially admitted append in the current tenure.
/// A newer installed tenure (or a parked cut) fixes the prefix of every preceding writer.
pub async fn settled_family_cut(
    store: &rtdb_unit_store::unit_store::UnitStore,
    log: &DatabaseLog,
) -> Result<(Head, u64, Lsn)> {
    let claims = hold_fence::append_claims(store, log.database()).await?;
    let (observed, epoch) = log.head_with_epoch().await.map_err(rtdb_log::log_error)?;
    log.check_head(&observed.value)
        .map_err(rtdb_log::log_error)?;
    let fresh = FreshProbe::new(log.clone()).cut().await?;
    let through = fresh.position();
    let protected = match (&observed.value, fresh) {
        (Head::Cold(image), FreshCut::Cold { .. }) => image.cut.through == through,
        (head @ Head::Hot { .. }, FreshCut::Hot { segment, .. }) => {
            head.segment().is_some_and(|own| own.id == segment)
                && claims.into_iter().all(|(admitted, last)| {
                    last <= through.0 || (log.scoped_heads.is_some() && admitted < epoch)
                })
        }
        _ => false,
    };
    if !protected {
        return Err(hold_fence::fenced());
    }
    Ok((observed.value, epoch, through))
}
