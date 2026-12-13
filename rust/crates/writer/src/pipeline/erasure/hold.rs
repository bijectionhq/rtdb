//! Collects a legal-hold cut while the family admission fence is open.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use logkeeper_contract::{Head, Lsn, Refusal};
use rtdb_fold_persisted::{
    catalog::{Admission, roots::Catalogs},
    ledger::erase_ledger::{AncestorMarks, ErasureReader, MaskingMarks},
    durable_roots::{ColdImage, ColdRoot, object_at, recovery::walk, retained::RegisteredRetainedRoot},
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
use rtdb_format::log_record::shard::{FreezeAttempt, ShardId};
use rtdb_typed::submit::{FamilyHoldVersion, Mutation};
use rtdb_unit_store::crypt::{
    lineage::{
        self,
        hold_fence::{self, Closes, FenceInstance, FencePhase, HoldFence, HoldGate, HoldLease, HoldLeaseState, HoldMarks, HoldOpen, RestoreParty},
    },
    lineage_secrets::lineage_of,
};
use rtdb_unit_store::{cache::BufferPool, unit_store::{LineageStore, UnitStore}};
use rtdb_value::{
    coord::{Version, WriterEpoch},
    error::{Kind, NotFoundKind, Result},
    unit_digest::UnitDigest,
};
use uuid::Uuid;

use crate::pipeline::{AppendAuthority, WriterCore};

/// Passive reader of the versions protected by a family hold (§2.10-H.2.1). It holds no writer borrow, so a coordinator lane
/// holds one as its `HoldCapturePort` beside its peer reads, in the writer's process or on a seat of
/// another node (H.15.9). It keeps no per-member state: each capture opens every member's readers, under that member's own
/// record protection, and drops them after.
#[derive(Clone)]
pub struct FamilyCapture {
    database: Uuid,
    store: Arc<UnitStore>,
    domain_objects: Arc<UnitStore>,
    catalogs: Catalogs,
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    wall: Arc<dyn rtdb_effects::WallClock>,
    record_keys: crate::DomainRecordKeys,
    domain: String,
    units: LineageStore,
    adapter_receipt_retention: Duration,
    masking_marks: Option<MaskingMarks>,
    erase_ledger_bytes: u64,
    buffers: Arc<BufferPool>,
    /// The pool's due set, through which a stalled stream's takeover is requested (§2.10-H.19 G6).
    due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    /// The issuer's log: each family member's log is its sibling.
    log: Option<DatabaseLog>,
    /// The issuer's own log as its writer or reader holds it: a placed issuer's undone incarnations are read through it.
    home_log: SegmentLog,
    /// The issuer's ledgers, whose closures its own undone intervals are read under.
    erasure_reader: Arc<ErasureReader>,
    hold_lease: Duration,
    /// The shard runtime's readers of a placed member's owners (§2.10-H.3).
    plane: Arc<dyn crate::pipeline::plane::Plane>,
    owner_pools: Option<Arc<dyn crate::OwnerPoolResolver>>,
    unpublished_bytes: u64,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
}

impl WriterCore {
    pub fn family_capture(&self) -> FamilyCapture {
        FamilyCapture {
            database: self.options.database,
            store: Arc::clone(&self.store),
            domain_objects: Arc::clone(&self.options.domain_objects),
            catalogs: self.catalogs.clone(),
            monotonic: Arc::clone(&self.options.monotonic),
            wall: Arc::clone(&self.options.wall),
            record_keys: self.options.record_keys.clone(),
            domain: self.options.domain.clone(),
            units: self.options.units.clone(),
            adapter_receipt_retention: self.options.adapter_receipt_retention,
            masking_marks: self.options.masking_marks.clone(),
            erase_ledger_bytes: self.options.erase_ledger_bytes,
            buffers: Arc::clone(&self.buffers),
            due_reporter: self.options.due_reporter.clone(),
            log: self.db_log.seat().map(|seat| seat.log.clone())
                .or_else(|| self.seat.fresh.as_ref().map(|fresh| fresh.log().clone())),
            home_log: self.db_log.clone(),
            erasure_reader: Arc::clone(&self.erasure_reader),
            hold_lease: self.options.hold_lease,
            plane: Arc::clone(&self.options.plane),
            owner_pools: self.owner_pool_resolver().cloned(),
            unpublished_bytes: self.options.limits.unpublished_bytes,
            memory: Arc::clone(&self.options.memory),
        }
    }

    /// Every ledger of the chain as the decision's closure read it (§2.10-H.17.2(1), H.19 G8).
    pub(in crate::pipeline) fn family_hold_mask_read(&self) -> rtdb_fold_core::erasure::LedgerMark {
        self.erasure_reader.mark()
    }

    /// The family lineage: the founder's id, constant for the family's life, which keys its fence slot and every
    /// lease whatever member issues (H.17).
    pub fn family_lineage(&self) -> Uuid {
        Uuid::from_bytes(self.options.units.lineage().0)
    }

    /// This member's strict ancestors from its birth record: the only issuers whose fence instances gate it (H.19 G2).
    pub fn family_ancestors(&self) -> Vec<Uuid> {
        self.durable_transactions().head().meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()
    }

    /// The gate of one of this member's streams, gated by its strict ancestors (H.19 G2, G8).
    pub fn family_hold_gate(&self, stream: Uuid, epoch: u64, head: Lsn) -> Option<Arc<HoldGate>> {
        let ancestors = self.family_ancestors();
        descendant_hold_gate(
            Arc::clone(&self.store), self.options.domain.clone(), self.options.masking_marks.clone(),
            self.options.erase_ledger_bytes, self.family_lineage(), self.options.database, ancestors, stream, epoch, head,
            self.options.hold_lease,
        )
    }

    pub fn seated_hold_gate(&self) -> Option<Arc<HoldGate>> {
        self.write_state.writer.as_ref().and_then(|writer| writer.hold_gate.clone())
    }

    /// A restore or rewind of this database (§2.10-H.19 G10, U13). A descendant's is refused while an ancestor's instance gates it
    /// (its gate, H.1.1). At an issuer, it takes the virtual party `HOLD(lineage)` in the family's hold queue, FIFO with every
    /// issuer's holds (U6), the same CAS a hold create is admitted by, at N = 1 and placed alike: no restore lands between a
    /// hold's snapshot and its decision, so the snapshot's undone intervals stay exact through `v`. It waits for a standing hold
    /// with `HOLD_POLL` backoff, waking that hold's issuer's due, up to 2·L, then gives its place up and answers retryably.
    pub async fn take_restore_hold_party(&self) -> Result<RestoreHoldParty> {
        if let Some(seat) = self.db_log.seat() {
            seat.log.require_escrow_rewind().await?;
        }
        if let Some(gate) = self.seated_hold_gate() {
            gate.admits_restore().await?;
        }
        let (store, family, issuer) = (Arc::clone(&self.store), self.family_lineage(), self.options.database);
        let until = tokio::time::Instant::now() + self.options.hold_lease.saturating_mul(2);
        let mut pause = None;
        loop {
            match HoldFence::take_restore_party(store.as_ref(), family, issuer, || self.options.wall.now().as_micros()).await {
                Ok(RestoreParty::Taken) => return Ok(RestoreHoldParty { store, family, issuer }),
                Ok(RestoreParty::Busy { issuer: standing }) => {
                    if let Some(dues) = &self.options.due_reporter
                        && let Err(error) = dues.arm_hold_fence_close(crate::due::HoldFenceClose(standing)).await
                    {
                        tracing::warn!(code = %error.code, issuer = %standing, "A restore did not wake the standing hold's issuer");
                    }
                }
                Err(error) if error.code == rtdb_store::errors::CONTENDED => {}
                Err(error) => {
                    if let Err(release) = HoldFence::release_restore_party(store.as_ref(), family, issuer).await {
                        tracing::warn!(code = %release.code, %issuer, "Could not release a failed restore's family party");
                    }
                    return Err(error);
                }
            }
            if tokio::time::Instant::now() >= until {
                HoldFence::release_restore_party(store.as_ref(), family, issuer).await?;
                return Err(hold_fence::restore_hold_busy());
            }
            let next = hold_fence::hold_poll(pause);
            pause = Some(next);
            tokio::time::sleep(next).await;
        }
    }

    pub(in crate::pipeline) async fn settle_previous_family_hold(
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
        // §2.10-H.19 G10: a restore of this database's predecessor that died left its `HOLD(lineage)`; no restore runs beside a
        // seat opening.
        HoldFence::release_restore_party(self.store.as_ref(), self.family_lineage(), self.options.database).await?;
        if let Some(fence) = HoldFence::previous_writer(
            self.store.as_ref(), self.family_lineage(), self.options.database, writer.epoch.0,
        ).await? {
            // H.19 G4: the same choice the stopped writer made, from the log. Its hold erase committed when it left the entry
            // it owes: the hold becomes the publication of that mark in one CAS, which `finish_owed_erasure` then drives (or
            // releases, its mark already published). Otherwise the instance is removed.
            if let Some(position) = self.state().transactions.owed_notice().map(|owed| owed.at().0) {
                fence.publish_hold(self.store.as_ref(), |phase| phase.is_hold(), position).await?;
            }
            self.close_family_hold(&fence).await?;
        }
        Ok(())
    }

    /// Opens the fence and reads the family's retained versions before the issuer decides its mask.
    pub(in crate::pipeline) async fn prepare_family_hold(
        &mut self,
        request: &GuardedWrite,
    ) -> Result<Option<(HoldFence, GuardedWrite, Admission)>> {
        let Some(units) = request.hold_units() else {
            return Ok(None);
        };

        // A fork issues as the founder does (H.17, H.19 G2): its instance takes the family's one slot, and its own streams
        // are never gated by it nor in its worklist.
        if self.is_sharded()
            || self
                .durable_transactions()
                .head()
                .meta
                .shard_placement()
                .registers_units()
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
        self.prepare_hold(request, head, units, retry, self.authority()?)
            .await
            .map(Some)
    }

    /// The N = 1 issuer's hold (H.1.5, H.15.8): its instance names no coordinator and no ticket, moves Arming → Capturing →
    /// Captured, and after the local commit at v becomes the publication of v's mark (H.19 G4).
    async fn prepare_hold(
        &self,
        request: &GuardedWrite,
        head: &rtdb_tx::transact::HeadState,
        units: BTreeSet<Vec<u8>>,
        retry: bool,
        local_writer: AppendAuthority,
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
        // §2.10-H.19 G10: at N = 1 the writer holds the database for a whole restore, so a restore waiter of its own standing now was
        // left by a restorer that died; the hold takes the family's party in its stead.
        HoldFence::release_restore_party(self.store.as_ref(), self.family_lineage(), self.options.database).await?;
        let attempt = FreezeAttempt { coordinator: ShardId::HOME, epoch: local_writer.epoch.0, h: 0 };
        let fence = HoldFence::hold(self.family_lineage(), self.options.database, request.logical_sha256()?, attempt, captures);
        // H.8: the instance is written before any member's lease is read, and the walk below is the one
        // post-create re-scan of the registry (H.19 G7). Another hold of the family is an ordinary retry (H.19 U6).
        let instance = match fence
            .open_hold(self.store.as_ref(), Vec::new(), None, None, || self.options.wall.now().as_micros())
            .await?
        {
            HoldOpen::Opened(instance) => instance,
            HoldOpen::Wait { .. } | HoldOpen::Busy { .. } => return Err(hold_fence::hold_busy()),
        };
        if retry {
            return Ok((fence, request.clone(), admission));
        }
        match self.family_capture()
            .capture_family(&fence, &instance, head, true, &units, &mut admission)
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
        fence.close(self.store.as_ref()).await
    }
}

/// A restore's hold of `HOLD(lineage)` (§2.10-H.19 G10): released once the restore ended, landed or not.
#[must_use = "a restore releases the family's hold party once it ends"]
pub struct RestoreHoldParty {
    store: Arc<UnitStore>,
    family: Uuid,
    issuer: Uuid,
}

impl RestoreHoldParty {
    /// Gives the party up. One that cannot be written is left to the issuer's own serialized actor, its `HoldFenceClose` firing or
    /// its next hold or seat open ([`HoldFence::release_restore_party`]).
    pub async fn release(self) {
        if let Err(error) = HoldFence::release_restore_party(self.store.as_ref(), self.family, self.issuer).await {
            tracing::warn!(code = %error.code, issuer = %self.issuer, "A restore left its legal-hold party to its issuer's next firing");
        }
    }
}

impl FamilyCapture {
    /// Opens the hold with the injected civil clock for the fence's queue expiry (H.19 U6).
    pub async fn open_coordinated_hold(
        &self, fence: &HoldFence, coordinator: (ShardId, u64), ticket: (u64, u64),
    ) -> Result<HoldOpen> {
        fence.open_hold(self.store.as_ref(), Vec::new(), Some(coordinator), Some(ticket), || {
            self.wall.now().as_micros()
        }).await
    }

    pub fn store(&self) -> &Arc<UnitStore> { &self.store }

    /// The largest record the issuer's log names (`SegmentLog::max_record_bytes`), which bounds a legal hold's inline copies and
    /// each pre-copy batch at half of it (§2.10-H.15.7, H.15.11); `None` while the log is unseated.
    pub fn record_limit(&self) -> Option<usize> { self.home_log.max_record_bytes() }

    /// The issuing database.
    pub fn database(&self) -> Uuid { self.database }

    /// The family lineage, which keys the family's one fence slot (H.17).
    pub fn family(&self) -> Uuid { Uuid::from_bytes(self.units.lineage().0) }

    pub fn domain(&self) -> &str { &self.domain }

    pub fn units(&self) -> &LineageStore { &self.units }

    pub fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic> { Arc::clone(&self.monotonic) }

    pub fn owner_pool_resolver(&self) -> Option<&Arc<dyn crate::OwnerPoolResolver>> { self.owner_pools.as_ref() }

    pub fn unpublished_bytes(&self) -> u64 { self.unpublished_bytes }

    pub fn erase_ledger_bytes(&self) -> u64 { self.erase_ledger_bytes }

    pub fn buffers(&self) -> Arc<BufferPool> { Arc::clone(&self.buffers) }

    pub fn memory(&self) -> &Arc<rtdb_budget::memory::MemoryBudget> { &self.memory }

    pub fn hold_lease(&self) -> Duration { self.hold_lease }

    /// A placed coordinator's capture of a hold instance, inside its turn after the freeze landed (§2.10-H.2.2): every strict
    /// descendant settled and captured at its settled cut, and the issuer's undone intervals (HC5′, H.19 G10), the instance
    /// moving Arming → Capturing → Captured. The issuer's live owners are captured at the grant, inside the `Xact` (H.2.4).
    pub async fn capture_descendants(
        &self, fence: &HoldFence, instance: &FenceInstance, issuer: &rtdb_tx::transact::HeadState, units: &BTreeSet<Vec<u8>>,
    ) -> Result<Vec<FamilyHoldVersion>> {
        let mut admission = Admission::read(&self.memory)?;
        self.capture_family(fence, instance, issuer, false, units, &mut admission).await
    }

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
        fence: &HoldFence,
        instance: &FenceInstance,
        issuer: &rtdb_tx::transact::HeadState,
        capture_issuer: bool,
        units: &BTreeSet<Vec<u8>>,
        admission: &mut Admission,
    ) -> Result<Vec<FamilyHoldVersion>> {
        let database = self.database;
        let store = self.store.as_ref();
        let log = self.log.as_ref().ok_or_else(rtdb_log::no_writer)?;
        if !fence.advance(store, |phase| *phase == FencePhase::Arming, FencePhase::Capturing).await? {
            return Err(hold_fence::fenced());
        }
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
                let head = with_capture_masks(issuer, &self.erasure_reader.current());
                self.capture_undone_cuts(member, &head, Some(&self.home_log), units, admission, &mut captured)
                    .await?;
                // §2.10-H.2.4, H.14, H.15.0: a placed issuer's givers, immutable below their `Place`, are captured with the
                // descendants before the allocation; its live owners are read at the grant, under the `Xact`'s X1 holds.
                if !capture_issuer && !head.meta.shard_placement().held_by_home() {
                    for giver in self.plane.family_hold_giver_heads(self, &self.home_log, &head).await? {
                        self.capture_hold_head(&with_capture_masks(&giver, &self.erasure_reader.current()), units, admission, &mut captured)
                            .await?;
                    }
                }
                if capture_issuer {
                    self.capture_hold_head(&head, units, admission, &mut captured)
                        .await?;
                }
                continue;
            }
            if lineage_of(store, member).await? != fence.family() {
                return Err(hold_fence::fenced());
            }
            let sibling = family_member_address(log.sibling(member)).await?;
            let (state, reader_log) = self.read_family_member(sibling, fence.family(), instance, self.hold_lease).await?;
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
            // H.19 G10: every settled member's undone intervals, over its retained history at its settled cut.
            self.capture_undone_cuts(member, &head, reader_log.as_ref(), units, admission, &mut captured)
                .await?;
            if !head.meta.shard_placement().held_by_home() {
                let reader_log = reader_log.as_ref().ok_or_else(hold_fence::fenced)?;
                let owners = self
                    .plane
                    .family_hold_owner_heads(self, reader_log, &head, state.head, instance)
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
        fence.seal_capture(store).await?;
        Ok(captured)
    }

    /// The versions of held units in every interval a restore of `member` undid (HC5′, §2.10-H.19 G10). An undone incarnation
    /// that placed owners is read through `placed`, the member's Home log, by the certified owner reader (§2.10-H.3).
    #[allow(clippy::too_many_arguments)]
    pub async fn capture_undone_cuts(
        &self,
        member: Uuid,
        head: &rtdb_tx::transact::HeadState,
        placed: Option<&SegmentLog>,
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
            // H.19 G10: an undone incarnation that placed owners is read by the certified owner reader at the cut below
            // its restore (§2.10-H.3), never from the owner roots its root lists.
            if !before.meta.shard_placement().held_by_home() {
                let placed = placed.ok_or_else(hold_fence::fenced)?;
                let owners = self.plane
                    .family_hold_undone_owner_heads(self, placed, &before, Lsn(restore.through), Version(restore.at))
                    .await?;
                for owner in owners {
                    self.capture_hold_head(&with_capture_masks(&owner, masks), units, admission, &mut undone).await?;
                }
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
        family: Uuid,
        instance: &FenceInstance,
        interval: Duration,
    ) -> Result<(Committed, Option<SegmentLog>)> {
        let takeover = StreamTakeover::Wake(self.due_reporter.as_deref());
        let settled = settle_stream(self.store.as_ref(), family, instance, &log, interval, takeover).await?;
        match settled {
            SettledStream::Head { head, epoch, through } => self.read_settled_member(log, family, head, epoch, through).await,
            // H.19 G11 step 3: a pending private rewind settled by its fenced segment is captured from its base, whether or not
            // the rewind landed and whether or when it is exposed; never waiting on exposure or on the restorer.
            SettledStream::PrivateRewind { base, .. } => Ok((self.read_restore_base(log.database(), &base).await?, None)),
        }
    }

    /// H.19 G11 step 3: the parked base of `member`'s pending private rewind, opened at the registered retained root
    /// `open_restore_base` required. A rewind re-exposes only versions retained there, so its full retained history of held
    /// units, undone intervals included (G10), is a superset of both outcomes of the rewind.
    async fn read_restore_base(&self, member: Uuid, base: &Head) -> Result<Committed> {
        let image = ColdImage::of_cold_head(base).ok_or_else(hold_fence::fenced)?;
        let cold = image.decode()?;
        if let ColdRoot::Root(root) = &cold {
            RegisteredRetainedRoot::require(
                self.store.as_ref(), member, Lsn(root.root_publish.through.0), root.root_publish.root,
            ).await?;
        }
        Committed::from_cold(member, &self.catalogs, self.adapter_receipt_retention, &cold).await
    }

    /// H.16, H.15.2: settles every stream of each strict descendant of `issuer` for `instance`, found by one registry
    /// walk after the instance was added (H.19 G7). The issuer's own streams are never in its own worklist (H.19 G2).
    pub async fn settle_subtree(&self, issuer: Uuid, instance: &FenceInstance) -> Result<()> {
        let store = self.store.as_ref();
        let family = Uuid::from_bytes(self.units.lineage().0);
        let log = self.log.as_ref().ok_or_else(rtdb_log::no_writer)?;
        let mut visited = BTreeSet::new();
        let mut pending: Vec<Uuid> = lineage::children(store, issuer).await?.into_iter().collect();
        while let Some(member) = pending.pop() {
            if !visited.insert(member) {
                continue;
            }
            pending.extend(lineage::children(store, member).await?);
            let sibling = family_member_address(log.sibling(member)).await?;
            let takeover = StreamTakeover::Wake(self.due_reporter.as_deref());
            let settled = settle_stream(store, family, instance, &sibling, self.hold_lease, takeover).await?;
            // A pending rewind's fenced segment, an ended log: no stream of the member appends.
            let SettledStream::Head { head, epoch, through } = settled else { continue };
            if matches!(head, Head::End { .. }) {
                continue;
            }
            let (state, reader_log) = self.read_settled_member(sibling, family, head, epoch, through).await?;
            let head = state.transactions.head();
            if !head.meta.shard_placement().held_by_home() {
                let reader_log = reader_log.as_ref().ok_or_else(hold_fence::fenced)?;
                self.plane.family_hold_settle_owners(self, reader_log, head, instance).await?;
            }
        }
        Ok(())
    }

    async fn read_settled_member(
        &self, log: DatabaseLog, family: Uuid, head: Head, epoch: u64, through: Lsn,
    ) -> Result<(Committed, Option<SegmentLog>)> {
        let member = log.database();
        let (image, mut reader) = match &head {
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
                        self.record_keys.protection(member, family),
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
        if let Some(log) = reader.as_mut() {
            let protection = self.record_keys.protection(member, family);
            if let Some(agreement) = self.plane.frame_agreement(&state.transactions.head().meta) {
                *log = log.clone().with_record_protection(Arc::new(protection.with_agreement(agreement)));
            }
            state = match Committed::read_through(log, &self.catalogs, self.adapter_receipt_retention, through, Some(state), self.plane.placed_replay()).await {
                Err(ReplayError::Extension { at, through, kind, resume }) => {
                    let agreement = self.plane.frame_agreement(&resume.transactions.head().meta)
                        .ok_or_else(|| kind.anomaly())?;
                    *log = log.clone().with_record_protection(Arc::new(protection.with_agreement(agreement)));
                    self.plane.continue_replay(log, &self.catalogs, self.adapter_receipt_retention, at, through, kind, *resume).await
                }
                result => result,
            }.map_err(ReplayError::into_anomaly)?;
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
    let observed = log.head().await.map_err(rtdb_log::log_error)?;
    log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
    log.db.pool = observed.pool;
    Ok(log)
}

/// Each strict ancestor's published masking mark and, once it moved, its ledger's closures (H.19 G8).
struct AncestorLedgers {
    store: Arc<UnitStore>,
    domain: String,
    marks: Option<MaskingMarks>,
    limit: u64,
}

#[async_trait::async_trait]
impl HoldMarks for AncestorLedgers {
    async fn mark(&self, ancestor: Uuid) -> Result<Option<u64>> {
        match &self.marks {
            Some(marks) => Ok(marks.read(ancestor).await?.erase),
            None => Ok(rtdb_fold_persisted::ledger::erase_ledger::mark(self.store.as_ref(), &self.domain, &[ancestor]).await?
                .newest(ancestor.into_bytes())),
        }
    }

    async fn closes(&self, ancestor: Uuid, _mark: Option<u64>) -> Result<Closes> {
        // The ledger read at or past `mark`: a later mark only closes more, which refuses more.
        let reader = ErasureReader::new(Arc::clone(&self.store), self.domain.clone(), ancestor, self.marks.clone());
        let masks = reader.refresh(&[ancestor], self.limit, AncestorMarks::Fresh).await?;
        Ok(Arc::new(move |unit| masks.closes(unit)))
    }

    fn unit_erased(&self) -> rtdb_value::error::Anomaly {
        rtdb_value::error::Anomaly::from_code(rtdb_fold_persisted::errors::UNIT_ERASED_SINCE_DECISION,
            "A unit this group writes was erased after its decision")
    }
}

/// The gate of a member's stream (H.1.2); `None` for the family founder (H.19 G2).
#[allow(clippy::too_many_arguments)]
pub fn descendant_hold_gate(
    store: Arc<UnitStore>, domain: String, marks: Option<MaskingMarks>, limit: u64, family: Uuid, member: Uuid,
    ancestors: Vec<Uuid>, stream: Uuid, epoch: u64, head: Lsn, interval: Duration,
) -> Option<Arc<HoldGate>> {
    let ledgers = Arc::new(AncestorLedgers { store: Arc::clone(&store), domain, marks, limit });
    HoldGate::descendant(store, family, member, ancestors, stream, epoch, head, interval, ledgers)
}

/// `HOLD_ARM_WAIT` = 2·L + X8 (H.15.11).
pub fn hold_arm_wait(interval: Duration) -> Duration {
    interval.saturating_mul(2) + crate::erasure::HOLD_XACT_WAIT
}

/// What a takeover adds to a settle's bound (H.19 G6): X8 for the stalled tenure's last frames, and one seat failover,
/// which a successor's seal and its first lease open complete within 2·L.
pub fn hold_takeover_wait(interval: Duration) -> Duration {
    interval.saturating_mul(2) + crate::erasure::HOLD_XACT_WAIT
}

/// Who replaces a writer whose lease outlived `HOLD_ARM_WAIT` (§2.10-H.19 G6).
#[derive(Clone, Copy)]
pub enum StreamTakeover<'a> {
    /// An N = 1 member's or a placed member's Home stream: the pool's failover wake seats a successor, whose seal fences
    /// the old tenure in Logkeeper. `None` where this writer reports no dues; the settle then waits out its bound.
    Wake(Option<&'a dyn crate::due::DueReporter>),
    /// A placed owner stream: the member Home's owner failover is the takeover, and nothing is asked here.
    OwnerFailover,
}

/// A settle that outlived `HOLD_ARM_WAIT` plus its takeover: H.2.6, cause `TakeoverBlocked`, retried by the erase.
fn takeover_blocked() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ErasureFenced).code(),
        "A family member's stream outlived its hold lease and no successor seat took it over (TakeoverBlocked)")
}

/// A capture that cannot complete (§2.10-H.2.6, `hold-capture-blocked`), naming its `cause`: retryable, so the erase waits and
/// asks again; never a mask over an uncaptured version.
pub fn capture_blocked(cause: &'static str) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ErasureFenced).code(),
        "A legal hold's capture cannot complete yet (hold-capture-blocked)")
        .with_context("cause", cause.into())
}

/// A stream settled for an instance (HG3′).
pub enum SettledStream {
    /// No version of the instance's held units lands on the stream above `through`, the fresh keeper cut of `head`.
    Head { head: Head, epoch: u64, through: Lsn },
    /// A pending private rewind whose working segment is fenced at `through`, or not yet started; `base` is the parked
    /// predecessor whose retained root the capture reads (H.19 G11).
    PrivateRewind { base: Head, through: Lsn },
}

/// HG3′ (H.1.2, H.8, H.19 G1, G11): the instance is already in the slot, so the lease is read before the keeper cut.
/// Settled iff (a) no lease, (b) `Ended` through its last, (c) `Open` having seen a generation at or after the
/// instance's add, through its sent extent, or (d) a newer tenure, a `Cold` or `End` head, or a fenced private
/// segment. An `Opening` lease settles only by (d). Never by age: past `HOLD_ARM_WAIT` the capture cannot complete.
pub async fn settle_stream(
    store: &UnitStore, family: Uuid, instance: &FenceInstance, log: &DatabaseLog, interval: Duration,
    takeover: StreamTakeover<'_>,
) -> Result<SettledStream> {
    let probe = FreshProbe::new(log.clone());
    let arm_by = tokio::time::Instant::now() + hold_arm_wait(interval);
    let wait = async {
        let mut pause = None;
        let mut taken_over = false;
        loop {
            let lease = HoldLease::read(store, family, log.database()).await?.map(|(lease, _)| lease);
            let (observed, epoch) = match log.head_with_epoch().await {
                Ok(head) => head,
                Err(Refusal::Busy) => {
                    if let Some(rewind) = settle_private_rewind(log).await? {
                        return Ok(rewind);
                    }
                    let next = hold_fence::hold_poll(pause);
                    pause = Some(next);
                    tokio::time::sleep(next).await;
                    continue;
                }
                Err(error) => return Err(rtdb_log::log_error(error)),
            };
            log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
            if matches!(observed.value, Head::End { .. }) {
                let through = observed.value.recorded();
                return Ok(SettledStream::Head { head: observed.value, epoch, through });
            }
            let fresh = probe.cut().await?;
            let through = fresh.position();
            let same_head = match (&observed.value, fresh) {
                (Head::Cold(image), FreshCut::Cold { .. }) => image.cut.through == through,
                (head @ Head::Hot { .. }, FreshCut::Hot { segment, .. }) => head.segment().is_some_and(|own| own.id == segment),
                _ => false,
            };
            let fixed_tenure = matches!(observed.value, Head::Cold(_))
                || (log.scoped_heads.is_some() && lease.is_some_and(|lease| lease.epoch < epoch));
            if same_head && (fixed_tenure || HoldLease::settles(lease.as_ref(), instance, through)) {
                return Ok(SettledStream::Head { head: observed.value, epoch, through });
            }
            // H.19 G6: a lease of this tenure that outlived `HOLD_ARM_WAIT` is ended only by a successor's seal, which
            // settles the stream by (d); it is never settled by its age.
            if !taken_over && tokio::time::Instant::now() >= arm_by
                && lease.is_some_and(|lease| matches!(lease.state, HoldLeaseState::Open { .. } | HoldLeaseState::Opening { .. }))
            {
                taken_over = true;
                if let StreamTakeover::Wake(Some(reporter)) = takeover {
                    reporter.arm_hold_takeover(log.database()).await?;
                }
            }
            let next = hold_fence::hold_poll(pause);
            pause = Some(next);
            tokio::time::sleep(next).await;
        }
    };
    tokio::time::timeout(hold_arm_wait(interval) + hold_takeover_wait(interval), wait).await.map_err(|_| takeover_blocked())?
}

/// H.19 G11: the register holds a pending restore. A `Hot` working segment is fenced, the same idempotent fence the
/// restorer's recovery and commit issue, which fixes every append to it; a `Cold` one has no appender, and any later
/// rewind needs a new seal and a gate check, which sees the instance and is refused.
async fn settle_private_rewind(log: &DatabaseLog) -> Result<Option<SettledStream>> {
    let Some(registers) = &log.scoped_heads else { return Ok(None) };
    let Some((base, working, _predecessor_epoch)) = registers.pending_restore(&log.db).await.map_err(rtdb_log::log_error)? else {
        return Ok(None);
    };
    let through = match &working.value {
        Head::Hot { .. } => {
            let segment = working.value.segment().ok_or_else(hold_fence::fenced)?;
            let certificate = log.maintenance.fence(&segment).await.map_err(rtdb_log::write_error)?;
            rtdb_log::fenced_end(log.verifier.as_ref(), &segment, certificate)?.0
        }
        Head::Cold(image) => image.cut.through,
        Head::End { .. } => return Err(hold_fence::fenced()),
    };
    Ok(Some(SettledStream::PrivateRewind { base: base.value, through }))
}

#[cfg(test)]
mod lease_tests {
    use super::*;

    #[test]
    fn hold_arm_wait_is_two_leases_and_one_xact_bound() {
        assert_eq!(hold_arm_wait(Duration::from_secs(1)), Duration::from_secs(2) + crate::erasure::HOLD_XACT_WAIT);
        assert_eq!(hold_takeover_wait(Duration::from_secs(1)), Duration::from_secs(2) + crate::erasure::HOLD_XACT_WAIT);
    }
}
