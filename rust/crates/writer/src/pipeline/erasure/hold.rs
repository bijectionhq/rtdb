//! Collects a retention-hold cut while the family admission fence is open.

use rtdb_value::coord::HOME_OWNER;
use std::{collections::BTreeSet, sync::Arc, time::Duration};

use logkeeper_contract::{Head, Lsn, Refusal};
use rtdb_erase_ledger::erase_ledger::{AncestorMarks, ErasureReader, MaskingMarks};
use rtdb_catalog::Admission;
use rtdb_fold_persisted::{catalog::roots::Catalogs, durable_roots::{ColdImage, ColdRoot, StoredRoots, object_at, retained::RegisteredRetainedRoot}};
use crate::recovery::walk_for_read;
use rtdb_log::{
    DatabaseLog, FreshCut, FreshProbe,
    seat::Seat,
    segment_log::{SeatedLog, SegmentLog},
};
use rtdb_tx::{
    replay::{Committed, ReplayError},
    transact::GuardedWrite,
};
use rtdb_format::log_record::scope::{FreezeAttempt};
use rtdb_typed_model::submit::{FamilyHoldVersion, Mutation};
use rtdb_lineage::{lineage, lineage::fork_fence, lineage::fork_fence::Closes, lineage::fork_fence::FenceInstance, lineage::fork_fence::FencePhase, lineage::fork_fence::ForkFence, lineage::fork_fence::FenceGate, lineage::fork_fence::FenceLease, lineage::fork_fence::FenceLeaseState, lineage::fork_fence::FenceMarks, lineage::fork_fence::HoldOpen, lineage::fork_fence::RestoreParty, lineage::fork_fence::SlotRecord, birth_records::lineage_of};
use rtdb_unit_store::{cache::BufferPool, unit_store::{LineageStore, UnitStore}};
use rtdb_value::{
    coord::WriterEpoch,
    error::{Kind, NotFoundKind, Result},
    key_id::KeyId,
};
use uuid::Uuid;

use crate::pipeline::{AppendAuthority, WriterCore};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hold_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hold_w41_step;
use hold_w41_step::HeadState;
use hold_step::{CutPair, Missed, PageSource};

/// Passive reader of the versions protected by a family hold (§2.10-H.2.1).
/// Each capture opens the family members under their own record protection and drops the readers after use.
#[derive(Clone)]
pub struct FamilyCapture {
    frames: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    records: &'static dyn rtdb_format::log_record::RecordFacts,
    database: Uuid,
    store: Arc<UnitStore>,
    domain_objects: Arc<UnitStore>,
    catalogs: Catalogs,
    monotonic: Arc<dyn logkeeper_effects::Monotonic>,
    record_keys: crate::DomainRecordKeys,
    domain: String,
    units: LineageStore,
    adapter_receipt_retention: Duration,
    masking_marks: Option<MaskingMarks>,
    buffers: Arc<BufferPool>,
    /// The pool's due set, through which a stalled stream's takeover is requested (§2.10-H.19 G6).
    due_reporter: Option<Arc<dyn rtdb_dues::DueReporter>>,
    /// The issuer's log: each family member's log is its sibling.
    log: Option<DatabaseLog>,
    erasure_reader: Arc<ErasureReader>,
    hold_lease: Duration,
}

impl WriterCore {
    pub fn family_capture(&self) -> FamilyCapture {
        FamilyCapture {
            frames: self.db_log.facts(),
            records: self.db_log.record_facts(),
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
            buffers: Arc::clone(&self.buffers),
            due_reporter: self.options.due_reporter.clone(),
            log: self.db_log.seat().map(|seat| seat.log.clone())
                .or_else(|| self.seat.fresh.as_ref().map(|fresh| fresh.log().clone()))
                .or_else(|| self.seat.register.clone()),
            erasure_reader: Arc::clone(&self.erasure_reader),
            hold_lease: self.options.hold_lease,
        }
    }

    /// Every ledger of the chain as the decision's closure read it (§2.10-H.17.2(1), H.19 G8).
    pub(in crate::pipeline) fn family_hold_mask_read(&self) -> Result<rtdb_fold_core::erasure::LedgerMark> {
        Ok(self.erasure_reader.require_reading()?.mark().clone())
    }

    /// The family lineage: the founder's id, constant for the family's life, which keys its fence slot and every
    /// lease whatever member issues (H.17).
    pub fn family_lineage(&self) -> Uuid {
        Uuid::from_bytes(self.options.units.lineage().0)
    }

    /// This member's strict ancestors from its birth record: the only issuers whose fence instances gate it (H.19 G2).
    pub fn family_ancestors(&self) -> Result<Vec<Uuid>> {
        Ok(self.durable_transactions()?.head().meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect())
    }

    /// The gate of one of this member's streams, gated by its strict ancestors (H.19 G2, G8).
    pub fn family_hold_gate(&self, stream: Uuid, epoch: u64, head: Lsn) -> Result<Option<Arc<FenceGate>>> {
        let ancestors = self.family_ancestors()?;
        Ok(descendant_hold_gate(
            Arc::clone(&self.store), self.options.domain.clone(), self.options.masking_marks.clone(),
            self.family_lineage(), self.options.database, ancestors, stream, epoch, head,
            self.options.hold_lease, self.monotonic(),
        ))
    }

    pub fn seated_hold_gate(&self) -> Option<Arc<FenceGate>> {
        self.seat.phase.writer().and_then(|writer| writer.hold_gate.clone())
    }

    /// Brings the lease of the seated stream up to date for an eraser that waits for it ([`FenceGate::renew_for_eraser`]).
    /// A founder's stream has none.
    pub async fn settle_hold_lease(&self) -> Result<bool> {
        self.authority()?;
        match self.seated_hold_gate() {
            Some(gate) => gate.renew_for_eraser().await,
            None => Ok(true),
        }
    }

    /// Ends what an erase or a restore of this writer left in the family's hold slot (H.2.5). Each ends its own within its
    /// turn, unless the store failed as it did. This runs between turns, over a settled prefix, so what stands then has no owner.
    pub async fn settle_left_family_hold(&mut self) -> Result<()> {
        let epoch = self.settled_prefix()?.authority.epoch.0;
        ForkFence::overtake(self.store.as_ref(), self.family_lineage()).await?;
        ForkFence::release_restore_party(self.store.as_ref(), self.family_lineage(), self.options.database).await?;
        self.settle_family_hold_below(epoch.saturating_add(1)).await?;
        self.erasure_work().finish_owed_erasure().await
    }

    /// A restore or rewind of this database (§2.10-H.19 G10, U13). A descendant's is refused while an ancestor's instance gates it
    /// (its gate, H.1.1). At an issuer, it takes the virtual party `HOLD(lineage)` in the family's hold queue, FIFO with every
    /// issuer's holds (U6), the same CAS a hold create is admitted by, at N = 1 and placed alike: no restore lands between a
    /// hold's snapshot and its decision, so the snapshot's undone intervals stay exact through `v`. It waits for a standing hold
    /// with `FENCE_POLL` backoff, waking that hold's issuer's due, up to 2·L, then gives its place up and answers retryably.
    pub async fn take_restore_hold_party(&self) -> Result<RestoreHoldParty> {
        if let Some(gate) = self.seated_hold_gate() {
            gate.admits_restore().await?;
        }
        let (store, family, issuer) = (Arc::clone(&self.store), self.family_lineage(), self.options.database);
        let monotonic = self.monotonic();
        let until = monotonic.now().saturating_add(self.options.hold_lease.saturating_mul(2));
        let mut pause = None;
        loop {
            if self.try_restore_party(&store, family, issuer).await? {
                return Ok(RestoreHoldParty { store, family, issuer });
            }
            if monotonic.now() >= until {
                ForkFence::release_restore_party(store.as_ref(), family, issuer).await?;
                return Err(fork_fence::restore_fence_busy());
            }
            let next = fork_fence::fence_poll(pause);
            pause = Some(next);
            monotonic.sleep(next).await;
        }
    }

    async fn try_restore_party(&self, store: &UnitStore, family: Uuid, issuer: Uuid) -> Result<bool> {
        match ForkFence::take_restore_party(store, family, issuer, || self.options.wall.now().as_micros()).await {
            Ok(RestoreParty::Taken) => return Ok(true),
            Ok(RestoreParty::Busy { issuer: standing }) => self.wake_hold_issuer(standing, issuer).await,
            Err(error) => {
                if let Some(error) = hold_step::restore_failure(error.code == rtdb_store::errors::CONTENDED, error) {
                    if let Err(release) = ForkFence::release_restore_party(store, family, issuer).await {
                        tracing::warn!(code = %release.code, %issuer, "Could not release a failed restore's family party");
                    }
                    return Err(error);
                }
            }
        }
        Ok(false)
    }

    async fn wake_hold_issuer(&self, standing: Uuid, issuer: Uuid) {
        let ended = self.settle_ended_issuer(standing).await.unwrap_or_else(|error| {
            tracing::warn!(code = %error.code, issuer = %standing, "A restore did not free the hold slot of an ended issuer");
            false
        });
        if !ended
            && let Some(dues) = &self.options.due_reporter
            && let Err(error) = dues.arm_hold_fence_close(rtdb_attachment::due::HoldFenceClose(standing), issuer).await
        {
            tracing::warn!(code = %error.code, issuer = %standing, "A restore did not wake the standing hold's issuer");
        }
    }

    /// Frees the hold slot of the family from `issuer`, which stands in the way, if its masking mark is closed. Whether it was.
    /// An ended database runs no writer, and a delayed one can still add until the first settlement closes the slot for it, so
    /// whoever meets what it left settles it. A retention hold among it is put on the record of the ended database first.
    async fn settle_ended_issuer(&self, issuer: Uuid) -> Result<bool> {
        let Some(marks) = &self.options.masking_marks else { return Ok(false) };
        let Some(closed) = marks.closed(issuer).await? else { return Ok(false) };
        closed.settle_instances(self.store.as_ref(), self.family_lineage()).await?;
        Ok(true)
    }

    pub(in crate::pipeline) async fn settle_previous_family_hold(
        &self,
        writer: AppendAuthority,
    ) -> Result<()> {
        // §2.10-H.19 G10: a restore of this database's predecessor that died left its `HOLD(lineage)`; no restore runs beside a
        // seat opening.
        ForkFence::release_restore_party(self.store.as_ref(), self.family_lineage(), self.options.database).await?;
        self.settle_fenced_family_hold(writer).await
    }

    /// Settles the hold instance a writer below `writer`'s epoch left. The log's fence below that epoch fixed whether
    /// its erase committed, so a writerless recovery at that fence makes the same choice a seated writer does.
    pub(in crate::pipeline) async fn settle_fenced_family_hold(&self, writer: AppendAuthority) -> Result<()> {
        self.settle_family_hold_below(writer.epoch.0).await
    }

    async fn settle_family_hold_below(&self, epoch: u64) -> Result<()> {
        if let Some(fence) = ForkFence::previous_writer(
            self.store.as_ref(), self.family_lineage(), self.options.database, epoch,
        ).await? {
            // H.19 G4: the same choice the stopped writer made, from the log. Its hold erase committed when it left the entry
            // it owes: the hold becomes the publication of that mark in one CAS, which `finish_owed_erasure` then drives (or
            // releases, its mark already published). Otherwise the instance is removed.
            if let Some(position) = self.require_prefix()?.transactions.owed_notice().map(|owed| owed.at().0) {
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
    ) -> Result<Option<(ForkFence, GuardedWrite, Admission)>> {
        let Some(units) = request.hold_units() else {
            return Ok(None);
        };

        // A database that ended after this check is refused by the slot itself, before anybody is told ([`ForkFence::release_ended`]).
        // A fork issues as the founder does (H.17, H.19 G2): its instance takes the family's one slot, and its own streams
        // are never gated by it nor in its worklist.
        self.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;
        self.erasure_work().finish_owed_erasure().await?;
        // The fence of a hold names its units to the end, and one without a unit would hold nothing.
        if units.is_empty() {
            return Err(rtdb_value::error::Anomaly::from_code(
                Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(), "A retention hold names no unit",
            ));
        }
        let (retry, _) = self
            .write_view()
            .durable_lookup(BTreeSet::new(), |state, reads| {
                state.has_adapter_receipt(reads, request)
            })
            .await?;
        let head = self.durable_transactions()?.head();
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
    ) -> Result<(ForkFence, GuardedWrite, Admission)> {
        let captures = Self::hold_targets(request)?;
        let mut admission = Admission::read(&self.options.memory)?;
        // §2.10-H.19 G10: at N = 1 the writer holds the database for a whole restore, so a restore waiter of its own standing now was
        // left by a restorer that died; the hold takes the family's party in its stead.
        ForkFence::release_restore_party(self.store.as_ref(), self.family_lineage(), self.options.database).await?;
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: local_writer.epoch.0, h: 0 };
        let (fence, instance) = self.open_family_hold(request, attempt, captures).await?;
        if retry {
            return Ok((fence, request.clone(), admission));
        }
        match self.family_capture()
            .capture_family(&fence, &instance, head, &units, &mut admission)
            .await
        {
            Ok(versions) => Ok((fence, request.clone().with_hold_family(versions), admission)),
            Err(error) => {
                self.close_family_hold(&fence).await?;
                Err(error)
            }
        }
    }

    fn hold_targets(request: &GuardedWrite) -> Result<BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>> {
        let captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)> = request
            .adapter_submit()
            .ok_or_else(fork_fence::fenced)?
            .1
            .all_ops()
            .filter_map(|op| match op {
                Mutation::Erase(erase) => erase.hold.as_ref().map(|hold| {
                    (
                        hold.id.clone(),
                        erase
                            .units
                            .iter()
                            .map(|unit| KeyId::of(unit).0)
                            .collect(),
                    )
                }),
                _ => None,
            })
            .collect();
        Ok(captures)
    }

    async fn open_family_hold(
        &self, request: &GuardedWrite, attempt: FreezeAttempt, captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
    ) -> Result<(ForkFence, FenceInstance)> {
        let mut ended = BTreeSet::new();
        loop {
            let fence = self.arm_family_hold(request, attempt, &captures).await?;
            // H.8: the instance is written before any member's lease is read, and the walk below is the one
            // post-create re-scan of the registry (H.19 G7). Another hold of the family is an ordinary retry (H.19 U6), but one
            // whose issuer ended is out of the way at once, and each such issuer is asked once.
            let opened = fence
                .open_hold(self.store.as_ref(), Vec::new(), None, None, || self.options.wall.now().as_micros())
                .await?;
            match opened {
                HoldOpen::Opened(instance) => return Ok((fence, instance)),
                HoldOpen::Busy { issuer, foreign } => {
                    if !hold_step::probe_issuer(foreign, ended.insert(issuer)) { return Err(fork_fence::hold_busy()); }
                    if !self.settle_ended_issuer(issuer).await? { return Err(fork_fence::hold_busy()); }
                }
                HoldOpen::Wait { .. } | HoldOpen::Overtaken => return Err(fork_fence::hold_busy()),
            }
        }
    }

    async fn arm_family_hold(
        &self, request: &GuardedWrite, attempt: FreezeAttempt, captures: &BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
    ) -> Result<ForkFence> {
        // A writer that stalls after the timer can outlive it, so the fence opens only over the slot as it was before the timer.
        let seen = SlotRecord::current(self.store.as_ref(), self.family_lineage()).await?.version;
        let fence = ForkFence::hold(self.family_lineage(), self.options.database, request.logical_sha256()?, attempt, captures.clone())
            .timed_over(seen);
        // An instance that this writer leaves behind gates every fork until the issuer is woken, and no request may ever come
        // for it. So the timer that wakes it is stored first. A firing waits for this turn, and then finds nothing left.
        if let Some(dues) = &self.options.due_reporter {
            let issuer = self.options.database;
            dues.arm_hold_fence_close(rtdb_attachment::due::HoldFenceClose(issuer), issuer).await?;
        }
        Ok(fence)
    }

    pub async fn close_family_hold(&self, fence: &ForkFence) -> Result<()> {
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
    /// its next hold or seat open ([`ForkFence::release_restore_party`]).
    pub async fn release(self) {
        if let Err(error) = ForkFence::release_restore_party(self.store.as_ref(), self.family, self.issuer).await {
            tracing::warn!(code = %error.code, issuer = %self.issuer, "A restore left its retention-hold party to its issuer's next firing");
        }
    }
}

impl FamilyCapture {
    async fn capture_family(
        &self,
        fence: &ForkFence,
        instance: &FenceInstance,
        issuer: &rtdb_tx::transact::HeadState,
        units: &BTreeSet<Vec<u8>>,
        admission: &mut Admission,
    ) -> Result<Vec<FamilyHoldVersion>> {
        let database = self.database;
        let store = self.store.as_ref();
        let log = self.log.as_ref().ok_or_else(rtdb_log::no_writer)?;
        if !fence.advance(store, |phase| *phase == FencePhase::Arming, FencePhase::Capturing).await? {
            return Err(fork_fence::fenced());
        }
        let mut captured = Vec::new();
        let mut visited = BTreeSet::new();
        let mut pending = vec![database];
        while let Some(member) = pending.pop() {
            if !visited.insert(member) {
                return Err(fork_fence::fenced());
            }
            pending.extend(self.capture_children(member).await?);
            let head = if member == database {
                self.capture_issuer_head(issuer).await?
            } else {
                self.capture_sibling_head(log, member, fence.family(), instance).await?
            };
            // H.19 G10: every settled member's undone intervals, over its retained history at its settled cut.
            self.capture_undone_cuts(member, &head, units, admission, &mut captured).await?;
            self.capture_hold_head(&head, units, admission, &mut captured)
                .await?;
        }
        fence.seal_capture(store).await?;
        Ok(captured)
    }

    async fn capture_children(&self, member: Uuid) -> Result<BTreeSet<Uuid>> {
        let store = self.store.as_ref();
        let manifest = lineage::lineage(store, member).await?;
        let children = lineage::children(store, member).await?;
        let coverage = (!manifest.has_pending_child_edit()).then(|| {
            manifest.edges.keys().all(|key| Uuid::try_parse(key).is_ok_and(|child| children.contains(&child)))
        });
        hold_step::capture_children(children, coverage).ok_or_else(fork_fence::fenced)
    }

    async fn capture_issuer_head(
        &self, issuer: &rtdb_tx::transact::HeadState,
    ) -> Result<rtdb_tx::transact::HeadState> {
        let read = self.erasure_reader.require_reading()?;
        let mut head = with_capture_masks(issuer, read.erasures());
        // The undone intervals are read from older roots, so the capture hides the rows of settled erases there too.
        if !read.erasures().left_out(None).is_empty() {
            head = with_capture_masks(&head, self.whole_masks_of(self.database, issuer.meta.descent()).await?.as_ref());
        }
        Ok(head)
    }

    async fn capture_sibling_head(
        &self, log: &DatabaseLog, member: Uuid, family: Uuid, instance: &FenceInstance,
    ) -> Result<rtdb_tx::transact::HeadState> {
        if lineage_of(self.store.as_ref(), member).await? != family {
            return Err(fork_fence::fenced());
        }
        let sibling = family_member_address(log.sibling(member)).await?;
        let state = self.read_family_member(sibling, family, instance, self.hold_lease).await?;
        let head = state.transactions.head();
        let masks = self.whole_masks_of(member, head.meta.descent()).await?;
        let head = with_capture_masks(head, &masks);
        Ok(head)
    }

    /// Every erase that reaches `member`, with all of its rows. A capture reads them for itself, also where the open database
    /// left some in the ledger.
    async fn whole_masks_of(&self, member: Uuid, descent: lineage::Descent) -> Result<Arc<rtdb_fold_core::erasure::LineageErasures>> {
        let chain = rtdb_maintenance::jobs::lineage_chain(self.domain_objects.as_ref(), member, descent);
        ErasureReader::new(Arc::clone(&self.store), self.domain.clone(), member, self.masking_marks.clone())
            .refresh(chain, AncestorMarks::Fresh).await
    }

    /// Reads the held versions from every interval that a restore undid (§2.10-H.19 G10).
    async fn capture_undone_cuts(
        &self,
        member: Uuid,
        head: &rtdb_tx::transact::HeadState,
        units: &BTreeSet<Vec<u8>>,
        admission: &mut Admission,
        captured: &mut Vec<FamilyHoldVersion>,
    ) -> Result<()> {
        let masks = head.snapshot().lineage_erasures();
        // The floor of this head: the store retires a root only below a floor its head has folded.
        let floor = head.catalog().fold().read_floor();
        // The fold keeps the newest restores whole, and the root each one went back over keeps the restores before it whole. So each
        // page of restores, oldest last, names the root that holds the next page.
        let mut page = head.meta.restores().to_vec();
        let mut older = Vec::new();
        for link in head.meta.restore_links() {
            turn_page(&mut page, &mut older)?;
            let restore = page.pop().filter(|restore| restore.link() == link).ok_or_else(fork_fence::fenced)?;
            match self.capture_undone_cut(member, &restore, masks, units, admission).await {
                Ok((undone, before)) => {
                    captured.extend(undone);
                    older = before;
                }
                Err(error) => {
                    // Collection deletes the restored root and its files only below the floor, and every older marker lies lower still.
                    let missing = error.is(&Kind::NotFound(NotFoundKind::MissingObject));
                    match hold_step::missed(missing, link.below_floor(floor)) {
                        Missed::Collected => break,
                        Missed::Fenced => return Err(fork_fence::fenced()),
                        Missed::Failed => return Err(error),
                    }
                }
            }
        }
        Ok(())
    }

    /// The held versions of the one interval `restore` undid, read from the root it went back over, and the restores before it that root
    /// keeps whole, oldest first.
    async fn capture_undone_cut(
        &self,
        member: Uuid,
        restore: &rtdb_fold_persisted::history::Restore,
        masks: &rtdb_fold_core::erasure::LineageErasures,
        units: &BTreeSet<Vec<u8>>,
        admission: &mut Admission,
    ) -> Result<(Vec<FamilyHoldVersion>, Vec<rtdb_fold_persisted::history::Restore>)> {
        let image = object_at(self.store.as_ref(), member, Lsn(restore.through), rtdb_fold_persisted::durable_roots::RootNamed::Catalog(restore.root)).await?;
        let ColdRoot::Root(root) = image.decode()? else {
            return Err(fork_fence::fenced());
        };
        if !hold_step::went_back_over(
            root.through.0 == restore.through,
            root.root_publish.root == restore.root,
            root.root_publish.frontier.0,
            restore.at,
        ) {
            return Err(fork_fence::fenced());
        }
        let object = rtdb_fold_persisted::catalog::roots::root(member, &root.root_publish);
        let before = rtdb_fold_persisted::catalog::roots::open(
            object,
            &root.root_publish,
            &self.catalogs,
        )
        .await?;
        if !hold_step::follows_marker(before.meta.last_restore_marker().map(|marker| marker.0), restore.previous_marker) {
            return Err(fork_fence::fenced());
        }
        let mut undone = Vec::new();
        self.capture_hold_head(
            &with_capture_masks(&before, masks),
            units,
            admission,
            &mut undone,
        )
        .await?;
        // Copies below the rewind cut belong to the surviving incarnation.
        undone.retain(|version| hold_step::undone(restore.position, version.source.version.version, restore.at));
        Ok((undone, before.meta.restores().to_vec()))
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
    ) -> Result<Committed> {
        let takeover = StreamTakeover::Wake(self.due_reporter.as_deref());
        let settled = settle_stream(self.store.as_ref(), family, self.database, instance, &log, interval, takeover, self.monotonic.as_ref()).await?;
        match settled {
            SettledStream::Head { head, epoch, through } => self.read_settled_member(log, family, head, epoch, through).await,
            // H.19 G11 step 3: a pending private rewind settled by its fenced segment is captured from its base, whether or not
            // the rewind landed and whether or when it is exposed; never waiting on exposure or on the restorer.
            SettledStream::PrivateRewind { base } => self.read_restore_base(&log, &base).await,
        }
    }

    /// H.19 G11 step 3: the parked base of `member`'s pending private rewind, opened at the registered retained root
    /// `open_restore_base` required. A rewind re-exposes only versions retained there, so its full retained history of held
    /// units, undone intervals included (G10), is a superset of both outcomes of the rewind.
    async fn read_restore_base(&self, log: &DatabaseLog, base: &Head) -> Result<Committed> {
        let member = log.database();
        let image = self.parked_root(log, base).await?;
        let cold = image.opened()?;
        if let ColdRoot::Root(_) = cold.root() {
            RegisteredRetainedRoot::parked(self.store.as_ref(), member, &image).await?;
        }
        Committed::from_cold(member, &self.catalogs, self.adapter_receipt_retention, &cold).await
    }

    async fn parked_root(&self, log: &DatabaseLog, parked: &Head) -> Result<ColdImage> {
        let cut = parked.cut().ok_or_else(fork_fence::fenced)?;
        StoredRoots(self.store.as_ref()).image(&log.db, cut).await?.ok_or_else(fork_fence::fenced)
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
            let settled = settle_stream(store, family, issuer, instance, &sibling, self.hold_lease, takeover, self.monotonic.as_ref()).await?;
            // A pending rewind's fenced segment, an ended log: no stream of the member appends.
            let SettledStream::Head { head, epoch, through } = settled else { continue };
            if !hold_w41_step::is_read(head_state(&head)) {
                continue;
            }
            self.read_settled_member(sibling, family, head, epoch, through).await?;
        }
        Ok(())
    }

    async fn read_settled_member(
        &self, log: DatabaseLog, family: Uuid, head: Head, epoch: u64, through: Lsn,
    ) -> Result<Committed> {
        let member = log.database();
        let (image, reader) = match &head {
            Head::Sealed { .. } => (self.parked_root(&log, &head).await?, None),
            Head::Open { .. } => {
                let segment = head.segment().ok_or_else(fork_fence::fenced)?;
                let (image, tail) = walk_for_read(&log, self.store.as_ref(), &segment).await?;
                let monotonic = Arc::clone(&self.monotonic);
                let reader = SegmentLog::new(member, log.verifier.now().replication(), self.frames, self.records)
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
            Head::Ended { .. } => return Err(fork_fence::fenced()),
        };
        let mut state = Committed::from_cold(
            member,
            &self.catalogs,
            self.adapter_receipt_retention,
            &image.opened()?,
        )
        .await?;
        if let Some(log) = reader.as_ref() {
            let replayed = Committed::read_through(
                log, &self.catalogs, self.adapter_receipt_retention, through, Some(state),
            ).await;
            state = replayed.map_err(ReplayError::into_anomaly)?;
        }
        if state.head != through {
            return Err(fork_fence::fenced());
        }
        Ok(state)
    }
}

/// Goes on to the restores that the root before kept, once every restore of this page was read.
fn turn_page<T>(page: &mut Vec<T>, older: &mut Vec<T>) -> Result<()> {
    match hold_step::page_source(page.len(), older.len()) {
        PageSource::Current => Ok(()),
        PageSource::Older => {
            *page = std::mem::take(older);
            Ok(())
        }
        PageSource::Missing => Err(fork_fence::fenced()),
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

async fn family_member_address(log: DatabaseLog) -> Result<DatabaseLog> {
    let observed = log.head().await.map_err(rtdb_log::log_error)?;
    log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
    log.routed_to(observed.pool).map_err(rtdb_log::log_error)
}

/// Each strict ancestor's published masking mark and, once it moved, its ledger's closures (H.19 G8).
struct AncestorLedgers {
    store: Arc<UnitStore>,
    domain: String,
    marks: Option<MaskingMarks>,
}

#[async_trait::async_trait]
impl FenceMarks for AncestorLedgers {
    async fn mark(&self, ancestor: Uuid) -> Result<fork_fence::ReadMark> {
        let (erase, closed) = match &self.marks {
            Some(marks) => marks.read_closing(ancestor).await.map(|(mark, closed)| (mark.erase, closed))?,
            None => (rtdb_erase_ledger::erase_ledger::mark(self.store.as_ref(), &self.domain, None, &[ancestor]).await?
                .newest(ancestor.into_bytes()), false),
        };
        Ok(fork_fence::ReadMark { erase, closed })
    }

    async fn closes(&self, ancestor: Uuid, _mark: Option<u64>) -> Result<Closes> {
        // The ledger read at or past `mark`: a later mark only closes more, which refuses more.
        // Memory is enough. An entry is retired only once each root that a member keeps reflects the erase, so the member's own log
        // holds the record of it, or its shared history does. A frame that was decided before that record lies before it in the
        // log or can not land any more. One that was decided after it had the mark at or past the entry, and the gate skips it.
        let reader = ErasureReader::new(Arc::clone(&self.store), self.domain.clone(), ancestor, self.marks.clone());
        let masks = reader.refresh(std::future::ready(Ok(vec![ancestor])), AncestorMarks::Fresh).await?;
        Ok(Arc::new(move |unit| masks.closes_in_memory(unit)))
    }

    fn unit_erased(&self) -> rtdb_value::error::Anomaly {
        rtdb_value::error::Anomaly::from_code(rtdb_fold_persisted::errors::UNIT_ERASED_SINCE_DECISION,
            "A unit this group writes was erased after its decision")
    }
}

/// The gate of a member's stream (H.1.2); `None` for the family founder (H.19 G2).
#[allow(clippy::too_many_arguments)]
pub fn descendant_hold_gate(
    store: Arc<UnitStore>, domain: String, marks: Option<MaskingMarks>, family: Uuid, member: Uuid,
    ancestors: Vec<Uuid>, stream: Uuid, epoch: u64, head: Lsn, interval: Duration,
    monotonic: Arc<dyn logkeeper_effects::Monotonic>,
) -> Option<Arc<FenceGate>> {
    let ledgers = Arc::new(AncestorLedgers { store: Arc::clone(&store), domain, marks });
    FenceGate::descendant(store, family, member, ancestors, stream, epoch, head, interval, ledgers, monotonic)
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

/// Who ends the wait for a writer whose lease outlived `HOLD_ARM_WAIT` (§2.10-H.19 G6).
#[derive(Clone, Copy)]
pub enum StreamTakeover<'a> {
    /// A due of the member's pool asks the member's live writer to bring its lease up to date, and seats a successor over a
    /// writer that is gone, whose seal fences the old tenure in Logkeeper.
    /// Without a due reporter the settle waits out its bound.
    Wake(Option<&'a dyn rtdb_dues::DueReporter>),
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
        "A retention hold's capture cannot complete yet (hold-capture-blocked)")
        .with_context("cause", cause.into())
}

/// A stream settled for an instance (HG3′).
pub enum SettledStream {
    /// No version of the instance's held units lands on the stream above `through`, the fresh keeper cut of `head`.
    Head { head: Head, epoch: u64, through: Lsn },
    /// The parked predecessor of a settled private rewind. Its retained
    /// root supplies the capture for either outcome (H.19 G11).
    PrivateRewind { base: Head },
}

fn head_state(head: &Head) -> HeadState {
    match head {
        Head::Open { .. } => HeadState::Open,
        Head::Sealed { .. } => HeadState::Sealed,
        Head::Ended { .. } => HeadState::Ended,
    }
}

/// HG3′ (H.1.2, H.8, H.19 G1, G11): the instance is already in the slot, so the lease is read before the keeper cut.
/// Settled iff (a) no lease, (b) `Ended` through its last, (c) `Open` having seen a generation at or after the
/// instance's add, through its sent extent, or (d) a newer tenure, a parked or ended head, or a fenced private
/// segment. An `Opening` lease settles only by (d). Never by age: past `HOLD_ARM_WAIT` the capture cannot complete.
pub async fn settle_stream(
    store: &UnitStore, family: Uuid, asker: Uuid, instance: &FenceInstance, log: &DatabaseLog, interval: Duration,
    takeover: StreamTakeover<'_>, monotonic: &dyn logkeeper_effects::Monotonic,
) -> Result<SettledStream> {
    let probe = FreshProbe::new(log.clone());
    let started = monotonic.now();
    let arm_by = started.saturating_add(hold_arm_wait(interval));
    let give_up = started.saturating_add(hold_arm_wait(interval) + hold_takeover_wait(interval));
    let wait = async {
        let mut pause = None;
        let mut taken_over = false;
        loop {
            let lease = FenceLease::read(store, family, log.database()).await?.map(|(lease, _)| lease);
            let (observed, WriterEpoch(epoch)) = match log.head_with_epoch().await {
                Ok(head) => head,
                Err(Refusal::Busy) => {
                    if let Some(base) = log.settle_private_rewind().await? {
                        return Ok(SettledStream::PrivateRewind { base });
                    }
                    let next = fork_fence::fence_poll(pause);
                    pause = Some(next);
                    monotonic.sleep(next).await;
                    continue;
                }
                Err(error) => return Err(rtdb_log::log_error(error)),
            };
            log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
            if hold_w41_step::settles_alone(head_state(&observed.value)) {
                let through = observed.value.recorded();
                return Ok(SettledStream::Head { head: observed.value, epoch, through });
            }
            let fresh = probe.cut().await?;
            let through = fresh.position();
            let pair = match (&observed.value, fresh) {
                (Head::Sealed { cut, .. }, FreshCut::Cold { .. }) => CutPair::Cold(cut.through.0, through.0),
                (head @ Head::Open { .. }, FreshCut::Hot { segment, .. }) =>
                    CutPair::Hot(head.segment().map(|own| own.id.0), segment.0),
                (Head::Sealed { .. }, FreshCut::Hot { .. }) | (Head::Open { .. }, FreshCut::Cold { .. })
                | (Head::Ended { .. }, _) => CutPair::Changed,
            };
            if hold_step::stream_settles(
                pair, log.scoped_heads().is_some(), lease.map(|held| held.epoch), epoch,
                FenceLease::settles(lease.as_ref(), instance, through),
            ) {
                return Ok(SettledStream::Head { head: observed.value, epoch, through });
            }
            // H.19 G6: a lease of this tenure that outlived `HOLD_ARM_WAIT` is never settled by its age. Its live writer
            // brings it up to date, or a successor's seal settles the stream by (d).
            if !taken_over && monotonic.now() >= arm_by
                && lease.is_some_and(|lease| matches!(lease.state, FenceLeaseState::Open { .. } | FenceLeaseState::Opening { .. }))
            {
                taken_over = true;
                if let StreamTakeover::Wake(Some(reporter)) = takeover {
                    reporter.arm_hold_takeover(log.database(), asker).await?;
                }
            }
            let next = fork_fence::fence_poll(pause);
            pause = Some(next);
            monotonic.sleep(next).await;
        }
    };
    tokio::select! {
        biased;
        settled = wait => settled,
        () = monotonic.sleep_until(give_up) => Err(takeover_blocked()),
    }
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
