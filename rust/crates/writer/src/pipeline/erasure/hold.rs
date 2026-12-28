//! Family mask admission and restore fences.

use rtdb_value::error::public;
use rtdb_storage_encoding::coord::HOME_OWNER;
use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_log::physical::{Head, Cause, Lsn};
use rtdb_erase_ledger::erase_ledger::{AncestorMarks, ErasureReader, MaskingMarks};
use rtdb_catalog::Admission;
use rtdb_fold_persisted::{durable_roots::{ColdImage, ColdRoot, StoredRoots, object_at, retained::RegisteredRetainedRoot}};
use crate::recovery::walk_for_read;
use rtdb_log::{
    DatabaseLog, FreshCut, FreshProbe,
    seat::Seat,
    segment_log::{SeatedLog, SegmentLog},
};
use rtdb_tx::{
    replay::{Committed, ReplayError},
};
use rtdb_format_keys::log_record::scope::{FreezeAttempt};
use rtdb_unit_store::{lineage, lineage::fork_fence, lineage::fork_fence::Closes, lineage::fork_fence::FenceInstance, lineage::fork_fence::ForkFence, lineage::fork_fence::FenceGate, lineage::fork_fence::FenceLease, lineage::fork_fence::FenceLeaseState, lineage::fork_fence::FenceMarks, lineage::fork_fence::RestoreParty, lineage::fork_fence::SlotRecord, birth_records::lineage_of};
use rtdb_unit_store::{cache::BufferPool, unit_store::{LineageStore, UnitStore}};
use rtdb_storage_encoding::{coord::WriterEpoch, key_id::KeyId};
use rtdb_value::error::{Kind, NotFoundKind, Result};
use uuid::Uuid;

use crate::erasure::hold::hold_step::CutPair;
use crate::pipeline::{AppendAuthority, WriterCore};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hold_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hold_w41_step;
use hold_w41_step::HeadState;

/// Passive reader for family fence settlement.
#[derive(Clone)]
pub struct FamilyCapture {
    frames: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    records: &'static dyn rtdb_format_keys::log_record::RecordFacts,
    database: Uuid,
    store: Arc<UnitStore>,
    domain_objects: Arc<UnitStore>,
    catalogs: rtdb_tx::replay::ReplayCatalogs,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    record_keys: crate::DomainRecordKeys,
    domain: String,
    units: LineageStore,
    adapter_receipt_retention: Duration,
    masking_marks: Option<MaskingMarks>,
    buffers: Arc<BufferPool>,
    /// The pool's due set, through which a stalled stream's takeover is requested (§2.10-H.19 G6).
    due_reporter: Option<Arc<dyn rtdb_fold_persisted::obligations::DueReporter>>,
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
            && let Err(error) = dues.arm_hold_fence_close(rtdb_history::attachment::due::HoldFenceClose(standing), issuer).await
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
    async fn parked_root(&self, log: &DatabaseLog, parked: &Head) -> Result<ColdImage> {
        let cut = parked.cut().ok_or_else(fork_fence::fenced)?;
        StoredRoots(self.store.as_ref()).image(&log.db, cut).await?.ok_or_else(fork_fence::fenced)
    }

    /// H.16, H.15.2: settles every stream of each strict descendant of `issuer` for `instance`, found by one registry
    /// walk after the instance was added (H.19 G7). The issuer's own streams are never in its own worklist (H.19 G2).
    pub async fn settle_subtree(&self, issuer: Uuid, instance: &FenceInstance) -> Result<()> {
        let store = self.store.as_ref();
        let family = Uuid::from_bytes(self.units.lineage().0);
        let log = self.log.as_ref().ok_or_else(rtdb_log::errors::no_writer)?;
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

async fn family_member_address(log: DatabaseLog) -> Result<DatabaseLog> {
    let observed = log.head().await.map_err(rtdb_log::log_error)?;
    log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
    let pool = rtdb_log::log_address::pool_id(&observed.owner)?;
    log.routed_to(pool).map_err(rtdb_log::log_error)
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
    monotonic: Arc<dyn bijection_effects::Monotonic>,
) -> Option<Arc<FenceGate>> {
    let ledgers = Arc::new(AncestorLedgers { store: Arc::clone(&store), domain, marks });
    FenceGate::descendant(store, family, member, ancestors, stream, epoch, rtdb_storage_encoding::coord::Lsn(head.0), interval, ledgers, monotonic)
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
    Wake(Option<&'a dyn rtdb_fold_persisted::obligations::DueReporter>),
}

/// A settle that outlived `HOLD_ARM_WAIT` plus its takeover: H.2.6, cause `TakeoverBlocked`, retried by the erase.
fn takeover_blocked() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(public::ERASURE_FENCED.code(),
        "A family member's stream outlived its hold lease and no successor seat took it over (TakeoverBlocked)")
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
    takeover: StreamTakeover<'_>, monotonic: &dyn bijection_effects::Monotonic,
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
                Err(Cause::Busy) => {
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
                FenceLease::settles(lease.as_ref(), instance, rtdb_storage_encoding::coord::Lsn(through.0)),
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
