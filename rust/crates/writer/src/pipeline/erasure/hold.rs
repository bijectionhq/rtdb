//! Family mask admission and restore fences.

use rtdb_value::error::public;
use rtdb_tx::{record_codec::RecordCodec, replay::{Committed, ReplayError}};
use std::{collections::BTreeSet, ops::ControlFlow, sync::Arc, time::Duration};

use rtdb_storage_encoding::coord::Lsn;
use rtdb_erase_ledger::erase_ledger::{AncestorMarks, ErasureReader, MaskingMarks};
use rtdb_log::{RtdbLog, State, StorageRefusal};
use rtdb_unit_store::{lineage, lineage::fork_fence, lineage::fork_fence::Closes, lineage::fork_fence::FenceInstance, lineage::fork_fence::ForkFence, lineage::fork_fence::FenceGate, lineage::fork_fence::FenceLease, lineage::fork_fence::FenceLeaseState, lineage::fork_fence::FenceMarks, lineage::fork_fence::RestoreParty};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use uuid::Uuid;

use crate::pipeline::{AppendAuthority, WriterCore};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hold_step;

impl WriterCore {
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
            pause_poll(monotonic.as_ref(), &mut pause).await;
        }
    }

    async fn try_restore_party(&self, store: &UnitStore, family: Uuid, issuer: Uuid) -> Result<bool> {
        match ForkFence::take_restore_party(store, family, issuer, || self.options.wall.now().as_micros()).await {
            Ok(RestoreParty::Taken) => return Ok(true),
            Ok(RestoreParty::Busy { issuer: standing }) => self.wake_hold_issuer(standing, issuer).await,
            Err(error) => if let Some(error) = hold_step::restore_failure(error.code == rtdb_store::errors::CONTENDED, error) {
                release_failed_party(store, family, issuer).await;
                return Err(error);
            },
        }
        Ok(false)
    }

    async fn wake_hold_issuer(&self, standing: Uuid, issuer: Uuid) {
        if !self.frees_ended_issuer(standing).await
            && let Some(dues) = &self.options.due_reporter
            && let Err(error) = dues.arm_hold_fence_close(rtdb_history::attachment::due::HoldFenceClose(standing), issuer).await
        {
            tracing::warn!(code = error.code.name, issuer = %standing, "A restore did not wake the standing hold's issuer");
        }
    }

    /// Frees the hold slot of `standing` where that database ended, and answers whether it did.
    async fn frees_ended_issuer(&self, standing: Uuid) -> bool {
        self.settle_ended_issuer(standing).await.unwrap_or_else(|error| {
            tracing::warn!(code = error.code.name, issuer = %standing, "A restore did not free the hold slot of an ended issuer");
            false
        })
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
            tracing::warn!(code = error.code.name, issuer = %self.issuer, "A restore left its retention-hold party to its issuer's next firing");
        }
    }
}

impl WriterCore {
    /// H.16, H.15.2: settles every stream of each strict descendant of `issuer` for `instance`, found by one registry
    /// walk after the instance was added (H.19 G7). The issuer's own streams are never in its own worklist (H.19 G2).
    pub(super) async fn settle_subtree(&self, issuer: Uuid, instance: &FenceInstance) -> Result<()> {
        let (store, takeover) = (self.store.as_ref(), StreamTakeover::Wake(self.options.due_reporter.as_deref()));
        let monotonic = self.monotonic();
        let mut visited = BTreeSet::new();
        let mut pending: Vec<Uuid> = lineage::children(store, issuer).await?.into_iter().collect();
        while let Some(member) = pending.pop() {
            if !visited.insert(member) {
                continue;
            }
            pending.extend(lineage::children(store, member).await?);
            let settled = settle_stream(
                store, self.family_lineage(), issuer, instance, member, self.log().as_ref(), self.options.hold_lease, takeover,
                monotonic.as_ref(),
            ).await?;
            if let SettledStream::Read(through) = settled {
                self.read_settled_member(member, through).await?;
            }
        }
        Ok(())
    }

    /// Replay from the member's installed root to the exact position that settled its stream.
    /// The family shares its keys for page names, but each member follows its own repairs and erase ledger.
    async fn read_settled_member(&self, member: Uuid, through: Lsn) -> Result<()> {
        let family = self.family_lineage();
        let lineage = rtdb_unit_store::birth_records::lineage_of(self.options.domain_objects.as_ref(), member).await?;
        if !hold_step::same_family(lineage.as_u128(), family.as_u128()) {
            return Err(fork_fence::fenced());
        }
        let source = self.db_log.codec();
        let codec = RecordCodec::new(member, source.facts(), source.record_facts())
            .with_record_protection(Arc::new(self.options.record_keys.protection(member, family)));
        let mut catalogs = self.catalogs().clone();
        catalogs.roots.erase_reader = Arc::new(ErasureReader::new(
            Arc::clone(&self.store), self.options.domain.clone(), member, self.options.masking_marks.clone(),
        ).charged_to(Arc::clone(&self.options.ledger_memory)));
        catalogs.roots.successors = self.options.successors.followed_successors(
            Arc::clone(&self.store), self.options.units.units().clone(), member,
        );
        Committed::read_through(
            self.log().as_ref(), &codec, &catalogs, self.options.adapter_receipt_retention, through, None,
        ).await.map_err(ReplayError::into_anomaly)?;
        Ok(())
    }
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
/// which a successor's takeover and its first lease open complete within 2·L.
pub fn hold_takeover_wait(interval: Duration) -> Duration {
    interval.saturating_mul(2) + crate::erasure::HOLD_XACT_WAIT
}

/// Who ends the wait for a writer whose lease outlived `HOLD_ARM_WAIT` (§2.10-H.19 G6).
#[derive(Clone, Copy)]
pub enum StreamTakeover<'a> {
    /// A due of the member's pool asks the member's live writer to bring its lease up to date, and seats a successor over a
    /// writer that is gone, whose takeover fences the old tenure in the log.
    /// Without a due reporter the settle waits out its bound.
    Wake(Option<&'a dyn rtdb_fold_contract::obligations::DueReporter>),
}

impl StreamTakeover<'_> {
    async fn wake(self, member: Uuid, asker: Uuid) -> Result<()> {
        if let Self::Wake(Some(reporter)) = self { reporter.arm_hold_takeover(member, asker).await?; }
        Ok(())
    }
}

/// A settle that outlived `HOLD_ARM_WAIT` plus its takeover: H.2.6, cause `TakeoverBlocked`, retried by the erase.
fn takeover_blocked() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(public::ERASURE_FENCED.code(),
        "A family member's stream outlived its hold lease and no successor seat took it over (TakeoverBlocked)")
}

/// A live member owes a read through the sampled end. A closed or lost member has no serving prefix to capture.
pub enum SettledStream {
    Read(Lsn),
    Ended,
}

/// HG3′ (H.1.2, H.8, H.19 G1, G11): the instance is already in the slot, so the lease is read before the log.
/// Settled iff the log rests, which is parked, closed or lost, or its writer's lease settles it at the end that the log has
/// then: (a) no lease, (b) `Ended` through its last, or (c) `Open` having seen a generation at or after the instance's add,
/// through its sent extent. Never by age: past `HOLD_ARM_WAIT` the settle cannot complete.
///
/// A higher epoch of the log is no evidence. A log that rolls gets one under the same writer, which still sends under the
/// lease it had. A successor shows itself through the lease that it opens.
#[allow(clippy::too_many_arguments)]
pub async fn settle_stream(
    store: &UnitStore, family: Uuid, asker: Uuid, instance: &FenceInstance, member: Uuid, log: &dyn RtdbLog, interval: Duration,
    takeover: StreamTakeover<'_>, monotonic: &dyn bijection_effects::Monotonic,
) -> Result<SettledStream> {
    let started = monotonic.now();
    let arm_by = started.saturating_add(hold_arm_wait(interval));
    let give_up = started.saturating_add(hold_arm_wait(interval) + hold_takeover_wait(interval));
    let wait = wait_for_stream(store, family, asker, instance, member, log, arm_by, takeover, monotonic);
    tokio::select! {
        biased;
        settled = wait => settled,
        () = monotonic.sleep_until(give_up) => Err(takeover_blocked()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_stream(
    store: &UnitStore, family: Uuid, asker: Uuid, instance: &FenceInstance, member: Uuid, log: &dyn RtdbLog,
    arm_by: bijection_effects::Tick, takeover: StreamTakeover<'_>, monotonic: &dyn bijection_effects::Monotonic,
) -> Result<SettledStream> {
    let mut pause = None;
    let mut taken_over = false;
    loop {
        let live = match poll_stream(store, family, instance, member, log).await? {
            ControlFlow::Break(stream) => return Ok(stream),
            ControlFlow::Continue(live) => live,
        };
        if !taken_over && hold_step::takeover_due(monotonic.now() >= arm_by, live) {
            taken_over = true;
            takeover.wake(member, asker).await?;
        }
        pause_poll(monotonic, &mut pause).await;
    }
}

/// Waits before the next look at a fence, longer each time. `pause` holds the last wait.
async fn pause_poll(monotonic: &dyn bijection_effects::Monotonic, pause: &mut Option<Duration>) {
    let next = fork_fence::fence_poll(*pause);
    *pause = Some(next);
    monotonic.sleep(next).await;
}

/// Gives the family's slot back for a restore that failed. The next turn of the writer frees it where this cannot.
async fn release_failed_party(store: &UnitStore, family: Uuid, issuer: Uuid) {
    if let Err(release) = ForkFence::release_restore_party(store, family, issuer).await {
        tracing::warn!(code = %release.code, %issuer, "Could not release a failed restore's family party");
    }
}

/// Read the lease before the log and report whether an unsettled stream has a live lease.
async fn poll_stream(
    store: &UnitStore, family: Uuid, instance: &FenceInstance, member: Uuid, log: &dyn RtdbLog,
) -> Result<ControlFlow<SettledStream, bool>> {
    let lease = FenceLease::read(store, family, member).await?.map(|(lease, _)| lease);
    let (stream, rests, covered) = read_stream(lease.as_ref(), instance, member, log).await?;
    if hold_step::stream_settles(rests, covered) { return Ok(ControlFlow::Break(stream)); }
    let live = lease.is_some_and(|lease| matches!(lease.state, FenceLeaseState::Open { .. } | FenceLeaseState::Opening { .. }));
    Ok(ControlFlow::Continue(live))
}

/// The end of the member's stream, whether its log rests, and whether `lease` settles a writing one there.
async fn read_stream(
    lease: Option<&FenceLease>, instance: &FenceInstance, member: Uuid, log: &dyn RtdbLog,
) -> Result<(SettledStream, bool, bool)> {
    Ok(match log.state(member.into()).await.map_err(StorageRefusal::anomaly)? {
        Some(State::Parked { through, .. }) => (SettledStream::Read(through), true, false),
        Some(State::Closed { .. } | State::Lost { .. }) => (SettledStream::Ended, true, false),
        Some(State::Writing(_)) => {
            let end = log.tip(member.into()).await.map_err(StorageRefusal::anomaly)?;
            (SettledStream::Read(end), false, FenceLease::settles(lease, instance, end))
        }
        // The birth of the member did not reach the log yet, or never will.
        None => return Err(fork_fence::fenced()),
    })
}

#[cfg(test)]
mod lease_tests {
    use super::*;

    #[tokio::test]
    async fn a_hold_reads_the_childs_own_tail_and_parked_root_but_refuses_a_foreign_family() {
        use crate::pipeline::tests::put;
        use crate::test_support::{CHILD, Cell, DATABASE, OTHER};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        cell.create(OTHER).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        parent.apply_transaction(&put(1, 1, "parent")).await.unwrap();
        let (at, root) = parent.forks().retained_root(None).await.unwrap();
        cell.child(DATABASE, at, root).await;
        let mut child = cell.writer(CHILD, 1).await;
        child.apply_transaction(&put(2, 2, "child")).await.unwrap();
        let through = child.log().tip(CHILD.into()).await.unwrap();
        parent.read_settled_member(CHILD, through).await.unwrap();
        let other = cell.writer(OTHER, 1).await;
        let refused = other.read_settled_member(CHILD, through).await.unwrap_err();
        assert!(refused.has_detail(public::ERASURE_FENCED));

        child.seat_lifecycle().park_cold().await.unwrap();
        let Some(State::Parked { through, .. }) = parent.log().state(CHILD.into()).await.unwrap() else {
            panic!("expected a parked child");
        };
        parent.read_settled_member(CHILD, through).await.unwrap();
        let mut fence = ForkFence::publication(parent.family_lineage(), DATABASE, 1);
        let instance = fence.open_publication(parent.unit_store().as_ref(), Vec::new()).await.unwrap();
        parent.settle_subtree(DATABASE, &instance).await.unwrap();
        fence.close(parent.unit_store().as_ref()).await.unwrap();
    }

    #[test]
    fn hold_arm_wait_is_two_leases_and_one_xact_bound() {
        assert_eq!(hold_arm_wait(Duration::from_secs(1)), Duration::from_secs(2) + crate::erasure::HOLD_XACT_WAIT);
        assert_eq!(hold_takeover_wait(Duration::from_secs(1)), Duration::from_secs(2) + crate::erasure::HOLD_XACT_WAIT);
    }
}
