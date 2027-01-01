//! A descendant writer seat's lease and cached append admission (§2.10-H.1.2, H.8, H.15.1, H.15.10, H.19).
//!
//! The gate does no unit-store I/O on an append. It renews at most once per lease interval while its stream sends
//! gated frames, and it ends its lease once the stream is idle. A renewal announces its lease before it reads the slot
//! (H.8), reads the slot before any ancestor's mark (H.19 G5), and publishes the slot generation it read (H.19 G1).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::{OwnedRwLockReadGuard, RwLock, watch};
use bijection_effects::{Monotonic, Tick};
use rtdb_effects::HeldSince;
use rtdb_value::outcome::Turn;


use super::*;
use super::drain_step::{Gates, ReadMark, drained, gates};
use crate::lineage::{unconfirmed_holds::UnconfirmedHolds, owed_erase};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gate_step;
use gate_step::Lease;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gate_w33_step;
use gate_w33_step::{EraserAction, LeaseOpening};

/// L: the lease interval, one setting everywhere (H.15.11).
pub const FENCE_LEASE: Duration = Duration::from_secs(1);

/// How long an ancestor's fence stands before a refused write tells an operator of it. A hold takes seconds, and one whose
/// issuer has no writer never ends by itself.
const FENCE_STANDS_LONG: Duration = Duration::from_secs(60);

/// `FENCE_POLL`: 1 ms doubling to 50 ms (H.15.11). Answers the pause after `pause`.
pub fn fence_poll(pause: Option<Duration>) -> Duration {
    rtdb_domain::pause::next_pause(pause, Duration::from_millis(1), Duration::from_millis(50))
}

/// Which closed units an ancestor's erase ledger holds through its mark.
pub type Closes = Arc<dyn Fn(&[u8; 32]) -> bool + Send + Sync>;

/// Every strict ancestor's erase-ledger mark and closures (H.19 G8), read without depending on the ledger's types.
#[async_trait::async_trait]
pub trait FenceMarks: Send + Sync {
    /// The ancestor's published masking mark, and whether it is closed: one GET.
    async fn mark(&self, ancestor: Uuid) -> Result<ReadMark>;

    /// The ancestor's closures through `mark`, read only once its mark moved.
    async fn closes(&self, ancestor: Uuid, mark: Option<u64>) -> Result<Closes>;

    /// K9's refusal of a transaction writing a unit closed since its decision.
    fn unit_erased(&self) -> Anomaly;
}

struct AncestorMask {
    mark: Option<u64>,
    closes: Closes,
}

impl AncestorMask {
    fn closes_any(&self, units: &BTreeSet<[u8; 32]>) -> bool {
        units.iter().any(|unit| (self.closes)(unit))
    }
}

/// The instances of the slot that apply to this member, by its own ancestry (H.17.1, H.19 G2).
#[derive(Default)]
struct SlotView {
    gating_gen: u64,
    applicable: Vec<SeenFence>,
}

/// One instance of an ancestor, as this gate last read it.
struct SeenFence {
    identity: FenceIdentity,
    phase: FencePhase,
    held: HeldUnits,
    /// When this gate first saw it.
    since: Tick,
    /// Whether [`FenceGate::long_standing`] answered it already.
    told: bool,
}

struct GateState {
    view: SlotView,
    /// Removed publications keep every unit gated until the issuer's refreshed mark reaches theirs (H.19 U5), or until the
    /// issuer ended without publishing them and flagged this member ([`drained`]).
    draining: BTreeMap<Uuid, u64>,
    masks: BTreeMap<Uuid, AncestorMask>,
    /// The ended ancestors whose retention holds wait for no decision any more ([`UnconfirmedHolds::is_final`]).
    final_holds: BTreeSet<Uuid>,
    read_at: Option<HeldSince>,
    lease: LeaseStand,
}

/// What the gate knows of its stream's stored lease.
enum LeaseStand {
    /// No lease that this gate may write over: it wrote none, or a CAS found another record in its place.
    Absent,
    /// The stored lease, under the tag of this gate's last answered write.
    Held(FenceLease, Tag),
    /// A write was sent and has no answer, because it failed or its future was dropped. It may have landed, and may
    /// still land, so only a further CAS says which lease is stored.
    Unanswered,
}

impl LeaseStand {
    fn take_held(&mut self) -> Option<(FenceLease, Tag)> {
        match std::mem::replace(self, Self::Unanswered) {
            Self::Held(lease, tag) => Some((lease, tag)),
            Self::Absent | Self::Unanswered => None,
        }
    }

    fn lease(&self) -> Lease {
        match self {
            Self::Absent => Lease::Absent,
            Self::Held(FenceLease { state: FenceLeaseState::Ended { .. }, .. }, _) => Lease::Ended,
            Self::Held(..) => Lease::Standing,
            Self::Unanswered => Lease::Unanswered,
        }
    }

    fn held(&self) -> Option<(&FenceLease, &Tag)> {
        match self {
            Self::Held(lease, tag) => Some((lease, tag)),
            Self::Absent | Self::Unanswered => None,
        }
    }
}

impl SlotView {
    fn still_published(&self, identity: FenceIdentity) -> bool {
        self.applicable.iter().any(|standing| gate_step::is_still_published(standing.identity == identity, standing.phase.is_hold()))
    }

    /// The instance as this view last saw it, or as one that is first seen at `now`.
    fn seen(&self, FenceInstance { identity, phase, held, .. }: FenceInstance, now: Tick) -> SeenFence {
        let (since, told) = self.applicable.iter().find(|seen| seen.identity == identity)
            .map_or((now, false), |seen| (seen.since, seen.told));
        SeenFence { identity, phase, held, since, told }
    }

    /// Whether `next` has an instance that this view had not.
    fn lacks_one_of(&self, next: &Self) -> bool {
        next.applicable.iter().any(|fence| !self.applicable.iter().any(|seen| seen.identity == fence.identity))
    }
}

impl GateState {
    /// The marks that issuers still have to reach once `view` replaces the held one.
    ///
    /// H.19 U5: a removed hold instance drops its units at once, unless its issuer ended and its record keeps them. A removed
    /// publication keeps every unit gated until its issuer's refreshed mark reaches the published one, also where that record
    /// still names it as a hold. An issuer that was lost or dropped can have closed its mark below it. Its stored record then
    /// flags this member, or the ancestor that this member was born of since.
    fn owed_marks(&self, view: &SlotView) -> BTreeMap<Uuid, u64> {
        let mut draining = self.draining.clone();
        for SeenFence { identity, phase, .. } in &self.view.applicable {
            if let FencePhase::Publishing { mark } = phase
                && !view.still_published(*identity)
            {
                let owed = gate_step::owed_mark(draining.get(&identity.issuer).copied(), *mark);
                draining.insert(identity.issuer, owed);
            }
        }
        draining
    }

    fn gating(&self) -> Gating {
        let mut gating = Gating { all: gate_step::stops_all(self.draining.len()), units: BTreeSet::new() };
        for fence in &self.view.applicable {
            match &fence.held {
                HeldUnits::All | HeldUnits::AllFor(_) => gating.all = true,
                HeldUnits::Units(units) => gating.units.extend(units.iter().copied()),
            }
        }
        gating
    }
}

/// One monitor per seated physical stream of a descendant member. The writer drives renewals and idle expiry.
pub struct FenceGate {
    store: Arc<UnitStore>,
    family: Uuid,
    /// The member's strict ancestors from its birth record: the only issuers whose instances gate it (H.19 G2).
    ancestors: Vec<Uuid>,
    stream: Uuid,
    epoch: u64,
    interval: Duration,
    marks: Arc<dyn FenceMarks>,
    state: Arc<RwLock<GateState>>,
    settled: watch::Sender<Lsn>,
    recovery_due: watch::Sender<bool>,
    sent_through: Arc<AtomicU64>,
    last_gated: Arc<std::sync::Mutex<Tick>>,
    monotonic: Arc<dyn Monotonic>,
}

pub enum GateCheck {
    Exempt,
    Admitted(GateTicket),
}

/// Keeps the checked view current until the caller has handed the group to the keeper. Its drop raises
/// `sent_through` to the group's last reserved LSN before the read guard is released (H.19 U1).
pub struct GateTicket {
    sent_through: Arc<AtomicU64>,
    last_gated: Arc<std::sync::Mutex<Tick>>,
    monotonic: Arc<dyn Monotonic>,
    last: Option<Lsn>,
    _state: OwnedRwLockReadGuard<GateState>,
}

impl GateTicket {
    /// The group was definitely not handed to the keeper.
    pub fn unsent(mut self) {
        self.last = None;
    }
}

impl Drop for GateTicket {
    fn drop(&mut self) {
        if let Some(last) = self.last {
            self.sent_through.fetch_max(last.0, Ordering::AcqRel);
            *self.last_gated.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = self.monotonic.now();
        }
    }
}

impl FenceGate {
    /// The gate of a member's stream; `None` for the family founder, which has no ancestor to be gated by (H.19 G2).
    #[allow(clippy::too_many_arguments)]
    pub fn descendant(
        store: Arc<UnitStore>, family: Uuid, member: Uuid, ancestors: Vec<Uuid>, stream: Uuid, epoch: u64, head: Lsn,
        interval: Duration, marks: Arc<dyn FenceMarks>, monotonic: Arc<dyn Monotonic>,
    ) -> Option<Arc<Self>> {
        gate_step::is_gated(member.as_u128(), family.as_u128(), ancestors.len()).then(|| Arc::new(Self {
            store, family, ancestors, stream, epoch, interval, marks,
            state: Arc::new(RwLock::new(GateState {
                view: SlotView::default(), draining: BTreeMap::new(), masks: BTreeMap::new(), final_holds: BTreeSet::new(), read_at: None, lease: LeaseStand::Absent,
            })),
            settled: watch::channel(head).0,
            recovery_due: watch::channel(false).0,
            sent_through: Arc::new(AtomicU64::new(head.0)),
            last_gated: Arc::new(std::sync::Mutex::new(monotonic.now())),
            monotonic,
        }))
    }

    pub fn family(&self) -> Uuid { self.family }

    pub fn classify(frames: impl IntoIterator<Item = impl FrameClass>) -> Result<GatedFrames> {
        GatedFrames::classify(frames)
    }

    /// When the open lease may end: once its sent extent has settled and the stream sent no gated frame for L. A lease
    /// whose last write has no answer may be open, so it is due like an open one.
    pub async fn idle_deadline(&self) -> Option<Tick> {
        let state = self.state.read().await;
        if !gate_step::is_due(state.lease.lease(), self.has_unsettled_tail()) {
            return None;
        }
        Some(*self.last_gated.lock().unwrap_or_else(std::sync::PoisonError::into_inner) + self.interval)
    }

    /// Write admission (H.1.2): writes are judged per unit at append; a restore or rewind is refused while any
    /// instance applies (G3).
    pub async fn admits_restore(&self) -> Result<()> {
        let state = self.state.read().await;
        if !state.gating().is_open() {
            return Err(fenced());
        }
        Ok(())
    }

    /// The issuer of a fence that has gated this stream for more than a minute, and for how long, each fence once. The refusal
    /// of a write does not name the issuer, because the gate can not tell whether the caller may read that database.
    pub async fn long_standing(&self) -> Option<(Uuid, Duration)> {
        let now = self.monotonic.now();
        let mut state = self.state.write().await;
        let fence = state.view.applicable.iter_mut().find(|fence| {
            gate_step::is_told_now(fence.told, (now - fence.since).as_nanos(), FENCE_STANDS_LONG.as_nanos())
        })?;
        fence.told = true;
        Some((fence.identity.issuer, now - fence.since))
    }

    /// The hot path: no I/O unless the lease is due. `mark_read(index, ancestor)` is the mark of `ancestor` the
    /// frame's decision read; an ancestor absent from it reads as never published (H.19 G8).
    pub async fn check(
        &self, frames: &GatedFrames, mark_read: impl Fn(usize, Uuid) -> Option<u64>, last: Lsn,
    ) -> Result<GateCheck> {
        if frames.is_exempt() { return Ok(GateCheck::Exempt); }
        let state = self.current_state().await?;
        frames.check_gating(&state.gating())?;
        self.check_marks(&state, frames, &mark_read)?;
        Ok(GateCheck::Admitted(GateTicket {
            sent_through: Arc::clone(&self.sent_through),
            last_gated: Arc::clone(&self.last_gated),
            monotonic: Arc::clone(&self.monotonic),
            last: Some(last),
            _state: state,
        }))
    }

    async fn current_state(&self) -> Result<OwnedRwLockReadGuard<GateState>> {
        let mut backoff = self.store.cas_backoff();
        loop {
            let state = Arc::clone(&self.state).read_owned().await;
            if self.current(&state) { return Ok(state); }
            drop(state);
            // A renewal never waits on a send: every ticket is released once its group is handed to the keeper
            // (H.15.1, H.19 U1). H.15.10: a renewal that fails refuses gated sends `Busy` until one succeeds.
            backoff.wait().await;
            self.renew().await.map_err(gate_error)?;
        }
    }

    /// K9 per unit (H.1.3, H.17.2(1)): a written unit closed by an ancestor whose mark moved past the frame's read.
    fn check_marks(&self, state: &GateState, frames: &GatedFrames, mark_read: &impl Fn(usize, Uuid) -> Option<u64>) -> Result<()> {
        for (index, frame) in &frames.frames {
            self.check_frame(state, *index, frame, mark_read)?;
        }
        Ok(())
    }

    fn check_frame(&self, state: &GateState, index: usize, frame: &GatedFrame, mark_read: &impl Fn(usize, Uuid) -> Option<u64>) -> Result<()> {
        let Some(units) = frame.written_units() else { return Ok(()) };
        for (ancestor, mask) in &state.masks {
            if !gate_step::mask_moved(mask.mark, mark_read(index, *ancestor)) { continue; }
            if mask.closes_any(units) { return Err(self.closed_frame(frame)); }
        }
        Ok(())
    }

    fn closed_frame(&self, frame: &GatedFrame) -> Anomaly {
        match frame {
            GatedFrame::Commit(_) => hold_gated(),
            GatedFrame::Transaction(_) | GatedFrame::Restore => self.marks.unit_erased(),
        }
    }

    fn current(&self, state: &GateState) -> bool {
        let age = state.read_at.map(|read_at| read_at.elapsed(self.monotonic.as_ref()).as_nanos());
        let is_open = state.lease.held().is_some_and(|(lease, _)| matches!(lease.state, FenceLeaseState::Open { .. }));
        gate_w33_step::view_current(age, self.interval.as_nanos(), is_open)
    }

    pub fn has_unsettled_tail(&self) -> bool {
        gate_step::is_unsettled(self.settled.borrow().0, self.sent_through().0)
    }

    /// The writer's wake to recover an unknown tail after a renewal saw a new instance (H.15.1); recovery itself
    /// starts on every unknown outcome (H.19 U8).
    pub fn recovery_due(&self) -> watch::Receiver<bool> {
        self.recovery_due.subscribe()
    }

    /// The keeper acknowledged every append through `through`.
    pub fn acknowledge(&self, through: Lsn) {
        self.settled.send_if_modified(|settled| {
            if !gate_step::settles_more(settled.0, through.0) { return false; }
            *settled = through;
            true
        });
    }

    /// SL′ recovery, or a definite refusal of everything unacknowledged, fixed the stream's end at `through`: nothing
    /// above it landed or will land under this tenure. Republishes the lease's sent extent as that end (H.15.1).
    pub async fn settle_recovered(&self, through: Lsn) -> Result<()> {
        let mut state = self.state.write().await;
        if let Some(lease) = self.answered_lease(&mut state).await? {
            let recovered = Self::recovered_state(lease, through);
            if let Some(next) = recovered {
                self.replace_lease(&mut state, FenceLease { state: next, ..lease }).await?;
            }
        }
        self.sent_through.store(through.0, Ordering::Release);
        self.acknowledge(through);
        self.recovery_due.send_replace(false);
        Ok(())
    }

    fn recovered_state(lease: FenceLease, through: Lsn) -> Option<FenceLeaseState> {
        match lease.state {
            FenceLeaseState::Open { fence_seen, sent_through } => gate_w33_step::recovered_extent(sent_through.0, through.0)
                .map(|next| FenceLeaseState::Open { fence_seen, sent_through: Lsn(next) }),
            FenceLeaseState::Opening { sent_through } => gate_w33_step::recovered_extent(sent_through.0, through.0)
                .map(|next| FenceLeaseState::Opening { sent_through: Lsn(next) }),
            FenceLeaseState::Ended { .. } => None,
        }
    }

    fn sent_through(&self) -> Lsn {
        Lsn(self.sent_through.load(Ordering::Acquire))
    }

    /// The lease this gate holds. One whose last write has no answer is opened again first: that CAS takes a new `seq`, so
    /// the unanswered write can no longer land, which a read of the store alone would not show.
    async fn answered_lease(&self, state: &mut GateState) -> Result<Option<FenceLease>> {
        if matches!(state.lease, LeaseStand::Unanswered) {
            self.open_lease(state).await?;
        }
        Ok(state.lease.held().map(|(lease, _)| *lease))
    }

    /// Writes `next` over the held lease. The stand is `Unanswered` before the write is sent, so neither an error nor a
    /// dropped future leaves the gate holding a lease that the store no longer has.
    async fn replace_lease(&self, state: &mut GateState, next: FenceLease) -> Result<()> {
        let LeaseStand::Held(_, tag) = std::mem::replace(&mut state.lease, LeaseStand::Unanswered) else { return Err(fenced()) };
        let Some(tag) = next.write(&self.store, self.family, self.stream, Some(&tag)).await? else {
            state.lease = LeaseStand::Absent;
            return Err(fenced());
        };
        state.lease = LeaseStand::Held(next, tag);
        Ok(())
    }

    /// Brings the stored lease up to date for an eraser that waits for it, although no send asks for it. A lease of this epoch
    /// that has not ended is renewed at the slot as it stands, however fresh its last read is. Answers whether everything
    /// that the stream sent has settled, so that the eraser's next look can end its wait.
    pub async fn renew_for_eraser(&self) -> Result<bool> {
        let mut state = self.state.write().await;
        let renew = match gate_w33_step::eraser_action(state.lease.lease()) {
            EraserAction::Read => self.renew_observed().await?,
            EraserAction::Renew => true,
            EraserAction::Skip => false,
        };
        if renew {
            state.read_at = None;
            self.renew_held(&mut state).await?;
        }
        Ok(!self.has_unsettled_tail())
    }

    async fn renew_observed(&self) -> Result<bool> {
        let observed = FenceLease::read(&self.store, self.family, self.stream).await?
            .map(|(lease, _)| (lease.epoch, matches!(lease.state, FenceLeaseState::Ended { .. })));
        Ok(gate_w33_step::renew_observed(self.epoch, observed))
    }

    /// Publishing a lease never waits on the stream (H.15.1): it records the sent extent every released ticket raised.
    async fn renew(&self) -> Result<()> {
        let mut state = self.state.write().await;
        if self.current(&state) { return Ok(()); }
        self.renew_held(&mut state).await
    }

    /// The marks in `draining` that their issuers have not reached.
    async fn still_draining(&self, draining: BTreeMap<Uuid, u64>, read: &BTreeMap<Uuid, ReadMark>) -> Result<BTreeMap<Uuid, u64>> {
        let mut waiting = BTreeMap::new();
        for (issuer, published) in draining {
            let mark = drain_step::observed_mark(read.get(&issuer).copied());
            let flagged = mark.closed && owed_erase::of(&self.store, issuer).await?.is_some();
            if !drained(mark, published, flagged) { waiting.insert(issuer, published); }
        }
        Ok(waiting)
    }

    /// Stores the generation of `view` in the lease, where the lease does not state it yet.
    async fn publish_view(&self, state: &mut GateState, view: &SlotView) -> Result<()> {
        let (lease, _) = state.lease.held().ok_or_else(fenced)?;
        let seen = match lease.state {
            FenceLeaseState::Open { fence_seen, .. } => Some(fence_seen),
            FenceLeaseState::Opening { .. } => None,
            FenceLeaseState::Ended { .. } => return Err(fenced()),
        };
        if gate_step::publish_generation(seen, view.gating_gen) {
            let open = FenceLeaseState::Open { fence_seen: view.gating_gen, sent_through: self.sent_through() };
            let next = FenceLease { state: open, ..*lease };
            self.replace_lease(state, next).await?;
        }
        Ok(())
    }

    fn applicable(&self, slot: &SlotRecord) -> Vec<FenceInstance> {
        slot.instances.iter().filter(|instance| self.ancestors.contains(&instance.identity.issuer)).cloned().collect()
    }

    async fn renew_held(&self, state: &mut GateState) -> Result<()> {
        if gate_w33_step::must_open(state.lease.lease()) {
            self.open_lease(state).await?;
        }
        // H.19 G5: the slot first, then each ancestor's mark, in order and never in parallel.
        let begun = HeldSince::now(self.monotonic.as_ref());
        let slot = SlotRecord::current(&self.store, self.family).await?;
        let now = self.monotonic.now();
        let mut standing = self.applicable(&slot);
        let (masks, read) = self.read_marks(state).await?;
        self.judge_ended(&read, state, &mut standing).await?;
        let view = SlotView {
            gating_gen: slot.gating_gen,
            applicable: standing.into_iter().map(|instance| state.view.seen(instance, now)).collect(),
        };
        let waiting = self.still_draining(state.owed_marks(&view), &read).await?;
        let unseen = state.view.lacks_one_of(&view);
        self.publish_view(state, &view).await?;
        if gate_step::wakes_recovery(unseen, self.has_unsettled_tail()) {
            self.recovery_due.send_replace(true);
        }
        state.view = view;
        state.masks = masks;
        state.draining = waiting;
        state.read_at = Some(begun);
        Ok(())
    }

    /// Reads each ancestor's mark, and its closures where the mark moved since they were read.
    async fn read_marks(&self, state: &GateState) -> Result<(BTreeMap<Uuid, AncestorMask>, BTreeMap<Uuid, ReadMark>)> {
        let (mut masks, mut read) = (BTreeMap::new(), BTreeMap::new());
        for ancestor in &self.ancestors {
            let mark = self.marks.mark(*ancestor).await?;
            let closes = match state.masks.get(ancestor) {
                Some(held) if gate_step::keeps_closures(held.mark, mark.erase) => Arc::clone(&held.closes),
                _ => self.marks.closes(*ancestor, mark.erase).await?,
            };
            masks.insert(*ancestor, AncestorMask { mark: mark.erase, closes });
            read.insert(*ancestor, mark);
        }
        Ok((masks, read))
    }

    /// Judges the instances of the ancestors whose mark `read` shows closed. `standing` are those of the slot, which was read
    /// before the marks. The gate judges for itself, so the answer does not depend on when a delayed writer of the ended
    /// ancestor added an instance, or on a pass that removes it.
    ///
    /// A publication goes where [`drained`] ends the wait for it. A retention hold is put on the ancestor's record first
    /// ([`UnconfirmedHolds::hand_over`]) and goes where that record releases it. One that the record keeps gates its units, also when
    /// the slot no longer has it, and also when its erase was committed and lost ([`gates`]). While the record is missing or can
    /// not be read, nobody knows which units it named, so every unit is gated until the retention authority decides or it is back.
    async fn judge_ended(
        &self, read: &BTreeMap<Uuid, ReadMark>, state: &mut GateState, standing: &mut Vec<FenceInstance>,
    ) -> Result<()> {
        for (&issuer, &mark) in read.iter().filter(|(_, mark)| mark.closed) {
            self.judge_issuer(issuer, mark, state, standing).await?;
        }
        Ok(())
    }

    async fn judge_issuer(&self, issuer: Uuid, mark: ReadMark, state: &mut GateState, standing: &mut Vec<FenceInstance>) -> Result<()> {
        let (own, others): (Vec<_>, Vec<_>) = std::mem::take(standing).into_iter().partition(|instance| instance.identity.issuer == issuer);
        *standing = others;
        if gate_step::is_judged(own.len(), state.final_holds.contains(&issuer)) { return Ok(()); }
        let record = self.handed_over(issuer, &own).await?;
        if gate_step::final_record(record.as_ref().map(UnconfirmedHolds::is_final)) { state.final_holds.insert(issuer); }
        let flagged = self.flags_publication(issuer, &own).await?;
        judge_instances(issuer, mark, flagged, &record, own, standing);
        Ok(())
    }

    /// The record of an ended issuer, with the holds of `own` put on it where it still takes them. `None` while it is missing or
    /// can not be read.
    async fn handed_over(&self, issuer: Uuid, own: &[FenceInstance]) -> Result<Option<UnconfirmedHolds>> {
        let result = UnconfirmedHolds::hand_over(&self.store, issuer, own.iter().filter(|instance| instance.is_of_hold())).await;
        if let Some(record) = crate::answer_step::unless(result, |error| error.fate().turn() == Turn::Stop)? {
            return Ok(Some(record));
        }
        let read = UnconfirmedHolds::of(&self.store, issuer).await;
        Ok(crate::answer_step::unless(read, |error| error.fate().turn() == Turn::Stop)?.flatten())
    }

    /// Whether the stored record of an issuer flags this member with a publication among `own`.
    async fn flags_publication(&self, issuer: Uuid, own: &[FenceInstance]) -> Result<bool> {
        Ok(own.iter().any(|instance| !instance.is_hold()) && owed_erase::of(&self.store, issuer).await?.is_some())
    }

    /// The lease that this gate opens over `previous`, and the tag that its write expects.
    fn opening<'a>(&self, previous: Option<&'a (FenceLease, Tag)>) -> Result<(FenceLease, Option<&'a Tag>)> {
        let observed = previous.map(|(lease, tag)| (lease.epoch, lease.seq, tag));
        match gate_w33_step::lease_opening(self.epoch, observed) {
            LeaseOpening::Write { seq, expected } => {
                let state = FenceLeaseState::Opening { sent_through: self.sent_through() };
                Ok((FenceLease { epoch: self.epoch, seq, state }, expected))
            }
            LeaseOpening::Fenced => Err(fenced()),
            LeaseOpening::Exhausted => Err(malformed()),
        }
    }

    /// Announces the lease before the slot is read (H.8). It CASes over a lower epoch's record in any state, over
    /// absent or `Ended` at its own epoch, and over its own epoch's lease, there being one writer per epoch (H.19 U2).
    async fn open_lease(&self, state: &mut GateState) -> Result<()> {
        let mut previous = state.lease.take_held();
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            if let Some(held) = self.try_open(previous.take()).await? {
                state.lease = held;
                return Ok(());
            }
        }
    }

    async fn try_open(&self, previous: Option<(FenceLease, Tag)>) -> Result<Option<LeaseStand>> {
        let previous = match previous {
            Some(held) => Some(held),
            None => FenceLease::read(&self.store, self.family, self.stream).await?,
        };
        let (next, expected) = self.opening(previous.as_ref())?;
        Ok(next.write(&self.store, self.family, self.stream, expected).await?.map(|tag| LeaseStand::Held(next, tag)))
    }

    /// The writer's idle tick: ends the lease once its sent extent settled and no gated frame went out for L. A lease
    /// with an unknown tail stays open until recovery settles it (H.19 U8), so an `Ended` lease is final.
    pub async fn end_idle(&self) -> Result<()> {
        let mut state = self.state.write().await;
        let last_gated = *self.last_gated.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !gate_w33_step::interval_elapsed((self.monotonic.now() - last_gated).as_nanos(), self.interval.as_nanos()) {
            return Ok(());
        }
        let Some(lease) = self.answered_lease(&mut state).await? else { return Ok(()); };
        self.end_answered(&mut state, lease).await
    }

    async fn end_answered(&self, state: &mut GateState, lease: FenceLease) -> Result<()> {
        if let FenceLeaseState::Ended { .. } = lease.state { return Ok(()); }
        let last = self.sent_through();
        let settled = self.settled.borrow().0;
        if !gate_w33_step::may_end(settled, last.0, *self.recovery_due.borrow()) {
            return Ok(());
        }
        let ended = FenceLease { state: FenceLeaseState::Ended { last }, ..lease };
        self.replace_lease(state, ended).await?;
        state.read_at = None;
        Ok(())
    }
}

/// An instance that the gate keeps by itself, whatever the slot has.
fn kept_instance(identity: FenceIdentity, held: HeldUnits) -> FenceInstance {
    FenceInstance {
        identity, added_at: 0, phase: FencePhase::Captured, held, subtree: Vec::new(), coordinator: None, ticket: None,
    }
}

/// Puts into `standing` what the instances `own` of an ended issuer and its `record` still gate.
fn judge_instances(
    issuer: Uuid, mark: ReadMark, flagged: bool, record: &Option<UnconfirmedHolds>, own: Vec<FenceInstance>, standing: &mut Vec<FenceInstance>,
) {
    if record.is_none() {
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 0, h: 0 };
        standing.push(kept_instance(FenceIdentity { issuer, request_id: NO_REQUEST, attempt, instance: [0; 16] }, HeldUnits::All));
    }
    standing.extend(own.into_iter().filter_map(|instance| judged(mark, flagged, record, instance)));
    keep_recorded(record, standing);
}

fn publication_over(mark: ReadMark, flagged: bool, phase: FencePhase) -> bool {
    match phase {
        FencePhase::Publishing { mark: published } => drained(mark, published, flagged),
        FencePhase::Arming | FencePhase::Capturing | FencePhase::Captured | FencePhase::Granted { .. } => true,
    }
}

/// What one instance of an ended issuer still gates, if anything. [`drained`] and [`gates`] decide.
fn judged(mark: ReadMark, flagged: bool, record: &Option<UnconfirmedHolds>, instance: FenceInstance) -> Option<FenceInstance> {
    let over = publication_over(mark, flagged, instance.phase);
    let hold = drain_step::hold_evidence(instance.is_of_hold(), record.as_ref().map(|record| record.says(&instance.identity)));
    let units = instance.hold_units();
    match gates(over, hold, !units.is_empty()) {
        Gates::Everything if over => Some(kept_instance(instance.identity, HeldUnits::All)),
        Gates::Everything => Some(instance),
        Gates::HeldUnits => Some(kept_instance(instance.identity, HeldUnits::Units(units))),
        Gates::Nothing => None,
    }
}

/// Keeps the holds of `record` gated that the slot no longer has.
fn keep_recorded(record: &Option<UnconfirmedHolds>, standing: &mut Vec<FenceInstance>) {
    for hold in record.iter().flat_map(UnconfirmedHolds::kept) {
        if standing.iter().any(|instance| instance.identity == hold.identity) { continue; }
        let units = if hold.units.is_empty() { HeldUnits::All } else { HeldUnits::Units(hold.units.clone()) };
        standing.push(kept_instance(hold.identity, units));
    }
}

/// The refusal of an append whose renewal failed. A renewal can be sent again, so one that may be tells the append to wait.
fn gate_error(error: Anomaly) -> Anomaly {
    match error.fate().turn() {
        Turn::Again | Turn::SameKey => fenced(),
        Turn::Stop => error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lineage::owed_erase::{self, OwedErase};

    const FAMILY: Uuid = Uuid::from_u128(1);
    const STREAM: Uuid = Uuid::from_u128(3);

    struct Unmarked;

    #[async_trait::async_trait]
    impl FenceMarks for Unmarked {
        async fn mark(&self, _: Uuid) -> Result<ReadMark> { Ok(ReadMark { erase: None, closed: false }) }
        async fn closes(&self, _: Uuid, _: Option<u64>) -> Result<Closes> { Ok(Arc::new(|_| false)) }
        fn unit_erased(&self) -> Anomaly { fenced() }
    }

    fn gate(interval: Duration) -> Arc<FenceGate> {
        FenceGate::descendant(
            Arc::new(crate::memory::units()), FAMILY, Uuid::from_u128(2), vec![FAMILY], STREAM, 1, Lsn(0),
            interval, Arc::new(Unmarked), rtdb_effects::system::monotonic(),
        ).unwrap()
    }

    use rtdb_effects::deterministic::SuspendClock;

    fn watched_gate(clock: Arc<SuspendClock>, marks: Arc<dyn FenceMarks>) -> Arc<FenceGate> {
        FenceGate::descendant(
            Arc::new(crate::memory::units()), FAMILY, Uuid::from_u128(2), vec![FAMILY], STREAM, 1, Lsn(0),
            FENCE_LEASE, marks, clock,
        ).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn suspend_expires_the_cached_fence_view() {
        let clock = Arc::new(SuspendClock::default());
        let gate = watched_gate(clock.clone(), Arc::new(Unmarked));
        gate.renew().await.unwrap();
        let state = gate.state.read().await;
        assert!(gate.current(&state));
        clock.suspend(FENCE_LEASE);
        assert!(!gate.current(&state));
    }

    struct SlowMark(Arc<SuspendClock>);

    #[async_trait::async_trait]
    impl FenceMarks for SlowMark {
        async fn mark(&self, ancestor: Uuid) -> Result<ReadMark> {
            self.0.suspend(FENCE_LEASE);
            Unmarked.mark(ancestor).await
        }
        async fn closes(&self, ancestor: Uuid, mark: Option<u64>) -> Result<Closes> {
            Unmarked.closes(ancestor, mark).await
        }
        fn unit_erased(&self) -> Anomaly { fenced() }
    }

    #[tokio::test(start_paused = true)]
    async fn renewal_io_cannot_grant_a_fresh_interval_to_an_old_slot() {
        let clock = Arc::new(SuspendClock::default());
        let gate = watched_gate(clock.clone(), Arc::new(SlowMark(clock)));
        gate.renew().await.unwrap();
        let state = gate.state.read().await;
        assert!(state.lease.held().is_some());
        assert!(!gate.current(&state));
    }

    /// A lost issuer whose mark stands at 4, open until the test closes it.
    struct Lost(std::sync::atomic::AtomicBool);

    #[async_trait::async_trait]
    impl FenceMarks for Lost {
        async fn mark(&self, _: Uuid) -> Result<ReadMark> { Ok(ReadMark { erase: Some(4), closed: self.0.load(Ordering::SeqCst) }) }
        async fn closes(&self, _: Uuid, _: Option<u64>) -> Result<Closes> { Ok(Arc::new(|_| false)) }
        fn unit_erased(&self) -> Anomaly { fenced() }
    }

    /// The erase at 7 never reached the mark. The instance is gone, and only the closed mark together with the stored flag
    /// ends the wait.
    #[tokio::test]
    async fn a_removed_publication_of_a_lost_issuer_gates_until_its_mark_is_closed_and_the_member_is_flagged() {
        let store = Arc::new(crate::memory::units());
        let (member, marks) = (Uuid::from_u128(2), Arc::new(Lost(std::sync::atomic::AtomicBool::new(false))));
        let gate = FenceGate::descendant(
            Arc::clone(&store), FAMILY, member, vec![FAMILY], STREAM, 1, Lsn(0),
            Duration::from_secs(3600), Arc::clone(&marks) as Arc<dyn FenceMarks>, rtdb_effects::system::monotonic(),
        ).unwrap();
        let opens = async || {
            let mut state = gate.state.write().await;
            state.read_at = None;
            gate.renew_held(&mut state).await.unwrap();
            let gating = state.gating();
            !gating.all && gating.units.is_empty()
        };
        assert!(opens().await);
        ForkFence::publication(FAMILY, FAMILY, 7).open_publication(&store, Vec::new()).await.unwrap();
        assert!(!opens().await);
        UnconfirmedHolds::open(&store, FAMILY, false).await.unwrap();
        ForkFence::release_ended(&store, FAMILY, FAMILY).await.unwrap();
        assert!(!opens().await, "the mark is open, so a late publisher can still raise it");
        marks.0.store(true, Ordering::SeqCst);
        assert!(!opens().await, "nobody told the member of the erase");
        owed_erase::record(&store, &OwedErase {
            database: FAMILY, end: 9, erased_through: Some(4), last_masking: 7, unreadable: Vec::new(), named: Vec::new(),
            refusal: "declared-loss".into(), relatives: BTreeSet::from([member]),
        }).await.unwrap();
        assert!(opens().await);
    }

    /// Unrun. A gate of a member of `FAMILY`, which was lost with its mark closed at 4.
    fn gate_after_a_loss(store: &Arc<UnitStore>) -> Arc<FenceGate> {
        FenceGate::descendant(
            Arc::clone(store), FAMILY, Uuid::from_u128(2), vec![FAMILY], STREAM, 1, Lsn(0), Duration::from_secs(3600),
            Arc::new(Lost(std::sync::atomic::AtomicBool::new(true))), rtdb_effects::system::monotonic(),
        ).unwrap()
    }

    async fn renewed(gate: &FenceGate) -> Gating {
        let mut state = gate.state.write().await;
        state.read_at = None;
        gate.renew_held(&mut state).await.unwrap();
        state.gating()
    }

    /// Unrun. The mark is closed and no pass has settled the slot yet, when a stalled writer of the lost database adds the instance.
    /// The member writes.
    #[tokio::test]
    async fn a_publication_that_a_lost_issuer_adds_after_its_mark_closed_gates_nobody() {
        let store = Arc::new(crate::memory::units());
        UnconfirmedHolds::open(&store, FAMILY, true).await.unwrap();
        owed_erase::record(&store, &OwedErase {
            database: FAMILY, end: 9, erased_through: Some(4), last_masking: 7, unreadable: Vec::new(), named: Vec::new(),
            refusal: "declared-loss".into(), relatives: BTreeSet::from([Uuid::from_u128(2)]),
        }).await.unwrap();
        let gate = gate_after_a_loss(&store);
        assert!(renewed(&gate).await.is_open());
        ForkFence::publication(FAMILY, FAMILY, 7).open_publication(&store, Vec::new()).await.unwrap();
        assert!(renewed(&gate).await.is_open());
    }

    /// Unrun. A late hold gates its units only where somebody may have been told of it, and then until the retention authority decides, with
    /// the instance in the slot or without. Either way the gate itself puts it on record.
    #[tokio::test]
    async fn a_late_hold_of_a_lost_issuer_gates_its_units_until_the_decision_if_somebody_may_have_been_told() {
        let unit = [7; 32];
        for told in [false, true] {
            let store = Arc::new(crate::memory::units());
            UnconfirmedHolds::open(&store, FAMILY, told).await.unwrap();
            let gate = gate_after_a_loss(&store);
            assert!(renewed(&gate).await.is_open());

            let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
            let hold = ForkFence::hold(FAMILY, FAMILY, [2; 32], attempt, BTreeSet::from([(b"case".to_vec(), BTreeSet::from([unit]))]));
            let HoldOpen::Opened(late) = hold.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("it opens") };
            let kept = Gating { all: false, units: if told { BTreeSet::from([unit]) } else { BTreeSet::new() } };
            assert_eq!(renewed(&gate).await, kept);
            let record = UnconfirmedHolds::of(&store, FAMILY).await.unwrap().unwrap();
            assert_eq!(record.holds.iter().map(|hold| hold.identity).collect::<Vec<_>>(), [late.identity]);

            ForkFence::release_ended(&store, FAMILY, FAMILY).await.unwrap();
            assert!(!ForkFence::stands(&store, FAMILY, FAMILY).await.unwrap(), "another hold of the family can open");
            assert_eq!(renewed(&gate).await, kept);
            UnconfirmedHolds::decided_by_the_authority(&store, FAMILY).await;
            assert!(renewed(&gate).await.is_open());
        }
    }

    /// Unrun. The hold's erase is lost with the log, either just before the hold became its publication or just after, when no
    /// ledger entry names the units yet. The caller had no answer. The units stay gated until the retention authority decides, and until
    /// the member is flagged with the lost erase, every unit.
    #[tokio::test]
    async fn a_hold_whose_committed_erase_was_lost_gates_its_units_until_the_decision() {
        let units = BTreeSet::from([[7; 32], [8; 32]]);
        for published in [false, true] {
            let store = Arc::new(crate::memory::units());
            let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
            let hold = ForkFence::hold(FAMILY, FAMILY, [2; 32], attempt, BTreeSet::from([(b"case".to_vec(), units.clone())]));
            let HoldOpen::Opened(_) = hold.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("it opens") };
            hold.seal_capture(&store).await.unwrap();
            if published { assert!(hold.publish_hold(&store, |phase| *phase == FencePhase::Captured, 9).await.unwrap()); }

            UnconfirmedHolds::open(&store, FAMILY, true).await.unwrap();
            let gate = gate_after_a_loss(&store);
            assert_eq!(renewed(&gate).await.all, published, "nobody told the member of the erase at 9");
            owed_erase::record(&store, &OwedErase {
                database: FAMILY, end: 9, erased_through: Some(4), last_masking: 9, unreadable: Vec::new(), named: Vec::new(),
                refusal: "declared-loss".into(), relatives: BTreeSet::from([Uuid::from_u128(2)]),
            }).await.unwrap();
            let kept = Gating { all: false, units: units.clone() };
            assert_eq!(renewed(&gate).await, kept);
            let record = ForkFence::release_ended(&store, FAMILY, FAMILY).await.unwrap();
            assert_eq!(record.waiting(), (1, 2), "the operator learns of one hold on two units");
            assert_eq!(renewed(&gate).await, kept);
            assert_eq!(renewed(&gate_after_a_loss(&store)).await, kept, "a gate that never saw the instance knows the units too");

            UnconfirmedHolds::decided_by_the_authority(&store, FAMILY).await;
            assert!(renewed(&gate).await.is_open());
            let record = UnconfirmedHolds::of(&store, FAMILY).await.unwrap().unwrap();
            assert!(record.holds.len() == 1 && record.holds[0].units.is_empty(), "the digests go with the decision");
        }
    }

    /// Unrun. The record is gone although the mark is closed. Nobody knows what it named, so everything is gated until the
    /// retention authority decides.
    #[tokio::test]
    async fn a_missing_record_of_an_ended_issuer_gates_every_unit() {
        let store = Arc::new(crate::memory::units());
        let gate = gate_after_a_loss(&store);
        assert!(renewed(&gate).await.all);
        UnconfirmedHolds::decided_by_the_authority(&store, FAMILY).await;
        assert!(renewed(&gate).await.is_open());
    }

    async fn stored(gate: &FenceGate) -> FenceLease {
        FenceLease::read(&gate.store, FAMILY, STREAM).await.unwrap().unwrap().0
    }

    #[test]
    fn opening_advances_the_observed_lease_without_crossing_a_newer_epoch() {
        let gate = gate(Duration::ZERO);
        gate.sent_through.store(9, Ordering::Release);
        let state = FenceLeaseState::Opening { sent_through: Lsn(9) };
        assert_eq!(gate.opening(None).unwrap(), (FenceLease { epoch: 1, seq: 1, state }, None));

        let ended = FenceLeaseState::Ended { last: Lsn(4) };
        let previous = |epoch, seq| (FenceLease { epoch, seq, state: ended }, Tag("observed".into()));
        for epoch in [0, 1] {
            let held = previous(epoch, u64::MAX - 1);
            assert_eq!(gate.opening(Some(&held)).unwrap(), (FenceLease { epoch: 1, seq: u64::MAX, state }, Some(&held.1)));
            assert_eq!(gate.opening(Some(&previous(epoch, u64::MAX))).unwrap_err().code, malformed().code);
        }
        for seq in [1, u64::MAX] {
            assert_eq!(gate.opening(Some(&previous(2, seq))).unwrap_err().code, fenced().code);
        }
    }

    #[test]
    fn a_cached_view_expires_at_the_first_idle_instant() {
        use gate_w33_step::{interval_elapsed, view_current};

        assert!(!view_current(None, 10, true));
        assert!(!view_current(Some(9), 10, false));
        for (age, interval, current) in [(9, 10, true), (10, 10, false), (11, 10, false), (0, 0, false)] {
            assert_eq!(view_current(Some(age), interval, true), current);
            assert_eq!(interval_elapsed(age, interval), !current);
        }
    }

    #[tokio::test]
    async fn an_idle_lease_waits_for_both_settlement_and_recovery() {
        let gate = gate(Duration::ZERO);
        gate.renew().await.unwrap();
        let before = stored(&gate).await;
        gate.sent_through.store(9, Ordering::Release);
        gate.end_idle().await.unwrap();
        assert_eq!(stored(&gate).await, before);

        gate.recovery_due.send_replace(true);
        gate.acknowledge(Lsn(9));
        gate.end_idle().await.unwrap();
        assert_eq!(stored(&gate).await, before);

        gate.settle_recovered(Lsn(9)).await.unwrap();
        gate.end_idle().await.unwrap();
        assert_eq!(stored(&gate).await.state, FenceLeaseState::Ended { last: Lsn(9) });
    }

    #[tokio::test]
    async fn recovery_retracts_an_unanswered_extent_without_changing_the_fence() {
        let gate = gate(Duration::from_secs(3600));
        gate.sent_through.store(9, Ordering::Release);
        gate.renew().await.unwrap();
        let before = stored(&gate).await;
        let FenceLeaseState::Open { fence_seen, sent_through: Lsn(9) } = before.state else { panic!("expected an open lease") };
        gate.settle_recovered(Lsn(4)).await.unwrap();
        let expected = FenceLease { state: FenceLeaseState::Open { fence_seen, sent_through: Lsn(4) }, ..before };
        assert_eq!(stored(&gate).await, expected);
        assert_eq!(gate.sent_through(), Lsn(4));
        let repaired = FenceLease::read(&gate.store, FAMILY, STREAM).await.unwrap();
        gate.settle_recovered(Lsn(4)).await.unwrap();
        assert_eq!(FenceLease::read(&gate.store, FAMILY, STREAM).await.unwrap(), repaired);
    }

    /// Stores `Ended` over the held lease and forgets the answer, as a failed or dropped `end_idle` leaves the gate.
    async fn end_unanswered(gate: &FenceGate) {
        let mut state = gate.state.write().await;
        let LeaseStand::Held(lease, tag) = std::mem::replace(&mut state.lease, LeaseStand::Unanswered) else { panic!("no held lease") };
        FenceLease { state: FenceLeaseState::Ended { last: Lsn(0) }, ..lease }
            .write(&gate.store, FAMILY, STREAM, Some(&tag)).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn an_unanswered_end_admits_nothing_until_the_lease_is_open_again() {
        let gate = gate(Duration::from_secs(3600));
        gate.renew().await.unwrap();
        assert!(gate.current(&*gate.state.read().await));
        let before = stored(&gate).await;

        end_unanswered(&gate).await;
        assert!(!gate.current(&*gate.state.read().await));

        gate.renew().await.unwrap();
        assert!(gate.current(&*gate.state.read().await));
        let after = stored(&gate).await;
        assert!(matches!(after.state, FenceLeaseState::Open { .. }));
        assert!(after.seq > before.seq);
    }

    #[tokio::test]
    async fn an_unanswered_end_is_due_and_ended_again_under_a_new_sequence() {
        let gate = gate(Duration::ZERO);
        gate.renew().await.unwrap();
        let before = stored(&gate).await;
        end_unanswered(&gate).await;
        assert!(gate.idle_deadline().await.is_some());

        gate.end_idle().await.unwrap();
        let after = stored(&gate).await;
        assert!(matches!(after.state, FenceLeaseState::Ended { last: Lsn(0) }));
        assert!(after.seq > before.seq);
        assert!(gate.idle_deadline().await.is_none());
    }

    #[tokio::test]
    async fn a_recovery_over_an_unanswered_end_leaves_a_lease_to_renew() {
        let gate = gate(Duration::from_secs(3600));
        gate.renew().await.unwrap();
        end_unanswered(&gate).await;

        gate.settle_recovered(Lsn(4)).await.unwrap();
        assert!(matches!(stored(&gate).await.state, FenceLeaseState::Opening { sent_through: Lsn(4) }));
        assert!(!gate.current(&*gate.state.read().await));
    }

    #[tokio::test]
    async fn an_eraser_renews_only_a_live_stored_lease_of_this_epoch() {
        let opening = FenceLeaseState::Opening { sent_through: Lsn(0) };
        let ended = FenceLeaseState::Ended { last: Lsn(0) };
        for (epoch, state, renew) in [(0, opening, false), (2, opening, false), (1, ended, false), (1, opening, true)] {
            let gate = gate(Duration::from_secs(3600));
            let before = FenceLease { epoch, seq: 7, state };
            before.write(&gate.store, FAMILY, STREAM, None).await.unwrap().unwrap();
            assert!(gate.renew_for_eraser().await.unwrap());
            let after = stored(&gate).await;
            if renew {
                assert_eq!((after.epoch, after.seq), (epoch, before.seq + 1));
                assert!(matches!(after.state, FenceLeaseState::Open { .. }));
            } else {
                assert_eq!(after, before);
            }
        }
    }

    #[tokio::test]
    async fn a_waiting_eraser_gets_a_lease_that_says_how_far_the_stream_sent() {
        let gate = gate(Duration::from_secs(3600));
        assert!(gate.renew_for_eraser().await.unwrap());
        assert!(FenceLease::read(&gate.store, FAMILY, STREAM).await.unwrap().is_none(), "a stream that holds no lease opens none");

        gate.renew().await.unwrap();
        end_unanswered(&gate).await;
        gate.sent_through.store(9, Ordering::Release);
        assert!(!gate.renew_for_eraser().await.unwrap(), "what was sent has not settled");
        assert!(matches!(stored(&gate).await.state, FenceLeaseState::Open { sent_through: Lsn(9), .. }));

        gate.acknowledge(Lsn(9));
        assert!(gate.renew_for_eraser().await.unwrap());
    }

    #[test]
    fn renewal_preserves_definite_refusals() {
        let unsupported = Anomaly::from_code(rtdb_unit_contract::errors::LINEAGE_MANIFEST_FORMAT, "unknown format");
        let denied = Anomaly::from_code(rtdb_unit_contract::error::PERMISSION_DENIED, "permission denied");
        let corrupt = malformed();
        for error in [unsupported, denied, corrupt] {
            let code = error.code.clone();
            assert_eq!(gate_error(error).code, code);
        }
        let busy = Anomaly::from_code(rtdb_store::errors::CONTENDED, "lost the tag");
        assert_eq!(gate_error(busy).code, fenced().code);
    }
}
