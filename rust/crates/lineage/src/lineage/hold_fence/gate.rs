//! A descendant writer seat's lease and cached append admission (§2.10-H.1.2, H.8, H.15.1, H.15.10, H.19).
//!
//! The gate does no unit-store I/O on an append. It renews at most once per lease interval while its stream sends
//! gated frames, and it ends its lease once the stream is idle. A renewal announces its lease before it reads the slot
//! (H.8), reads the slot before any ancestor's mark (H.19 G5), and publishes the slot generation it read (H.19 G1).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::{OwnedRwLockReadGuard, RwLock, watch};
use logkeeper_contract::effects::{Monotonic, Tick};
use rtdb_value::outcome::Turn;


use super::*;
use logkeeper_contract::Lsn as KeeperLsn;

/// L: the lease interval, one setting everywhere (H.15.11).
pub const HOLD_LEASE: Duration = Duration::from_secs(1);

/// `HOLD_POLL`: 1 ms doubling to 50 ms (H.15.11). Answers the pause after `pause`.
pub fn hold_poll(pause: Option<Duration>) -> Duration {
    pause.map_or(Duration::from_millis(1), |pause| (pause * 2).min(Duration::from_millis(50)))
}

/// Which closed units an ancestor's erase ledger holds through its mark.
pub type Closes = Arc<dyn Fn(&[u8; 32]) -> bool + Send + Sync>;

/// Every strict ancestor's erase-ledger mark and closures (H.19 G8), read without depending on the ledger's types.
#[async_trait::async_trait]
pub trait HoldMarks: Send + Sync {
    /// The ancestor's published masking mark: one GET.
    async fn mark(&self, ancestor: Uuid) -> Result<Option<u64>>;

    /// The ancestor's closures through `mark`, read only once its mark moved.
    async fn closes(&self, ancestor: Uuid, mark: Option<u64>) -> Result<Closes>;

    /// K9's refusal of a transaction writing a unit closed since its decision.
    fn unit_erased(&self) -> Anomaly;
}

struct AncestorMask {
    mark: Option<u64>,
    closes: Closes,
}

/// The instances of the slot that apply to this member, by its own ancestry (H.17.1, H.19 G2).
#[derive(Default)]
struct SlotView {
    gating_gen: u64,
    applicable: Vec<(FenceIdentity, FencePhase, HeldUnits)>,
}

struct GateState {
    view: SlotView,
    /// Removed publications keep every unit gated until the issuer's refreshed mark reaches theirs (H.19 U5).
    draining: BTreeMap<Uuid, u64>,
    masks: BTreeMap<Uuid, AncestorMask>,
    read_at: Option<Tick>,
    lease: Option<(HoldLease, Tag)>,
}

impl GateState {
    fn gating(&self) -> Gating {
        let mut gating = Gating { all: !self.draining.is_empty(), units: BTreeSet::new() };
        for (_, _, held) in &self.view.applicable {
            match held {
                HeldUnits::All => gating.all = true,
                HeldUnits::Units(units) => gating.units.extend(units.iter().copied()),
            }
        }
        gating
    }
}

/// One monitor per seated physical stream of a descendant member. The writer drives renewals and idle expiry.
pub struct HoldGate {
    store: Arc<UnitStore>,
    family: Uuid,
    /// The member's strict ancestors from its birth record: the only issuers whose instances gate it (H.19 G2).
    ancestors: Vec<Uuid>,
    stream: Uuid,
    epoch: u64,
    interval: Duration,
    marks: Arc<dyn HoldMarks>,
    state: Arc<RwLock<GateState>>,
    settled: watch::Sender<KeeperLsn>,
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
    last: Option<KeeperLsn>,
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

impl HoldGate {
    /// The gate of a member's stream; `None` for the family founder, which has no ancestor to be gated by (H.19 G2).
    #[allow(clippy::too_many_arguments)]
    pub fn descendant(
        store: Arc<UnitStore>, family: Uuid, member: Uuid, ancestors: Vec<Uuid>, stream: Uuid, epoch: u64, head: KeeperLsn,
        interval: Duration, marks: Arc<dyn HoldMarks>, monotonic: Arc<dyn Monotonic>,
    ) -> Option<Arc<Self>> {
        (member != family && !ancestors.is_empty()).then(|| Arc::new(Self {
            store, family, ancestors, stream, epoch, interval, marks,
            state: Arc::new(RwLock::new(GateState {
                view: SlotView::default(), draining: BTreeMap::new(), masks: BTreeMap::new(), read_at: None, lease: None,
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

    /// When the open lease may end: once its sent extent has settled and the stream sent no gated frame for L.
    pub async fn idle_deadline(&self) -> Option<Tick> {
        let state = self.state.read().await;
        let (lease, _) = state.lease.as_ref()?;
        if matches!(lease.state, HoldLeaseState::Ended { .. }) || self.has_unsettled_tail() {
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

    /// The hot path: no I/O unless the lease is due. `mark_read(index, ancestor)` is the mark of `ancestor` the
    /// frame's decision read; an ancestor absent from it reads as never published (H.19 G8).
    pub async fn check(
        &self, frames: &GatedFrames, mark_read: impl Fn(usize, Uuid) -> Option<u64>, last: KeeperLsn,
    ) -> Result<GateCheck> {
        if frames.is_exempt() { return Ok(GateCheck::Exempt); }
        let mut backoff = self.store.cas_backoff();
        loop {
            let state = Arc::clone(&self.state).read_owned().await;
            if self.current(&state) {
                frames.check_gating(&state.gating())?;
                self.check_marks(&state, frames, &mark_read)?;
                return Ok(GateCheck::Admitted(GateTicket {
                    sent_through: Arc::clone(&self.sent_through),
                    last_gated: Arc::clone(&self.last_gated),
                    monotonic: Arc::clone(&self.monotonic),
                    last: Some(last),
                    _state: state,
                }));
            }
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
            let Some(units) = frame.written_units() else { continue };
            for (ancestor, mask) in &state.masks {
                if mask.mark <= mark_read(*index, *ancestor) { continue; }
                if units.iter().any(|unit| (mask.closes)(unit)) {
                    return Err(match frame {
                        GatedFrame::Commit(_) => hold_gated(),
                        _ => self.marks.unit_erased(),
                    });
                }
            }
        }
        Ok(())
    }

    fn current(&self, state: &GateState) -> bool {
        state.read_at.is_some_and(|read_at| self.monotonic.now() - read_at < self.interval)
            && state.lease.as_ref().is_some_and(|(lease, _)| matches!(lease.state, HoldLeaseState::Open { .. }))
    }

    pub fn has_unsettled_tail(&self) -> bool {
        *self.settled.borrow() < self.sent_through()
    }

    /// The writer's wake to recover an unknown tail after a renewal saw a new instance (H.15.1); recovery itself
    /// starts on every unknown outcome (H.19 U8).
    pub fn recovery_due(&self) -> watch::Receiver<bool> {
        self.recovery_due.subscribe()
    }

    /// The keeper acknowledged every append through `through`.
    pub fn acknowledge(&self, through: KeeperLsn) {
        self.settled.send_if_modified(|settled| {
            if through <= *settled { return false; }
            *settled = through;
            true
        });
    }

    /// SL′ recovery, or a definite refusal of everything unacknowledged, fixed the stream's end at `through`: nothing
    /// above it landed or will land under this tenure. Republishes the lease's sent extent as that end (H.15.1).
    pub async fn settle_recovered(&self, through: KeeperLsn) -> Result<()> {
        let mut state = self.state.write().await;
        if let Some((lease, tag)) = &state.lease {
            let recovered = match lease.state {
                HoldLeaseState::Open { fence_seen, .. } => Some(HoldLeaseState::Open { fence_seen, sent_through: Lsn(through.0) }),
                HoldLeaseState::Opening { .. } => Some(HoldLeaseState::Opening { sent_through: Lsn(through.0) }),
                HoldLeaseState::Ended { .. } => None,
            };
            if let Some(recovered) = recovered.map(|state| HoldLease { state, ..*lease }).filter(|recovered| recovered != lease) {
                let tag = recovered.write(&self.store, self.family, self.stream, Some(tag)).await?.ok_or_else(fenced)?;
                state.lease = Some((recovered, tag));
            }
        }
        self.sent_through.store(through.0, Ordering::Release);
        self.acknowledge(through);
        self.recovery_due.send_replace(false);
        Ok(())
    }

    fn sent_through(&self) -> KeeperLsn {
        KeeperLsn(self.sent_through.load(Ordering::Acquire))
    }

    /// Publishing a lease never waits on the stream (H.15.1): it records the sent extent every released ticket raised.
    async fn renew(&self) -> Result<()> {
        let mut state = self.state.write().await;
        if self.current(&state) { return Ok(()); }
        if !state.lease.as_ref().is_some_and(|(lease, _)| matches!(lease.state, HoldLeaseState::Opening { .. } | HoldLeaseState::Open { .. })) {
            self.open_lease(&mut state).await?;
        }
        // H.19 G5: the slot first, then each ancestor's mark, in order and never in parallel.
        let slot = SlotRecord::current(&self.store, self.family).await?;
        let view = SlotView {
            gating_gen: slot.gating_gen,
            applicable: slot.instances.iter().filter(|instance| self.ancestors.contains(&instance.identity.issuer))
                .map(|instance| (instance.identity, instance.phase, instance.held.clone())).collect(),
        };
        let mut masks = BTreeMap::new();
        for ancestor in &self.ancestors {
            let mark = self.marks.mark(*ancestor).await?;
            let closes = match state.masks.get(ancestor) {
                Some(held) if held.mark == mark => Arc::clone(&held.closes),
                _ => self.marks.closes(*ancestor, mark).await?,
            };
            masks.insert(*ancestor, AncestorMask { mark, closes });
        }
        // H.19 U5: a removed hold instance drops its units at once; a removed publication keeps every unit gated
        // until its issuer's refreshed mark reaches the published one.
        let mut draining = state.draining.clone();
        for (identity, phase, _) in &state.view.applicable {
            if let FencePhase::Publishing { mark } = phase
                && !view.applicable.iter().any(|(standing, _, _)| standing == identity)
            {
                let held = draining.entry(identity.issuer).or_insert(*mark);
                *held = (*held).max(*mark);
            }
        }
        draining.retain(|issuer, mark| masks.get(issuer).and_then(|mask| mask.mark) < Some(*mark));
        let unseen = view.applicable.iter()
            .any(|(identity, _, _)| !state.view.applicable.iter().any(|(seen, _, _)| seen == identity));
        let (lease, tag) = state.lease.as_ref().ok_or_else(fenced)?;
        let open = match lease.state {
            HoldLeaseState::Open { fence_seen, .. } if fence_seen == view.gating_gen => None,
            HoldLeaseState::Open { .. } | HoldLeaseState::Opening { .. } => Some(HoldLease {
                state: HoldLeaseState::Open { fence_seen: view.gating_gen, sent_through: Lsn(self.sent_through().0) }, ..*lease
            }),
            HoldLeaseState::Ended { .. } => return Err(fenced()),
        };
        if let Some(open) = open {
            let Some(tag) = open.write(&self.store, self.family, self.stream, Some(tag)).await? else {
                state.lease = None;
                return Err(fenced());
            };
            state.lease = Some((open, tag));
        }
        if unseen && self.has_unsettled_tail() {
            self.recovery_due.send_replace(true);
        }
        state.view = view;
        state.masks = masks;
        state.draining = draining;
        state.read_at = Some(self.monotonic.now());
        Ok(())
    }

    /// Announces the lease before the slot is read (H.8). It CASes over a lower epoch's record in any state, over
    /// absent or `Ended` at its own epoch, and over its own epoch's lease, there being one writer per epoch (H.19 U2).
    async fn open_lease(&self, state: &mut GateState) -> Result<()> {
        let opening = |seq| HoldLease { epoch: self.epoch, seq, state: HoldLeaseState::Opening { sent_through: Lsn(self.sent_through().0) } };
        let mut previous = state.lease.take();
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            if previous.is_none() {
                previous = HoldLease::read(&self.store, self.family, self.stream).await?;
            }
            let (next, expected) = match &previous {
                Some((lease, _)) if lease.epoch > self.epoch => return Err(fenced()),
                Some((lease, tag)) => (opening(lease.seq.checked_add(1).ok_or_else(malformed)?), Some(tag)),
                None => (opening(1), None),
            };
            if let Some(tag) = next.write(&self.store, self.family, self.stream, expected).await? {
                state.lease = Some((next, tag));
                return Ok(());
            }
            previous = None;
        }
    }

    /// The writer's idle tick: ends the lease once its sent extent settled and no gated frame went out for L. A lease
    /// with an unknown tail stays open until recovery settles it (H.19 U8), so an `Ended` lease is final.
    pub async fn end_idle(&self) -> Result<()> {
        let mut state = self.state.write().await;
        let last_gated = *self.last_gated.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.monotonic.now() - last_gated < self.interval {
            return Ok(());
        }
        let Some((lease, tag)) = &state.lease else { return Ok(()); };
        if matches!(lease.state, HoldLeaseState::Ended { .. }) { return Ok(()); }
        let last = self.sent_through();
        if *self.settled.borrow() < last || *self.recovery_due.borrow() {
            return Ok(());
        }
        let ended = HoldLease { state: HoldLeaseState::Ended { last: Lsn(last.0) }, ..*lease };
        let Some(tag) = ended.write(&self.store, self.family, self.stream, Some(tag)).await? else {
            state.lease = None;
            return Err(fenced());
        };
        state.lease = Some((ended, tag));
        state.read_at = None;
        Ok(())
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

    #[test]
    fn renewal_preserves_definite_refusals() {
        let unsupported = Anomaly::from_code(crate::errors::LINEAGE_MANIFEST_FORMAT, "unknown format");
        let denied = Anomaly::from_code(rtdb_blob::error::PERMISSION_DENIED, "permission denied");
        let corrupt = malformed();
        for error in [unsupported, denied, corrupt] {
            let code = error.code.clone();
            assert_eq!(gate_error(error).code, code);
        }
        let busy = Anomaly::from_code(rtdb_store::errors::CONTENDED, "lost the tag");
        assert_eq!(gate_error(busy).code, fenced().code);
    }
}
