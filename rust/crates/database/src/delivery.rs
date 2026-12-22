use std::{future::Future, sync::Arc, time::Duration};

use super::{read::ReadAdmission, read_capture::{CapturedHead, UnopenedHead}, read_progress::InflightBasis, serving::SpeculativeReadRelease};
use logkeeper_contract::effects::{Monotonic, RelayAnchor, SuspendSample, Tick, WallClock, WallTime};
pub use rtdb_value::relay::RelayWitness;
pub use rtdb_delivery::delivery::{PlaintextReleaseCheck, RegionServed, ReleaseHold};
use rtdb_unit_store::{HeldView, ReadContext, ReadLease};
use rtdb_delivery::delivery::{AnswerHandoff, DeliveryDeadline, PLAINTEXT_DELIVERY_WINDOW, PlaintextDelivery, PlaintextView};
use rtdb_trust::release::AnswerRelease;
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::{Anomaly, Result}};

pub mod cleared;
pub mod egress;

/// Explicit per-connection handoff channel connecting a protected socket to its writer
/// and active [`DeliveryGrant::deliver`] calls (replaces `ANSWER_HANDOFF`, Pass G §3.2).
#[derive(Clone, Default)]
pub struct DeliveryHandoff(AnswerHandoff);

impl DeliveryHandoff {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Applies the explicit answer handoff custody fence at each socket write and flush.
pub fn protect_socket<S>(
    socket: S,
    handoff: DeliveryHandoff,
) -> impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin,
{
    rtdb_delivery::delivery::DeliveryIo::new(socket, handoff.0)
}

pub(crate) fn release_hold(started: Tick, hold: impl Send + Sync + 'static, monotonic: Arc<dyn Monotonic>) -> ReleaseHold {
    ReleaseHold::new(ReadLease::until(started.saturating_add(PLAINTEXT_DELIVERY_WINDOW), monotonic), hold)
}

/// A transport cutoff under both the cell's scheduling and wall clocks.
#[derive(Clone)]
pub struct DeliveryCutoff(DeliveryDeadline);

impl DeliveryCutoff {
    pub fn from_clock_sample(
        now: Tick, wall_now: WallTime, allowance: Duration, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>,
    ) -> Option<Self> {
        DeliveryDeadline::from_clock_sample(now, wall_now, allowance, monotonic, wall).map(Self)
    }

    /// The cutoff of one authority's release window on this cell's clocks: a wall sample needs `wall`, a monotonic-only
    /// (relayed) sample reads no wall clock.
    pub fn from_sample(
        sampled: Tick, sample: SuspendSample, allowance: Duration, monotonic: Arc<dyn Monotonic>, wall: &Arc<dyn WallClock>,
    ) -> Option<Self> {
        DeliveryDeadline::from_sample(sampled, sample, allowance, monotonic, Some(wall)).map(Self)
    }

    /// The cutoff of a relayed answer, judged by the keeper `witness` it carries and this hop's `anchor`
    /// ([`DeliveryDeadline::relayed`], Lean `Logkeeper.WitnessedTime.Relay`): monotonic-only.
    pub fn relayed(witness: &RelayWitness, anchor: &RelayAnchor, monotonic: Arc<dyn Monotonic>) -> Option<Self> {
        DeliveryDeadline::relayed(witness, anchor, monotonic).map(Self)
    }

    /// One answer window on this cell's monotonic clocks only, the local bound of a relayed answer
    /// ([`DeliveryDeadline::relayed_window`]).
    pub fn relayed_window(monotonic: Arc<dyn Monotonic>) -> Option<Self> {
        DeliveryDeadline::relayed_window(monotonic).map(Self)
    }

    pub fn answer_window(monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>) -> Self {
        Self(DeliveryDeadline::answer_window(monotonic, wall))
    }

    /// The cutoff a relay may report downstream, including every authority window.
    pub fn bounded_by(&self, release: &AnswerRelease) -> Option<Self> {
        release.windows().iter().try_fold(self.clone(), |cutoff, window| {
            if !window.applies_to(cutoff.0.monotonic()) {
                return None;
            }
            cutoff.0.limited_to(window.sampled, window.clock, window.allowance).map(Self)
        })
    }

    pub fn earlier(&self, other: &Self) -> Self {
        Self(self.0.earlier(&other.0))
    }

    pub fn covers(&self, other: &Self) -> bool {
        self.0.covers(&other.0)
    }

    pub fn is_live(&self) -> bool {
        self.0.is_live()
    }

    pub fn instant(&self) -> Tick {
        self.0.instant()
    }

    /// The witness a routed answer carries: the keeper witness `(floor_us, ceiling_us)` of a round that began after
    /// the request arrived, with this cutoff's remaining window capped from its floor
    /// ([`DeliveryDeadline::relay_witness`]).
    pub fn relay_witness(&self, floor_us: i64, ceiling_us: i64) -> Option<RelayWitness> {
        self.0.relay_witness(floor_us, ceiling_us)
    }
}

/// The relay witness as one metadata value, `floor/ceiling/deadline` in signed decimal µs (the routed unary answer's
/// response header and the ingress forwarding header; a stream's frames carry the message itself).
pub fn relay_witness_header(witness: &RelayWitness) -> String {
    format!("{}/{}/{}", witness.floor_us, witness.ceiling_us, witness.deadline_us)
}

/// Parses [`relay_witness_header`]'s form; anything else is no witness, and a hop with no witness is refused.
pub fn parse_relay_witness_header(value: &str) -> Option<RelayWitness> {
    let mut parts = value.split('/');
    let witness = RelayWitness {
        floor_us: parts.next()?.parse().ok()?,
        ceiling_us: parts.next()?.parse().ok()?,
        deadline_us: parts.next()?.parse().ok()?,
    };
    parts.next().is_none().then_some(witness)
}

impl From<DeliveryDeadline> for DeliveryCutoff {
    fn from(deadline: DeliveryDeadline) -> Self {
        Self(deadline)
    }
}

/// Custody of an answer whose erase check has not been shown. No transport takes it.
#[must_use = "custody reaches a transport only with its answer's closure check"]
pub struct UnjudgedGrant(PlaintextDelivery);

impl UnjudgedGrant {
    pub fn new(custody: PlaintextDelivery) -> Self { Self(custody) }

    pub fn transport_deadline(&self) -> Option<DeliveryCutoff> {
        self.0.transport_deadline().map(DeliveryCutoff::from)
    }

    /// The grant a transport takes, once `_closure` shows that the answer's own check passed.
    pub fn cleared(self, _closure: cleared::Cleared<()>) -> DeliveryGrant { DeliveryGrant(self.0) }

    /// The grant a transport takes where the answer's own release check or delivery guard judged it. That check left its
    /// evidence in the custody, and custody without it was judged by nothing.
    pub fn judged(mut self) -> Result<DeliveryGrant> {
        let region = self.0.take_region().ok_or_else(|| Anomaly::from_code(
            crate::errors::ANSWER_EGRESS, "No check judged this answer against the erases that followed its read"))?;
        Ok(self.cleared(cleared::Cleared::checked((), region)))
    }
}

/// Custody and storage leases of an answer whose erase check passed, held until the transport finishes delivering it.
pub struct DeliveryGrant(PlaintextDelivery);

impl DeliveryGrant {
    /// Custody no read produced, for a test of what a transport does with it.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn fixture(custody: PlaintextDelivery) -> Self {
        UnjudgedGrant::new(custody).cleared(cleared::Cleared::fixture(()))
    }

    /// Delivers one answer page through `handoff`, consuming the `release` authority for it: the transport also
    /// stops at the release's own window when it has one.
    pub async fn deliver<T>(
        &self,
        release: AnswerRelease,
        handoff: &DeliveryHandoff,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let release = self.release_deadline(release)?;
        self.0.deliver(release, &handoff.0, work).await
    }

    /// The earliest transport deadline the windows of `release` set on this grant's clocks, consuming it.
    fn release_deadline(&self, release: AnswerRelease) -> Result<Option<DeliveryDeadline>> {
        release.into_bounds().into_iter().try_fold(None, |earliest: Option<DeliveryDeadline>, window| {
            if !window.applies_to(self.0.monotonic()) {
                return Err(Anomaly::from_code(crate::errors::ANSWER_EGRESS, "The relay clock changed before delivery"));
            }
            let deadline = self.0.release_deadline(window.sampled, window.clock, window.allowance).ok_or_else(|| {
                Anomaly::from_code(crate::errors::ANSWER_EGRESS, "The answer release window cannot bound this delivery")
            })?;
            Ok(Some(earliest.map_or_else(|| deadline.clone(), |earliest| earliest.earlier(&deadline))))
        })
    }

    /// The transport cutoff `release` sets on this grant's clocks, consuming it.
    pub(crate) fn release_cutoff(&self, release: AnswerRelease) -> Result<Option<DeliveryCutoff>> {
        Ok(self.release_deadline(release)?.map(DeliveryCutoff))
    }

    pub fn check(&self) -> Result<()> {
        self.0.check()
    }

    pub fn observe_answer(&self) {
        self.0.observe_answer();
    }

    pub fn is_bounded(&self) -> bool {
        self.0.is_bounded()
    }

    pub fn transport_deadline(&self) -> Option<DeliveryCutoff> {
        self.0.transport_deadline().map(DeliveryCutoff::from)
    }
}

/// Collects tokens and leases during a read that may return protected bytes.
pub struct AnswerRead(Arc<PlaintextView>);

impl AnswerRead {
    pub fn new(memory: Arc<MemoryBudget>, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>) -> Self {
        Self(PlaintextView::new(memory, monotonic, Some(wall)))
    }

    pub fn track_protected_cut(&self, view: Arc<HeldView>, lease: Arc<ReadLease>) -> Result<()> {
        self.0.track_protected_cut(view, lease)
    }

    /// The custody of the answer, once every release check its capture tracked has passed.
    pub async fn grant(&self) -> Result<DeliveryGrant> {
        UnjudgedGrant::new(self.0.grant().await?).judged()
    }

    /// The custody of an answer no read produced, for a test of what a transport does with one.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn unjudged_fixture(&self) -> Result<DeliveryGrant> {
        Ok(DeliveryGrant::fixture(self.0.grant().await?))
    }
}

/// A protected answer is released only within [`PLAINTEXT_DELIVERY_WINDOW`] of its capture and rechecks only the family
/// closure at release ([`FamilyReadRelease`]), not the in-flight deadline of an own erase its capture missed. An erase is
/// acknowledged only once keeper time places its visibility before its in-flight deadline less
/// [`rtdb_fold_core::erasure::EraseInflight::DELIVERY_MARGIN`] (`EraseInflight::require_acknowledged`), so the window, on
/// a host clock running no slower than two thirds of true time (Premise ledger X-5), must fit inside that margin.
/// Work that outlives the window is judged by [`super::DatabaseHandle::check_erased_since`].
const _: () = assert!(
    PLAINTEXT_DELIVERY_WINDOW.as_micros() * 3 <= rtdb_fold_core::erasure::EraseInflight::DELIVERY_MARGIN.as_micros() * 2
);

/// Rechecks the family closure of the exact view that produced a typed answer.
struct FamilyReadRelease {
    database: Arc<super::DatabaseHandle>,
    basis: InflightBasis,
    report: Option<rtdb_typed::read::ReadReport>,
}

impl PlaintextReleaseCheck for FamilyReadRelease {
    fn require_current(&self) -> std::pin::Pin<Box<dyn Future<Output = Result<RegionServed>> + Send + '_>> {
        Box::pin(self.database.check_current_family(&self.basis, self.report.as_ref()))
    }
}

impl super::DatabaseHandle {
    /// Captures the held files and their delivery lease from the same head.
    pub(crate) fn protected_answer<T, F>(
        self: &Arc<Self>, memory: Arc<MemoryBudget>,
        admission: &ReadAdmission,
        capture: impl Future<Output = Result<UnopenedHead>>,
        speculative: Option<SpeculativeReadRelease>,
        report: Option<&rtdb_typed::read::ReadReport>,
        read: impl FnOnce(Arc<CapturedHead>, ReadContext) -> F,
    ) -> impl Future<Output = Result<(T, Arc<AnswerRead>)>>
    where
        F: Future<Output = Result<T>>,
    {
        let monotonic = self.monotonic();
        let wall = self.wall();
        let deadline = monotonic.now().saturating_add(PLAINTEXT_DELIVERY_WINDOW);
        let lease = Arc::new(ReadLease::until(deadline, Arc::clone(&monotonic)));
        let cutoff = DeliveryDeadline::answer_window(Arc::clone(&monotonic), Arc::clone(&wall));
        let answer = Arc::new(AnswerRead::new(memory, monotonic, wall));
        async move {
            let head = capture.await?;
            let head = Arc::new(admission.mask(&head));
            let release: Arc<dyn PlaintextReleaseCheck> = match speculative {
                Some(release) => {
                    let _ = release.require_current().await?;
                    Arc::new(release)
                }
                None => Arc::new(FamilyReadRelease {
                    database: Arc::clone(self), report: report.cloned(), basis: InflightBasis::of(&*head)
                }),
            };
            answer.0.track_release_check_until([0; 32], release, cutoff)?;
            let held = HeldView::new(head.clone());
            answer.track_protected_cut(Arc::clone(&held), Arc::clone(&lease))?;
            let read_ctx = ReadContext::foreground()
                .with_held_view(held)
                .with_lease(Some(lease));
            let value = read(head, read_ctx).await?;
            Ok((value, answer))
        }
    }
}
