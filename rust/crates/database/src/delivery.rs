use std::{future::Future, sync::Arc, time::Duration};

use super::{read::ReadAdmission, read_capture::CapturedHead, read_progress::InflightBasis, serving::SpeculativeReadRelease};
use rtdb_effects::{Monotonic, Tick, WallClock, WallTime};
pub use rtdb_delivery::delivery::{PlaintextReleaseCheck, ReleasePermit};
use rtdb_unit_store::{HeldView, ReadContext, ReadLease};
use rtdb_delivery::delivery::{AnswerHandoff, DeliveryDeadline, PLAINTEXT_DELIVERY_WINDOW, PlaintextDelivery, PlaintextView};
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::Result};

pub mod egress;

/// Explicit per-connection handoff channel connecting a protected socket to its writer
/// and active [`DeliveryGrant::deliver`] calls (replaces `ANSWER_HANDOFF`, Pass G §3.2).
#[derive(Clone, Default)]
pub struct DeliveryHandoff(AnswerHandoff);

impl DeliveryHandoff {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn current_cutoff(&self) -> Option<DeliveryCutoff> {
        self.0.current_deadline().map(DeliveryCutoff::from)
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

pub fn release_permit(started: Tick, hold: impl Send + Sync + 'static, monotonic: Arc<dyn Monotonic>) -> ReleasePermit {
    ReleasePermit::new(started.saturating_add(PLAINTEXT_DELIVERY_WINDOW), hold, monotonic)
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

    pub fn from_wire_nanos(until: u64, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>) -> Option<Self> {
        DeliveryDeadline::from_wire_nanos(until, monotonic, wall).map(Self)
    }

    pub fn answer_window(monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>) -> Self {
        Self(DeliveryDeadline::answer_window(monotonic, wall))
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

    pub fn wire_nanos(&self) -> Option<u64> {
        self.0.wire_nanos()
    }
}

impl From<DeliveryDeadline> for DeliveryCutoff {
    fn from(deadline: DeliveryDeadline) -> Self {
        Self(deadline)
    }
}

/// Holds custody and storage leases until the transport finishes delivering the answer.
pub struct DeliveryGrant(PlaintextDelivery);

impl DeliveryGrant {
    pub async fn deliver<T>(
        &self,
        handoff: &DeliveryHandoff,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        self.0.deliver(&handoff.0, work).await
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

impl From<PlaintextDelivery> for DeliveryGrant {
    fn from(grant: PlaintextDelivery) -> Self {
        Self(grant)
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

    pub async fn grant(&self) -> Result<DeliveryGrant> {
        self.0.grant().await.map(DeliveryGrant::from)
    }
}

/// Rechecks the family closure of the exact view that produced a typed answer.
struct FamilyReadRelease {
    database: Arc<super::DatabaseHandle>,
    basis: InflightBasis,
    report: Option<rtdb_typed::read::ReadReport>,
}

impl PlaintextReleaseCheck for FamilyReadRelease {
    fn require_current(&self) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(self.database.check_current_family(&self.basis, self.report.as_ref()))
    }
}

impl super::DatabaseHandle {
    /// Captures the held files and their delivery lease from the same head.
    pub(crate) fn protected_answer<T, F>(
        self: &Arc<Self>, memory: Arc<MemoryBudget>,
        admission: &ReadAdmission,
        capture: impl Future<Output = Result<CapturedHead>>,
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
                    release.require_current().await?;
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

#[cfg(test)]
#[tokio::test]
async fn the_relay_observes_the_active_answer_cutoff_only_within_delivery() {
    let cutoff = DeliveryCutoff::answer_window(rtdb_effects::system::monotonic(), rtdb_effects::system::wall());
    let handoff = DeliveryHandoff::new();
    assert!(handoff.current_cutoff().is_none());
    cutoff.0.writing(&handoff.0, async {
        assert_eq!(handoff.current_cutoff().unwrap().wire_nanos(), cutoff.wire_nanos());
        Ok(())
    }).await.unwrap();
    assert!(handoff.current_cutoff().is_none());
}
