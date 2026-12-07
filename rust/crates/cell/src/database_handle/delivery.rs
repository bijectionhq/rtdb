use std::{future::Future, sync::Arc};

use super::read_capture::CapturedHead;
use rtdb_effects::{Monotonic, Tick, WallClock};
use rtdb_unit_store::{HeldView, IoRegion, ReadLease, delivery::{DeliveryDeadline, PLAINTEXT_DELIVERY_WINDOW, PlaintextDelivery, PlaintextView, ReleasePermit}};
use {rtdb_budget::memory::MemoryBudget, rtdb_value::error::Result};

/// Applies the current answer's custody fence at each socket write and flush.
pub fn protect_socket<S>(socket: S) -> impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin,
{
    rtdb_unit_store::delivery::DeliveryIo::new(socket)
}

pub fn release_permit(started: Tick, hold: impl Send + Sync + 'static, monotonic: Arc<dyn Monotonic>) -> ReleasePermit {
    ReleasePermit::new(started.saturating_add(PLAINTEXT_DELIVERY_WINDOW), hold, monotonic)
}

pub fn current_answer_cutoff() -> Option<DeliveryCutoff> {
    rtdb_unit_store::delivery::current_delivery_deadline().map(DeliveryCutoff::from)
}

/// A transport cutoff under both the cell's scheduling and wall clocks.
#[derive(Clone)]
pub struct DeliveryCutoff(DeliveryDeadline);

impl DeliveryCutoff {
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
    pub async fn deliver<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        self.0.deliver(work).await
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

    pub async fn reading<T>(&self, work: impl Future<Output = T>) -> T {
        self.0.reading(work).await
    }

    pub async fn grant(&self) -> Result<DeliveryGrant> {
        self.0.grant().await.map(DeliveryGrant::from)
    }
}


impl super::DatabaseHandle {
    /// Captures the held files and their delivery lease from the same head.
    pub fn protected_answer<T, F>(
        &self, memory: Arc<MemoryBudget>, read: impl FnOnce(Arc<CapturedHead>) -> F,
    ) -> impl Future<Output = Result<(T, Arc<AnswerRead>)>>
    where
        F: Future<Output = Result<T>>,
    {
        let monotonic = self.monotonic();
        let wall = self.wall();
        let deadline = monotonic.now().saturating_add(PLAINTEXT_DELIVERY_WINDOW);
        let lease = Arc::new(ReadLease::until(deadline, Arc::clone(&monotonic)));
        let answer = Arc::new(AnswerRead::new(memory, monotonic, wall));
        async move {
            let value = answer.reading(async {
                let head = Arc::new(self.current_head().await?);
                let held = HeldView::new(head.clone());
                PlaintextView::track_protected_cut(Arc::clone(&held), Arc::clone(&lease))?;
                IoRegion::reading(held, IoRegion::leased(Some(lease), read(head))).await
            }).await?;
            Ok((value, answer))
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn the_relay_observes_the_active_answer_cutoff_only_within_delivery() {
    let cutoff = DeliveryCutoff::answer_window(rtdb_testkit::monotonic(), rtdb_testkit::wall());
    assert!(current_answer_cutoff().is_none());
    cutoff.0.writing(async {
        assert_eq!(current_answer_cutoff().unwrap().wire_nanos(), cutoff.wire_nanos());
        Ok(())
    }).await.unwrap();
    assert!(current_answer_cutoff().is_none());
}
