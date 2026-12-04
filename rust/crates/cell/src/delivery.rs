use std::{future::Future, sync::Arc};

use crate::read_capture::CapturedHead;
use rtdb_keys::storage::{
    HeldView, IoRegion, ReadLease,
    sealing::{DeliveryDeadline, PLAINTEXT_DELIVERY_WINDOW, PlaintextDelivery, PlaintextView},
};
use rtdb_types::{HostClock, MemoryBudget, Result, plaintext_delivery::ReleasePermit};
use tokio::time::Instant;

/// Applies the current answer's custody fence at each socket write and flush.
pub fn protect_socket<S>(socket: S) -> impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin,
{
    rtdb_keys::storage::sealing::DeliveryIo::new(socket)
}

pub fn release_permit(started: Instant, hold: impl Send + Sync + 'static, clock: &'static dyn HostClock) -> ReleasePermit {
    ReleasePermit::new((started + PLAINTEXT_DELIVERY_WINDOW).into_std(), hold, clock)
}

pub fn current_answer_cutoff() -> Option<DeliveryCutoff> {
    rtdb_keys::storage::sealing::current_delivery_deadline().map(DeliveryCutoff::from)
}

/// A transport cutoff under both the cell's scheduling and wall clocks.
#[derive(Clone, Copy)]
pub struct DeliveryCutoff(DeliveryDeadline);

impl DeliveryCutoff {
    pub fn from_wire_nanos(until: u64, clock: &'static dyn HostClock) -> Option<Self> {
        DeliveryDeadline::from_wire_nanos(until, clock).map(Self)
    }

    pub fn answer_window(clock: &'static dyn HostClock) -> Self {
        Self(DeliveryDeadline::answer_window(clock))
    }

    pub fn earlier(self, other: Self) -> Self {
        Self(self.0.earlier(other.0))
    }

    pub fn covers(self, other: Self) -> bool {
        self.0.covers(other.0)
    }

    pub fn is_live(self) -> bool {
        self.0.is_live()
    }

    pub fn instant(self) -> Instant {
        self.0.instant()
    }

    pub fn wire_nanos(self) -> Option<u64> {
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
    pub fn new(memory: Arc<MemoryBudget>, clock: &'static dyn HostClock) -> Self {
        Self(PlaintextView::new(memory, clock))
    }

    pub async fn reading<T>(&self, work: impl Future<Output = T>) -> T {
        self.0.reading(work).await
    }

    pub async fn grant(&self) -> Result<DeliveryGrant> {
        self.0.grant().await.map(DeliveryGrant::from)
    }
}


impl crate::database_handle::DatabaseHandle {
    /// Captures the held files and their delivery lease from the same head.
    pub fn protected_answer<T, F>(
        &self, memory: Arc<MemoryBudget>, read: impl FnOnce(Arc<CapturedHead>) -> F,
    ) -> impl Future<Output = Result<(T, Arc<AnswerRead>)>>
    where
        F: Future<Output = Result<T>>,
    {
        let clock = self.runtime_clock();
        let deadline = clock.runtime_now() + PLAINTEXT_DELIVERY_WINDOW;
        let lease = Arc::new(ReadLease::until(deadline, clock));
        let answer = Arc::new(AnswerRead::new(memory, clock));
        async move {
            let value = answer.reading(async {
                let storage = self.buffers();
                let head = Arc::new(self.current_head().await?);
                let held = HeldView::catalog_at(
                    storage.object_store().as_ref(), head.clone(),
                    head.fold().snapshot.catalog_cut(), head.fold().snapshot.catalog_checkpoint(),
                ).await?;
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
    let clock = &rtdb_testkit::TestHostClock;
    let cutoff = DeliveryCutoff::answer_window(clock);
    assert!(current_answer_cutoff().is_none());
    cutoff.0.writing(async {
        assert_eq!(current_answer_cutoff().unwrap().wire_nanos(), cutoff.wire_nanos());
        Ok(())
    }).await.unwrap();
    assert!(current_answer_cutoff().is_none());
}
