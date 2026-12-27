//! The answer-egress fence of one HTTP/2 stream, whatever protocol it serves (Pass N §3.3).
//!
//! A [`StreamEgress`] is one call's fence: every protected answer the call hands off admits its [`DeliveryGrant`]
//! (and the relayed cutoff it inherits) before its frames leave the handler, and the [`EgressGate`] the call's response
//! body polls refuses each later frame once the earliest admitted cutoff, or any admitted grant, has lapsed.
//! A stream keeps its earliest cutoff, and its admitted grants, until its response body is dropped; the other streams of
//! its connection are not bound by it.
//! A long-lived answer stream releases each batch of its frames by its own release instead, by [`stream::ReleasedFrames`].

use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::Context,
};

use futures::task::AtomicWaker;
use logkeeper_effects::{Monotonic, WallClock};
use rtdb_trust::release::AnswerRelease;
use rtdb_value::error::{Anomaly, Result};

use super::{DeliveryCutoff, DeliveryGrant};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gate;
#[path = "egress_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod egress_step;
pub mod stream;

use egress_step::{Meet, TimerAct};

/// The cutoff a routed answer carries: a streaming answer is capped at one answer window, because later batches may
/// load encrypted objects whose delivery grants last only one answer window.
pub fn routed_answer_cutoff(
    grant: Option<DeliveryCutoff>,
    streaming: bool,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
) -> Option<DeliveryCutoff> {
    let window = streaming.then(|| DeliveryCutoff::answer_window(monotonic, wall));
    match egress_step::meeting(grant, window) {
        Meet::Unbounded => None,
        Meet::One(cutoff) => Some(cutoff),
        Meet::Both(grant, window) => Some(grant.earlier(&window)),
    }
}

/// One stream's answer-egress fence, shared by the call's handler, which admits its answers, and its response body,
/// which polls it through an [`EgressGate`].
#[derive(Default)]
pub struct StreamEgress {
    state: Mutex<EgressState>,
    body: AtomicWaker,
}

#[derive(Default)]
struct EgressState {
    cutoff: Option<DeliveryCutoff>,
    closed: bool,
    grants: Vec<DeliveryGrant>,
}

impl StreamEgress {
    /// A panic under the lock may have lost the cutoff, so it closes the stream.
    fn state(&self) -> MutexGuard<'_, EgressState> {
        self.state.lock().unwrap_or_else(|poisoned| {
            let mut state = poisoned.into_inner();
            state.closed = true;
            state
        })
    }

    /// Admits one answer page's grant, consuming the `release` authority for it, under the cutoff relayed with the
    /// request when there is one and the release's own window when it has one.
    pub fn admit(&self, grant: DeliveryGrant, release: AnswerRelease, relay: Option<DeliveryCutoff>) -> Result<()> {
        let relay = match egress_step::meeting(relay, grant.release_cutoff(release)?) {
            Meet::Unbounded => None,
            Meet::One(cutoff) => Some(cutoff),
            Meet::Both(relay, release) => Some(relay.earlier(&release)),
        };
        grant.check()?;
        let custody = grant.transport_deadline();
        let covers = custody.as_ref().zip(relay.as_ref()).map(|(custody, relay)| custody.covers(relay));
        if egress_step::falls_short(covers) {
            return Err(transport(expired()));
        }
        match egress_step::either(relay, custody) {
            Some(cutoff) => self.hold(grant, cutoff),
            None => Ok(()),
        }
    }

    /// Installs the cutoff of an answer and keeps its grant until the stream ends.
    fn hold(&self, grant: DeliveryGrant, cutoff: DeliveryCutoff) -> Result<()> {
        let mut state = self.state();
        state.install(cutoff).map_err(transport)?;
        grant.check()?;
        state.grants.push(grant);
        drop(state);
        self.body.wake();
        Ok(())
    }

    /// Consumes a bounded release when custody stays with the serving process.
    /// The announced cutoff can only shorten the authority's own windows.
    pub fn admit_relay(&self, release: AnswerRelease, cutoff: DeliveryCutoff) -> Result<DeliveryCutoff> {
        let cutoff = gate::bounded_relay(release.windows().len(), cutoff.bounded_by(&release))
            .ok_or_else(|| transport(expired()))?;
        let admitted = self.state().install(cutoff).map_err(transport)?;
        self.body.wake();
        Ok(admitted)
    }

    fn cutoff(&self, cx: &mut Context<'_>) -> io::Result<Option<DeliveryCutoff>> {
        self.body.register(cx.waker());
        let state = self.state();
        egress_step::while_live(state.is_live(), state.cutoff.clone()).ok_or_else(expired)
    }

    /// Whether no later frame may enter the stream: it was closed, or an answer it admitted has lapsed.
    pub fn has_lapsed(&self) -> bool {
        !self.state().is_live()
    }

    /// Refuses every later frame and releases the grants the stream admitted.
    pub fn close(&self) {
        let mut state = self.state();
        state.closed = true;
        let grants = std::mem::take(&mut state.grants);
        drop(state);
        drop(grants);
    }
}

impl EgressState {
    fn is_live(&self) -> bool {
        let cutoff_live = egress_step::stands(self.cutoff.as_ref().map(DeliveryCutoff::is_live));
        let grants_live = self.grants.iter().all(|grant| grant.check().is_ok());
        gate::admits_egress(self.closed, cutoff_live, grants_live)
    }

    fn install(&mut self, cutoff: DeliveryCutoff) -> io::Result<DeliveryCutoff> {
        let prior_live = egress_step::stands(self.cutoff.as_ref().map(DeliveryCutoff::is_live));
        if !gate::admits_cutoff(self.closed, cutoff.is_live(), prior_live) {
            return Err(expired());
        }
        let earliest = self.cutoff.take().map_or_else(|| cutoff.clone(), |prior| prior.earlier(&cutoff));
        self.cutoff = Some(earliest.clone());
        egress_step::while_live(earliest.is_live(), earliest).ok_or_else(expired)
    }
}

fn expired() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "The answer delivery deadline expired")
}

fn transport(error: io::Error) -> Anomaly {
    Anomaly::from_code(crate::errors::ANSWER_EGRESS, error.to_string())
}

/// The gate one stream's response body polls before and after each frame it hands to HTTP/2: it refuses once the
/// stream's earliest admitted cutoff, or any admitted grant, has lapsed, and wakes the body when the cutoff passes.
/// Dropping it, with the body, closes the stream's egress and releases the grants it admitted.
pub struct EgressGate {
    egress: Arc<StreamEgress>,
    timer: Option<(logkeeper_effects::Tick, Pin<Box<dyn Future<Output = ()> + Send>>)>,
}

impl EgressGate {
    pub fn new(egress: Arc<StreamEgress>) -> Self {
        Self { egress, timer: None }
    }

    /// Whether the stream may still hand a frame to HTTP/2; registers `cx` to be woken when its cutoff passes.
    pub fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if let Some(cutoff) = self.egress.cutoff(cx)? {
            let deadline = cutoff.instant();
            let armed = self.timer.as_ref().map(|(at, _)| *at == deadline);
            match egress_step::timer_act(armed) {
                TimerAct::Arm | TimerAct::Reset => {
                    let clock = Arc::clone(cutoff.0.monotonic());
                    self.timer = Some((deadline, Box::pin(async move { clock.sleep_until(deadline).await })));
                }
                TimerAct::Keep => {}
            }
            if self.timer.as_mut().is_some_and(|(_, timer)| timer.as_mut().poll(cx).is_ready()) {
                return Err(expired());
            }
        }
        Ok(())
    }
}

impl Drop for EgressGate {
    fn drop(&mut self) {
        self.egress.close();
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicI64, Ordering},
        time::Duration,
    };

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_unit_store::{HeldView, ReadLease};
    use rtdb_delivery::delivery::PlaintextView;

    use super::*;

    fn checked(gate: &mut EgressGate) -> io::Result<()> {
        gate.check(&mut Context::from_waker(futures::task::noop_waker_ref()))
    }

    #[test]
    fn a_relay_requires_both_authority_and_a_successful_intersection() {
        assert_eq!(gate::bounded_relay(0, Some(12)), None);
        assert_eq!(gate::bounded_relay(1, None::<u64>), None);
        assert_eq!(gate::bounded_relay(2, Some(7)), Some(7));
        assert!(!gate::admits_cutoff(false, true, false));
        assert!(!gate::admits_cutoff(false, false, true));
        assert!(!gate::admits_egress(true, true, true));
        assert!(!gate::admits_egress(false, true, false));
    }

    #[test]
    fn a_relay_cannot_replace_its_authority_with_an_unbounded_release() {
        let cutoff = DeliveryCutoff::answer_window(rtdb_effects::system::monotonic(), rtdb_effects::system::wall());
        assert!(StreamEgress::default().admit_relay(fixture_release(), cutoff).is_err());
    }

    #[tokio::test]
    async fn a_stream_frame_requires_the_original_grant_at_its_body() {
        let time = Arc::new(AtomicI64::new(0));
        let clock = {
            let time = time.clone();
            Arc::new(move || time.load(Ordering::Relaxed))
        };
        let view = PlaintextView::new(MemoryBudget::new(64 << 10), rtdb_effects::system::monotonic(), Some(rtdb_effects::system::wall()));
        let grant = view.grant().await.unwrap().holding(
            HeldView::new(Arc::new(())), Some(Arc::new(ReadLease::new(2_000_000, clock))),
        );
        let egress = Arc::new(StreamEgress::default());
        egress.admit(DeliveryGrant::fixture(grant), fixture_release(), None).unwrap();
        let mut gate = EgressGate::new(egress);
        checked(&mut gate).unwrap();

        time.store(2_000_000, Ordering::Relaxed);
        assert_eq!(checked(&mut gate).unwrap_err().kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn one_streams_lapsed_answer_leaves_another_stream_of_its_connection_open() {
        let time = Arc::new(AtomicI64::new(0));
        let clock = {
            let time = time.clone();
            Arc::new(move || time.load(Ordering::Relaxed))
        };
        let view = PlaintextView::new(MemoryBudget::new(64 << 10), rtdb_effects::system::monotonic(), Some(rtdb_effects::system::wall()));
        let grant = view.grant().await.unwrap().holding(
            HeldView::new(Arc::new(())), Some(Arc::new(ReadLease::new(2_000_000, clock))),
        );
        let answered = Arc::new(StreamEgress::default());
        answered.admit(DeliveryGrant::fixture(grant), fixture_release(), None).unwrap();
        let (mut answered, mut other) = (EgressGate::new(answered), EgressGate::new(Arc::new(StreamEgress::default())));

        time.store(2_000_000, Ordering::Relaxed);
        assert!(checked(&mut answered).is_err());
        checked(&mut other).unwrap();
    }

    #[tokio::test]
    async fn a_routed_streaming_cutoff_is_capped_before_loading_encrypted_batches() {
        let monotonic = rtdb_effects::system::monotonic();
        let wall = rtdb_effects::system::wall();
        let plaintext = PlaintextView::new(MemoryBudget::new(1 << 20), Arc::clone(&monotonic), Some(Arc::clone(&wall)));
        let long = plaintext.grant().await.unwrap().holding(HeldView::new(Arc::new(())),
            Some(Arc::new(ReadLease::until(monotonic.now().saturating_add(Duration::from_secs(60)), Arc::clone(&monotonic)))));
        let long = DeliveryCutoff::from(long.transport_deadline().unwrap());
        let selected = routed_answer_cutoff(Some(long.clone()), true, Arc::clone(&monotonic), Arc::clone(&wall)).unwrap();
        assert!(long.covers(&selected));
        assert!(!selected.covers(&long));
        assert!(DeliveryCutoff::answer_window(Arc::clone(&monotonic), Arc::clone(&wall)).covers(&selected));

        let short = plaintext.grant().await.unwrap().holding(HeldView::new(Arc::new(())),
            Some(Arc::new(ReadLease::until(monotonic.now().saturating_add(Duration::from_secs(5)), Arc::clone(&monotonic)))));
        let short = DeliveryCutoff::from(short.transport_deadline().unwrap());
        let selected = routed_answer_cutoff(Some(short.clone()), true, Arc::clone(&monotonic), Arc::clone(&wall)).unwrap();
        assert!(short.covers(&selected) && selected.covers(&short));
        assert!(routed_answer_cutoff(Some(long.clone()), false, monotonic, wall).unwrap().covers(&long));
    }

    #[tokio::test]
    async fn an_admitted_answer_keeps_its_held_view_until_its_stream_body_is_dropped() {
        let monotonic = rtdb_effects::system::monotonic();
        let owner = Arc::new(());
        let lifetime = Arc::downgrade(&owner);
        let view = PlaintextView::new(MemoryBudget::new(64 << 10), Arc::clone(&monotonic), Some(rtdb_effects::system::wall()));
        let grant = view.grant().await.unwrap().holding(HeldView::new(owner),
            Some(Arc::new(ReadLease::until(monotonic.now().saturating_add(Duration::from_secs(30)), Arc::clone(&monotonic)))));
        let egress = Arc::new(StreamEgress::default());
        let gate = EgressGate::new(Arc::clone(&egress));
        egress.admit(DeliveryGrant::fixture(grant), fixture_release(), None).unwrap();
        drop(view);
        assert!(lifetime.upgrade().is_some(), "the stream's egress keeps the view after the answer is admitted");
        drop(gate);
        assert!(lifetime.upgrade().is_none(), "the view is released with the stream's body");
        let next = PlaintextView::new(MemoryBudget::new(64 << 10), monotonic, Some(rtdb_effects::system::wall()));
        let next = next.grant().await.unwrap();
        let cutoff = DeliveryCutoff::answer_window(rtdb_effects::system::monotonic(), rtdb_effects::system::wall());
        assert!(egress.admit(DeliveryGrant::fixture(next), fixture_release(), Some(cutoff)).is_err(),
            "a closed stream admits nothing more");
    }
}

#[cfg(test)]
fn fixture_release() -> rtdb_trust::release::AnswerRelease {
    rtdb_trust::principal::Principal::embedded_owner(&rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap().configured_read("fixture").unwrap().into_answer_release()
}
