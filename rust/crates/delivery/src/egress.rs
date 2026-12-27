//! One stream's deadlines, held plaintext and the gate polled by its transport.

use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::Context,
};

use futures::task::AtomicWaker;
use crate::delivery::{DeliveryDeadline, PlaintextDelivery};
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod gate;
#[path = "egress_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod egress_step;
use egress_step::TimerAct;

/// One stream's answer-egress fence, shared by the call's handler, which admits its answers, and its response body,
/// which polls it through an [`EgressGate`].
#[derive(Default)]
pub struct StreamEgress {
    state: Mutex<EgressState>,
    body: AtomicWaker,
}

#[derive(Default)]
struct EgressState {
    cutoff: Option<DeliveryDeadline>,
    closed: bool,
    grants: Vec<PlaintextDelivery>,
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

    /// Installs the cutoff of an answer and keeps its grant until the stream ends.
    pub fn hold(&self, grant: PlaintextDelivery, cutoff: DeliveryDeadline) -> Result<()> {
        let mut state = self.state();
        state.install(cutoff).map_err(transport)?;
        grant.check()?;
        state.grants.push(grant);
        drop(state);
        self.body.wake();
        Ok(())
    }

    /// Shortens the stream deadline without taking custody of a local answer.
    pub fn limit(&self, cutoff: DeliveryDeadline) -> Result<DeliveryDeadline> {
        let admitted = self.state().install(cutoff).map_err(transport)?;
        self.body.wake();
        Ok(admitted)
    }

    fn cutoff(&self, cx: &mut Context<'_>) -> io::Result<Option<DeliveryDeadline>> {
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
        let cutoff_live = egress_step::stands(self.cutoff.as_ref().map(DeliveryDeadline::is_live));
        let grants_live = self.grants.iter().all(|grant| grant.check().is_ok());
        gate::admits_egress(self.closed, cutoff_live, grants_live)
    }

    fn install(&mut self, cutoff: DeliveryDeadline) -> io::Result<DeliveryDeadline> {
        let prior_live = egress_step::stands(self.cutoff.as_ref().map(DeliveryDeadline::is_live));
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
                    let clock = Arc::clone(cutoff.monotonic());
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
