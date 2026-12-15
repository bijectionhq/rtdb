//! The answer-egress fence of one accepted HTTP/2 connection, whatever protocol it serves (Pass N §3.3).
//!
//! A [`ConnectionEgress`] is the connection's shared fence: every protected answer admits its
//! [`DeliveryGrant`] (and the relayed cutoff it inherits) before the reply leaves its handler, and the
//! [`EgressIo`] wrapping the socket refuses each later read, write or flush once the earliest admitted cutoff,
//! or any admitted grant, has lapsed.
//! A multiplexed connection keeps its earliest cutoff until it closes.
//! A long-lived answer stream is released per stream instead, by [`stream::ReleasedFrames`].

use std::{
    future::Future,
    io::{self, IoSlice},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use futures::task::AtomicWaker;
use rtdb_effects::{Monotonic, WallClock};
use rtdb_trust::release::AnswerRelease;
use rtdb_value::error::{Anomaly, Result};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::{DeliveryCutoff, DeliveryGrant};

mod gate;
pub mod stream;

/// The cutoff a routed answer carries: a streaming answer is capped at one answer window, because later batches may
/// load encrypted objects whose delivery grants last only one answer window.
pub fn routed_answer_cutoff(
    grant: Option<DeliveryCutoff>,
    streaming: bool,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
) -> Option<DeliveryCutoff> {
    if !streaming {
        return grant;
    }
    let window = DeliveryCutoff::answer_window(monotonic, wall);
    Some(grant.map_or(window.clone(), |grant| grant.earlier(&window)))
}

/// One connection's answer-egress fence, shared by every call multiplexed on it.
#[derive(Default)]
pub struct ConnectionEgress {
    state: Mutex<EgressState>,
    socket: AtomicWaker,
}

#[derive(Default)]
struct EgressState {
    cutoff: Option<DeliveryCutoff>,
    closed: bool,
    grants: Vec<DeliveryGrant>,
}

impl ConnectionEgress {
    /// Admits one answer page's grant, consuming the `release` authority for it, under the cutoff relayed with the
    /// request when there is one and the release's own window when it has one.
    pub fn admit(&self, grant: DeliveryGrant, release: AnswerRelease, relay: Option<DeliveryCutoff>) -> Result<()> {
        let relay = match (relay, grant.release_cutoff(release)?) {
            (Some(relay), Some(release)) => Some(relay.earlier(&release)),
            (relay, release) => relay.or(release),
        };
        grant.check()?;
        if let (Some(grant), Some(relay)) = (grant.transport_deadline(), relay.as_ref())
            && !grant.covers(relay)
        {
            return Err(transport(expired()));
        }
        let Some(cutoff) = relay.or_else(|| grant.transport_deadline()) else {
            grant.observe_answer();
            return Ok(());
        };
        let mut state = self.state.lock().expect("answer egress state");
        state.restrict(cutoff).map_err(transport)?;
        grant.check()?;
        grant.observe_answer();
        state.grants.push(grant);
        drop(state);
        self.socket.wake();
        Ok(())
    }

    /// Retains the issuer's exclusive cutoff for downstream socket writes.
    pub fn restrict(&self, cutoff: DeliveryCutoff) -> io::Result<()> {
        self.state.lock().expect("answer egress state").restrict(cutoff)?;
        self.socket.wake();
        Ok(())
    }

    fn cutoff(&self, cx: &mut Context<'_>) -> io::Result<Option<DeliveryCutoff>> {
        self.socket.register(cx.waker());
        let state = self.state.lock().expect("answer egress state");
        let cutoff_live = state.cutoff.as_ref().is_none_or(|cutoff| cutoff.is_live());
        let grants_live = state.grants.iter().all(|grant| grant.check().is_ok());
        if !gate::admits_egress(state.closed, cutoff_live, grants_live) {
            return Err(expired());
        }
        Ok(state.cutoff.clone())
    }

    fn close(&self) {
        let mut state = self.state.lock().expect("answer egress state");
        state.closed = true;
        let grants = std::mem::take(&mut state.grants);
        drop(state);
        drop(grants);
    }
}

impl EgressState {
    fn restrict(&mut self, cutoff: DeliveryCutoff) -> io::Result<()> {
        let prior_live = self.cutoff.as_ref().is_none_or(|prior| prior.is_live());
        if !gate::admits_restrict(self.closed, cutoff.is_live(), prior_live) {
            return Err(expired());
        }
        self.cutoff = Some(self.cutoff.take().map_or(cutoff.clone(), |prior| prior.earlier(&cutoff)));
        Ok(())
    }
}

fn expired() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "The answer delivery deadline expired")
}

fn transport(error: io::Error) -> Anomaly {
    Anomaly::from_code(crate::errors::ANSWER_EGRESS, error.to_string())
}

/// Guards the connection after HTTP/2 accepts a protected reply into its own queues.
pub struct EgressIo<W> {
    stream: W,
    egress: Arc<ConnectionEgress>,
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<W> EgressIo<W> {
    pub fn new(stream: W, egress: Arc<ConnectionEgress>) -> Self {
        Self { stream, egress, timer: None }
    }

    pub fn egress(&self) -> &Arc<ConnectionEgress> {
        &self.egress
    }

    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if let Some(cutoff) = self.egress.cutoff(cx)? {
            let cutoff = cutoff.instant().into_tokio();
            let timer = self.timer.get_or_insert_with(|| Box::pin(tokio::time::sleep_until(cutoff)));
            if timer.deadline() != cutoff {
                timer.as_mut().reset(cutoff);
            }
            if timer.as_mut().poll(cx).is_ready() {
                return Err(expired());
            }
        }
        Ok(())
    }
}

impl<W> Drop for EgressIo<W> {
    fn drop(&mut self) {
        self.egress.close();
    }
}

impl<W: AsyncRead + Unpin> AsyncRead for EgressIo<W> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for EgressIo<W> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }
    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_write_vectored(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_shutdown(cx)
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
    use tokio::io::AsyncWriteExt;

    use super::*;

    #[tokio::test]
    async fn queued_answer_bytes_require_the_original_grant_at_the_socket() {
        let time = Arc::new(AtomicI64::new(0));
        let clock = {
            let time = time.clone();
            Arc::new(move || time.load(Ordering::Relaxed))
        };
        let view = PlaintextView::new(MemoryBudget::new(64 << 10), rtdb_effects::system::monotonic(), Some(rtdb_effects::system::wall()));
        let grant = view.grant().await.unwrap().holding(
            HeldView::new(Arc::new(())), Some(Arc::new(ReadLease::new(2_000_000, clock))),
        );
        let egress = Arc::new(ConnectionEgress::default());
        egress.admit(grant.into(), AnswerRelease::for_configured_read(), None).unwrap();
        let mut output = Vec::new();

        time.store(2_000_000, Ordering::Relaxed);
        let error = EgressIo::new(&mut output, egress).write_all(b"queued HTTP/2 body").await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(output.is_empty());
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
    async fn an_admitted_answer_keeps_its_held_view_after_the_terminal_reply_until_the_connection_closes() {
        let monotonic = rtdb_effects::system::monotonic();
        let owner = Arc::new(());
        let lifetime = Arc::downgrade(&owner);
        let view = PlaintextView::new(MemoryBudget::new(64 << 10), Arc::clone(&monotonic), Some(rtdb_effects::system::wall()));
        let grant = view.grant().await.unwrap().holding(HeldView::new(owner),
            Some(Arc::new(ReadLease::until(monotonic.now().saturating_add(Duration::from_secs(30)), Arc::clone(&monotonic)))));
        let egress = Arc::new(ConnectionEgress::default());
        egress.admit(grant.into(), AnswerRelease::for_configured_read(), None).unwrap();
        drop(view);
        assert!(lifetime.upgrade().is_some(), "the connection's egress keeps the view after the answer is admitted");
        drop(egress);
        assert!(lifetime.upgrade().is_none(), "the view is released with the connection");
    }
}
