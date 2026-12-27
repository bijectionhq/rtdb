//! The answer egress of each call the listener serves: a fence of its own, admitted by the call's handler and polled by
//! its response body, so one call's lapsed answer ends only its own stream.
//!
//! HTTP/2 polls a response body only while the client's flow-control window has room. A client that stops reading
//! therefore stops the body that would refuse its next frame, and the cursor, snapshot and buffers behind it would stay
//! as long as the client keeps the connection. So each body is also watched from outside: it is dropped once no later frame of it may be sent, or once its client has pulled nothing for [`UNPULLED`]. The frames
//! HTTP/2 had already taken leave with the connection, which ends [`UNSENT`] later if the stream is still there.

#[path = "egress_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod egress_step;

use std::{
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError},
    task::{Context, Poll, ready},
    time::Duration,
};

use bytes::Bytes;
use http_body::{Frame, SizeHint};
use logkeeper_effects::Monotonic;
use rtdb_wire::whole_stream::whole_answer;
use rtdb_delivery::egress::{EgressGate, StreamEgress};
use rtdb_effects::HeldSince;
use rtdb_value::error::Anomaly;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tonic::{Status, body::Body};

/// How long a body keeps what it holds after a frame its client has not made room behind.
pub const UNPULLED: Duration = Duration::from_secs(30);
/// How often a body is asked whether its client still reads.
const WATCHED_EVERY: Duration = Duration::from_secs(5);
/// How long the frames HTTP/2 took from a dropped body may wait for the client before its connection ends.
pub const UNSENT: Duration = Duration::from_secs(10);
// On the slowest clock X-5 admits, which runs half as fast.
const _: () = assert!(rtdb_reclaim::plaintext_hold::fits(
    UNPULLED.saturating_add(UNSENT).saturating_add(WATCHED_EVERY).saturating_mul(2),
    rtdb_reclaim::plaintext_hold::PlaintextPlace::HeldRead,
));

/// The end of one HTTP/2 connection, which takes every frame still queued on it. Every request of the connection carries
/// it.
#[derive(Clone, Default)]
pub struct AnswerConnection(CancellationToken);

impl AnswerConnection {
    /// The connection's end, which also comes when `listener` stops.
    pub fn under(listener: &CancellationToken) -> Self {
        Self(listener.child_token())
    }

    pub fn ended(&self) -> &CancellationToken {
        &self.0
    }
}

/// `response` with its body fenced by `egress`: each frame enters its HTTP/2 stream only while every answer the call
/// admitted is still live, and the body ends the stream with an error once one lapses. A client that stops reading
/// loses the body, and then `connection`. A body that stops without the answer's status ends its stream with an error too,
/// whatever stopped it: each answer of a listener leaves here. `clock` tells how long its client has pulled nothing.
pub fn fenced(
    response: http::Response<Body>, egress: Arc<StreamEgress>, connection: AnswerConnection, clock: Arc<dyn Monotonic>,
) -> http::Response<Body> {
    whole_answer(response).map(|body| {
        let body = Body::new(body);
        // A client that opens its stream without a window never pulls the first frame.
        let answer = Arc::new(Mutex::new(Answer { body: Some(body), unpulled: Some(HeldSince::now(&clock)) }));
        let _watch = AbortOnDropHandle::new(rtdb_effects::task::spawn(drop_unread(Arc::clone(&answer), Arc::clone(&egress), connection, Arc::clone(&clock))));
        Body::new(EgressBody { answer, gate: EgressGate::new(egress), clock, _watch, ended: false })
    })
}

/// What a call's stream still has to send, which holds its cursor and the snapshot under it.
struct Answer {
    body: Option<Body>,
    /// When the call answered or its last frame was handed on, until the client's window asks for the next. The time that
    /// the host was suspended since then counts.
    unpulled: Option<HeldSince>,
}

fn held(answer: &Mutex<Answer>) -> MutexGuard<'_, Answer> {
    answer.lock().unwrap_or_else(without_body)
}

/// A body whose poll panicked is not polled again.
fn without_body(poisoned: PoisonError<MutexGuard<'_, Answer>>) -> MutexGuard<'_, Answer> {
    let mut answer = poisoned.into_inner();
    answer.body = None;
    answer
}

/// A call's response body under its stream's answer egress; it holds the answers the call admitted until it is dropped.
struct EgressBody {
    answer: Arc<Mutex<Answer>>,
    gate: EgressGate,
    clock: Arc<dyn Monotonic>,
    /// Drops the answer of a client that stopped reading.
    _watch: AbortOnDropHandle<()>,
    ended: bool,
}

/// Release an unread answer without blocking a poll or dropping the body under its lock.
fn release_unread(answer: &Mutex<Answer>, egress: &StreamEgress, clock: &dyn Monotonic) -> bool {
    use egress_step::Unread;

    let mut held = match answer.try_lock() {
        Ok(held) => held,
        Err(TryLockError::WouldBlock) => return false,
        Err(TryLockError::Poisoned(poisoned)) => without_body(poisoned),
    };
    let elapsed = held.unpulled.map(|since| since.elapsed(clock).as_nanos());
    match egress_step::unread(elapsed, UNPULLED.as_nanos()) {
        Unread::Polling => return false,
        Unread::CheckEgress if !egress.has_lapsed() => return false,
        Unread::CheckEgress | Unread::Release => {}
    }
    egress.close();
    let unread = held.body.take();
    drop(held);
    drop(unread);
    true
}

/// Drops `answer` once its client has stopped reading, and ends `connection` if the stream outlives it.
async fn drop_unread(
    answer: Arc<Mutex<Answer>>, egress: Arc<StreamEgress>, connection: AnswerConnection, clock: Arc<dyn Monotonic>,
) {
    loop {
        clock.sleep(WATCHED_EVERY).await;
        if release_unread(&answer, &egress, clock.as_ref()) {
            break;
        }
    }
    clock.sleep(UNSENT).await;
    connection.0.cancel();
}

impl EgressBody {
    fn lapse(&mut self, error: std::io::Error) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.ended = true;
        let unsent = held(&self.answer).body.take();
        drop(unsent);
        Poll::Ready(Some(Err(rtdb_wire::grpc::anomaly(Anomaly::from_code(
            rtdb_delivery::errors::ANSWER_EGRESS, error.to_string(),
        )))))
    }
}

impl http_body::Body for EgressBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(None);
        }
        if let Err(error) = this.gate.check(cx) {
            return this.lapse(error);
        }
        let polled = {
            let mut answer = held(&this.answer);
            answer.unpulled = None;
            let Some(body) = answer.body.as_mut() else {
                drop(answer);
                return this.lapse(std::io::Error::new(std::io::ErrorKind::TimedOut, "The client stopped reading its answer"));
            };
            let polled = Pin::new(body).poll_frame(cx);
            if matches!(polled, Poll::Ready(Some(_))) {
                answer.unpulled = Some(HeldSince::now(&this.clock));
            }
            polled
        };
        let frame = ready!(polled);
        if frame.is_some() && let Err(error) = this.gate.check(cx) {
            return this.lapse(error);
        }
        Poll::Ready(frame)
    }

    /// A body that was taken from here is not a finished one: its client has to be told that rows are missing, and a gRPC
    /// client can read a stream that ends without its status as a whole answer.
    fn is_end_stream(&self) -> bool {
        egress_step::ends_in_order(self.ended, held(&self.answer).body.as_ref().map(Body::is_end_stream))
    }

    fn size_hint(&self) -> SizeHint {
        held(&self.answer).body.as_ref().map_or_else(SizeHint::default, Body::size_hint)
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::{AtomicU64, Ordering}, time::Duration};

    use futures::future::poll_fn;
    use logkeeper_effects::{Pause, Tick};
    use rtdb_delivery::delivery::{DeliveryDeadline, PlaintextView};
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    use super::*;

    async fn first_frame(body: &mut Body) -> Option<Result<Frame<Bytes>, Status>> {
        poll_fn(|cx| http_body::Body::poll_frame(Pin::new(&mut *body), cx)).await
    }

    #[test]
    fn a_lapsed_cutoff_ends_its_own_stream_and_no_other() {
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async {
            let answered = Arc::new(StreamEgress::default());
            let view = PlaintextView::new(
                rtdb_budget::memory::MemoryBudget::new(64 << 10), Arc::clone(effects.monotonic()), Some(Arc::clone(effects.wall())),
            );
            let cutoff = DeliveryDeadline::answer_window(Arc::clone(effects.monotonic()), Arc::clone(effects.wall()));
            answered.hold(view.grant().await.unwrap(), cutoff).unwrap();
            let fenced_body = |egress| fenced(
                http::Response::new(Body::new(String::from("page"))), egress, AnswerConnection::default(), Arc::clone(effects.monotonic()),
            ).into_body();
            let (mut lapsing, mut other) = (fenced_body(answered), fenced_body(Arc::new(StreamEgress::default())));

            tokio::time::sleep(Duration::from_secs(3600)).await;
            assert!(first_frame(&mut lapsing).await.unwrap().is_err());
            assert!(first_frame(&mut lapsing).await.is_none(), "a lapsed stream ends");
            let frame = first_frame(&mut other).await.unwrap().unwrap();
            assert_eq!(frame.into_data().unwrap(), Bytes::from_static(b"page"));
        });
    }

    #[test]
    fn a_body_that_stops_without_its_status_ends_its_stream_with_an_error() {
        let det = DeterministicEffects::new(Seed(17), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async {
            for page in [Body::empty(), Body::new(String::from("page"))] {
                let mut body = fenced(
                    http::Response::new(page), Arc::new(StreamEgress::default()), AnswerConnection::default(), Arc::clone(effects.monotonic()),
                ).into_body();
                loop {
                    assert!(!http_body::Body::is_end_stream(&body), "HTTP/2 would end the stream in order");
                    match first_frame(&mut body).await.unwrap() {
                        Ok(frame) => assert!(frame.is_data()),
                        Err(cut) => { assert_eq!(cut.code(), tonic::Code::Unavailable); break; }
                    }
                }
            }
            let told = fenced(
                Status::not_found("no such table").into_http(), Arc::new(StreamEgress::default()), AnswerConnection::default(),
                Arc::clone(effects.monotonic()),
            );
            assert!(http_body::Body::is_end_stream(told.body()), "a refusal ends with its head");
        });
    }

    /// An answer without an end, over the cursor it holds.
    struct Rows(Arc<()>);

    impl http_body::Body for Rows {
        type Data = Bytes;
        type Error = Status;

        fn poll_frame(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
            assert_eq!(Arc::strong_count(&self.0), 1);
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"row")))))
        }
    }

    #[test]
    fn a_client_that_never_reads_loses_the_answer_too() {
        let det = DeterministicEffects::new(Seed(13), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async {
            let held = Arc::new(());
            let cursor = Arc::downgrade(&held);
            let connection = AnswerConnection::default();
            let _body = fenced(
                http::Response::new(Body::new(Rows(held))), Arc::new(StreamEgress::default()), connection.clone(), Arc::clone(effects.monotonic()),
            ).into_body();
            tokio::time::sleep(UNPULLED + WATCHED_EVERY + Duration::from_secs(1)).await;
            assert!(cursor.upgrade().is_none());
            tokio::time::sleep(UNSENT).await;
            assert!(connection.ended().is_cancelled());
        });
    }

    /// A clock whose host can be suspended: no tick passes then, and the count through a suspend goes on.
    struct Suspendable(Arc<dyn Monotonic>, AtomicU64);

    impl Monotonic for Suspendable {
        fn now(&self) -> Tick { self.0.now() }
        fn sleep_until(&self, deadline: Tick) -> Pause<'_> { self.0.sleep_until(deadline) }
        fn yield_now(&self) -> Pause<'_> { self.0.yield_now() }
        fn cooperate(&self) -> Pause<'_> { self.0.cooperate() }
        fn through_suspend(&self) -> Option<Duration> {
            Some(self.0.through_suspend()? + Duration::from_secs(self.1.load(Ordering::Relaxed)))
        }
    }

    #[test]
    fn a_suspend_counts_as_time_in_which_the_client_pulled_nothing() {
        let det = DeterministicEffects::new(Seed(19), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async {
            let clock = Arc::new(Suspendable(Arc::clone(effects.monotonic()), AtomicU64::new(0)));
            let held = Arc::new(());
            let cursor = Arc::downgrade(&held);
            let _body = fenced(
                http::Response::new(Body::new(Rows(held))), Arc::new(StreamEgress::default()), AnswerConnection::default(),
                Arc::clone(&clock) as Arc<dyn Monotonic>,
            ).into_body();
            tokio::time::sleep(WATCHED_EVERY + Duration::from_secs(1)).await;
            assert!(cursor.upgrade().is_some(), "its client may still read");
            clock.1.store(UNPULLED.as_secs(), Ordering::Relaxed);
            tokio::time::sleep(WATCHED_EVERY).await;
            assert!(cursor.upgrade().is_none(), "the first look after the wake drops it");
        });
    }

    #[test]
    fn a_client_that_stops_reading_loses_the_answer_and_then_its_connection() {
        let det = DeterministicEffects::new(Seed(11), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async {
            let held = Arc::new(());
            let cursor = Arc::downgrade(&held);
            let connection = AnswerConnection::default();
            let mut body = fenced(
                http::Response::new(Body::new(Rows(held))), Arc::new(StreamEgress::default()), connection.clone(), Arc::clone(effects.monotonic()),
            ).into_body();
            for _ in 0..3 {
                assert!(first_frame(&mut body).await.unwrap().is_ok());
                tokio::time::sleep(UNPULLED - WATCHED_EVERY).await;
            }
            assert!(cursor.upgrade().is_some(), "a slow client keeps its answer");

            tokio::time::sleep(2 * WATCHED_EVERY + Duration::from_secs(1)).await;
            assert!(cursor.upgrade().is_none(), "the answer left while its client pulled nothing");
            assert!(!http_body::Body::is_end_stream(&body), "a dropped answer is no whole one");
            assert!(!connection.ended().is_cancelled());
            tokio::time::sleep(UNSENT + WATCHED_EVERY).await;
            assert!(connection.ended().is_cancelled(), "what HTTP/2 had taken left with the connection");
            assert!(first_frame(&mut body).await.unwrap().is_err());
        });
    }
}
