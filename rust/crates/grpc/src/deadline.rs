//! When a gRPC call ends: at the `grpc-timeout` that its caller states, or once the node's statement time has run out.
//!
//! Both count from the arrival of the request head. What stands in front of a service reads them once and ends
//! the call there: the handler or the answer stream is dropped, and with it the call's admission, whose cancellation
//! reaches the work it started elsewhere. The admission does it for the services behind it, and the router for Flight.
//!
//! tonic runs a timer of its own around the wait for the response head, and answers a bare `CANCELLED`, which does not
//! say whether a write was handed on. [`arrived`] marks a request before tonic starts that timer, and tonic polls the
//! call before its timer, so the call's own answer comes first.

#[path = "deadline_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadline_step;

use std::{convert::Infallible, future::{Future, poll_fn}, pin::{Pin, pin}, sync::Arc, task::{Context, Poll}, time::Duration};

use bytes::Bytes;
use http_body::{Frame, SizeHint};
use bijection_effects::{Monotonic, Pause, Tick};
use rtdb_value::ending::{Stop, first_limit};
use rtdb_wire::grpc::TIMEOUT_HEADER;
use tonic::{Status, body::Body};

use deadline_step::{FrameAction, Stated};

/// When the head of a request arrived.
#[derive(Clone, Copy)]
struct Arrival(Tick);

/// `request`, marked with its arrival, which is now on `clock`.
pub(crate) fn arrived(mut request: http::Request<Body>, clock: &dyn Monotonic) -> http::Request<Body> {
    request.extensions_mut().insert(Arrival(clock.now()));
    request
}

/// When a call ends if it has not answered, and which limit ends it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CallEnd {
    pub at: Tick,
    pub stop: Stop,
}

impl CallEnd {
    pub fn has_come(&self, clock: &dyn Monotonic) -> bool { deadline_step::has_come(clock.now().cmp(&self.at)) }
}

/// The end of `request`, whose statement may run for `statement_time`; `None` when nothing limits it, or only a limit
/// that ends after every instant this host can name. `clock` is the one that marked its arrival.
pub(crate) fn of_request(
    request: &http::Request<Body>, statement_time: Option<Duration>, clock: &dyn Monotonic,
) -> Result<Option<CallEnd>, Status> {
    let nanos = |limit: Duration| deadline_step::limit_nanos(limit.as_nanos());
    let limit = first_limit(statement_time.map(nanos), timeout(request.headers())?.map(nanos));
    Ok(limit.and_then(|limit| {
        let arrival = match request.extensions().get::<Arrival>() { Some(mark) => mark.0, None => clock.now() };
        arrival.checked_add(Duration::from_nanos(limit.after_ns)).map(|at| CallEnd { at, stop: limit.stop })
    }))
}

fn timeout(headers: &http::HeaderMap) -> Result<Option<Duration>, Status> {
    let mut values = headers.get_all(TIMEOUT_HEADER).iter();
    let first = values.next();
    match deadline_step::stated(first.is_some(), values.next().is_some()) {
        Stated::Never => Ok(None),
        Stated::Again => Err(Status::invalid_argument("duplicate grpc-timeout metadata")),
        Stated::Once => first.and_then(|value| parsed(value.as_bytes())).map(Some)
            .ok_or_else(|| Status::invalid_argument("invalid grpc-timeout metadata")),
    }
}

fn parsed(raw: &[u8]) -> Option<Duration> {
    let (unit, digits) = raw.split_last()?;
    let (seconds, nanos) = deadline_step::span(*unit, deadline_step::amount(digits)?)?;
    Some(Duration::new(seconds, nanos))
}

/// What `work` gives, or `None` once `deadline` has come on `clock` and it is still at work.
pub(crate) async fn before<T>(clock: &dyn Monotonic, deadline: Tick, work: impl Future<Output = T>) -> Option<T> {
    let mut work = pin!(work);
    let mut timer = None;
    poll_fn(|cx| {
        let done = work_turn(work.as_mut(), cx, clock, deadline);
        match done {
            Some(result) => Poll::Ready(result),
            None => timer.get_or_insert_with(|| clock.sleep_until(deadline)).as_mut().poll(cx).map(|()| None),
        }
    }).await
}

fn work_turn<T>(work: Pin<&mut impl Future<Output = T>>, cx: &mut Context<'_>, clock: &dyn Monotonic, end: Tick)
    -> Option<Option<T>>
{
    match work.poll(cx) {
        Poll::Ready(done) => Some(Some(done)),
        Poll::Pending => deadline_step::pending_work(clock.now().cmp(&end)),
    }
}

/// The answer of `served`; `expired` takes the place of it, or of what is left of its stream, at `deadline`.
pub(crate) async fn within(
    clock: Arc<dyn Monotonic>, deadline: Tick, expired: impl FnOnce() -> Status + Send + Unpin + 'static,
    served: impl Future<Output = Result<http::Response<Body>, Infallible>>,
) -> Result<http::Response<Body>, Infallible> {
    match before(clock.as_ref(), deadline, served).await {
        Some(answer) => answer.map(|response| bounded(response, clock, deadline, expired)),
        None => Ok(expired().into_http()),
    }
}

/// `response`, whose stream ends with `expired` at `deadline` and drops what it still had to send.
fn bounded(
    response: http::Response<Body>, clock: Arc<dyn Monotonic>, deadline: Tick,
    expired: impl FnOnce() -> Status + Send + Unpin + 'static,
) -> http::Response<Body> {
    response.map(|body| Body::new(BoundedBody { open: Some((body, expired)), clock, deadline, timer: None }))
}

struct BoundedBody<F> {
    /// Keep the route's write state until expiry. Only an expired call encodes the refusal.
    open: Option<(Body, F)>,
    clock: Arc<dyn Monotonic>,
    deadline: Tick,
    timer: Option<Pause<'static>>,
}

fn observed_data(polled: &Poll<Option<Result<Frame<Bytes>, Status>>>) -> Option<bool> {
    deadline_step::frame_data(match polled {
        Poll::Pending => None,
        Poll::Ready(Some(Ok(frame))) => Some(Some(frame.is_data())),
        Poll::Ready(_) => Some(None),
    })
}

fn expire_stream<F: FnOnce() -> Status>(open: Option<(Body, F)>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
    let Some((body, expired)) = open else { return Poll::Ready(None) };
    drop(body);
    let expired = expired();
    let mut trailers = http::HeaderMap::with_capacity(3 + expired.metadata().len());
    Poll::Ready(Some(expired.add_header(&mut trailers).map(|()| Frame::trailers(trailers))))
}

impl<F: FnOnce() -> Status + Unpin> http_body::Body for BoundedBody<F> {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        let Some((body, _)) = this.open.as_mut() else { return Poll::Ready(None) };
        // An answer that always has its next part ready would never let the timer run, nor would one that uses up the
        // share of its task at each turn.
        let over = deadline_step::has_come(this.clock.now().cmp(&this.deadline));
        let polled = Pin::new(body).poll_frame(cx);
        match deadline_step::frame_action(over, observed_data(&polled)) {
            FrameAction::Forward => return polled,
            FrameAction::WatchTimer => {
                let clock = &this.clock;
                let deadline = this.deadline;
                let timer = this.timer.get_or_insert_with(|| {
                    let clock = Arc::clone(clock);
                    Box::pin(async move { clock.sleep_until(deadline).await })
                });
                std::task::ready!(timer.as_mut().poll(cx));
            }
            FrameAction::Expire => {}
        }
        drop(polled);
        expire_stream(this.open.take())
    }

    fn is_end_stream(&self) -> bool {
        deadline_step::stream_ended(self.open.as_ref().map(|(body, _)| body.is_end_stream()))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::default()
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::ending::WriteState;

    use super::*;

    fn request(timeouts: &[&str]) -> http::Request<Body> {
        let mut request = http::Request::new(Body::empty());
        for timeout in timeouts {
            request.headers_mut().append(TIMEOUT_HEADER, timeout.parse().unwrap());
        }
        request
    }

    async fn next(body: &mut Body) -> Option<Result<Frame<Bytes>, Status>> {
        poll_fn(|cx| http_body::Body::poll_frame(Pin::new(&mut *body), cx)).await
    }

    #[test]
    fn a_timeout_is_read_in_every_unit_and_a_malformed_one_is_refused() {
        assert_eq!(timeout(request(&[]).headers()).unwrap(), None);
        for (raw, expected) in [
            ("2H", Duration::from_secs(7200)),
            ("3M", Duration::from_secs(180)),
            ("4S", Duration::from_secs(4)),
            ("50m", Duration::from_millis(50)),
            ("250u", Duration::from_micros(250)),
            ("900n", Duration::from_nanos(900)),
            ("0S", Duration::ZERO),
        ] {
            assert_eq!(timeout(request(&[raw]).headers()).unwrap(), Some(expected), "{raw}");
        }
        for bad in ["", "10", "10x", "-5m", "+5m", "abc", "5 m", "18446744073709551616n", "18446744073709551615H"] {
            assert_eq!(timeout(request(&[bad]).headers()).unwrap_err().code(), tonic::Code::InvalidArgument, "{bad}");
        }
        assert_eq!(timeout(request(&["5S", "10S"]).headers()).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test(start_paused = true)]
    async fn a_timeout_counts_from_the_arrival_of_the_request() {
        let clock = rtdb_effects::system::monotonic();
        let start = clock.now();
        let request = arrived(request(&["4S"]), clock.as_ref());
        tokio::time::advance(Duration::from_secs(3)).await;
        let end = |seconds, stop| Some(CallEnd { at: start + Duration::from_secs(seconds), stop });
        assert_eq!(of_request(&request, None, clock.as_ref()).unwrap(), end(4, Stop::CallDeadline));
        assert_eq!(of_request(&request, Some(Duration::from_secs(2)), clock.as_ref()).unwrap(), end(2, Stop::StatementTime));
        assert_eq!(of_request(&request, Some(Duration::from_secs(9)), clock.as_ref()).unwrap(), end(4, Stop::CallDeadline));
        assert_eq!(of_request(&http::Request::new(Body::empty()), None, clock.as_ref()).unwrap(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn ready_work_and_terminal_trailers_need_neither_a_timer_nor_a_refusal() {
        struct NoWait(Arc<dyn Monotonic>);

        impl Monotonic for NoWait {
            fn now(&self) -> Tick { self.0.now() }
            fn sleep_until(&self, _: Tick) -> Pause<'_> { panic!("ready work armed a timer") }
            fn yield_now(&self) -> Pause<'_> { self.0.yield_now() }
            fn cooperate(&self) -> Pause<'_> { self.0.cooperate() }
            fn through_suspend(&self) -> Option<Duration> { self.0.through_suspend() }
        }

        struct Answer(Option<Frame<Bytes>>);

        impl http_body::Body for Answer {
            type Data = Bytes;
            type Error = Status;
            fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
                Poll::Ready(self.0.take().map(Ok))
            }
        }

        let clock: Arc<dyn Monotonic> = Arc::new(NoWait(rtdb_effects::system::monotonic()));
        let deadline = clock.now() + Duration::from_secs(1);
        let mut trailers = http::HeaderMap::new();
        Status::ok("").add_header(&mut trailers).unwrap();
        let body = Body::new(Answer(Some(Frame::trailers(trailers))));
        let ready = async move { Ok(http::Response::new(body)) };
        let answer = within(clock, deadline, || panic!("a successful call encoded a refusal"), ready).await.unwrap();
        let mut body = answer.into_body();
        tokio::time::advance(Duration::from_secs(1)).await;
        let trailers = next(&mut body).await.unwrap().unwrap().into_trailers().unwrap();
        assert_eq!(trailers["grpc-status"], "0");
        assert!(next(&mut body).await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_that_is_always_ready_ends_at_its_deadline() {
        struct Endless;
        impl http_body::Body for Endless {
            type Data = Bytes;
            type Error = Status;
            fn poll_frame(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
                Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"row")))))
            }
        }
        let expired = || rtdb_wire::grpc::anomaly(crate::status::stopped(Stop::StatementTime, WriteState::Reads));
        let clock = rtdb_effects::system::monotonic();
        let deadline = clock.now() + Duration::from_secs(1);
        let mut body = bounded(http::Response::new(Body::new(Endless)), clock, deadline, expired).into_body();
        assert!(next(&mut body).await.unwrap().unwrap().is_data());
        tokio::time::advance(Duration::from_secs(1)).await;
        let trailers = next(&mut body).await.unwrap().unwrap().into_trailers().unwrap();
        assert_eq!(trailers["grpc-status"], "4");
        assert!(next(&mut body).await.is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn work_ends_at_its_deadline_and_what_is_ready_then_still_counts() {
        let clock = rtdb_effects::system::monotonic();
        let deadline = clock.now() + Duration::from_secs(1);
        assert_eq!(before(clock.as_ref(), deadline, std::future::pending::<()>()).await, None);
        assert!(clock.now() >= deadline);
        assert_eq!(before(clock.as_ref(), deadline, async { 7 }).await, Some(7));
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_stream_ends_with_its_status_at_the_deadline() {
        struct Pending(std::sync::Arc<()>);
        impl http_body::Body for Pending {
            type Data = Bytes;
            type Error = Status;
            fn poll_frame(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
                let _held = &self.0;
                Poll::Pending
            }
        }
        let work = std::sync::Arc::new(());
        let answer = http::Response::new(Body::new(Pending(std::sync::Arc::clone(&work))));
        let clock = rtdb_effects::system::monotonic();
        let deadline = clock.now() + Duration::from_secs(4);
        let expired = || rtdb_wire::grpc::anomaly(crate::status::stopped(Stop::CallDeadline, WriteState::Reads));
        let mut body = bounded(answer, Arc::clone(&clock), deadline, expired).into_body();
        let ended = next(&mut body).await.unwrap().unwrap().into_trailers().ok().unwrap();
        assert!(clock.now() >= deadline);
        assert_eq!(ended["grpc-status"], (tonic::Code::DeadlineExceeded as i32).to_string().as_str());
        assert!(ended.contains_key("rtdb-error-bin"));
        assert_eq!(std::sync::Arc::strong_count(&work), 1, "the stream's work is dropped");
        assert!(next(&mut body).await.is_none());
    }
}
