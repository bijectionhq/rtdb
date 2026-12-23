//! When the caller of a gRPC call stops waiting for it, as its `grpc-timeout` states.
//!
//! The timeout counts from the arrival of the request head. What stands in front of a service reads it once and ends
//! the call there: the handler or the answer stream is dropped, and with it the call's admission, whose cancellation
//! reaches the work it started elsewhere. The admission does it for the services behind it, and the router for Flight.
//!
//! tonic runs a timer of its own around the wait for the response head, and answers a bare `CANCELLED`, which does not
//! say whether a write was handed on. [`arrived`] marks a request before tonic starts that timer, and tonic polls the
//! call before its timer, so the call's own answer comes first.

use std::{convert::Infallible, future::Future, pin::Pin, task::{Context, Poll}, time::Duration};

use bytes::Bytes;
use http_body::{Frame, SizeHint};
use rtdb_value::error::Anomaly;
use tokio::time::{Instant, Sleep, timeout_at};
use tonic::{Status, body::Body};

pub const GRPC_TIMEOUT_HEADER: &str = "grpc-timeout";

/// When the head of a request arrived.
#[derive(Clone, Copy)]
struct Arrival(Instant);

/// `request`, marked with its arrival.
pub(crate) fn arrived(mut request: http::Request<Body>) -> http::Request<Body> {
    request.extensions_mut().insert(Arrival(Instant::now()));
    request
}

/// The deadline of `request`; `None` when it names no timeout, or one that ends after every instant this host can name.
pub(crate) fn of_request(request: &http::Request<Body>) -> Result<Option<Instant>, Status> {
    let Some(timeout) = timeout(request.headers())? else { return Ok(None) };
    let arrival = request.extensions().get::<Arrival>().map_or_else(Instant::now, |arrival| arrival.0);
    Ok(arrival.checked_add(timeout))
}

/// The refusal of a call that its caller no longer waits for.
pub(crate) fn exceeded() -> Anomaly {
    Anomaly::from_code(crate::errors::STATUS_DEADLINE_EXCEEDED, "The request deadline expired")
}

fn timeout(headers: &http::HeaderMap) -> Result<Option<Duration>, Status> {
    let mut values = headers.get_all(GRPC_TIMEOUT_HEADER).iter();
    let Some(first) = values.next() else { return Ok(None) };
    if values.next().is_some() {
        return Err(Status::invalid_argument("duplicate grpc-timeout metadata"));
    }
    parsed(first.as_bytes()).map(Some).ok_or_else(|| Status::invalid_argument("invalid grpc-timeout metadata"))
}

fn parsed(raw: &[u8]) -> Option<Duration> {
    let (unit, digits) = raw.split_last()?;
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let amount = std::str::from_utf8(digits).ok()?.parse::<u64>().ok()?;
    match unit {
        b'H' => amount.checked_mul(3600).map(Duration::from_secs),
        b'M' => amount.checked_mul(60).map(Duration::from_secs),
        b'S' => Some(Duration::from_secs(amount)),
        b'm' => Some(Duration::from_millis(amount)),
        b'u' => Some(Duration::from_micros(amount)),
        b'n' => Some(Duration::from_nanos(amount)),
        _ => None,
    }
}

/// The answer of `served`; `expired` takes the place of it, or of what is left of its stream, at `deadline`.
pub(crate) async fn within(
    deadline: Instant, expired: Status, served: impl Future<Output = Result<http::Response<Body>, Infallible>>,
) -> Result<http::Response<Body>, Infallible> {
    match timeout_at(deadline, served).await {
        Ok(answer) => answer.map(|response| bounded(response, deadline, expired)),
        Err(_) => Ok(expired.into_http()),
    }
}

/// `response`, whose stream ends with `expired` at `deadline` and drops what it still had to send.
fn bounded(response: http::Response<Body>, deadline: Instant, expired: Status) -> http::Response<Body> {
    response.map(|body| Body::new(BoundedBody {
        open: Some((body, expired)), timer: Box::pin(tokio::time::sleep_until(deadline)),
    }))
}

struct BoundedBody {
    /// The rest of the answer, and the status that ends it at the deadline.
    open: Option<(Body, Status)>,
    timer: Pin<Box<Sleep>>,
}

impl http_body::Body for BoundedBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        let Some((body, _)) = this.open.as_mut() else { return Poll::Ready(None) };
        if let Poll::Ready(frame) = Pin::new(body).poll_frame(cx) {
            return Poll::Ready(frame);
        }
        if this.timer.as_mut().poll(cx).is_pending() {
            return Poll::Pending;
        }
        let Some((body, expired)) = this.open.take() else { return Poll::Ready(None) };
        drop(body);
        let mut trailers = http::HeaderMap::new();
        Poll::Ready(Some(expired.add_header(&mut trailers).map(|()| Frame::trailers(trailers))))
    }

    fn is_end_stream(&self) -> bool {
        self.open.as_ref().is_none_or(|(body, _)| body.is_end_stream())
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::default()
    }
}

#[cfg(test)]
mod tests {
    use futures::future::poll_fn;

    use super::*;

    fn request(timeouts: &[&str]) -> http::Request<Body> {
        let mut request = http::Request::new(Body::empty());
        for timeout in timeouts {
            request.headers_mut().append(GRPC_TIMEOUT_HEADER, timeout.parse().unwrap());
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
        let start = Instant::now();
        let request = arrived(request(&["4S"]));
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(of_request(&request).unwrap(), Some(start + Duration::from_secs(4)));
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
        let deadline = Instant::now() + Duration::from_secs(4);
        let mut body = bounded(answer, deadline, rtdb_wire::grpc::anomaly(exceeded())).into_body();
        let ended = next(&mut body).await.unwrap().unwrap().into_trailers().ok().unwrap();
        assert!(Instant::now() >= deadline);
        assert_eq!(ended["grpc-status"], (tonic::Code::DeadlineExceeded as i32).to_string().as_str());
        assert!(ended.contains_key("rtdb-error-bin"));
        assert_eq!(std::sync::Arc::strong_count(&work), 1, "the stream's work is dropped");
        assert!(next(&mut body).await.is_none());
    }
}
