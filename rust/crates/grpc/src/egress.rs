//! The answer egress of each call the listener serves: a fence of its own, admitted by the call's handler and polled by
//! its response body, so one call's lapsed answer ends only its own stream.

use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use bytes::Bytes;
use http_body::{Frame, SizeHint};
use rtdb_database::delivery::egress::{EgressGate, StreamEgress};
use rtdb_value::error::Anomaly;
use tonic::{Status, body::Body};

/// `response` with its body fenced by `egress`: each frame enters its HTTP/2 stream only while every answer the call
/// admitted is still live, and the body ends the stream with an error once one lapses.
pub fn fenced(response: http::Response<Body>, egress: Arc<StreamEgress>) -> http::Response<Body> {
    response.map(|body| Body::new(EgressBody { body, gate: EgressGate::new(egress), ended: false }))
}

/// A call's response body under its stream's answer egress; it holds the answers the call admitted until it is dropped.
struct EgressBody {
    body: Body,
    gate: EgressGate,
    ended: bool,
}

impl EgressBody {
    fn lapse(&mut self, error: std::io::Error) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        self.ended = true;
        Poll::Ready(Some(Err(rtdb_wire::grpc::anomaly(Anomaly::from_code(
            rtdb_database::errors::ANSWER_EGRESS, error.to_string(),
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
        let frame = ready!(Pin::new(&mut this.body).poll_frame(cx));
        if frame.is_some() && let Err(error) = this.gate.check(cx) {
            return this.lapse(error);
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.ended || self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::future::poll_fn;
    use rtdb_database::delivery::DeliveryCutoff;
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
            let view = rtdb_database::delivery::AnswerRead::new(
                rtdb_budget::memory::MemoryBudget::new(64 << 10), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()),
            );
            let cutoff = DeliveryCutoff::answer_window(Arc::clone(effects.monotonic()), Arc::clone(effects.wall()));
            answered.admit(view.grant().await.unwrap(), rtdb_auth::AnswerRelease::for_configured_read(), Some(cutoff)).unwrap();
            let fenced_body = |egress| fenced(http::Response::new(Body::new(String::from("page"))), egress).into_body();
            let (mut lapsing, mut other) = (fenced_body(answered), fenced_body(Arc::new(StreamEgress::default())));

            tokio::time::sleep(Duration::from_secs(3600)).await;
            assert!(first_frame(&mut lapsing).await.unwrap().is_err());
            assert!(first_frame(&mut lapsing).await.is_none(), "a lapsed stream ends");
            let frame = first_frame(&mut other).await.unwrap().unwrap();
            assert_eq!(frame.into_data().unwrap(), Bytes::from_static(b"page"));
        });
    }
}
