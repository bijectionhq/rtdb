//! A gRPC stream that was cut off never reads as a whole one.
//!
//! A gRPC answer ends with its status. tonic takes an answer that ends without one for a complete one, and hyper ends a
//! body in order when the peer resets its stream with `NO_ERROR`. In the other direction tonic takes a request that its
//! client cancelled for one that the client had finished, so half an upload would be applied. [`whole_answer`] and
//! [`whole_request`] turn each of these ends into an error. Every answer that a node sends and every answer that one of
//! the clients here reads passes the first, and every request that a node receives passes the second.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

use std::{future::Future, pin::Pin, task::{Context, Poll, ready}};

use http_body::{Body, Frame, SizeHint};
use rtdb_value::error::{Anomaly, Code, Kind, UnavailableKind};
use crate::grpc::anomaly;
use tonic::{Status, body::Body as GrpcBody, client::GrpcService, codegen::{Bytes, Service, StdError, http}, server::NamedService};

use step::{AnswerPart, AnswerRead, Given, RequestPart, answer_end_hint, answer_opens, answer_step, request_step};

pub const ANSWER_CUT: Code = Code::new("rtdb.adapter/answer-cut", Kind::Unavailable(UnavailableKind::PeerIo));
pub const REQUEST_CUT: Code = Code::new("rtdb.adapter/request-cut", Kind::Unavailable(UnavailableKind::PeerIo));

const STATUS: &str = "grpc-status";

/// The body of an answer, which ends in order only after the answer's status.
#[derive(Debug)]
pub struct WholeAnswer {
    body: Option<GrpcBody>,
    read: AnswerRead,
}

/// Tonic keeps the original body when it is already a gRPC body and pins other transports once.
pub fn whole_answer<B>(response: http::Response<B>) -> http::Response<WholeAnswer>
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<StdError>,
{
    let read = answer_opens(response.headers().contains_key(STATUS));
    response.map(|body| WholeAnswer { body: Some(GrpcBody::new(body)), read })
}

impl Body for WholeAnswer {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        let frame = match this.body.as_mut() {
            Some(body) => ready!(Pin::new(body).poll_frame(cx)),
            None => None,
        };
        let part = match &frame {
            None => AnswerPart::Ended,
            Some(Err(_)) => AnswerPart::Failed,
            Some(Ok(frame)) => frame.trailers_ref()
                .map_or(AnswerPart::Data, |trailers| AnswerPart::Trailers { status: trailers.contains_key(STATUS) }),
        };
        let (read, given) = answer_step(this.read, part);
        this.read = read;
        if matches!(read, AnswerRead::Over) {
            this.body = None;
        }
        Poll::Ready(match given {
            Given::Part => frame,
            Given::End => None,
            Given::Cut => Some(Err(anomaly(Anomaly::from_code(
                ANSWER_CUT, "The answer ended without its status, so a part of it can be missing",
            )))),
        })
    }

    fn is_end_stream(&self) -> bool {
        answer_end_hint(self.read).unwrap_or_else(|| self.body.as_ref().is_none_or(|body| body.is_end_stream()))
    }

    fn size_hint(&self) -> SizeHint {
        self.body.as_ref().map_or_else(SizeHint::default, |body| body.size_hint())
    }
}

/// A gRPC service whose every answer is a [`WholeAnswer`]: in front of a channel for what is read from it, and in front
/// of a served service for what it sends.
#[derive(Clone, Debug)]
pub struct WholeAnswers<T>(T);

impl<T> WholeAnswers<T> {
    pub fn of(service: T) -> Self {
        Self(service)
    }
}

impl<T: NamedService> NamedService for WholeAnswers<T> {
    const NAME: &'static str = T::NAME;
}

impl<T> Service<http::Request<tonic::body::Body>> for WholeAnswers<T>
where
    T: GrpcService<tonic::body::Body>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError>,
{
    type Response = http::Response<WholeAnswer>;
    type Error = T::Error;
    type Future = Answering<T::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), T::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        Answering(Box::pin(self.0.call(request)))
    }
}

/// A call whose answer becomes a [`WholeAnswer`].
pub struct Answering<F>(Pin<Box<F>>);

impl<F, B, E> Future for Answering<F>
where
    F: Future<Output = Result<http::Response<B>, E>>,
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<StdError>,
{
    type Output = Result<http::Response<WholeAnswer>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().0.as_mut().poll(cx).map_ok(whole_answer)
    }
}

/// `request`, as it came from its HTTP/2 stream, whose body ends in order only where its client ended it.
pub fn whole_request(request: http::Request<tonic::body::Body>) -> http::Request<tonic::body::Body> {
    request.map(|body| tonic::body::Body::new(WholeRequest(Some(body))))
}

struct WholeRequest(Option<tonic::body::Body>);

impl Body for WholeRequest {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, tonic::Status>>> {
        let this = self.get_mut();
        let Some(body) = this.0.as_mut() else { return Poll::Ready(None) };
        let frame = ready!(Pin::new(&mut *body).poll_frame(cx));
        let part = match &frame {
            None => RequestPart::Ended { said: body.is_end_stream() },
            Some(Err(error)) if error.code() == tonic::Code::Cancelled => RequestPart::Cancelled,
            Some(Err(_)) => RequestPart::Failed,
            Some(Ok(_)) => RequestPart::Frame,
        };
        Poll::Ready(match request_step(part) {
            Given::Part => frame,
            Given::End => None,
            Given::Cut => {
                this.0 = None;
                Some(Err(anomaly(Anomaly::from_code(REQUEST_CUT, "The client ended its call before its request was whole"))))
            }
        })
    }

    fn is_end_stream(&self) -> bool {
        self.0.as_ref().is_some_and(Body::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        self.0.as_ref().map_or_else(SizeHint::default, Body::size_hint)
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, marker::PhantomPinned, task::Waker};

    use super::*;

    struct PinnedFrames {
        data: Bytes,
        frame: Cell<u8>,
        _pin: PhantomPinned,
    }

    impl Body for PinnedFrames {
        type Data = Bytes;
        type Error = Status;

        fn poll_frame(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
            let frame = self.frame.get();
            self.frame.set(frame + 1);
            match frame {
                0 => Poll::Ready(Some(Ok(Frame::data(self.data.clone())))),
                1 => {
                    let mut trailers = http::HeaderMap::new();
                    trailers.insert(STATUS, http::HeaderValue::from_static("0"));
                    Poll::Ready(Some(Ok(Frame::trailers(trailers))))
                }
                _ => Poll::Ready(None),
            }
        }
    }

    #[test]
    fn a_pinned_transport_forwards_the_original_bytes_and_trailers_through_the_call() {
        let data = Bytes::from(vec![7; 256]);
        let frames = PinnedFrames { data: data.clone(), frame: Cell::new(0), _pin: PhantomPinned };
        let response = http::Response::new(frames);
        let mut call = Answering(Box::pin(async move { Ok::<_, Status>(response) }));
        let mut cx = Context::from_waker(Waker::noop());
        let Poll::Ready(Ok(answer)) = Pin::new(&mut call).poll(&mut cx) else { panic!("missing response") };
        let mut body = answer.into_body();
        let Poll::Ready(Some(Ok(first))) = Pin::new(&mut body).poll_frame(&mut cx) else { panic!("missing data") };
        assert_eq!(first.data_ref().unwrap().as_ptr(), data.as_ptr());
        assert!(!body.is_end_stream());
        let Poll::Ready(Some(Ok(last))) = Pin::new(&mut body).poll_frame(&mut cx) else { panic!("missing trailers") };
        assert!(last.trailers_ref().unwrap().contains_key(STATUS));
        assert!(matches!(Pin::new(&mut body).poll_frame(&mut cx), Poll::Ready(None)));
        assert!(body.body.is_none());
    }

    #[test]
    fn an_empty_tonic_body_without_status_still_reports_one_cut() {
        let mut body = whole_answer(http::Response::new(GrpcBody::empty())).into_body();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(!body.is_end_stream());
        let Poll::Ready(Some(Err(cut))) = Pin::new(&mut body).poll_frame(&mut cx) else { panic!("missing cut") };
        assert_eq!(cut.code(), tonic::Code::Unavailable);
        assert!(body.is_end_stream());
        assert!(matches!(Pin::new(&mut body).poll_frame(&mut cx), Poll::Ready(None)));
    }
}
