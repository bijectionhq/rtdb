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
use tonic::{client::GrpcService, codegen::{Bytes, Service, StdError, http}, server::NamedService};

use step::{AnswerPart, AnswerRead, Given, RequestPart, answer_end_hint, answer_opens, answer_step, request_step};

pub const ANSWER_CUT: Code = Code::new("rtdb.adapter/answer-cut", Kind::Unavailable(UnavailableKind::PeerIo));
pub const REQUEST_CUT: Code = Code::new("rtdb.adapter/request-cut", Kind::Unavailable(UnavailableKind::PeerIo));

const STATUS: &str = "grpc-status";

/// The body of an answer, which ends in order only after the answer's status.
#[derive(Debug)]
pub struct WholeAnswer<B> {
    body: Option<Pin<Box<B>>>,
    read: AnswerRead,
}

pub fn whole_answer<B>(response: http::Response<B>) -> http::Response<WholeAnswer<B>> {
    let read = answer_opens(response.headers().contains_key(STATUS));
    response.map(|body| WholeAnswer { body: Some(Box::pin(body)), read })
}

impl<B> Body for WholeAnswer<B>
where
    B: Body,
    B::Error: Into<StdError>,
{
    type Data = B::Data;
    type Error = StdError;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<B::Data>, StdError>>> {
        let this = self.get_mut();
        let frame = match this.body.as_mut() {
            Some(body) => ready!(body.as_mut().poll_frame(cx)),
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
            Given::Part => frame.map(|frame| frame.map_err(Into::into)),
            Given::End => None,
            Given::Cut => Some(Err(anomaly(Anomaly::from_code(
                ANSWER_CUT, "The answer ended without its status, so a part of it can be missing",
            )).into())),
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
{
    type Response = http::Response<WholeAnswer<T::ResponseBody>>;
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
{
    type Output = Result<http::Response<WholeAnswer<B>>, E>;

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
