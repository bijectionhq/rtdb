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
use rtdb_wire::grpc::anomaly;
use tonic::{client::GrpcService, codegen::{Bytes, Service, StdError, http}, server::NamedService};

use step::{AnswerPart, AnswerRead, Given, RequestPart, answer_opens, answer_step, request_step};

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
        match self.read {
            AnswerRead::Open => false,
            AnswerRead::Told => self.body.as_ref().is_none_or(|body| body.is_end_stream()),
            AnswerRead::Over => true,
        }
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

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, convert::Infallible, future::poll_fn};

    use tonic::{Code, Status, Streaming, codec::Codec};
    use tonic_prost::ProstCodec;

    use super::*;
    use crate::{client::DataClient, data::v1 as data};

    type Part = Result<Frame<Bytes>, Status>;

    /// A stream of `parts`, whose sender said that it ends there or did not.
    struct Parts(VecDeque<Part>, bool);

    impl Body for Parts {
        type Data = Bytes;
        type Error = Status;

        fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Part>> {
            Poll::Ready(self.0.pop_front())
        }

        fn is_end_stream(&self) -> bool {
            self.1 && self.0.is_empty()
        }
    }

    fn body(parts: impl IntoIterator<Item = Part>, said: bool) -> tonic::body::Body {
        tonic::body::Body::new(Parts(parts.into_iter().collect(), said))
    }

    /// One message without fields.
    fn message() -> Part {
        Ok(Frame::data(Bytes::from_static(&[0; 5])))
    }

    fn trailers(name: &'static str) -> Part {
        let mut trailers = http::HeaderMap::new();
        trailers.insert(name, http::HeaderValue::from_static("0"));
        Ok(Frame::trailers(trailers))
    }

    /// How many messages a client reads, and the error that ends them.
    async fn read(response: http::Response<tonic::body::Body>) -> (usize, Option<Status>) {
        let mut answer = Some(response);
        let service = tower::service_fn(move |_: http::Request<tonic::body::Body>| {
            std::future::ready(Ok::<_, Infallible>(answer.take().unwrap()))
        });
        let mut pages = DataClient::new(service).read(data::ReadRequest::default()).await.unwrap().into_inner();
        let mut read = 0;
        loop {
            match pages.message().await {
                Ok(Some(_)) => read += 1,
                Ok(None) => return (read, None),
                Err(error) => return (read, Some(error)),
            }
        }
    }

    #[tokio::test]
    async fn a_client_takes_an_answer_for_whole_only_after_its_status() {
        let (pages, end) = read(http::Response::new(body([message(), message(), trailers(STATUS)], true))).await;
        assert_eq!((pages, end.is_none()), (2, true));

        for cut in [vec![message(), message()], vec![message(), message(), trailers("x-other")]] {
            for said in [false, true] {
                let (pages, end) = read(http::Response::new(body(cut.iter().map(|part| match part {
                    Ok(frame) if frame.is_trailers() => trailers("x-other"),
                    _ => message(),
                }), said))).await;
                let end = end.expect("a cut answer is refused");
                assert_eq!((pages, end.code()), (2, Code::Unavailable));
                assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&end).unwrap().kind, Kind::Unavailable(UnavailableKind::PeerIo));
            }
        }
    }

    #[tokio::test]
    async fn an_answer_that_is_its_status_alone_ends_with_its_head() {
        let mut head = http::Response::new(tonic::body::Body::empty());
        head.headers_mut().insert(STATUS, http::HeaderValue::from_static("0"));
        assert!(whole_answer(head).into_body().is_end_stream());

        let bare = whole_answer(http::Response::new(tonic::body::Body::empty())).into_body();
        assert!(!bare.is_end_stream(), "a head without a status may not end the stream");
        let mut bare = Box::pin(bare);
        assert!(poll_fn(|cx| bare.as_mut().poll_frame(cx)).await.unwrap().is_err());
        assert!(poll_fn(|cx| bare.as_mut().poll_frame(cx)).await.is_none());
    }

    async fn received(request: tonic::body::Body) -> (usize, Option<Status>) {
        let request = whole_request(http::Request::new(request)).into_body();
        let decoder = ProstCodec::<data::ReadRequest, data::ReadRequest>::default().decoder();
        let mut messages = Streaming::new_request(decoder, request, None, None);
        let mut read = 0;
        loop {
            match messages.message().await {
                Ok(Some(_)) => read += 1,
                Ok(None) => return (read, None),
                Err(error) => return (read, Some(error)),
            }
        }
    }

    #[tokio::test]
    async fn a_service_takes_a_request_for_whole_only_where_its_client_ended_it() {
        let (messages, end) = received(body([message(), message()], true)).await;
        assert_eq!((messages, end.is_none()), (2, true));

        let cancelled = || Err(Status::cancelled("reset by the client"));
        for cut in [body([message(), message()], false), body([message(), message(), cancelled()], false)] {
            let (messages, end) = received(cut).await;
            let end = end.expect("a cut request is refused");
            assert_eq!((messages, end.code()), (2, Code::Unavailable));
            assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&end).unwrap().kind, Kind::Unavailable(UnavailableKind::PeerIo));
        }
    }
}
