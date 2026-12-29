use std::{collections::VecDeque, convert::Infallible, future::poll_fn};

use tonic::{Code, Status, Streaming, codec::Codec};
use tonic_prost::ProstCodec;

use std::{pin::Pin, task::{Context, Poll}};
use http_body::{Body, Frame};
use tonic::codegen::{Bytes, http};
use rtdb_value::error::{Kind, UnavailableKind};
use rtdb_wire::whole_stream::{whole_answer, whole_request};
const STATUS: &str = "grpc-status";
use crate::{client::RtdbClient, v1::tables as data};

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
    Ok(Frame::data(Bytes::from_static(&[0, 0, 0, 0, 0])))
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
    let mut pages = RtdbClient::new(service).read(crate::v1::QueryRequest::default()).await.unwrap().into_inner();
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
            assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&end).unwrap().kind, Kind::Unavailable(UnavailableKind::Unavailable));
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
    let decoder = ProstCodec::<crate::v1::QueryRequest, crate::v1::QueryRequest>::default().decoder();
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
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&end).unwrap().kind, Kind::Unavailable(UnavailableKind::Unavailable));
    }
}
