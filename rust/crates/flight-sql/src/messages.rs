//! Charges a Flight request while its caller logs in.
//!
//! Flight SQL reads the credentials after the message has arrived and is decoded, so whoever can connect can make this process
//! hold and decode a message. The generated server decodes it without a charge. A path of a descriptor takes two bytes on the
//! wire when it is empty and a whole string in memory, so 64 MiB of them would take more than a GiB.

use std::{convert::Infallible, future::Future, marker::PhantomData, sync::Arc, task::{Context, Poll}};

use arrow_flight::{self as flight, flight_service_server::{FlightService as _, FlightServiceServer}};
use bytes::Buf;
use futures::future::BoxFuture;
use prost::{Message, encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field}};
use rtdb_grpc::request_body::{DecodeMemory, RequestMemory};
use tonic::{
    Request, Response, Status, body::Body,
    codec::{Codec, DecodeBuf, Decoder},
    codegen::Service as Serve,
    server::{Grpc, NamedService},
};
use tonic_prost::{ProstCodec, ProstEncoder};

use crate::service::Service;

#[path = "messages_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod messages_step;

use messages_step::StringHolder;

/// The generated Flight server, with a charge for each message that a call may send before its caller is known. The generated
/// server keeps the calls that read no message.
#[derive(Clone)]
pub(crate) struct ChargedFlight(Arc<FlightDispatch>);

struct FlightDispatch {
    service: Service,
    generated: FlightServiceServer<Service>,
    unadmitted: RequestMemory,
    largest: usize,
}

impl ChargedFlight {
    pub(crate) fn new(service: &Service, unadmitted: RequestMemory) -> Self {
        let largest = service.request_bytes();
        let generated = FlightServiceServer::new(service.clone()).max_decoding_message_size(largest).max_encoding_message_size(largest);
        Self(Arc::new(FlightDispatch { service: service.clone(), generated, unadmitted, largest }))
    }
}

impl NamedService for ChargedFlight {
    const NAME: &'static str = <FlightServiceServer<Service> as NamedService>::NAME;
}

/// Calls one method of the service through a codec that charges the request.
macro_rules! charged {
    ($routes:ident, $request:ident, $shape:ident, $method:ident, $charging:ident) => {{
        let routes = Arc::clone($routes);
        let mut request = $request;
        Box::pin(async move {
            // The call gives the charge back once it knows its caller, whose own memory then pays for the message.
            let memory = routes.unadmitted.$charging();
            request.extensions_mut().insert(memory.clone());
            let service = &routes.service;
            let handler = Handler(move |message| service.$method(message));
            let mut grpc = Grpc::new(ChargedCodec::new(memory))
                .max_decoding_message_size(routes.largest).max_encoding_message_size(routes.largest);
            Ok(grpc.$shape(handler, request).await)
        })
    }};
}

/// Decode the unary request as tonic does for server streams, with the same charged decoder and message limit.
/// DoGet supplies its own response body because tonic requires a contiguous buffer for every encoded message.
async fn ticket_request(
    mut request: http::Request<Body>, memory: DecodeMemory, largest: usize,
) -> Result<Request<flight::Ticket>, Status> {
    let encoding = request.headers().get("grpc-encoding").map(http::HeaderValue::as_bytes);
    if let Some(raw) = messages_step::unsupported_encoding(encoding, b"identity") {
        let name = std::str::from_utf8(raw).map(std::borrow::Cow::Borrowed)
            .unwrap_or_else(|_| std::borrow::Cow::Owned(format!("{raw:?}")));
        let mut status = Status::unimplemented(format!("Content is compressed with `{name}` which isn't supported"));
        status.metadata_mut().insert("grpc-accept-encoding", tonic::metadata::MetadataValue::from_static("identity"));
        return Err(status);
    }
    request.extensions_mut().insert(memory.clone());
    let (mut parts, body) = request.into_parts();
    let decoder = ChargedDecoder::<flight::Ticket>(PhantomData, memory);
    let mut stream = tonic::Streaming::new_request(decoder, body, None, Some(largest));
    let ticket = stream.message().await?.ok_or_else(|| Status::internal("Missing request message."))?;
    if let Some(trailers) = stream.trailers().await? {
        parts.headers.extend(trailers.into_headers());
    }
    Ok(Request::from_http(http::Request::from_parts(parts, ticket)))
}

impl Serve<http::Request<Body>> for ChargedFlight {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> { Poll::Ready(Ok(())) }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        let routes = &self.0;
        let pending = match routes.service.0.limits.pending(request.headers(), routes.service.memory()) {
            Ok(pending) => pending,
            Err(status) => return Box::pin(async move { Ok(status.into_http()) }),
        };
        request.extensions_mut().insert(pending);
        match request.uri().path().rsplit_once('/').map(|(_, method)| method) {
            Some("GetFlightInfo") => charged!(routes, request, unary, get_flight_info, decoding),
            Some("PollFlightInfo") => charged!(routes, request, unary, poll_flight_info, decoding),
            Some("GetSchema") => charged!(routes, request, unary, get_schema, decoding),
            Some("ListFlights") => charged!(routes, request, server_streaming, list_flights, decoding),
            Some("DoAction") => charged!(routes, request, server_streaming, do_action, decoding),
            Some("ListActions") => charged!(routes, request, server_streaming, list_actions, decoding),
            Some("DoGet") => {
                let routes = Arc::clone(routes);
                Box::pin(async move {
                    let ticket = match ticket_request(request, routes.unadmitted.decoding(), routes.largest).await {
                        Ok(ticket) => ticket,
                        Err(status) => return Ok(status.into_http()),
                    };
                    Ok(match routes.service.do_get(ticket).await {
                        Ok(answer) => rtdb_grpc::flight::flight_response(answer, routes.largest),
                        Err(status) => status.into_http(),
                    })
                })
            }
            // The upload reads its messages after the login and charges what it keeps of each.
            Some("DoPut") => charged!(routes, request, streaming, do_put, streaming),
            // A handshake and an exchange end without reading a message.
            _ => Serve::call(&mut routes.generated.clone(), request),
        }
    }
}

struct Handler<F>(F);

impl<F, M, R, Fut> Serve<Request<M>> for Handler<F>
where
    F: Fn(Request<M>) -> Fut,
    Fut: Future<Output = Result<Response<R>, Status>>,
{
    type Response = Response<R>;
    type Error = Status;
    type Future = Fut;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Status>> { Poll::Ready(Ok(())) }

    fn call(&mut self, request: Request<M>) -> Fut { (self.0)(request) }
}

/// A Flight message that a client sends.
trait FlightMessage: Message + Default + Send + 'static {
    /// At least what Prost allocates to decode `frame`, beside the frame, whose bytes the message points into.
    fn allocated(_frame: &[u8]) -> usize { 0 }
}

impl FlightMessage for flight::Criteria {}
impl FlightMessage for flight::Ticket {}
impl FlightMessage for flight::Empty {}
impl FlightMessage for flight::Action {
    /// The name of the action is copied.
    fn allocated(frame: &[u8]) -> usize { strings(frame, messages_step::string_field(StringHolder::Action)) }
}
impl FlightMessage for flight::FlightDescriptor {
    fn allocated(frame: &[u8]) -> usize { strings(frame, messages_step::string_field(StringHolder::Descriptor)) }
}
impl FlightMessage for flight::FlightData {
    fn allocated(mut frame: &[u8]) -> usize {
        let mut bytes = 0_usize;
        while let Ok((tag, wire)) = decode_key(&mut frame) {
            let Some(more) = field_allocated(tag, wire, &mut frame) else { break };
            bytes = messages_step::with_bytes(bytes, more);
        }
        bytes
    }
}

/// Takes a field of a data message, whose key is read, off the frame, and gives what its descriptor allocates. None where the
/// field cannot be read.
fn field_allocated(tag: u32, wire: WireType, frame: &mut &[u8]) -> Option<usize> {
    if messages_step::is_descriptor(tag, wire == WireType::LengthDelimited) {
        return take_field(frame).map(flight::FlightDescriptor::allocated);
    }
    skip_field(wire, tag, frame, DecodeContext::default()).ok().map(|()| 0)
}

/// Takes the bytes of a length-delimited field, whose key is read, off the frame. None where the frame does not hold it whole.
fn take_field<'a>(frame: &mut &'a [u8]) -> Option<&'a [u8]> {
    let length = decode_varint(frame).ok()?;
    let held: &'a [u8] = *frame;
    let (field, rest) = held.split_at_checked(messages_step::whole_field(length, held.len())?)?;
    *frame = rest;
    Some(field)
}

/// What the strings with the number `field` take. A list grows by doubling and holds its former part while it moves, so it takes
/// at most four times its entries. Prost stops where this stops, at the first field that it cannot read.
fn strings(mut frame: &[u8], field: u32) -> usize {
    let each = messages_step::entry_charge(size_of::<String>());
    let mut bytes = 0_usize;
    while let Ok((tag, wire)) = decode_key(&mut frame) {
        let before = frame.len();
        if skip_field(wire, tag, &mut frame, DecodeContext::default()).is_err() { break; }
        bytes = messages_step::after_field(bytes, tag, field, each, messages_step::field_span(before, frame.len()));
    }
    bytes
}

struct ChargedCodec<Reply, Message>(ProstCodec<Reply, Message>, DecodeMemory);

impl<Reply, Message> ChargedCodec<Reply, Message> {
    fn new(memory: DecodeMemory) -> Self { Self(ProstCodec::new(), memory) }
}

impl<R: Message + Send + 'static, M: FlightMessage> Codec for ChargedCodec<R, M> {
    type Encode = R;
    type Decode = M;
    type Encoder = ProstEncoder<R>;
    type Decoder = ChargedDecoder<M>;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }

    fn decoder(&mut self) -> Self::Decoder { ChargedDecoder(PhantomData, self.1.clone()) }
}

struct ChargedDecoder<M>(PhantomData<M>, DecodeMemory);

impl<M: FlightMessage> Decoder for ChargedDecoder<M> {
    type Item = M;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<M>, Status> {
        let frame = frame.copy_to_bytes(frame.remaining());
        let bytes = messages_step::with_bytes(frame.len(), M::allocated(&frame));
        let _charged = self.1.charge(bytes).map_err(rtdb_wire::grpc::anomaly)?;
        M::decode(frame).map(Some).map_err(|error| Status::internal(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ticket_body() -> http::Request<Body> {
        http::Request::new(Body::new(String::from("\0\0\0\0\x05\x0a\x03abc")))
    }

    #[tokio::test]
    async fn concurrent_charged_calls_borrow_one_service_and_release_their_own_decoders() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Echo(AtomicUsize);
        impl Echo {
            async fn echo(&self, request: Request<flight::Ticket>) -> Result<Response<flight::Ticket>, Status> {
                assert_eq!(request.get_ref().ticket.as_ref(), b"abc");
                rtdb_effects::yield_now().await;
                request.extensions().get::<DecodeMemory>().unwrap().release();
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(Response::new(request.into_inner()))
            }
        }
        struct Routes {
            service: Echo,
            unadmitted: RequestMemory,
            largest: usize,
        }
        let memory = rtdb_budget::memory::MemoryBudget::new(10);
        let routes = &Arc::new(Routes {
            service: Echo(AtomicUsize::new(0)),
            unadmitted: RequestMemory::unadmitted(&memory, 5),
            largest: 5,
        });
        let call = || -> BoxFuture<'static, Result<http::Response<Body>, Infallible>> {
            let request = ticket_body();
            charged!(routes, request, unary, echo, decoding)
        };
        let (first, second) = (call(), call());
        assert_eq!(Arc::strong_count(routes), 3);
        let (first, second) = futures::future::join(first, second).await;
        assert!(first.unwrap().status().is_success());
        assert!(second.unwrap().status().is_success());
        assert_eq!(routes.service.0.load(Ordering::Relaxed), 2);
        assert_eq!(Arc::strong_count(routes), 1);
        assert_eq!(memory.peak_bytes(), 10);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn an_upload_decoder_releases_each_frame_before_waiting_for_more() {
        let node = rtdb_budget::memory::MemoryBudget::new(5);
        let memory = RequestMemory::unadmitted(&node, 5);
        let decoder = ChargedDecoder::<flight::FlightData>(PhantomData, memory.streaming());
        let body = Body::new(String::from("\0\0\0\0\x05\x12\x03abc\0\0\0\0\x05\x12\x03def"));
        let mut messages = tonic::Streaming::new_request(decoder, body, None, Some(5));
        for header in [b"abc", b"def"] {
            let frame = messages.message().await.unwrap().unwrap();
            assert_eq!(frame.data_header.as_ref(), header);
            assert_eq!(node.used_bytes(), 0);
        }
        assert_eq!(node.peak_bytes(), 5);
    }

    #[tokio::test]
    async fn a_ticket_keeps_the_request_metadata_and_charge_through_admission() {
        let memory = rtdb_budget::memory::MemoryBudget::new(5);
        let mut request = ticket_body();
        request.headers_mut().insert("grpc-encoding", http::HeaderValue::from_static("identity"));
        request.headers_mut().insert("authorization", http::HeaderValue::from_static("Bearer caller"));
        request.extensions_mut().insert(31u32);
        let ticket = ticket_request(request, DecodeMemory::new(&memory), 5).await.unwrap();
        assert_eq!(ticket.get_ref().ticket.as_ref(), b"abc");
        assert_eq!(ticket.metadata().get("authorization").unwrap(), "Bearer caller");
        assert_eq!(ticket.extensions().get::<u32>(), Some(&31));
        assert_eq!(memory.used_bytes(), 5);
        ticket.extensions().get::<DecodeMemory>().unwrap().release();
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn a_ticket_requires_one_complete_uncompressed_message_within_both_limits() {
        let error = ticket_request(ticket_body(), DecodeMemory::alone(), 4).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::OutOfRange);
        let small = rtdb_budget::memory::MemoryBudget::new(4);
        assert!(ticket_request(ticket_body(), DecodeMemory::new(&small), 5).await.is_err());
        assert_eq!(small.used_bytes(), 0);
        for body in [Body::empty(), Body::new(String::from("\0\0\0\0\x05\x0a\x03ab"))] {
            let error = ticket_request(http::Request::new(body), DecodeMemory::alone(), 5).await.unwrap_err();
            assert_eq!(error.code(), tonic::Code::Internal);
        }
        let mut compressed = ticket_body();
        compressed.headers_mut().insert("grpc-encoding", http::HeaderValue::from_static("gzip"));
        let error = ticket_request(compressed, DecodeMemory::alone(), 5).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert_eq!(error.metadata().get("grpc-accept-encoding").unwrap(), "identity");
    }

    #[test]
    fn each_path_of_a_descriptor_is_counted_however_short() {
        let paths = |count: usize| flight::FlightDescriptor { cmd: vec![1; 1000].into(), path: vec![String::new(); count], ..Default::default() };
        for count in [0, 1, 1000] {
            let frame = paths(count).encode_to_vec();
            let bytes = flight::FlightDescriptor::allocated(&frame);
            assert!(bytes >= count * 4 * size_of::<String>(), "{count}: {bytes}");
            assert_eq!(bytes == 0, count == 0);
            let data = flight::FlightData { flight_descriptor: Some(paths(count)), data_body: vec![1; 1000].into(), ..Default::default() };
            assert_eq!(flight::FlightData::allocated(&data.encode_to_vec()), bytes);
        }
        assert_eq!(flight::FlightDescriptor::allocated(&[0x1a, 5, b'a']), 0, "a field that is cut off is not decoded");
    }
}
