//! Charges a Flight request while its caller logs in.
//!
//! Flight SQL reads the credentials after the message has arrived and is decoded, so whoever can connect can make this process
//! hold and decode a message. The generated server decodes it without a charge. A path of a descriptor takes two bytes on the
//! wire when it is empty and a whole string in memory, so 64 MiB of them would take more than a GiB.

use std::{convert::Infallible, future::Future, marker::PhantomData, task::{Context, Poll}};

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
pub(crate) struct ChargedFlight {
    service: Service,
    generated: FlightServiceServer<Service>,
    unadmitted: RequestMemory,
    largest: usize,
}

impl ChargedFlight {
    pub(crate) fn new(service: &Service, unadmitted: RequestMemory) -> Self {
        let largest = service.request_bytes();
        let generated = FlightServiceServer::new(service.clone()).max_decoding_message_size(largest).max_encoding_message_size(largest);
        Self { service: service.clone(), generated, unadmitted, largest }
    }
}

impl NamedService for ChargedFlight {
    const NAME: &'static str = <FlightServiceServer<Service> as NamedService>::NAME;
}

/// Calls one method of the service through a codec that charges the request.
macro_rules! charged {
    ($self:ident, $request:ident, $shape:ident, $method:ident, $memory:ident) => {{
        let (service, largest) = ($self.service.clone(), $self.largest);
        let mut request = $request;
        Box::pin(async move {
            // The call gives the charge back once it knows its caller, whose own memory then pays for the message.
            request.extensions_mut().insert($memory.clone());
            let handler = Handler(move |message| {
                let service = service.clone();
                async move { service.$method(message).await }
            });
            let mut grpc = Grpc::new(ChargedCodec::new($memory))
                .max_decoding_message_size(largest).max_encoding_message_size(largest);
            Ok(grpc.$shape(handler, request).await)
        })
    }};
}

impl ChargedFlight {
    fn call_unary(
        &mut self, method: Option<&str>, request: http::Request<Body>, memory: DecodeMemory,
    ) -> <Self as Serve<http::Request<Body>>>::Future {
        match method {
            Some("GetFlightInfo") => charged!(self, request, unary, get_flight_info, memory),
            Some("PollFlightInfo") => charged!(self, request, unary, poll_flight_info, memory),
            Some("GetSchema") => charged!(self, request, unary, get_schema, memory),
            method => self.call_answering(method, request, memory),
        }
    }

    /// The methods that answer one message with a stream.
    fn call_answering(
        &mut self, method: Option<&str>, request: http::Request<Body>, memory: DecodeMemory,
    ) -> <Self as Serve<http::Request<Body>>>::Future {
        match method {
            Some("ListFlights") => charged!(self, request, server_streaming, list_flights, memory),
            Some("DoGet") => charged!(self, request, server_streaming, do_get, memory),
            Some("DoAction") => charged!(self, request, server_streaming, do_action, memory),
            Some("ListActions") => charged!(self, request, server_streaming, list_actions, memory),
            method => self.call_uploading(method, request, memory),
        }
    }

    /// The methods that take a stream.
    fn call_uploading(
        &mut self, method: Option<&str>, request: http::Request<Body>, memory: DecodeMemory,
    ) -> <Self as Serve<http::Request<Body>>>::Future {
        match method {
            Some("DoPut") => {
                // The upload reads its messages after the login and charges what it keeps of each.
                let memory = memory.passing();
                charged!(self, request, streaming, do_put, memory)
            }
            // A handshake and an exchange end without reading a message.
            _ => Serve::call(&mut self.generated, request),
        }
    }
}

impl Serve<http::Request<Body>> for ChargedFlight {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> { Poll::Ready(Ok(())) }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        let pending = match self.service.0.limits.pending(request.headers(), self.service.memory()) {
            Ok(pending) => pending,
            Err(status) => return Box::pin(async move { Ok(status.into_http()) }),
        };
        request.extensions_mut().insert(pending);
        let memory = self.unadmitted.decoding();
        let method = request.uri().path().rsplit_once('/').map(|(_, method)| method.to_owned());
        self.call_unary(method.as_deref(), request, memory)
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
