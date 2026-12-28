//! A peer connection carries one fixed-size delivery prefix before each checked Changes reply.
//! The zero tag cannot start a protobuf message. Public connections carry only the protobuf.
use bytes::{Buf, BufMut};
use prost::Message;
use rtdb_adapter_api::evidence::retired_wire::{CheckedReply, CheckedReplyCodec};
use rtdb_adapter_server::codec::{RequestCodec, RequestDecoder};
use rtdb_grpc::request_body::DecodeMemory;
use rtdb_wire::whole_stream::WholeAnswers;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic_prost::ProstEncoder;

use super::{MAX_MESSAGE_BYTES, RelayWitness, Request, Response, Status, Stream, Streaming, checked_codec, rtdb_paths, relay_read_deadline};
use rtdb_adapter_api::v1::{ChangesRequest, ChangesFrame};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_codec_w45_step;
use feed_codec_w45_step::{PREFIX, holds_prefix, opens_delivery, prefix_bytes};

#[derive(Debug)]
pub(crate) struct Delivery {
    pub(super) reply: ChangesFrame,
    pub(super) witness: Option<RelayWitness>,
}

impl Delivery {
    pub(super) fn changes(reply: ChangesFrame, witness: Option<RelayWitness>) -> Self {
        Self { reply, witness }
    }

    pub(crate) fn public(self) -> Result<ChangesFrame, Status> {
        if self.witness.is_some() { return Err(relay_read_deadline()); }
        Ok(self.reply)
    }

    pub(super) fn encoded_len(&self) -> usize {
        self.reply.encoded_len() + prefix_bytes(self.witness.is_some())
    }
}

fn write_prefix(out: &mut impl BufMut, witness: RelayWitness) {
    out.put_u32(PREFIX);
    out.put_i64(witness.floor_us);
    out.put_i64(witness.ceiling_us);
    out.put_i64(witness.deadline_us);
}

fn read_prefix(input: &mut impl Buf) -> Result<RelayWitness, Status> {
    if !holds_prefix(input.remaining()) || !opens_delivery(input.get_u32()) { return Err(relay_read_deadline()); }
    Ok(RelayWitness { floor_us: input.get_i64(), ceiling_us: input.get_i64(), deadline_us: input.get_i64() })
}

pub(super) struct Server(RequestCodec<ChangesFrame, ChangesRequest>);

impl Server {
    pub(super) fn new() -> Self { Self(checked_codec()) }
    pub(super) fn charging(self, memory: DecodeMemory) -> Self { Self(self.0.charging(memory)) }
}

impl Codec for Server {
    type Encode = Delivery;
    type Decode = ChangesRequest;
    type Encoder = SendFrame;
    type Decoder = RequestDecoder<ChangesRequest>;

    fn encoder(&mut self) -> SendFrame { SendFrame(self.0.encoder()) }
    fn decoder(&mut self) -> Self::Decoder { self.0.decoder() }
}

pub(super) struct SendFrame(ProstEncoder<ChangesFrame>);

impl Encoder for SendFrame {
    type Item = Delivery;
    type Error = Status;

    fn encode(&mut self, frame: Delivery, out: &mut EncodeBuf<'_>) -> Result<(), Status> {
        if let Some(witness) = frame.witness { write_prefix(out, witness); }
        self.0.encode(frame.reply, out)
    }
}

struct Peer(CheckedReplyCodec<ChangesRequest, ChangesFrame>);

impl Codec for Peer {
    type Encode = ChangesRequest;
    type Decode = Delivery;
    type Encoder = ProstEncoder<ChangesRequest>;
    type Decoder = ReceiveFrame;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }
    fn decoder(&mut self) -> ReceiveFrame { ReceiveFrame(self.0.decoder()) }
}

struct ReceiveFrame(CheckedReply<ChangesFrame>);

impl Decoder for ReceiveFrame {
    type Item = Delivery;
    type Error = Status;

    fn decode(&mut self, input: &mut DecodeBuf<'_>) -> Result<Option<Delivery>, Status> {
        let witness = read_prefix(input)?;
        let reply = self.0.decode(input)?.ok_or_else(relay_read_deadline)?;
        Ok(Some(Delivery { reply, witness: Some(witness) }))
    }
}

pub(crate) async fn peer_changes(
    channel: tonic::transport::Channel, request: Request<impl Stream<Item = ChangesRequest> + Send + 'static>,
) -> Result<Response<Streaming<Delivery>>, Status> {
    let mut client = tonic::client::Grpc::new(WholeAnswers::of(channel))
        .max_decoding_message_size(MAX_MESSAGE_BYTES).max_encoding_message_size(MAX_MESSAGE_BYTES);
    client.ready().await.map_err(|_| relay_read_deadline())?;
    client.streaming(request, http::uri::PathAndQuery::from_static(rtdb_paths::CHANGES), Peer(CheckedReplyCodec::new())).await
}

#[cfg(test)]
mod tests {
    use super::{*, feed_codec_w45_step::PREFIX_BYTES};

    #[test]
    fn only_a_peer_frame_has_a_complete_delivery_prefix() {
        let witness = RelayWitness { floor_us: -1, ceiling_us: 2, deadline_us: i64::MAX };
        let mut frame = Vec::new();
        write_prefix(&mut frame, witness);
        for size in 0..PREFIX_BYTES {
            assert!(read_prefix(&mut &frame[..size]).is_err());
        }
        let reply = ChangesFrame {
            database_id: Default::default(),
            outcome: Some(rtdb_adapter_api::v1::changes_frame::Outcome::Trailer(Default::default())),
        };
        reply.encode(&mut frame).unwrap();
        let mut bytes = frame.as_slice();
        assert_eq!(read_prefix(&mut bytes).unwrap(), witness);
        assert_eq!(bytes, reply.encode_to_vec());
        assert_eq!(Delivery { reply: reply.clone(), witness: Some(witness) }.encoded_len(), frame.len());
        assert_eq!(Delivery { reply: reply.clone(), witness: None }.encoded_len(), frame.len() - PREFIX_BYTES);
        assert!(read_prefix(&mut bytes).is_err());
        assert!(Delivery { reply, witness: Some(witness) }.public().is_err());
    }
}
