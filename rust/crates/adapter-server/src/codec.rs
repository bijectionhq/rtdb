//! Charge validated requests to the call's decode budget before handing them to the service.

use prost::Message;
use rtdb_grpc_transport::request_body::DecodeMemory;
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

type Decode<Request> = fn(&mut DecodeBuf<'_>, &DecodeMemory) -> Result<Request, Status>;

pub struct RequestCodec<Reply, Request> {
    prost: ProstCodec<Reply, Request>,
    decoder: RequestDecoder<Request>,
}

impl<Reply, Request> RequestCodec<Reply, Request> {
    pub fn new(decode: Decode<Request>) -> Self {
        Self { prost: ProstCodec::new(), decoder: RequestDecoder { decode, memory: DecodeMemory::alone() } }
    }

    pub fn charging(mut self, memory: DecodeMemory) -> Self {
        self.decoder.memory = memory;
        self
    }
}

impl<Reply: Message + Send + 'static, Request: Message + Default + Send + 'static> Codec for RequestCodec<Reply, Request> {
    type Encode = Reply;
    type Decode = Request;
    type Encoder = ProstEncoder<Reply>;
    type Decoder = RequestDecoder<Request>;

    fn encoder(&mut self) -> Self::Encoder { self.prost.encoder() }

    fn decoder(&mut self) -> Self::Decoder {
        RequestDecoder { decode: self.decoder.decode, memory: self.decoder.memory.clone() }
    }
}

pub struct RequestDecoder<Request> {
    decode: Decode<Request>,
    memory: DecodeMemory,
}

impl<Request> Decoder for RequestDecoder<Request> {
    type Item = Request;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<Request>, Status> {
        (self.decode)(frame, &self.memory).map(Some)
    }
}
