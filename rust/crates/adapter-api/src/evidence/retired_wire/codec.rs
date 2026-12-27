//! The gRPC codec of a client, which admits the fields of an answer before Prost drops any.

use std::marker::PhantomData;

use bytes::Buf;
use prost::{Message, Name};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use super::{Check, MessageSchema, check, malformed_reply, schema};

/// The codec of a client. An answer with a field that this build does not have is refused, and never taken without it.
pub struct CheckedReplyCodec<W, R> {
    prost: ProstCodec<W, R>,
}

impl<W, R> Default for CheckedReplyCodec<W, R> {
    fn default() -> Self { Self::new() }
}

impl<W, R> CheckedReplyCodec<W, R> {
    pub fn new() -> Self {
        Self { prost: ProstCodec::new() }
    }
}

impl<W: Message + Send + 'static, R: Name + Default + Send + 'static> Codec for CheckedReplyCodec<W, R> {
    type Encode = W;
    type Decode = R;
    type Encoder = ProstEncoder<W>;
    type Decoder = CheckedReply<R>;

    fn encoder(&mut self) -> Self::Encoder { self.prost.encoder() }

    fn decoder(&mut self) -> Self::Decoder {
        CheckedReply {
            schema: schema::<R>(),
            message: PhantomData,
        }
    }
}

pub struct CheckedReply<R> {
    schema: Result<&'static MessageSchema, Status>,
    message: PhantomData<R>,
}

impl<R: Message + Default> Decoder for CheckedReply<R> {
    type Item = R;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<R>, Status> {
        let bytes = frame.copy_to_bytes(frame.remaining());
        let schema = self.schema.as_ref().map_err(Clone::clone)?;
        check(&bytes, schema, Check::Reply)?;
        R::decode(bytes).map(Some).map_err(malformed_reply)
    }
}
