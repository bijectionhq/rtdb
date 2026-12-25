//! The codec of `Mark`, for both of its ends. A message with a field that this build does not have is refused, and never
//! taken without it.

use std::marker::PhantomData;

use bytes::Buf as _;
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder, prost::{Message, Name}};

pub(crate) struct MarkCodec<W, R>(PhantomData<(W, R)>);

impl<W, R> Default for MarkCodec<W, R> {
    fn default() -> Self { Self(PhantomData) }
}

impl<W: Message + Send + 'static, R: Name + Default + Send + 'static> Codec for MarkCodec<W, R> {
    type Encode = W;
    type Decode = R;
    type Encoder = ProstEncoder<W>;
    type Decoder = MarkDecoder<R>;

    fn encoder(&mut self) -> Self::Encoder { ProstCodec::<W, R>::default().encoder() }

    fn decoder(&mut self) -> Self::Decoder { MarkDecoder(PhantomData) }
}

pub(crate) struct MarkDecoder<R>(PhantomData<R>);

impl<R: Name + Default> Decoder for MarkDecoder<R> {
    type Item = R;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<R>, Status> {
        let bytes = frame.copy_to_bytes(frame.remaining());
        rtdb_wire::fields::check::<R>(&bytes).map_err(|fault| Status::invalid_argument(fault.to_string()))?;
        R::decode(bytes).map(Some).map_err(|error| Status::invalid_argument(error.to_string()))
    }
}
