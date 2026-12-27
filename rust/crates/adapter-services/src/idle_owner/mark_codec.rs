//! The codec of `Mark`, for both of its ends. A message with a field that this build does not have is refused, and never
//! taken without it.

#[path = "mark_codec_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mark_codec_step;

use std::marker::PhantomData;

use bytes::Buf as _;
use rtdb_grpc::request_body::DecodeMemory;
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder, prost::{Message, Name}};

pub(crate) struct MarkCodec<W, R>(PhantomData<(W, R)>, DecodeMemory);

impl<W, R> MarkCodec<W, R> {
    pub(super) fn new(memory: DecodeMemory) -> Self { Self(PhantomData, memory) }
}

impl<W: Message + Send + 'static, R: Name + Default + Send + 'static> Codec for MarkCodec<W, R> {
    type Encode = W;
    type Decode = R;
    type Encoder = ProstEncoder<W>;
    type Decoder = MarkDecoder<R>;

    fn encoder(&mut self) -> Self::Encoder { ProstCodec::<W, R>::default().encoder() }

    fn decoder(&mut self) -> Self::Decoder { MarkDecoder(PhantomData, self.1.clone()) }
}

pub(crate) struct MarkDecoder<R>(PhantomData<R>, DecodeMemory);

impl<R: Name + Default> Decoder for MarkDecoder<R> {
    type Item = R;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<R>, Status> {
        let _frame = self.1.charge(frame.remaining()).map_err(rtdb_wire::grpc::anomaly)?;
        let bytes = match mark_codec_step::copy_length(frame.remaining()) {
            Some(length) => frame.copy_to_bytes(length),
            None => bytes::Bytes::new(),
        };
        let checked = rtdb_wire::fields::checked_memory::<R>(&bytes);
        if let Ok(memory) = &checked {
            self.1.charge(*memory).map_err(rtdb_wire::grpc::anomaly)?;
        }
        let bytes = mark_codec_step::checked_frame(bytes, checked.map(drop))
            .map_err(|fault| Status::invalid_argument(fault.to_string()))?;
        mark_codec_step::finish(R::decode(bytes)).map_err(|error| Status::invalid_argument(error.to_string()))
    }
}

#[cfg(test)]
#[test]
fn a_complete_mark_frame_delivers_one_message_or_its_error() {
    use mark_codec_step::{checked_frame, copy_length, finish};

    assert_eq!(copy_length(0), None);
    assert_eq!(copy_length(1), Some(1));
    assert_eq!(checked_frame((), Err(7)), Err(7));
    assert_eq!(checked_frame(5, Ok::<(), u8>(())), Ok(5));
    assert_eq!(finish::<u8, u8>(Ok(0)), Ok(Some(0)));
    assert_eq!(finish::<u8, u8>(Err(9)), Err(9));
}
