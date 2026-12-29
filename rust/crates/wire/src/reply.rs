//! The gRPC codec of a client, which admits the fields of an answer before Prost drops any.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

use step::{Admission, FieldRefusal};
use std::marker::PhantomData;

use bytes::Buf;
use prost::{Message, Name};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use crate::fields::{self, Fault, MessageSchema, Walked};

/// A protocol resolves a schema once per stream, then admits every frame before decoding.
pub trait ReplyFields: 'static {
    type Schema: Sync + 'static;
    fn schema<R: Name>() -> Result<&'static Self::Schema, Status>;
    fn check(bytes: &[u8], schema: &'static Self::Schema) -> Result<Walked, Status>;
}

#[derive(Clone)]
pub struct WireFields;

impl ReplyFields for WireFields {
    type Schema = MessageSchema<std::convert::Infallible>;

    fn schema<R: Name>() -> Result<&'static Self::Schema, Status> {
        fields::OWN.schema::<R>().ok_or_else(|| Status::internal(format!("The wire descriptor has no message {}", R::full_name())))
    }

    fn check(bytes: &[u8], schema: &'static Self::Schema) -> Result<Walked, Status> {
        fields::OWN.walk(schema, bytes, false).map_err(|fault| {
            match step::field_refusal(matches!(fault, Fault::NoField { .. }), fault.to_string()) {
                FieldRefusal::UnreadAnswer(detail) => crate::grpc::anomaly(
                    rtdb_value::error::Anomaly::from_code(fields::UNREAD_ANSWER, detail).with_prior_use_unknown(),
                ),
                FieldRefusal::InvalidArgument(detail) => Status::invalid_argument(detail),
            }
        })
    }
}

/// Whether a reader takes an answer of this many bytes, given what the walk of its fields says that decoding it allocates.
pub type Affordable = fn(usize, &Walked) -> bool;

/// The codec of a client. An answer with a field that this build does not have is refused, and never taken without it.
pub struct CheckedReplyCodec<W, R, F> {
    prost: ProstCodec<W, R>,
    fields: PhantomData<fn() -> F>,
    affordable: Affordable,
}

impl<W, R, F> Default for CheckedReplyCodec<W, R, F> {
    fn default() -> Self { Self::new() }
}

impl<W, R, F> CheckedReplyCodec<W, R, F> {
    pub fn new() -> Self {
        Self::within(|_, _| true)
    }

    /// Refuses an answer that its reader cannot afford, before it is decoded.
    pub fn within(affordable: Affordable) -> Self {
        Self { prost: ProstCodec::new(), fields: PhantomData, affordable }
    }
}

impl<W: Message + Send + 'static, R: Name + Default + Send + 'static, F: ReplyFields> Codec for CheckedReplyCodec<W, R, F> {
    type Encode = W;
    type Decode = R;
    type Encoder = ProstEncoder<W>;
    type Decoder = CheckedReply<R, F>;

    fn encoder(&mut self) -> Self::Encoder { self.prost.encoder() }

    fn decoder(&mut self) -> Self::Decoder {
        CheckedReply {
            schema: F::schema::<R>(),
            affordable: self.affordable,
            message: PhantomData,
        }
    }
}

pub struct CheckedReply<R, F: ReplyFields> {
    schema: Result<&'static F::Schema, Status>,
    affordable: Affordable,
    message: PhantomData<R>,
}

impl<R: Name + Default, F: ReplyFields> Decoder for CheckedReply<R, F> {
    type Item = R;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<R>, Status> {
        let bytes = frame.copy_to_bytes(frame.remaining());
        let schema = self.schema.as_ref().map_err(Clone::clone)?;
        let checked = F::check(&bytes, schema).map(|walked| (self.affordable)(bytes.len(), &walked));
        match step::admit_frame(bytes, checked) {
            Admission::Refused(status) => Err(status),
            Admission::OverBudget => Err(Status::out_of_range("The answer takes more memory than its reader has for one")),
            Admission::Decode(frame) => R::decode(frame).map(Some).map_err(|error| Status::invalid_argument(error.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{admin::v1::FailoverRegionReply, operator::v1::RouteResult};

    #[test]
    fn operator_replies_reject_unread_nested_fields_before_decode() {
        let route = WireFields::schema::<RouteResult>().unwrap();
        let region = WireFields::schema::<FailoverRegionReply>().unwrap();
        WireFields::check(&[], region).unwrap();
        WireFields::check(&[], route).unwrap();
        let mut nested = Vec::new();
        prost::encoding::bytes::encode(4000, &Vec::new(), &mut nested);
        let mut bytes = Vec::new();
        prost::encoding::bytes::encode(1, &nested, &mut bytes);
        let status = WireFields::check(&bytes, route).unwrap_err();
        assert!(status.message().contains("rtdb.operator.v1.Routed"));
        assert!(crate::grpc::decode_status_anomaly(&status).unwrap().prior_use_unknown());
    }
}
