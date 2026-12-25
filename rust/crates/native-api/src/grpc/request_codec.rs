//! The codec of a native request, which checks its fields before Prost drops one.
//!
//! A request that names a retired branch or condition would run without it: a write would land in the main table and a read
//! would answer from it. An option that this build does not know would stand for the default.

use std::marker::PhantomData;

use bytes::{Buf, Bytes};
use prost::{Message, Name};
use rtdb_adapter_api::evidence::retired_wire::check_request_fields;
use rtdb_grpc::request_body::DecodeMemory;
use rtdb_value::error::{Anomaly, Key, WriteEnd};
use rtdb_wire::v1 as proto;
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

/// A native request whose fields are checked, and what its refusal says of the retry key.
pub(super) trait CheckedRequest: Name + Default + Send + 'static {
    fn refusal(error: Anomaly) -> Anomaly { error }
}

impl CheckedRequest for proto::CapabilitiesRequest {}
impl CheckedRequest for proto::QueryRequest {}
impl CheckedRequest for proto::ChangesRequest {}
impl CheckedRequest for proto::TxStatusRequest {
    fn refusal(error: Anomaly) -> Anomaly { unasked(error) }
}
impl CheckedRequest for proto::TransactRequest {
    fn refusal(error: Anomaly) -> Anomaly { unasked(error) }
}

/// Another build may have applied the same bytes under the same key, so the refusal leaves the key unsettled.
fn unasked(error: Anomaly) -> Anomaly { WriteEnd::before(error, Key::Uncompared).into_anomaly() }

pub(super) struct RequestCodec<W, R>(ProstCodec<W, R>, DecodeMemory);

impl<W, R> RequestCodec<W, R> {
    /// The codec of the call that `request` opens, which charges the message to the memory of the call.
    pub(super) fn of<B>(request: &http::Request<B>) -> Self { Self(ProstCodec::new(), DecodeMemory::of(request.extensions())) }
}

impl<W: Message + Send + 'static, R: CheckedRequest> Codec for RequestCodec<W, R> {
    type Encode = W;
    type Decode = R;
    type Encoder = ProstEncoder<W>;
    type Decoder = RequestDecoder<R>;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }

    fn decoder(&mut self) -> Self::Decoder { RequestDecoder(PhantomData, self.1.clone()) }
}

pub(super) struct RequestDecoder<R>(PhantomData<R>, DecodeMemory);

impl<R: CheckedRequest> Decoder for RequestDecoder<R> {
    type Item = R;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<R>, Status> {
        checked(frame.copy_to_bytes(frame.remaining()), &self.1).map(Some)
    }
}

fn checked<R: CheckedRequest>(frame: Bytes, memory: &DecodeMemory) -> Result<R, Status> {
    let walked = check_request_fields::<R>(&frame).map_err(|status| refused::<R>(status.message()))?;
    let _charged = memory.charge(walked.memory).map_err(|error| rtdb_wire::grpc::anomaly(R::refusal(error)))?;
    R::decode(frame).map_err(|error| refused::<R>(&format!("Malformed request: {error}")))
}

fn refused<R: CheckedRequest>(message: &str) -> Status {
    rtdb_wire::grpc::anomaly(R::refusal(Anomaly::from_code(crate::errors::RTDB_INVALID_REQUEST, message)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::encoding::{self, bytes, sint64};

    fn with(request: &impl Message, field: impl FnOnce(&mut Vec<u8>)) -> Bytes {
        let mut frame = request.encode_to_vec();
        field(&mut frame);
        frame.into()
    }

    fn assert_refused<R: CheckedRequest + std::fmt::Debug>(frame: Bytes, prior_use_unknown: bool) {
        let status = checked::<R>(frame, &DecodeMemory::alone()).unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&status).unwrap().prior_use_unknown(), prior_use_unknown);
    }

    #[test]
    fn a_write_with_a_retired_field_is_refused_and_leaves_its_key_unsettled() {
        let request = proto::TransactRequest { database: "orders".into(), ..Default::default() };
        assert_eq!(checked::<proto::TransactRequest>(request.encode_to_vec().into(), &DecodeMemory::alone()).unwrap(), request);
        assert_refused::<proto::TransactRequest>(with(&request, |frame| sint64::encode(11, &7, frame)), true);
        assert_refused::<proto::TransactRequest>(vec![0xff].into(), true);
    }

    #[test]
    fn a_read_that_names_other_rows_by_a_retired_field_is_refused() {
        let query = proto::QueryRequest { database: "orders".into(), ..Default::default() };
        let mut source = Vec::new();
        bytes::encode(1, &b"side".to_vec(), &mut source);
        assert_refused::<proto::QueryRequest>(with(&query, |frame| bytes::encode(1, &source, frame)), false);
        for tag in [13, 16] {
            assert_refused::<proto::QueryRequest>(with(&query, |frame| bytes::encode(tag, &Vec::new(), frame)), false);
        }
        let changes = proto::ChangesRequest { database: "orders".into(), ..Default::default() };
        assert_refused::<proto::ChangesRequest>(with(&changes, |frame| bytes::encode(1, &b"side".to_vec(), frame)), false);
    }

    #[test]
    fn a_status_request_with_a_retired_key_is_refused_and_leaves_the_key_unsettled() {
        let status = proto::TxStatusRequest { database: "orders".into(), ..Default::default() };
        assert_eq!(checked::<proto::TxStatusRequest>(status.encode_to_vec().into(), &DecodeMemory::alone()).unwrap(), status);
        assert_refused::<proto::TxStatusRequest>(with(&status, |frame| bytes::encode(1, &b"key".to_vec(), frame)), true);
    }

    #[test]
    fn a_read_that_asks_for_retired_evidence_beside_its_rows_is_refused_too() {
        let query = proto::QueryRequest { database: "orders".into(), ..Default::default() };
        for tag in [6, 7] {
            assert_refused::<proto::QueryRequest>(with(&query, |frame| encoding::bool::encode(tag, &true, frame)), false);
        }
        let changes = proto::ChangesRequest { database: "orders".into(), ..Default::default() };
        assert_refused::<proto::ChangesRequest>(with(&changes, |frame| encoding::bool::encode(11, &true, frame)), false);
    }
}
