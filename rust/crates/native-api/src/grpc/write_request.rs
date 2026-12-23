//! The codec of a native write, which checks its fields before Prost drops one.
//!
//! A write that names a retired condition or a branch would land without it, and one with options that this build does not know
//! would land with the defaults.

use bytes::{Buf, Bytes};
use prost::Message;
use rtdb_adapter_api::evidence::retired_wire::check_request_fields;
use rtdb_value::error::Anomaly;
use rtdb_wire::v1 as proto;
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

#[derive(Default)]
pub(super) struct WriteRequestCodec(ProstCodec<proto::Receipt, proto::TransactRequest>);

impl Codec for WriteRequestCodec {
    type Encode = proto::Receipt;
    type Decode = proto::TransactRequest;
    type Encoder = ProstEncoder<proto::Receipt>;
    type Decoder = WriteRequestDecoder;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }

    fn decoder(&mut self) -> Self::Decoder { WriteRequestDecoder }
}

pub(super) struct WriteRequestDecoder;

impl Decoder for WriteRequestDecoder {
    type Item = proto::TransactRequest;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<proto::TransactRequest>, Status> {
        checked_write(frame.copy_to_bytes(frame.remaining())).map(Some)
    }
}

fn checked_write(frame: Bytes) -> Result<proto::TransactRequest, Status> {
    check_request_fields::<proto::TransactRequest>(&frame).map_err(|status| refused(status.message()))?;
    proto::TransactRequest::decode(frame).map_err(|error| refused(&format!("Malformed request: {error}")))
}

/// Another build may have applied the same bytes under the same key, so the refusal leaves the key unsettled.
fn refused(message: &str) -> Status {
    rtdb_wire::grpc::anomaly(Anomaly::from_code(crate::errors::RTDB_INVALID_REQUEST, message).with_prior_use_unknown())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_with_a_retired_field_is_refused_and_leaves_its_key_unsettled() {
        let request = proto::TransactRequest { database: "orders".into(), ..Default::default() };
        assert_eq!(checked_write(request.encode_to_vec().into()).unwrap(), request);
        let mut retired = request.encode_to_vec();
        prost::encoding::sint64::encode(11, &7, &mut retired);
        for frame in [retired, vec![0xff]] {
            let status = checked_write(frame.into()).unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
            assert!(rtdb_wire::grpc::decode_status_anomaly(&status).unwrap().prior_use_unknown());
        }
    }
}
