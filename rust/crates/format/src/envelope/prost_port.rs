use super::{ReplicaBody, Result, SourceBody};

type ReplicaFields = (Option<i64>, Option<i64>, Option<ReplicaBody>);

#[cfg(not(verus_keep_ghost))]
pub(super) trait ProstPort {
    fn decode_source(&self, bytes: &[u8]) -> Result<Option<SourceBody>>;
    fn decode_replica(&self, bytes: &[u8]) -> Result<ReplicaFields>;
    fn encode_source(&self, prefix: &[u8], body: &SourceBody) -> Vec<u8>;
    fn encode_replica(
        &self,
        prefix: &[u8],
        term: i64,
        sequence: Option<i64>,
        body: &ReplicaBody,
    ) -> Vec<u8>;
}

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) uninterp spec fn source_from_bytes(bytes: Seq<u8>) -> Option<Option<SourceBody>>;
    pub(super) uninterp spec fn replica_from_bytes(bytes: Seq<u8>) -> Option<ReplicaFields>;
    pub(super) uninterp spec fn source_bytes(body: SourceBody) -> Seq<u8>;
    pub(super) uninterp spec fn replica_bytes(term: i64, sequence: Option<i64>, body: ReplicaBody) -> Seq<u8>;

    pub(super) trait ProstPort {
        fn decode_source(&self, bytes: &[u8]) -> (out: Result<Option<SourceBody>>)
            ensures match out {
                Ok(body) => source_from_bytes(bytes@) == Some(body),
                Err(_) => source_from_bytes(bytes@).is_none(),
            };

        fn decode_replica(&self, bytes: &[u8]) -> (out: Result<ReplicaFields>)
            ensures match out {
                Ok(fields) => replica_from_bytes(bytes@) == Some(fields),
                Err(_) => replica_from_bytes(bytes@).is_none(),
            };

        fn encode_source(&self, prefix: &[u8], body: &SourceBody) -> (out: Vec<u8>)
            ensures out@ == prefix@ + source_bytes(*body);

        fn encode_replica(&self, prefix: &[u8], term: i64, sequence: Option<i64>, body: &ReplicaBody) -> (out: Vec<u8>)
            ensures out@ == prefix@ + replica_bytes(term, sequence, *body);
    }
}

#[cfg(not(verus_keep_ghost))]
mod native {
    use super::{ProstPort, ReplicaBody, ReplicaFields, Result, SourceBody};
    use crate::envelope::invalid;
    use crate::log::proto::{ReplicaLogMessage, SourceLogMessage};
    use prost::{Message, bytes::Buf};

    pub(in super::super) struct GeneratedProst;

    pub(in super::super) fn decode_source_buf(bytes: impl Buf) -> Result<Option<SourceBody>> {
        let message =
            SourceLogMessage::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        Ok(message.message)
    }

    pub(in super::super) fn decode_replica_buf(bytes: impl Buf + Clone) -> Result<ReplicaFields> {
        use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};

        let mut fields = bytes.clone();
        let context = DecodeContext::default();
        while fields.has_remaining() {
            let (field, kind) = decode_key(&mut fields).map_err(|error| invalid(error.to_string()))?;
            if field == 1002 {
                return Err(invalid("Replica message carries the retired owned table retirement"));
            }
            if field == 1 && kind == WireType::LengthDelimited {
                let length = decode_varint(&mut fields).map_err(|error| invalid(error.to_string()))?;
                let length = usize::try_from(length).ok().filter(|length| *length <= fields.remaining())
                    .ok_or_else(|| invalid("Resolved transaction extends past its replica frame"))?;
                let mut resolved = (&mut fields).take(length);
                while resolved.has_remaining() {
                    let (field, kind) = decode_key(&mut resolved).map_err(|error| invalid(error.to_string()))?;
                    if field == 1002 {
                        return Err(invalid("Resolved transaction carries the retired search delta"));
                    }
                    skip_field(kind, field, &mut resolved, context.clone()).map_err(|error| invalid(error.to_string()))?;
                }
            } else {
                skip_field(kind, field, &mut fields, context.clone()).map_err(|error| invalid(error.to_string()))?;
            }
        }
        let message =
            ReplicaLogMessage::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        Ok((message.term_id, message.term_seq, message.message))
    }

    impl ProstPort for GeneratedProst {
        fn decode_source(&self, bytes: &[u8]) -> Result<Option<SourceBody>> {
            decode_source_buf(bytes)
        }

        fn decode_replica(&self, bytes: &[u8]) -> Result<ReplicaFields> {
            decode_replica_buf(bytes)
        }

        fn encode_source(&self, prefix: &[u8], body: &SourceBody) -> Vec<u8> {
            encode_prefixed(
                prefix,
                &SourceLogMessage {
                    message: Some(body.clone()),
                },
            )
        }

        fn encode_replica(
            &self,
            prefix: &[u8],
            term: i64,
            sequence: Option<i64>,
            body: &ReplicaBody,
        ) -> Vec<u8> {
            let wire = ReplicaLogMessage {
                message: Some(body.clone()),
                term_id: Some(term),
                term_seq: sequence,
            };
            encode_prefixed(prefix, &wire)
        }
    }

    fn encode_prefixed(prefix: &[u8], wire: &impl Message) -> Vec<u8> {
        let mut encoded = Vec::with_capacity(prefix.len() + wire.encoded_len());
        encoded.extend_from_slice(prefix);
        wire.encode(&mut encoded)
            .expect("a Vec can hold the advertised encoded protobuf length");
        encoded
    }
}

#[cfg(not(verus_keep_ghost))]
pub(super) use native::{GeneratedProst, decode_replica_buf, decode_source_buf};

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::log::proto::{FlushBlock, NoOp};
    use bytes::Bytes;

    #[test]
    fn prost_port_preserves_prefix_and_whole_buffer_fields() {
        let prefix = [4, 0];
        let source = SourceBody::FlushBlock(FlushBlock {
            expected_block_idx: Some(3),
            ..Default::default()
        });
        let bytes = GeneratedProst.encode_source(&prefix, &source);
        assert_eq!(&bytes[..prefix.len()], &prefix);
        assert_eq!(
            GeneratedProst
                .decode_source(&bytes[prefix.len()..])
                .unwrap(),
            Some(source.clone())
        );
        assert_eq!(
            decode_source_buf(Bytes::from(bytes).slice(prefix.len()..)).unwrap(),
            Some(source)
        );

        let replica = ReplicaBody::NoOp(NoOp {
            src_msg_id: Some(8),
            ..Default::default()
        });
        let bytes = GeneratedProst.encode_replica(&prefix, 7, None, &replica);
        assert_eq!(&bytes[..prefix.len()], &prefix);
        assert_eq!(
            GeneratedProst
                .decode_replica(&bytes[prefix.len()..])
                .unwrap(),
            (Some(7), None, Some(replica.clone()))
        );
        assert_eq!(
            decode_replica_buf(Bytes::from(bytes).slice(prefix.len()..)).unwrap(),
            (Some(7), None, Some(replica))
        );

        assert!(GeneratedProst.decode_source(&[0]).is_err());
        assert!(GeneratedProst.decode_replica(&[0]).is_err());
    }
}
