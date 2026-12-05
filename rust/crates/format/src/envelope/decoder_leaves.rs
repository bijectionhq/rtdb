pub(super) use super::framing_bytes::{join_bytes, split_header, strip_prefix};
use super::prost_port::{GeneratedProst, ProstPort};
use super::{PlacedAttempt, ReplicaBody, ReplicaEnvelope, SourceBody, invalid};
pub(super) use rtdb_value::error::Result;

pub(super) fn unknown_header(header: u8, kind: &str) -> rtdb_value::error::Anomaly {
    invalid(format!("Unknown {kind} message header: {header}"))
}

pub(super) fn decode_source(bytes: &[u8]) -> Result<Option<SourceBody>> {
    GeneratedProst.decode_source(bytes)
}

pub(super) fn encode_source(message: &SourceBody) -> Vec<u8> {
    GeneratedProst.encode_source(&[crate::PROTOBUF_LOG_HEADER], message)
}

pub(super) fn decode_replica(
    bytes: &[u8],
) -> Result<(Option<i64>, Option<i64>, Option<ReplicaBody>)> {
    GeneratedProst.decode_replica(bytes)
}

pub(super) fn encode_replica(term: i64, sequence: Option<i64>, message: &ReplicaBody) -> Vec<u8> {
    GeneratedProst.encode_replica(ReplicaEnvelope::prefix(message), term, sequence, message)
}

pub(super) fn check_stage(message: &Option<ReplicaBody>) -> Result<()> {
    if let Some(ReplicaBody::ResolvedTx(tx)) = message {
        tx.checked_acceptance_stage()?;
    }
    Ok(())
}

pub(super) fn decode_attempt(bytes: &[u8]) -> Result<PlacedAttempt> {
    PlacedAttempt::decode(bytes)
}

pub(super) fn encode_attempt(attempt: PlacedAttempt) -> [u8; 96] {
    attempt.encode()
}
