use vstd::prelude::*;

use crate::decoder::{
    RETIREMENT_MARKER, ReplicaEnvelope, SourceMessage, decode_replica_envelope,
    decode_replica_outcome_attempt, decode_source_wire, encode_replica_envelope,
    encode_replica_outcome_attempt, encode_source_wire,
};
use crate::decoder_leaves::{
    framed_replica_body, prost_replica_round_trips, prost_source_round_trips, source_bytes,
    valid_stage,
};
use crate::{PlacedAttempt, TermSequence};

#[verus_spec(out =>
    ensures out matches Ok(decoded) && decoded == attempt,
)]
fn a_marked_attempt_round_trips(
    attempt: PlacedAttempt,
) -> crate::decoder_leaves::Result<PlacedAttempt> {
    let bytes = encode_replica_outcome_attempt(attempt);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.take(34) =~= RETIREMENT_MARKER@);
        assert(bytes@.skip(34) =~= crate::decoder_leaves::attempt_bytes(attempt));
    }
    decode_replica_outcome_attempt(&bytes)
}

#[verus_spec(out =>
    requires valid_stage(Some(original.message)), original.term.0 >= 0,
        original.term_sequence matches Some(value) ==> value.0 >= 0,
        prost_replica_round_trips(original.term.0,
            Some(match original.term_sequence { Some(sequence) => sequence.0, None => -1i64 }),
            original.message),
    ensures out matches Ok(Some(decoded)) && decoded == *original,
)]
fn a_valid_encoded_replica_envelope_round_trips(
    original: &ReplicaEnvelope,
) -> crate::decoder_leaves::Result<Option<ReplicaEnvelope>> {
    let bytes = encode_replica_envelope(original);
    proof! {
        let sequence = match original.term_sequence { Some(sequence) => Some(sequence.0), None => Some((-1) as i64) };
        framed_replica_body(original.term.0, sequence, original.message);
        assert(original.term_sequence == (match sequence { Some(value) if value >= 0 => Some(TermSequence(value)), _ => None }));
    }
    decode_replica_envelope(&bytes)
}

#[verus_spec(out =>
    requires match original { SourceMessage::Protobuf(body) => prost_source_round_trips(*body) },
    ensures out matches Ok(Some(decoded)) && match (original, decoded) {
        (SourceMessage::Protobuf(original), SourceMessage::Protobuf(decoded)) => *original == decoded,
    },
)]
fn a_valid_encoded_source_envelope_round_trips(
    original: &SourceMessage,
) -> crate::decoder_leaves::Result<Option<SourceMessage>> {
    let bytes = encode_source_wire(original)?;
    proof! {
        crate::log_headers::log_headers_keep_their_protocol_values();
        let SourceMessage::Protobuf(body) = original;
        assert(bytes@.skip(1) =~= source_bytes(*body));
    }
    decode_source_wire(&bytes)
}
