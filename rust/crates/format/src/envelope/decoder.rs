use super::{PlacedAttempt, ReplicaBody, SourceBody, Term, TermSequence, invalid};
use super::decoder_leaves::{
    Result, check_stage, decode_attempt, decode_replica, decode_source, encode_attempt, encode_replica, encode_source, join_bytes,
    split_header, strip_prefix, unknown_header,
};
use super::wire::scan_external_payload;
use crate::{PROTOBUF_LOG_HEADER, RTDB_EXTENSION_LOG_HEADER, XTDB_REFUSAL_PREFIX};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use super::decoder_leaves::{
    attempt_bytes, attempt_from_bytes, replica_framed, replica_from_bytes, replica_wire_body, source_bytes, source_from_bytes, valid_stage,
};
#[cfg(verus_keep_ghost)]
use super::wire::scan_complete;

pub(crate) const UNSEQUENCED_TERM_SEQUENCE: i64 = -1;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok((decoded_term, decoded_sequence)) =>
            term == Some(decoded_term.0) && decoded_term.0 >= 0
            && (match decoded_sequence { Some(value) => sequence == Some(value.0) && value.0 >= 0, None => sequence == Some(-1i64) }),
        Err(_) => !((term matches Some(value) && value >= 0) && (sequence matches Some(position) && position >= -1)),
    }
))]
pub(super) fn replica_coordinates(term: Option<i64>, sequence: Option<i64>) -> Result<(Term, Option<TermSequence>)> {
    match (term, sequence) {
        (Some(term), Some(UNSEQUENCED_TERM_SEQUENCE)) if term >= 0 => Ok((Term(term), None)),
        (Some(term), Some(sequence)) if term >= 0 && sequence >= 0 => Ok((Term(term), Some(TermSequence(sequence)))),
        _ => Err(invalid("Replica record does not record its term and sequence")),
    }
}

pub const RETIREMENT_MARKER: &[u8; 34] = b"rtdb/placed-receipt-retirement/v1\0";


#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq))]
pub enum SourceMessage {
    Protobuf(SourceBody),
}

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq))]
pub struct ReplicaEnvelope {
    pub term: Term,
    pub term_sequence: Option<TermSequence>,
    pub message: ReplicaBody,
}

pub struct ReplicaFrame {
    pub term: Term,
    pub term_sequence: Option<TermSequence>,
    pub message: Option<ReplicaBody>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (header == PROTOBUF_LOG_HEADER || header == RTDB_EXTENSION_LOG_HEADER),
))]
pub(super) fn is_source_header(header: u8) -> bool {
    matches!(header, PROTOBUF_LOG_HEADER | RTDB_EXTENSION_LOG_HEADER)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(Some(SourceMessage::Protobuf(body))) =>
            bytes@.len() > 0 && (bytes@[0] == PROTOBUF_LOG_HEADER || bytes@[0] == RTDB_EXTENSION_LOG_HEADER)
                && source_from_bytes(bytes@.skip(1)) == Some(Some(body)),
        Ok(None) => bytes@.len() > 0 && (bytes@[0] == PROTOBUF_LOG_HEADER || bytes@[0] == RTDB_EXTENSION_LOG_HEADER)
            && source_from_bytes(bytes@.skip(1)) == Some(None),
        Err(_) => bytes@.len() == 0 || (bytes@[0] != PROTOBUF_LOG_HEADER && bytes@[0] != RTDB_EXTENSION_LOG_HEADER)
            || source_from_bytes(bytes@.skip(1)).is_none(),
    },
))]
pub(super) fn decode_source_wire(bytes: &[u8]) -> Result<Option<SourceMessage>> {
    let (header, payload) = split_header(bytes).ok_or_else(|| invalid("Empty source message"))?;
    if !is_source_header(header) {
        return Err(unknown_header(header, "source"));
    }
    let message = match decode_source(payload)? {
        Some(body) => Some(SourceMessage::Protobuf(body)),
        None => None,
    };
    Ok(message)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match (message, out) {
        (SourceMessage::Protobuf(body), Ok(encoded)) =>
            encoded@ == seq![PROTOBUF_LOG_HEADER] + source_bytes(*body),
        (SourceMessage::Protobuf(_), Err(_)) => false,
    },
))]
pub(super) fn encode_source_wire(message: &SourceMessage) -> Result<Vec<u8>> {
    match message {
        SourceMessage::Protobuf(body) => Ok(encode_source(body)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(payload) => replica_wire_body(bytes@) == Some(payload@),
        Err(_) => replica_wire_body(bytes@) is None,
    },
))]
fn replica_payload(bytes: &[u8]) -> Result<&[u8]> {
    let (header, payload) = split_header(bytes).ok_or_else(|| invalid("Empty replica message"))?;
    if header == PROTOBUF_LOG_HEADER { return Ok(payload); }
    if header != RTDB_EXTENSION_LOG_HEADER { return Err(unknown_header(header, "replica")); }
    match strip_prefix(payload, &XTDB_REFUSAL_PREFIX) {
        Some(body) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(bytes@.subrange(1, 1 + XTDB_REFUSAL_PREFIX@.len() as int) =~= payload@.take(XTDB_REFUSAL_PREFIX@.len() as int));
                assert(body@ =~= bytes@.skip(1 + XTDB_REFUSAL_PREFIX@.len() as int));
            }
            Ok(body)
        }
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                if payload@.len() >= XTDB_REFUSAL_PREFIX@.len() {
                    assert(bytes@.subrange(1, 1 + XTDB_REFUSAL_PREFIX@.len() as int) =~= payload@.take(XTDB_REFUSAL_PREFIX@.len() as int));
                }
            }
            Err(invalid("RTDB extension replica record is missing its XTDB refusal prefix"))
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(frame) ==> replica_wire_body(bytes@) matches Some(body)
            && (replica_from_bytes(body) matches Some((term, sequence, message))
            && valid_stage(message)
            && term == Some(frame.term.0) && frame.term.0 >= 0
            && (match frame.term_sequence { Some(value) => sequence == Some(value.0) && value.0 >= 0, None => sequence == Some(-1i64) })
            && frame.message == message),
        out is Err ==> match replica_wire_body(bytes@) {
            None => true,
            Some(body) => replica_from_bytes(body).is_none()
                || (replica_from_bytes(body) matches Some((term, position, message))
                    && (!((term matches Some(value) && value >= 0) && (position matches Some(sequence) && sequence >= -1))
                        || !valid_stage(message))),
        },
))]
pub(super) fn decode_replica_frame(bytes: &[u8]) -> Result<ReplicaFrame> {
    let payload = replica_payload(bytes)?;
    let (term, sequence, message) = decode_replica(payload)?;
    check_stage(&message)?;
    let (term, term_sequence) = replica_coordinates(term, sequence)?;
    Ok(ReplicaFrame { term, term_sequence, message })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(envelope) ==> replica_wire_body(bytes@) matches Some(body)
            && (replica_from_bytes(body) matches Some((term, sequence, message))
            && valid_stage(message)
            && (envelope is None <==> message is None)
            && (envelope matches Some(value) ==> message == Some(value.message)
                && term == Some(value.term.0) && value.term.0 >= 0
                && (match value.term_sequence { Some(value) => sequence == Some(value.0) && value.0 >= 0, None => sequence == Some(-1i64) }))),
        out is Err ==> match replica_wire_body(bytes@) {
            None => true,
            Some(body) => replica_from_bytes(body).is_none()
                || (replica_from_bytes(body) matches Some((term, position, message))
                    && (!((term matches Some(value) && value >= 0) && (position matches Some(sequence) && sequence >= -1))
                        || !valid_stage(message))),
        },
))]
pub(super) fn decode_replica_envelope(bytes: &[u8]) -> Result<Option<ReplicaEnvelope>> {
    Ok(decode_replica_frame(bytes)?.into_envelope())
}

impl ReplicaFrame {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is None) == (self.message is None),
            out matches Some(value) ==> self.message == Some(value.message)
                && value.term == self.term && value.term_sequence == self.term_sequence,
    ))]
    pub fn into_envelope(self) -> Option<ReplicaEnvelope> {
        match self.message {
            Some(message) => Some(ReplicaEnvelope { term: self.term, term_sequence: self.term_sequence, message }),
            None => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Ok(found) ==> replica_wire_body(bytes@) matches Some(body)
        && scan_complete(body, 0, found),
))]
pub(super) fn has_external_payload(bytes: &[u8]) -> Result<bool> {
    let payload = replica_payload(bytes)?;
    let (found, _) = scan_external_payload(payload, 0).map_err(invalid)?;
    Ok(found)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == replica_framed(envelope.term.0,
        match envelope.term_sequence { Some(sequence) => Some(sequence.0), None => Some(-1i64) }, envelope.message),
))]
pub(super) fn encode_replica_envelope(envelope: &ReplicaEnvelope) -> Vec<u8> {
    let sequence = match envelope.term_sequence { Some(sequence) => Some(sequence.0), None => Some(-1) };
    encode_replica(envelope.term.0, sequence, &envelope.message)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == RETIREMENT_MARKER@ + attempt_bytes(attempt),
        attempt_bytes(attempt).len() == 96 && attempt_from_bytes(attempt_bytes(attempt)) == Some(attempt),
))]
pub fn encode_replica_outcome_attempt(attempt: PlacedAttempt) -> Vec<u8> {
    let bytes = encode_attempt(attempt);
    join_bytes(RETIREMENT_MARKER, &bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(attempt) ==>
            bytes@ == RETIREMENT_MARKER@ + attempt_bytes(attempt)
            && attempt_bytes(attempt).len() == 96
            && attempt_from_bytes(bytes@.skip(34)) == Some(attempt),
        out is Err ==> (bytes@.len() < RETIREMENT_MARKER@.len()
            || bytes@.take(RETIREMENT_MARKER@.len() as int) != RETIREMENT_MARKER@
            || attempt_from_bytes(bytes@.skip(RETIREMENT_MARKER@.len() as int)).is_none()),
))]
pub fn decode_replica_outcome_attempt(bytes: &[u8]) -> Result<PlacedAttempt> {
    let Some(attempt) = strip_prefix(bytes, RETIREMENT_MARKER) else {
        return Err(invalid("Placed outcome has no retirement marker"));
    };
    decode_attempt(attempt)
}

#[cfg(verus_keep_ghost)]
verus! {
proof fn retirement_marker_keeps_its_protocol_spelling()
    ensures RETIREMENT_MARKER@ == b"rtdb/placed-receipt-retirement/v1\0"@,
{}
}
