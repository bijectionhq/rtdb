use crate::ReplicaBody;
use crate::decoder::{ReplicaFrame, decode_replica_frame};
use crate::decoder_leaves::{Result, replica_from_bytes, replica_wire_body, valid_stage};
use vstd::prelude::*;

verus! {

spec fn decode_frame(bytes: Seq<u8>, frame: ReplicaFrame) -> bool {
    replica_wire_body(bytes) matches Some(wire)
        && (replica_from_bytes(wire) matches Some((term, sequence, body))
            && valid_stage(body)
            && term == Some(frame.term.0) && frame.term.0 >= 0
            && (match frame.term_sequence {
                Some(value) => sequence == Some(value.0) && value.0 >= 0,
                None => sequence == Some((-1) as i64),
            })
            && frame.message == body)
}

fn decode_chosen_frame(bytes: &[u8]) -> (out: Result<ReplicaFrame>)
    ensures match out {
        Ok(frame) => decode_frame(bytes@, frame),
        Err(_) => match replica_wire_body(bytes@) {
            None => true,
            Some(wire) => replica_from_bytes(wire).is_none()
                || (replica_from_bytes(wire) matches Some((term, position, body))
                    && (!((term matches Some(value) && value >= 0) && (position matches Some(sequence) && sequence >= -1))
                        || !valid_stage(body))),
        },
    },
{
    decode_replica_frame(bytes)
}

spec fn decoded_event_body(frame: ReplicaFrame, prost_body: Option<ReplicaBody>) -> bool {
    frame.message == prost_body
}

fn decoded_acknowledgement_preserves_body(frame: ReplicaFrame, protobuf_body: ReplicaBody)
    requires decoded_event_body(frame, Some(protobuf_body)),
{
    let envelope = frame.into_envelope();
    assert(envelope matches Some(value) && value.message == protobuf_body);
}

}
