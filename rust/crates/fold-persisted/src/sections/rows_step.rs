//! How a field of a transaction record is framed, by the wire type of its tag.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Framing { Varint, Fixed64, Fixed32, Bytes, Refused }

pub(crate) struct MissingRecord;

/// A present but empty message still names a record.
/// Keep its object references in the order in which the batch named them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> record is None,
    out matches Ok(pair) ==> record == Some(pair.0) && pair.1 == objects,
))]
pub(crate) fn batch_fields<T>(record: Option<Vec<u8>>, objects: Vec<T>) -> Result<(Vec<u8>, Vec<T>), MissingRecord> {
    match record {
        Some(payload) => Ok((payload, objects)),
        None => Err(MissingRecord),
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: batch_record = RTDB.Recovery.StoredRecords.recordWire
pub(crate) open spec fn framing_spec(wire: u8) -> Option<u8> {
    if wire == 0u8 || wire == 1u8 || wire == 2u8 || wire == 5u8 { Some(wire) } else { None }
}

/// The one wire type that writes a field of this framing.
pub(crate) open spec fn wire_of(framing: Framing) -> Option<u8> {
    match framing {
        Framing::Varint => Some(0u8),
        Framing::Fixed64 => Some(1u8),
        Framing::Bytes => Some(2u8),
        Framing::Fixed32 => Some(5u8),
        Framing::Refused => None,
    }
}

}

/// A record holds no group, so the two wire types of a group are refused, as is one that protobuf does not have.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        wire_of(out) == framing_spec(wire),
        wire_of(out) == if wire <= 2 || wire == 5 { Some(wire) } else { None },
))]
pub(crate) fn framing(wire: u8) -> Framing {
    match wire {
        0 => Framing::Varint,
        1 => Framing::Fixed64,
        2 => Framing::Bytes,
        5 => Framing::Fixed32,
        _ => Framing::Refused,
    }
}
