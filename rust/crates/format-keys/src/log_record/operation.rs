//! The framing of a critical operation in a log record: one length-delimited field under a placed tag, and nothing else.
//!
//! The bytes are read whole or not at all, and only in the one form that a writer gives them. So no two operations have
//! the same bytes, and nothing follows an operation unseen.
//! `verification/verus/record_operation` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::varint::{bytes, parse, prepend};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why bytes are no operation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    /// The key is cut, too large or padded.
    Key,
    /// The outer tag of a reservation event, which has a section of its own now.
    Reservation,
    /// A tag that carried a field of the retired C9 design.
    Retired,
    /// No operation has this tag, or the field is not length-delimited.
    Unknown,
    /// The length is cut, too large or padded.
    Length,
    /// The body is longer or shorter than its length.
    Size,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The assigned tags of the durable operation family.
pub open spec fn placed(tag: int) -> bool {
    47 <= tag <= 50 || tag == 52 || 56 <= tag <= 58 || tag == 60 || 62 <= tag <= 68 || 71 <= tag <= 73
}

/// The protobuf key of a length-delimited field.
pub open spec fn key(tag: int) -> u64 { (8 * tag + 2) as u64 }

/// The one form of an operation.
pub open spec fn operation(tag: int, body: Seq<u8>) -> Seq<u8> {
    bytes(key(tag)) + (bytes(body.len() as u64) + body)
}

/// A reader of an operation finds its key, then its length, then its body.
pub proof fn framed(tag: int, body: Seq<u8>)
    requires placed(tag), body.len() <= u64::MAX,
    ensures
        parse(operation(tag, body), u64::MAX) == Ok::<_, varint::Issue>((key(tag), bytes(body.len() as u64) + body)),
        parse(bytes(body.len() as u64) + body, u64::MAX) == Ok::<_, varint::Issue>((body.len() as u64, body)),
{
    prepend(key(tag), bytes(body.len() as u64) + body, u64::MAX);
    prepend(body.len() as u64, body, u64::MAX);
}

}

/// Whether an operation has this tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placed(tag as int)))]
pub(super) fn is_placed(tag: u64) -> bool {
    matches!(tag, 47 | 48 | 49 | 50 | 52 | 56 | 57 | 58 | 60 | 62 | 63 | 64 | 65 | 66 | 67 | 68 | 71 | 72 | 73)
}

/// The tag of the one operation that `input` is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(tag) ==> placed(tag as int) && exists|body: Seq<u8>|
        body.len() <= u64::MAX && input@ == #[trigger] operation(tag as int, body),
    out is Err ==> forall|tag: int, body: Seq<u8>|
        placed(tag) && body.len() <= u64::MAX ==> input@ != #[trigger] operation(tag, body),
))]
pub(super) fn tag_of(input: &[u8]) -> Result<u32, Misread> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|tag: int, body: Seq<u8>|
            placed(tag) && body.len() <= u64::MAX && input@ == #[trigger] operation(tag, body) implies
                parse(input@, u64::MAX) == Ok::<_, varint::Issue>((key(tag), bytes(body.len() as u64) + body))
                && parse(bytes(body.len() as u64) + body, u64::MAX) == Ok::<_, varint::Issue>((body.len() as u64, body)) by {
            framed(tag, body);
        }
    }
    let mut rest = input;
    let Ok(field) = varint::consume(&mut rest) else { return Err(Misread::Key) };
    let tag = field / 8;
    if tag == 59 { return Err(Misread::Reservation); }
    if tag == 69 || tag == 70 { return Err(Misread::Retired); }
    if !is_placed(tag) || field % 8 != 2 { return Err(Misread::Unknown); }
    let Ok(length) = varint::consume(&mut rest) else { return Err(Misread::Length) };
    if length != rest.len() as u64 { return Err(Misread::Size); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(field == key(tag as int));
        assert(input@ =~= operation(tag as int, rest@));
    }
    Ok(tag as u32)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Misread {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Key => "The key of the log record's operation is cut or not canonical"@,
        Self::Reservation => "The log record carries a retired reservation event"@,
        Self::Retired => "The log record carries a retired C9 field"@,
        Self::Unknown => "The log record carries an unknown or invalid operation"@,
        Self::Length => "The length of the log record's operation is cut or not canonical"@,
        Self::Size => "The log record must contain exactly one complete operation field"@,
    }))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Key => "The key of the log record's operation is cut or not canonical",
            Self::Reservation => "The log record carries a retired reservation event",
            Self::Retired => "The log record carries a retired C9 field",
            Self::Unknown => "The log record carries an unknown or invalid operation",
            Self::Length => "The length of the log record's operation is cut or not canonical",
            Self::Size => "The log record must contain exactly one complete operation field",
        }
    }
}
