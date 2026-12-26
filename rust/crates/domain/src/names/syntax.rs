//! Byte grammars for operator names, account ids and build revisions.

#![allow(unexpected_cfgs)]

use super::{name_validation_step, names_step};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn lower(byte: u8) -> bool { 97 <= byte && byte <= 122 }

pub open spec fn digit(byte: u8) -> bool { 48 <= byte && byte <= 57 }

pub open spec fn segment_byte(byte: u8) -> bool { lower(byte) || digit(byte) || byte == 45 }

pub open spec fn root_byte(byte: u8) -> bool {
    lower(byte) || digit(byte) || (65 <= byte && byte <= 90) || byte == 45 || byte == 95 || byte == 46
}

pub open spec fn hex(byte: u8) -> bool { digit(byte) || (97 <= byte && byte <= 102) }

/// The name of a cell, a pool or a domain: 1 to 63 bytes of `[a-z0-9-]`.
pub open spec fn segment(name: Seq<u8>) -> bool {
    &&& 1 <= name.len() && name.len() <= 63
    &&& forall|i: int| 0 <= i < name.len() ==> segment_byte(#[trigger] name[i])
}

/// A root id: 1 to 128 ASCII letters, digits, `-`, `_` or `.`.
pub open spec fn root_id(name: Seq<u8>) -> bool {
    &&& 1 <= name.len() && name.len() <= 128
    &&& forall|i: int| 0 <= i < name.len() ==> root_byte(#[trigger] name[i])
}

/// The names of the pools that hold no data.
pub open spec fn reserved_pool(name: Seq<char>) -> bool { name == "control"@ || name == "ingress"@ || name == "keepers"@ }

/// `id` is lowercase letters up to `number`, a number without a leading zero up to `dash`, `-az`, and another such number.
pub open spec fn zone_parts(id: Seq<u8>, number: int, dash: int) -> bool {
    &&& 0 < number < dash && dash + 3 < id.len() && id.len() <= 63
    &&& forall|i: int| 0 <= i < number ==> lower(#[trigger] id[i])
    &&& forall|i: int| number <= i < dash ==> digit(#[trigger] id[i])
    &&& id[number] != 48
    &&& id[dash] == 45 && id[dash + 1] == 97 && id[dash + 2] == 122
    &&& forall|i: int| dash + 3 <= i < id.len() ==> digit(#[trigger] id[i])
    &&& id[dash + 3] != 48
}

/// The id of a zone, such as `euw1-az1`.
pub open spec fn zone_id(id: Seq<u8>) -> bool { exists|number: int, dash: int| #[trigger] zone_parts(id, number, dash) }

impl Alphabet {
    spec fn has(self, byte: u8) -> bool {
        match self {
            Alphabet::Lower => lower(byte),
            Alphabet::Digits => digit(byte),
            Alphabet::Hex => hex(byte),
            Alphabet::Segment => segment_byte(byte),
            Alphabet::RootId => root_byte(byte),
        }
    }
}

/// Two runs of an alphabet from one place, each ended by a foreign byte or by the end, end together.
proof fn one_run(alphabet: Alphabet, bytes: Seq<u8>, from: int, end: int, stop: int)
    requires
        0 <= from <= end <= bytes.len(), from <= stop < bytes.len(),
        forall|i: int| from <= i < end ==> alphabet.has(#[trigger] bytes[i]),
        end < bytes.len() ==> !alphabet.has(bytes[end]),
        forall|i: int| from <= i < stop ==> alphabet.has(#[trigger] bytes[i]),
        !alphabet.has(bytes[stop]),
    ensures end == stop,
{
    if stop < end { assert(alphabet.has(bytes[stop])); }
    if end < stop { assert(alphabet.has(bytes[end])); }
}

} // verus!

/// The bytes that a part of a name may hold.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
enum Alphabet {
    Lower,
    Digits,
    Hex,
    Segment,
    RootId,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Alphabet {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has(byte)))]
    fn holds(self, byte: u8) -> bool {
        match self {
            Self::Lower => names_step::is_lower(byte),
            Self::Digits => names_step::is_digit(byte),
            Self::Hex => names_step::is_hex(byte),
            Self::Segment => matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-'),
            Self::RootId => names_step::is_root_byte(byte),
        }
    }
}

/// Where the bytes of `alphabet` that start at `from` end.
#[allow(clippy::indexing_slicing, reason = "The loop reads below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= bytes@.len(),
    ensures
        from <= out, out <= bytes@.len(),
        forall|i: int| from <= i < out ==> alphabet.has(#[trigger] bytes@[i]),
        out < bytes@.len() ==> !alphabet.has(bytes@[out as int]),
))]
fn run(alphabet: Alphabet, bytes: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at, at <= bytes@.len(),
            forall|i: int| from <= i < at ==> alphabet.has(#[trigger] bytes@[i]),
        decreases bytes@.len() - at,
    ))]
    while name_validation_step::has_byte(at, bytes.len()) {
        if !alphabet.holds(name_validation_step::byte_at(bytes, at)) { return at; }
        at = name_validation_step::advance(at);
    }
    at
}

#[allow(clippy::indexing_slicing, reason = "Each index is compared with the length before it is read.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == zone_id(id@)))]
pub(super) fn is_zone_id(id: &[u8]) -> bool {
    if !name_validation_step::zone_size(id.len()) {
        #[cfg(verus_keep_ghost)]
        proof! {
            if zone_id(id@) {
                let (n, d) = choose|n: int, d: int| #[trigger] zone_parts(id@, n, d);
                assert(0 < n < d && d + 3 < id@.len() && id@.len() <= 63);
            }
        }
        return false;
    }
    let number = run(Alphabet::Lower, id, 0);
    let dash = run(Alphabet::Digits, id, number);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(zone_parts(id@, number as int, dash as int) ==> zone_id(id@));
        if zone_id(id@) {
            let (n, d) = choose|n: int, d: int| #[trigger] zone_parts(id@, n, d);
            assert(digit(id@[n]));
            one_run(Alphabet::Lower, id@, 0, number as int, n);
            one_run(Alphabet::Digits, id@, n, dash as int, d);
        }
    }
    names_step::zone_spans(id.len(), number, dash)
        && id[number] != b'0'
        && names_step::zone_mark(id, dash)
        && id[dash + 3] != b'0'
        && run(Alphabet::Digits, id, dash + 3) == id.len()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|i: int| 0 <= i < bytes@.len() ==> digit(#[trigger] bytes@[i])),
))]
fn all_digits(bytes: &[u8]) -> bool { run(Alphabet::Digits, bytes, 0) == bytes.len() }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|i: int| 0 <= i < bytes@.len() ==> hex(#[trigger] bytes@[i])),
))]
fn all_hex(bytes: &[u8]) -> bool { run(Alphabet::Hex, bytes, 0) == bytes.len() }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == segment(encode_utf8(name@))))]
pub(super) fn valid_segment(name: &str) -> bool {
    let bytes = name.as_bytes();
    name_validation_step::nonempty(bytes.len()) && bytes.len() <= 63 && run(Alphabet::Segment, bytes, 0) == bytes.len()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == root_id(encode_utf8(value@))))]
pub(super) fn valid_root_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty() && bytes.len() <= 128 && name_validation_step::complete(run(Alphabet::RootId, bytes, 0), bytes.len())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reserved_pool(name@)))]
fn is_reserved_pool(name: &str) -> bool { name_validation_step::service_pool(name) || name == "keepers" }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (segment(encode_utf8(name@)) && !reserved_pool(name@)),
))]
pub(super) fn valid_data_pool(name: &str) -> bool {
    valid_segment(name) && !is_reserved_pool(name)
}

const REVISION_DIGITS: usize = 40;

/// Enough distinct builds for an upgrade that overlaps a rollback.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_REVISIONS: usize = 8;

/// The caller checks at most eight entries, even if the set is larger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (distinct > 0 && distinct <= 8 && checked == distinct),
))]
// lean-link: data_call_step = RTDB.Read.DataAdmission.revisions
pub(crate) fn revision_set_admits(distinct: usize, checked: usize) -> bool {
    distinct != 0 && distinct <= MAX_REVISIONS && distinct == checked
}

#[cfg(verus_keep_ghost)]
verus! {

/// An AWS account id: twelve digits.
pub open spec fn account_id(id: Seq<u8>) -> bool {
    id.len() == 12 && (forall|i: int| 0 <= i < id.len() ==> digit(#[trigger] id[i]))
}

/// A full commit: forty lowercase hexadecimal digits.
pub open spec fn full_commit(name: Seq<u8>) -> bool {
    name.len() == 40 && (forall|i: int| 0 <= i < name.len() ==> hex(#[trigger] name[i]))
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == full_commit(encode_utf8(revision@))))]
pub(crate) fn is_full_commit(revision: &str) -> bool {
    let digits = revision.as_bytes();
    digits.len() == REVISION_DIGITS && all_hex(digits)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == account_id(encode_utf8(account@))))]
pub(crate) fn is_account_id(account: &str) -> bool {
    let digits = account.as_bytes();
    digits.len() == 12 && all_digits(digits)
}
