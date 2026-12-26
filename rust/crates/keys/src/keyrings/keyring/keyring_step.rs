//! Which names a keyring and its objects may have, and how long a refused change waits before the next try.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A letter, a digit, `-`, `.` or `_` of ASCII.
pub open spec fn plain(byte: u8) -> bool {
    (48 <= byte && byte <= 57) || (65 <= byte && byte <= 90) || (97 <= byte && byte <= 122)
        || byte == 45 || byte == 46 || byte == 95
}

/// `.` or `..`, which name a directory and no keyring.
pub open spec fn relative(name: Seq<u8>) -> bool {
    (name.len() == 1 && name[0] == 46) || (name.len() == 2 && name[0] == 46 && name[1] == 46)
}

pub open spec fn all_plain(name: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < name.len() ==> plain(#[trigger] name[i])
}

/// One segment of a path in the key home.
pub open spec fn segment(name: Seq<u8>) -> bool {
    0 < name.len() <= 200 && !relative(name) && all_plain(name)
}

/// The longest wait before the try after `attempt`, in milliseconds.
pub open spec fn bound(attempt: int) -> int {
    if attempt <= 0 { 1 } else if attempt == 1 { 2 } else if attempt == 2 { 4 } else if attempt == 3 { 8 }
    else if attempt == 4 { 16 } else if attempt == 5 { 32 } else if attempt == 6 { 64 } else { 128 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> plain(byte),
))]
pub(super) fn plain_byte(byte: u8) -> bool {
    (48 <= byte && byte <= 57) || (65 <= byte && byte <= 90) || (97 <= byte && byte <= 122)
        || byte == 45 || byte == 46 || byte == 95
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> all_plain(name@),
))]
pub(super) fn plain_name(name: &[u8]) -> bool {
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= name.len(),
            forall|i: int| 0 <= i < next ==> plain(#[trigger] name@[i]),
        decreases name.len() - next,
    ))]
    while next < name.len() {
        if !plain_byte(name[next]) {
            return false;
        }
        next += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> relative(name@),
))]
pub(super) fn relative_name(name: &[u8]) -> bool {
    (name.len() == 1 && name[0] == 46) || (name.len() == 2 && name[0] == 46 && name[1] == 46)
}

/// Whether `name` can name a keyring.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> segment(name@),
))]
pub(super) fn names_keyring(name: &[u8]) -> bool {
    name.len() > 0 && name.len() <= 200 && !relative_name(name) && plain_name(name)
}

/// Whether the name of an object has a length that the sealed form holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (1 <= length && length as int <= u16::MAX as int),
))]
pub(super) fn names_object(length: usize) -> bool {
    length > 0 && length <= u16::MAX as usize
}

/// Whether a puncture took something of an object: it lies `inside` the object, or lies `over` it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!inside && !over),
))]
pub(super) fn punctures(inside: bool, over: bool) -> bool {
    inside || over
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == bound(attempt as int),
))]
pub(super) fn wait_bound(attempt: u32) -> u64 {
    match attempt {
        0 => 1,
        1 => 2,
        2 => 4,
        3 => 8,
        4 => 16,
        5 => 32,
        6 => 64,
        _ => 128,
    }
}

/// The number that two random bytes make, the high one first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == 256 * (high as int) + low as int,
))]
pub(super) fn drawn(high: u8, low: u8) -> u16 {
    high as u16 * 256 + low as u16
}

/// A wait of at least one millisecond and at most `bound` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bound > 0 ==> (1 <= out && out <= bound && out as int == (draw as int) % (bound as int) + 1),
        bound == 0 ==> out == 1,
))]
pub(super) fn wait_millis(draw: u16, bound: u64) -> u64 {
    if bound == 0 { 1 } else { draw as u64 % bound + 1 }
}
