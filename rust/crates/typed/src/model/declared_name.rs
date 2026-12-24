//! The bytes that a declared name may hold.
//!
//! `verification/verus/declared_name` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn small_letter(byte: u8) -> bool { 97 <= byte <= 122 }

/// A small letter, a digit or `_`. None of them needs a quote, and none has another form in another case.
pub open spec fn plain(byte: u8) -> bool { small_letter(byte) || 48 <= byte <= 57 || byte == 95 }

pub open spec fn declared(name: Seq<u8>, longest: usize) -> bool {
    &&& 0 < name.len() <= longest
    &&& small_letter(name[0])
    &&& forall|i: int| 0 <= i < name.len() ==> plain(#[trigger] name[i])
}

}

/// Whether `name` starts with a small letter, holds only small letters, digits and `_`, and is no longer than `longest`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == declared(name@, longest)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn is_declared(name: &[u8], longest: usize) -> bool {
    if name.len() == 0 || name.len() > longest { return false; }
    if !(b'a' <= name[0] && name[0] <= b'z') { return false; }
    let mut at: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= name@.len(),
            0 < name@.len() <= longest,
            small_letter(name@[0]),
            forall|i: int| 0 <= i < at ==> plain(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        let byte = name[at];
        if !(b'a' <= byte && byte <= b'z' || b'0' <= byte && byte <= b'9' || byte == b'_') { return false; }
        at += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_starts_with_a_letter_and_stays_plain() {
        let taken = |name: &str| is_declared(name.as_bytes(), 4);
        for name in ["a", "z9", "a_b", "a___"] { assert!(taken(name), "{name}"); }
        for name in ["", "_a", "9a", "A", "aB", "a-b", "a\"", "abcde", "\u{e9}"] { assert!(!taken(name), "{name}"); }
    }
}
