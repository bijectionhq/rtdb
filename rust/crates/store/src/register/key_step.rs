//! Which bytes a register key may have, and which family a key lies in.
//!
//! A family owns every key with its own words between the slashes. The words hold no slash, so no key lies in two families of
//! one scope kind, and what was decided about the records of one family deletes none of another.
//! Verus area `register_key`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum encoded register key length in bytes (S3 object-key budget).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_REGISTER_KEY_BYTES: usize = 1024;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of a word: ASCII letters and digits, the point, the underscore and the hyphen.
pub open spec fn word_byte(byte: u8) -> bool {
    97 <= byte <= 122 || 65 <= byte <= 90 || 48 <= byte <= 57 || byte == 46 || byte == 95 || byte == 45
}

pub open spec fn plain(raw: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < raw.len() ==> word_byte(#[trigger] raw[i])
}

/// `part` stands in `raw` from `at` on.
pub open spec fn stands_at(raw: Seq<u8>, at: int, part: Seq<u8>) -> bool {
    &&& 0 <= at && at + part.len() <= raw.len()
    &&& forall|i: int| 0 <= i < part.len() ==> #[trigger] raw[at + i] == part[i]
}

/// `key` is `before`, a scope without a slash that ends at `end`, then `after`, and then nothing or a further word.
pub open spec fn lies_in(key: Seq<u8>, before: Seq<u8>, end: int, after: Seq<u8>) -> bool {
    &&& stands_at(key, 0, before)
    &&& before.len() <= end < key.len() && key[end] == 47
    &&& forall|i: int| before.len() <= i < end ==> #[trigger] key[i] != 47
    &&& stands_at(key, end, after)
    &&& end + after.len() == key.len() || key[end + after.len()] == 47
}

}

/// Whether a word of a key has none but the bytes that every store and every access policy takes as they are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == plain(raw@)))]
#[allow(clippy::indexing_slicing, reason = "The loop stays below the length.")]
pub(super) fn is_plain(raw: &[u8]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= raw@.len(),
            forall|k: int| 0 <= k < i ==> word_byte(#[trigger] raw@[k]),
        decreases raw@.len() - i,
    ))]
    while i < raw.len() {
        if !matches!(raw[i], b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'_' | b'-') { return false; }
        i += 1;
    }
    true
}

/// Whether a key of `length` bytes fits every store.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < length <= 1024)))]
pub(super) fn fits(length: usize) -> bool { length > 0 && length <= MAX_REGISTER_KEY_BYTES }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= raw@.len(),
    ensures out == stands_at(raw@, at as int, part@),
))]
#[allow(clippy::indexing_slicing, reason = "The part fits behind `at`, and the loop stays below its length.")]
fn has_at(raw: &[u8], at: usize, part: &[u8]) -> bool {
    if part.len() > raw.len() - at { return false; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= part@.len(),
            at + part@.len() <= raw@.len(), raw@.len() <= usize::MAX,
            forall|k: int| 0 <= k < i ==> #[trigger] raw@[at + k] == part@[k],
        decreases part@.len() - i,
    ))]
    while i < part.len() {
        if raw[at + i] != part[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(raw@[at + i as int] != part@[i as int]); }
            return false;
        }
        i += 1;
    }
    true
}

/// Where the scope of `key` ends, if the key lies in the family that writes `before` in front of the scope and `after` behind
/// it. `after` begins with a slash.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(end) => lies_in(key@, before@, end as int, after@),
    None => forall|end: int| !lies_in(key@, before@, end, after@),
}))]
#[allow(clippy::indexing_slicing, reason = "Each index was compared with the length.")]
pub(super) fn scope_end(key: &[u8], before: &[u8], after: &[u8]) -> Option<usize> {
    if !has_at(key, 0, before) { return None; }
    let mut end = before.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            before@.len() <= end <= key@.len(),
            forall|i: int| before@.len() <= i < end ==> #[trigger] key@[i] != 47,
        decreases key@.len() - end,
    ))]
    while end < key.len() && key[end] != b'/' {
        end += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: int| lies_in(key@, before@, other, after@) implies other == end by {
            if other < end { assert(key@[other] != 47); }
            if end < other { assert(key@[end as int] != 47); }
        }
    }
    if end == key.len() || !has_at(key, end, after) { return None; }
    let rest = end + after.len();
    if rest == key.len() || key[rest] == b'/' { Some(end) } else { None }
}

/// Whether two byte slices are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
#[allow(clippy::indexing_slicing, reason = "Both lengths are equal and the index stays below the length.")]
pub(super) fn same_bytes(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() { return false; }
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left@.len(),
            left@.len() == right@.len(),
            forall|k: int| 0 <= k < i ==> left@[k] == right@[k],
        decreases left@.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Whether a listing continuation advances: it must be non-empty and differ from the previous cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> next@.len() > 0 && match previous {
    Some(prev) => prev@ != next@,
    None => true,
}))]
#[allow(clippy::len_zero)]
pub(super) fn continuation_advances(previous: Option<&[u8]>, next: &[u8]) -> bool {
    if next.len() == 0 { return false; }
    match previous {
        Some(prev) => !same_bytes(prev, next),
        None => true,
    }
}

/// Whether `key` strictly extends `prefix` (starts with `prefix` and has at least one byte beyond it).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands_at(key@, 0, prefix@) && prefix@.len() < key@.len()))]
pub(super) fn has_proper_prefix(key: &[u8], prefix: &[u8]) -> bool {
    prefix.len() < key.len() && has_at(key, 0, prefix)
}

/// Whether `directory` is non-empty and ends in `/`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> directory@.len() > 0 && directory@[directory@.len() - 1] == 47))]
#[allow(clippy::indexing_slicing, clippy::len_zero, reason = "Length is checked positive before indexing the last byte.")]
pub(super) const fn has_trailing_slash(directory: &[u8]) -> bool {
    directory.len() > 0 && directory[directory.len() - 1] == b'/'
}

/// Whether `directory` begins with the reserved `rtdb/` family root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (
    directory@.len() >= 5
    && directory@[0] == 114
    && directory@[1] == 116
    && directory@[2] == 100
    && directory@[3] == 98
    && directory@[4] == 47
)))]
#[allow(clippy::indexing_slicing, reason = "Length is checked >= 5 before indexing bytes 0..5.")]
pub(super) const fn is_reserved_rtdb_root(directory: &[u8]) -> bool {
    directory.len() >= 5
        && directory[0] == b'r'
        && directory[1] == b't'
        && directory[2] == b'd'
        && directory[3] == b'b'
        && directory[4] == b'/'
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_key_lies_in_its_own_family_alone() {
        let end = |key: &str| scope_end(key.as_bytes(), b"rtdb/pool/", b"/self/doc/slot");
        assert_eq!(end("rtdb/pool/p/self/doc/slot"), Some(11));
        assert_eq!(end("rtdb/pool/p/self/doc/slot/a/b"), Some(11));
        for key in ["rtdb/pool/p/self/doc/slots/a", "rtdb/pool/p/self/doc", "rtdb/cell/p/self/doc/slot", "rtdb/pool/p", "", "rtdb/pool/p/q/self/doc/slot"] {
            assert_eq!(end(key), None, "{key}");
        }
    }

    #[test]
    fn a_word_is_plain() {
        assert!(is_plain(b"Az09._-") && is_plain(b""));
        for word in ["a/b", "a b", "a%", "\u{e9}"] { assert!(!is_plain(word.as_bytes()), "{word}"); }
        assert!(fits(1) && fits(1024) && !fits(0) && !fits(1025));
    }
}
