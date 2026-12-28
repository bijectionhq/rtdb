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

/// What may stand between two slashes of a key: a plain word that is not empty and does not begin with a dot.
pub open spec fn component(raw: Seq<u8>) -> bool {
    raw.len() > 0 && raw[0] != 46 && plain(raw)
}

/// The byte at `i` is a slash or a byte of a word, and at the start of a word it is neither a slash nor a dot.
pub open spec fn address_byte(raw: Seq<u8>, i: int) -> bool {
    &&& word_byte(raw[i]) || raw[i] == 47
    &&& (i == 0 || raw[i - 1] == 47) ==> raw[i] != 47 && raw[i] != 46
}

/// Each word of `raw` between the slashes is a [`component`].
pub open spec fn address(raw: Seq<u8>) -> bool {
    &&& raw.len() > 0 && raw.last() != 47
    &&& forall|i: int| 0 <= i < raw.len() ==> #[trigger] address_byte(raw, i)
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

/// `key` lies in the family that writes `before` and `after` around the scope, and its scope is a [`component`].
pub open spec fn names_scope(key: Seq<u8>, before: Seq<u8>, after: Seq<u8>) -> bool {
    exists|end: int| #[trigger] lies_in(key, before, end, after) && component(key.subrange(before.len() as int, end))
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

/// Whether `raw` may stand between two slashes of a key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == component(raw@)))]
#[allow(clippy::indexing_slicing, clippy::len_zero, reason = "The length is checked before the first byte is read.")]
pub(super) fn is_component(raw: &[u8]) -> bool { raw.len() > 0 && raw[0] != b'.' && is_plain(raw) }

/// Whether each word of `raw` between the slashes is a component.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == address(raw@)))]
#[allow(clippy::indexing_slicing, clippy::len_zero, reason = "The loop stays below the length, which is not zero.")]
pub(super) fn is_address(raw: &[u8]) -> bool {
    if raw.len() == 0 || raw[raw.len() - 1] == b'/' { return false; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= raw@.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] address_byte(raw@, k),
        decreases raw@.len() - i,
    ))]
    while i < raw.len() {
        let byte = raw[i];
        if !matches!(byte, b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'_' | b'-' | b'/')
            || ((i == 0 || raw[i - 1] == b'/') && matches!(byte, b'.' | b'/'))
        {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!address_byte(raw@, i as int)); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(address_byte(raw@, i as int)); }
        i += 1;
    }
    true
}

/// Success where a check of a key `stands`, and nothing to go on with where it does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Some <==> stands))]
pub(super) fn admitted(stands: bool) -> Option<()> { if stands { Some(()) } else { None } }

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

/// Whether `key` lies in the family that writes `before` in front of the scope and `after` behind it, with a scope that is a
/// component. `after` begins with a slash.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == names_scope(key@, before@, after@)))]
#[allow(clippy::indexing_slicing, reason = "The scope ends behind `before` and within the key.")]
pub(super) fn lies_in_family(key: &[u8], before: &[u8], after: &[u8]) -> bool {
    match scope_end(key, before, after) {
        Some(end) => {
            let scope = &key[before.len()..end];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(scope@ =~= key@.subrange(before@.len() as int, end as int));
                assert forall|other: int| #[trigger] lies_in(key@, before@, other, after@) implies other == end by {
                    if other < end { assert(key@[other] != 47); }
                    if end < other { assert(key@[end as int] != 47); }
                }
            }
            is_component(scope)
        }
        None => false,
    }
}

/// Whether two byte slices are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left@ == right@)))]
#[allow(clippy::indexing_slicing, reason = "Both lengths are equal and the index stays below the length.")]
pub fn same_bytes(left: &[u8], right: &[u8]) -> bool {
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
pub fn continuation_advances(previous: Option<&[u8]>, next: &[u8]) -> bool {
    if next.len() == 0 { return false; }
    match previous {
        Some(prev) => !same_bytes(prev, next),
        None => true,
    }
}

/// Whether `key` strictly extends `prefix` (starts with `prefix` and has at least one byte beyond it).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands_at(key@, 0, prefix@) && prefix@.len() < key@.len()))]
pub fn has_proper_prefix(key: &[u8], prefix: &[u8]) -> bool {
    prefix.len() < key.len() && has_at(key, 0, prefix)
}

/// Whether `directory` is non-empty and ends in `/`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> directory@.len() > 0 && directory@[directory@.len() - 1] == 47))]
#[allow(clippy::indexing_slicing, clippy::len_zero, reason = "Length is checked positive before indexing the last byte.")]
pub const fn has_trailing_slash(directory: &[u8]) -> bool {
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
pub const fn is_reserved_rtdb_root(directory: &[u8]) -> bool {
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
        assert_eq!((admitted(true), admitted(false)), (Some(()), None));
    }

    #[test]
    fn a_component_is_a_plain_word_without_a_leading_dot() {
        for word in ["a", "Az09._-", "-", "a."] { assert!(is_component(word.as_bytes()), "{word}"); }
        for word in ["", ".", "..", ".a", "a/b", "a b", "a:b"] { assert!(!is_component(word.as_bytes()), "{word}"); }
    }

    #[test]
    fn each_word_of_an_address_is_a_component() {
        for raw in ["", "/", "a", "a/b", "a/b.c/-", "/a", "a/", "a//b", "a/.b", ".a/b", "a/b c", "a/b:c", "a/.."] {
            assert_eq!(is_address(raw.as_bytes()), raw.split('/').all(|word| is_component(word.as_bytes())), "{raw}");
        }
    }

    #[test]
    fn a_family_names_only_keys_whose_scope_is_a_component() {
        let names = |key: &str| lies_in_family(key.as_bytes(), b"rtdb/pool/", b"/self/doc/slot");
        assert!(names("rtdb/pool/p/self/doc/slot") && names("rtdb/pool/p.1/self/doc/slot/a"));
        for key in ["rtdb/pool//self/doc/slot", "rtdb/pool/.p/self/doc/slot", "rtdb/pool/p q/self/doc/slot", "rtdb/pool/p/self/doc/slots"] {
            assert!(!names(key), "{key}");
        }
    }
}
