//! Row and unit storage keys and disjoint index ranges shared by reads and writes.
#![allow(clippy::len_zero)]

use std::cmp::Ordering;
use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: key_walk = RTDB.Read.KeyWalk.disjoint
pub open spec fn disjoint_spec(bounded: bool, overlaps: bool) -> bool {
    bounded && !overlaps
}

pub open spec fn bytes(range: (Vec<u8>, Vec<u8>)) -> (Seq<u8>, Seq<u8>) { (range.0@, range.1@) }

/// Whether the walk leaves the whole of `first` before it enters `second`.
pub open spec fn apart(reverse: bool, first: (Seq<u8>, Seq<u8>), second: (Seq<u8>, Seq<u8>)) -> bool {
    let (lower, upper) = if reverse { (second, first) } else { (first, second) };
    lower.1.len() > 0 && !lex::before(upper.0, lower.1)
}

/// The keys below `key` followed by a zero byte are `key` and the keys below it.
pub proof fn below_next(key: Seq<u8>, held: Seq<u8>)
    ensures lex::before(held, key.push(0u8)) == (held == key || lex::before(held, key)),
{
    let end = key.push(0u8);
    let n = key.len() as int;
    if held == key {
        assert(lex::shared(held, end, n));
        assert(lex::smaller(held, end, n));
    }
    if lex::before(held, key) {
        let i = choose|i: int| #[trigger] lex::shared(held, key, i) && lex::smaller(held, key, i);
        assert(lex::shared(held, end, i));
        assert(lex::smaller(held, end, i));
    }
    if lex::before(held, end) {
        let i = choose|i: int| #[trigger] lex::shared(held, end, i) && lex::smaller(held, end, i);
        if i < n {
            assert(lex::shared(held, key, i));
            assert(lex::smaller(held, key, i));
        } else {
            assert(i == n && held.len() == n);
            assert(held =~= key);
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lex::before(a@, b@),
))]
pub fn precedes(a: &[u8], b: &[u8]) -> bool { matches!(lex_native::compare(a, b), Ordering::Less) }

/// Exclusive end of a single storage key, even when another id extends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == key@.push(0u8),
        forall|held: Seq<u8>| #[trigger] lex::before(held, out@) == (held == key@ || lex::before(held, key@)),
))]
pub fn after_row(key: &[u8]) -> Vec<u8> {
    let mut end = Vec::with_capacity(key.len().saturating_add(1));
    end.extend_from_slice(key);
    end.push(0);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(end@ =~= key@.push(0u8));
        assert forall|held: Seq<u8>| #[trigger] lex::before(held, end@)
            == (held == key@ || lex::before(held, key@)) by {
            below_next(key@, held);
        }
    }
    end
}

/// Whether a range ending at `lower_end` lies wholly below one starting at `upper_start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disjoint_spec(lower_end@.len() > 0, lex::before(upper_start@, lower_end@)),
))]
pub fn disjoint(lower_end: &[u8], upper_start: &[u8]) -> bool {
    lower_end.len() > 0 && !precedes(upper_start, lower_end)
}

/// How many bytes of a `units` entry its unit digest takes.
pub(crate) const DIGEST_BYTES: usize = 32;

/// The `units` entry of a unit on the row at storage key `key`: the unit's digest, then the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == digest@ + key@,
))]
pub(crate) fn unit_entry(digest: &[u8], key: &[u8]) -> Vec<u8> {
    let mut entry = Vec::with_capacity(digest.len().saturating_add(key.len()));
    entry.extend_from_slice(digest);
    entry.extend_from_slice(key);
    #[cfg(verus_keep_ghost)]
    proof! { assert(entry@ =~= digest@ + key@); }
    entry
}

/// The storage key of the row a `units` entry names: what follows the digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (entry@.len() > 32),
        out matches Some(key) ==> key@ == entry@.skip(32),
))]
pub(crate) fn entry_row(entry: &[u8]) -> Option<Vec<u8>> {
    if entry.len() <= DIGEST_BYTES { return None; }
    let mut key = Vec::with_capacity(entry.len() - DIGEST_BYTES);
    key.extend_from_slice(&entry[DIGEST_BYTES..entry.len()]);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= entry@.skip(32)); }
    Some(key)
}
