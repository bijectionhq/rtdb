//! The prefix laws a store grant's scope is admitted by: the one definition,
//! with no imports outside `core` and `alloc`.
//!
//! A prefix `p` covers exactly the keys that start with it, which is the
//! half-open range `[p, successor(p))` in byte order (`successor: None` is
//! unbounded: `p` is all `0xff`).
//!
//! EVERY VERUS ANNOTATION IS `cfg`-GATED ON `verus_keep_ghost`: an ordinary
//! build gains no dependency and no code.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn has_prefix_spec(key: Seq<u8>, prefix: Seq<u8>) -> bool {
    prefix.len() <= key.len() && key.take(prefix.len() as int) =~= prefix
}

pub open spec fn lex_le_spec(a: Seq<u8>, b: Seq<u8>) -> bool
    decreases a.len(),
{
    if a.len() == 0 {
        true
    } else if b.len() == 0 {
        false
    } else if a[0] < b[0] {
        true
    } else if a[0] > b[0] {
        false
    } else {
        lex_le_spec(a.skip(1), b.skip(1))
    }
}

pub open spec fn all_ff_from(prefix: Seq<u8>, start: int) -> bool {
    forall|i: int| start <= i < prefix.len() ==> prefix[i] == 0xffu8
}

pub open spec fn is_successor_spec(prefix: Seq<u8>, next: Seq<u8>) -> bool {
    1 <= next.len() <= prefix.len()
        && prefix[next.len() - 1] < 0xffu8
        && next[next.len() - 1] == (prefix[next.len() - 1] + 1) as u8
        && next.take(next.len() - 1) =~= prefix.take(next.len() - 1)
        && all_ff_from(prefix, next.len() as int)
}

pub open spec fn names_partition_spec(prefix: Seq<u8>) -> bool {
    prefix.len() >= 2 && (prefix.len() - 2) >= ((prefix[0] as int) * 256 + (prefix[1] as int))
}

pub open spec fn write_within_spec(prefix: Seq<u8>, key: Seq<u8>, stamp: Option<u32>) -> bool {
    has_prefix_spec(key, prefix)
        && match stamp {
            Some(offset) => (offset as int) >= prefix.len(),
            None => true,
        }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == has_prefix_spec(key@, prefix@)))]
fn starts_with_bytes(key: &[u8], prefix: &[u8]) -> bool {
    if key.len() < prefix.len() {
        return false;
    }
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        i <= prefix@.len(),
        prefix@.len() <= key@.len(),
        forall|j: int| 0 <= j < i ==> key@[j] == prefix@[j],
        decreases prefix@.len() - i,
    ))]
    while i < prefix.len() {
        if key[i] != prefix[i] {
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(key@.take(prefix@.len() as int) =~= prefix@);
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex_le_spec(a@, b@)))]
fn le_bytes(a: &[u8], b: &[u8]) -> bool {
    let min_len = if a.len() < b.len() { a.len() } else { b.len() };
    let mut i: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(a@.skip(0) =~= a@);
        assert(b@.skip(0) =~= b@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        i <= min_len,
        min_len == if a@.len() < b@.len() { a@.len() } else { b@.len() },
        forall|j: int| 0 <= j < i ==> a@[j] == b@[j],
        lex_le_spec(a@, b@) == lex_le_spec(a@.skip(i as int), b@.skip(i as int)),
        decreases min_len - i,
    ))]
    while i < min_len {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(a@.skip(i as int)[0] == a@[i as int]);
            assert(b@.skip(i as int)[0] == b@[i as int]);
            assert(a@.skip(i as int).skip(1) =~= a@.skip((i + 1) as int));
            assert(b@.skip(i as int).skip(1) =~= b@.skip((i + 1) as int));
        }
        if a[i] < b[i] {
            return true;
        }
        if a[i] > b[i] {
            return false;
        }
        i += 1;
    }
    a.len() <= b.len()
}

/// The first key after every key that starts with `prefix`: `prefix` without
/// its trailing `0xff` bytes, its last byte raised by one. `None` when every
/// byte is `0xff` (every key at or above `prefix` starts with it).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> all_ff_from(prefix@, 0),
    out matches Some(next) ==> (
        1 <= next@.len() <= prefix@.len()
        && prefix@[next@.len() - 1] < 0xffu8
        && next@[next@.len() - 1] == (prefix@[next@.len() - 1] + 1) as u8
        && next@.take(next@.len() - 1) =~= prefix@.take(next@.len() - 1)
        && all_ff_from(prefix@, next@.len() as int)
    ),
))]
pub(crate) fn successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut idx = prefix.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        idx <= prefix@.len(),
        all_ff_from(prefix@, idx as int),
        decreases idx,
    ))]
    while idx > 0 {
        idx -= 1;
        if prefix[idx] != 0xff {
            let mut next = Vec::with_capacity(idx + 1);
            let mut j: usize = 0;
            #[cfg_attr(verus_keep_ghost, verus_spec(invariant
                j <= idx,
                idx < prefix@.len(),
                next@.len() == j,
                forall|k: int| 0 <= k < j ==> next@[k] == prefix@[k],
                decreases idx - j,
            ))]
            while j < idx {
                next.push(prefix[j]);
                j += 1;
            }
            next.push(prefix[idx] + 1);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(next@.take(next@.len() - 1) =~= prefix@.take(next@.len() - 1));
            }
            return Some(next);
        }
    }
    None
}

/// Whether every key of `[start, end)` starts with `prefix`: `start` does,
/// and `end` lies at or below the prefix's successor. An unbounded `end`
/// stays under `prefix` only when it has no successor.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted => ensures
    admitted ==> has_prefix_spec(start@, prefix@),
    (!has_prefix_spec(start@, prefix@)) ==> !admitted,
    (end is None && !all_ff_from(prefix@, 0)) ==> !admitted,
    end matches Some(e) ==> (has_prefix_spec(start@, prefix@) && !all_ff_from(prefix@, 0)) ==>
        (admitted <==> exists|next: Seq<u8>| is_successor_spec(prefix@, next) && lex_le_spec(e@, next)),
))]
pub(crate) fn range_within(prefix: &[u8], start: &[u8], end: Option<&[u8]>) -> bool {
    if !starts_with_bytes(start, prefix) {
        return false;
    }
    match (successor(prefix), end) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(next), Some(end)) => {
            let res = le_bytes(end, next.as_slice());
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(is_successor_spec(prefix@, next@));
                assert forall|other: Seq<u8>| is_successor_spec(prefix@, other) implies other =~= next@ by {
                    if other.len() < next@.len() {
                        assert(prefix@[next@.len() - 1] == 0xffu8);
                    } else if next@.len() < other.len() {
                        assert(prefix@[other.len() - 1] == 0xffu8);
                    }
                    assert(other.len() == next@.len());
                    assert forall|k: int| 0 <= k < next@.len() implies other[k] == next@[k] by {
                        if k < next@.len() - 1 {
                            assert(other[k] == other.take(next@.len() - 1)[k]);
                            assert(next@[k] == next@.take(next@.len() - 1)[k]);
                        }
                    };
                };
            }
            res
        },
    }
}

/// Whether a write of `key` lies under `prefix` once the store fills its
/// stamp: the key starts with `prefix` and the 16-byte placeholder at
/// `stamp` begins at or past the prefix's end, so the filled bytes never
/// touch it.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted => ensures
    admitted == write_within_spec(prefix@, key@, stamp),
))]
pub(crate) fn write_within(prefix: &[u8], key: &[u8], stamp: Option<u32>) -> bool {
    if !starts_with_bytes(key, prefix) {
        return false;
    }
    match stamp {
        Some(offset) => (offset as usize) >= prefix.len(),
        None => true,
    }
}

/// Whether `prefix` starts with one whole partition prefix: a big-endian
/// `u16` length, then that many bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(valid => ensures
    valid == names_partition_spec(prefix@),
))]
pub(crate) fn names_partition(prefix: &[u8]) -> bool {
    if prefix.len() < 2 {
        return false;
    }
    let len = ((prefix[0] as usize) << 8usize) | (prefix[1] as usize);
    #[cfg(verus_keep_ghost)]
    proof! {
        let hi: usize = prefix@[0] as usize;
        let lo: usize = prefix@[1] as usize;
        assert(((hi << 8usize) | lo) == hi * 256 + lo) by (bit_vector)
            requires hi < 256, lo < 256;
    }
    prefix.len() - 2 >= len
}
