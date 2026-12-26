//! How the wire form of the segment index states ascending numbers and names, and what a descriptor offers the index.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The number `gap` states after `previous`.
pub(super) open spec fn after(previous: Option<u64>, gap: u64) -> int {
    match previous { None => gap as int, Some(held) => held + 1 + gap }
}

/// Both names have the same first `n` bytes.
pub(super) open spec fn same_front(held: Seq<u8>, next: Seq<u8>, n: int) -> bool {
    forall|at: int| 0 <= at < n ==> #[trigger] held[at] == next[at]
}

pub(super) open spec fn ascending(held: Seq<u8>, next: Seq<u8>) -> bool {
    exists|at: int| 0 <= at < 32 && #[trigger] same_front(held, next, at) && held[at] < next[at]
}
}

/// What the wire form states for `number` after `previous`: their distance less one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires previous matches Some(held) ==> held < number,
    ensures after(previous, out) == number,
))]
pub(super) fn gap_after(previous: Option<u64>, number: u64) -> u64 {
    match previous {
        None => number,
        Some(held) => number - held - 1,
    }
}

/// The number that `gap` states after `previous`. `None` past every number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(number) => number as int == after(previous, gap),
        None => after(previous, gap) > u64::MAX,
    },
))]
pub(super) fn number_after(previous: Option<u64>, gap: u64) -> Option<u64> {
    match previous {
        None => Some(gap),
        Some(held) => match held.checked_add(1) {
            Some(next) => next.checked_add(gap),
            None => None,
        },
    }
}

/// Whether an object space comes after the one before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ascending(held@, next@),
))]
pub(super) fn space_ascends(held: &[u8; 32], next: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            same_front(held@, next@, at as int),
        decreases 32 - at,
    ))]
    while at < 32 {
        if held[at] != next[at] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|k: int| 0 <= k < 32 && #[trigger] same_front(held@, next@, k) && held@[k] < next@[k]
                    implies held@[at as int] < next@[at as int] by {
                    if k < at { assert(held@[k] == next@[k]); }
                    if k > at { assert(held@[at as int] == next@[at as int]); }
                }
            }
            return held[at] < next[at];
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|k: int| 0 <= k < 32 && #[trigger] same_front(held@, next@, k) implies held@[k] >= next@[k] by {
            assert(held@[k] == next@[k]);
        }
    }
    false
}

/// Whether the bytes begin with the name and version of this form, `RSI1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (bytes@.len() >= 4 && bytes@[0] == 82 && bytes@[1] == 83 && bytes@[2] == 73 && bytes@[3] == 49),
))]
pub(super) fn begins_with_magic(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && bytes[0] == 82 && bytes[1] == 83 && bytes[2] == 73 && bytes[3] == 49
}

/// Whether a file holds no unit at all: it has a filter, and no unit passes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> blank == Some(true),
))]
pub(super) fn is_known_empty(blank: Option<bool>) -> bool {
    match blank {
        Some(nothing) => nothing,
        None => false,
    }
}

/// Whether a file without an exact set may hold a unit that was asked for. `passes` is the answer of its filter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match passes { Some(hit) => hit, None => asked },
))]
pub(super) fn may_hold_unit(passes: Option<bool>, asked: bool) -> bool {
    match passes {
        Some(hit) => hit,
        None => asked,
    }
}

/// Whether two descriptors offer the same: the same set of the same count, and where there is none, the same filter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_set && same_count && (has_set || same_filter)),
))]
pub(super) fn same_offer(same_set: bool, same_count: bool, has_set: bool, same_filter: bool) -> bool {
    same_set && same_count && (has_set || same_filter)
}

/// The segments of one more object space.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if total + more > u128::MAX { u128::MAX as int } else { total + more },
))]
pub(super) fn grown_count(total: u128, more: u128) -> u128 {
    if total > u128::MAX - more { u128::MAX } else { total + more }
}
