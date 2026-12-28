//! Routing and overflow boundaries of the 256-bit series radix tree.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::bits::axiom_u8_leading_zeros};

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn agrees(left: Seq<u8>, right: Seq<u8>, end: int) -> bool {
    forall|i: int| 0 <= i < end ==> #[trigger] left[i] == right[i]
}

pub(super) open spec fn differs_at(left: Seq<u8>, right: Seq<u8>, at: int) -> bool {
    0 <= at < 32 && agrees(left, right, at) && left[at] != right[at]
}

pub(super) open spec fn mask(depth: u16) -> u8 {
    128u8 >> ((depth % 8) as u16)
}

pub(super) open spec fn descendant(prefix: u16, depth: u16, matches_prefix: bool) -> bool {
    prefix <= depth && matches_prefix
}

pub(super) open spec fn branch(depth: u16, canonical: bool) -> bool {
    depth < 256 && canonical
}

pub(super) open spec fn fork_at(batch: u16, prior: u16, shared: u16) -> int {
    if batch <= prior && batch <= shared { batch as int }
    else if prior <= shared { prior as int }
    else { shared as int }
}

pub(super) open spec fn directory(count: u64, pages: usize, limit: usize) -> bool {
    count > 0 && pages <= limit
}

pub(super) open spec fn continues(same: bool, held: usize, next: usize, limit: usize) -> bool {
    limit > 0 && same && held > 0 && next > 0 && held % limit == 0
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => agrees(left@, right@, 32),
        Some(at) => differs_at(left@, right@, at as int),
    },
))]
pub(super) fn first_difference(left: &[u8; 32], right: &[u8; 32]) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32, left@.len() == 32, right@.len() == 32,
            forall|i: int| 0 <= i < at ==> #[trigger] left@[i] == right@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        if left[at] != right[at] { return Some(at); }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < 32, zeros < 8,
    ensures
        out == 8 * at + zeros,
        out as int / 8 == at as int,
        out as int % 8 == zeros as int,
        out < 256,
))]
pub(super) fn split_bit(at: usize, zeros: u32) -> u16 {
    8 * at as u16 + zeros as u16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= 256,
        out == 256 <==> agrees(left@, right@, 32),
        out < 256 ==> differs_at(left@, right@, out as int / 8),
))]
pub(super) fn common(left: &[u8; 32], right: &[u8; 32]) -> u16 {
    match first_difference(left, right) {
        None => 256,
        Some(at) => {
            let (one, other) = (left[at], right[at]);
            let parted = one ^ other;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(parted != 0) by (bit_vector) requires parted == one ^ other, one != other;
                axiom_u8_leading_zeros(parted);
                assert(!agrees(left@, right@, 32));
            }
            split_bit(at, parted.leading_zeros())
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mask(depth),
))]
pub(super) fn branch_mask(depth: u16) -> u8 {
    128u8 >> (depth % 8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> depth < 256 && key@[depth as int / 8] & mask(depth) != 0,
))]
pub(super) fn bit(key: &[u8; 32], depth: u16) -> bool {
    depth < 256 && key[(depth / 8) as usize] & branch_mask(depth) != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fork_at(batch, prior, shared),
))]
pub(super) fn split_depth(batch: u16, prior: u16, shared: u16) -> u16 {
    let shorter = if batch < prior { batch } else { prior };
    if shorter < shared { shorter } else { shared }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> descendant(prefix, depth, matches_prefix),
))]
pub(super) fn covers(prefix: u16, depth: u16, matches_prefix: bool) -> bool {
    depth >= prefix && matches_prefix
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> branch(depth, canonical),
))]
pub(super) fn valid_branch(depth: u16, canonical: bool) -> bool {
    canonical && depth < 256
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> directory(count, pages, limit),
))]
pub(super) fn valid_directory(count: u64, pages: usize, limit: usize) -> bool {
    count != 0 && pages <= limit
}

/// Every part of a value directory names the same digest, byte length and total page count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_digest && first.0 == part.0 && first.1 == part.1,
))]
pub(super) fn same_directory_step(same_digest: bool, first: (u64, u64), part: (u64, u64)) -> bool {
    same_digest && first.0 == part.0 && first.1 == part.1
}

/// Reserve for the interior only after a full first page and a matching tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> pages == limit && same_digest && first.0 == tail.0 && first.1 == tail.1,
))]
pub(super) fn starts_directory_step(
    same_digest: bool, first: (u64, u64), tail: (u64, u64), pages: usize, limit: usize,
) -> bool {
    pages == limit && same_directory_step(same_digest, first, tail)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit > 0,
    ensures out <==> continues(same, held, next, limit),
))]
pub(super) fn extends_directory(same: bool, held: usize, next: usize, limit: usize) -> bool {
    same && held != 0 && held % limit == 0 && next != 0
}
