//! Reachability of the two fallback arms in a tagged codec.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn another_variant(count: usize) -> bool {
    count >= 2
}

pub(super) open spec fn unused_byte(count: usize) -> bool {
    count as int <= u8::MAX as int
}

}

/// A match on a single variant already covers every value of its type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == another_variant(count)))]
pub(super) fn needs_other_variant(count: usize) -> bool {
    count > 1
}

/// Distinct byte tags exhaust the reader only when every byte has an arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unused_byte(count)))]
pub(super) fn needs_unknown_tag(count: usize) -> bool {
    count < 256
}

/// Comparison wildcards and reader fallbacks have different exhaustiveness bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == another_variant(count), out.1 == unused_byte(count),
))]
pub(super) fn fallback_arms(count: usize) -> (bool, bool) {
    (needs_other_variant(count), needs_unknown_tag(count))
}
