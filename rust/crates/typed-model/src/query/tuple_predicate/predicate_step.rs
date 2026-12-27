//! What the check and the test of a tuple predicate decide from counts, depths and truths.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn one_more(count: usize) -> int {
    if count == usize::MAX { usize::MAX as int } else { count + 1 }
}
}

/// Whether a term at `depth` lies within the deepest nesting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> depth <= most))]
pub(super) fn within_depth(depth: usize, most: usize) -> bool {
    depth <= most
}

/// The number of terms with one more, which no overflow brings back into bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_more(terms)))]
pub(super) fn counted(terms: usize) -> usize {
    if terms == usize::MAX { usize::MAX } else { terms + 1 }
}

/// Whether a predicate may hold `terms` terms.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> terms <= most))]
pub(super) fn within_terms(terms: usize, most: usize) -> bool {
    terms <= most
}

/// The depth of the terms below one at `depth`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_more(depth)))]
pub(super) fn nested_depth(depth: usize) -> usize {
    if depth < usize::MAX { depth + 1 } else { depth }
}

/// Whether a constant is refused as the right side of a comparison: it has no order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !comparable))]
pub(super) fn refuses_constant(comparable: bool) -> bool {
    !comparable
}

/// Whether every tuple passes without a test: the predicate is a conjunction, given by its number of terms, and has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> conjuncts == Some(0usize)))]
pub(super) fn is_trivial(conjuncts: Option<usize>) -> bool {
    match conjuncts {
        Some(terms) => terms == 0,
        None => false,
    }
}

/// Whether a truth keeps the tuple. An unknown one drops it, as a false one does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> truth == Some(true)))]
pub(super) fn keeps(truth: Option<bool>) -> bool {
    match truth {
        Some(held) => held,
        None => false,
    }
}

/// Whether a comparison can fail for a tuple: the kinds of its two sides do not promise an order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !compares))]
pub(super) fn comparison_fails(compares: bool) -> bool {
    !compares
}
