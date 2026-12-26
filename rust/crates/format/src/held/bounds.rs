//! A summary can exclude a page only on evidence of absence or separation.

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The values of one kind that a page's summary covers, as far as the summary knows them.
///
/// A reader may skip the page only if no covered value can satisfy its predicate under the engine's own comparison.
/// `Unbounded` therefore excludes nothing: a missing bound is not evidence that the values are missing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Held<B> {
    /// The summary records that no value of the kind exists.
    Absent,
    /// Values of the kind may exist and nothing bounds them.
    Unbounded,
    /// Every value of the kind lies between the two, both included.
    Within(B, B),
}

/// Compare one end of the page with the opposite end of the requested range.
/// Neither a missing limit nor an unordered comparison can separate the two.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Limit {
    Unbounded,
    Included(Option<Ordering>),
    Excluded(Option<Ordering>),
}

/// The low endpoint was compared with the upper limit, the high endpoint with the lower.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    bounds is Absent ==> !out,
    bounds is Unbounded ==> out,
    bounds matches Held::Within(upper, lower) ==> out == permits(lower, upper),
))]
pub(super) fn overlaps(bounds: Held<Limit>) -> bool {
    let (upper, lower) = match bounds {
        Held::Absent => return false,
        Held::Unbounded => return true,
        Held::Within(upper, lower) => (upper, lower),
    };
    let below = match lower {
        Limit::Unbounded => false,
        Limit::Included(order) => matches!(order, Some(Ordering::Less)),
        Limit::Excluded(order) => matches!(order, Some(Ordering::Less | Ordering::Equal)),
    };
    let above = match upper {
        Limit::Unbounded => false,
        Limit::Included(order) => matches!(order, Some(Ordering::Greater)),
        Limit::Excluded(order) => matches!(order, Some(Ordering::Greater | Ordering::Equal)),
    };
    !(below || above)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn permits(lower: Limit, upper: Limit) -> bool {
    (match lower {
        Limit::Unbounded => true,
        Limit::Included(order) => order != Some(Ordering::Less),
        Limit::Excluded(order) => order is None || order == Some(Ordering::Greater),
    }) && (match upper {
        Limit::Unbounded => true,
        Limit::Included(order) => order != Some(Ordering::Greater),
        Limit::Excluded(order) => order is None || order == Some(Ordering::Less),
    })
}
}
