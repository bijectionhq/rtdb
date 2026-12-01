#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum LowerBound<T> {
    Included(T),
    Excluded(T),
}

pub(super) enum UpperBound<T> {
    Excluded(T),
    Unbounded,
}

#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures valid == !end_le_start,
))]
pub(super) fn range_nonempty(end_le_start: bool) -> bool {
    !end_le_start
}

#[cfg_attr(verus_keep_ghost, verus_spec(contained =>
    ensures contained == (ge_start && lt_end),
))]
pub(super) fn key_in_range(ge_start: bool, lt_end: bool) -> bool {
    ge_start && lt_end
}

#[cfg_attr(verus_keep_ghost, verus_spec(bounds =>
    ensures
        if reverse {
            bounds.0 == LowerBound::Included(start)
                && bounds.1 == match (if after_in_range { after } else { None }, end) {
                    (Some(key), _) => UpperBound::Excluded(key),
                    (None, Some(limit)) => UpperBound::Excluded(limit),
                    (None, None) => UpperBound::Unbounded,
                }
        } else {
            bounds.0 == match (if after_in_range { after } else { None }) {
                Some(key) => LowerBound::Excluded(key),
                None => LowerBound::Included(start),
            }
                && bounds.1 == match end {
                    Some(limit) => UpperBound::Excluded(limit),
                    None => UpperBound::Unbounded,
                }
        },
))]
pub(super) fn continuation_bounds<T>(
    start: T, end: Option<T>, after: Option<T>, after_in_range: bool, reverse: bool,
) -> (LowerBound<T>, UpperBound<T>) {
    let resume = if after_in_range { after } else { None };
    if reverse {
        let upper = match resume {
            Some(key) => UpperBound::Excluded(key),
            None => match end {
                Some(limit) => UpperBound::Excluded(limit),
                None => UpperBound::Unbounded,
            },
        };
        (LowerBound::Included(start), upper)
    } else {
        let lower = match resume {
            Some(key) => LowerBound::Excluded(key),
            None => LowerBound::Included(start),
        };
        let upper = match end {
            Some(limit) => UpperBound::Excluded(limit),
            None => UpperBound::Unbounded,
        };
        (lower, upper)
    }
}
