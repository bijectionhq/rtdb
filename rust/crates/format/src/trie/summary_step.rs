#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Bounds<T> {
    pub lower: T,
    pub upper: T,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct BoundsSummary {
    pub iid: Bounds<u128>,
    pub valid_from: Bounds<i64>,
    pub valid_to: Bounds<i64>,
    pub system_from: Bounds<i64>,
    pub positions: Option<Bounds<u64>>,
    pub recency: Option<Bounds<i64>>,
    pub may_hold_erase: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: page_summary = RTDB.Repr.Summary.lowerBound
    pub open spec fn minimum_bound(left: int, right: int) -> int {
        if left <= right { left } else { right }
    }

    // lean-link: page_summary = RTDB.Repr.Summary.upperBound
    pub open spec fn maximum_bound(left: int, right: int) -> int {
        if left <= right { right } else { left }
    }

    // lean-link: page_summary = RTDB.Repr.Summary.includesPositionRange
    pub open spec fn range_position_covers(outer_lo: nat, outer_hi: nat, inner_lo: nat, inner_hi: nat) -> bool {
        outer_lo <= inner_lo && inner_hi <= outer_hi
    }

    pub open spec fn covers_time(outer: Bounds<i64>, inner: Bounds<i64>) -> bool {
        outer.lower <= inner.lower && inner.upper <= outer.upper
    }

    pub open spec fn covers_iid(outer: Bounds<u128>, inner: Bounds<u128>) -> bool {
        outer.lower <= inner.lower && inner.upper <= outer.upper
    }

    pub open spec fn covers_position(outer: Bounds<u64>, inner: Bounds<u64>) -> bool {
        range_position_covers(outer.lower as nat, outer.upper as nat, inner.lower as nat, inner.upper as nat)
    }

    pub open spec fn covers_optional_position(outer: Option<Bounds<u64>>, inner: Option<Bounds<u64>>) -> bool {
        match (outer, inner) {
            (None, _) => true,
            (Some(outer), Some(inner)) => covers_position(outer, inner),
            (Some(_), None) => false,
        }
    }

    pub open spec fn covers_recency(outer: Option<Bounds<i64>>, inner: Option<Bounds<i64>>) -> bool {
        match (outer, inner) {
            (None, _) => true,
            (Some(outer), Some(inner)) => covers_time(outer, inner),
            (Some(_), None) => false,
        }
    }

    pub open spec fn covers(outer: BoundsSummary, inner: BoundsSummary) -> bool {
        &&& covers_iid(outer.iid, inner.iid)
        &&& covers_time(outer.valid_from, inner.valid_from)
        &&& covers_time(outer.valid_to, inner.valid_to)
        &&& covers_time(outer.system_from, inner.system_from)
        &&& covers_optional_position(outer.positions, inner.positions)
        &&& covers_recency(outer.recency, inner.recency)
        &&& (inner.may_hold_erase ==> outer.may_hold_erase)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        covers_time(result, left), covers_time(result, right),
        result.lower as int == minimum_bound(left.lower as int, right.lower as int),
        result.upper as int == maximum_bound(left.upper as int, right.upper as int),
))]
fn join_time(left: Bounds<i64>, right: Bounds<i64>) -> Bounds<i64> {
    Bounds {
        lower: if left.lower <= right.lower {
            left.lower
        } else {
            right.lower
        },
        upper: if left.upper >= right.upper {
            left.upper
        } else {
            right.upper
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures
        covers_iid(result, left), covers_iid(result, right),
        result.lower as int == minimum_bound(left.lower as int, right.lower as int),
        result.upper as int == maximum_bound(left.upper as int, right.upper as int),
))]
fn join_iid(left: Bounds<u128>, right: Bounds<u128>) -> Bounds<u128> {
    Bounds {
        lower: if left.lower <= right.lower {
            left.lower
        } else {
            right.lower
        },
        upper: if left.upper >= right.upper {
            left.upper
        } else {
            right.upper
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures covers_position(result, left), covers_position(result, right),
))]
pub(crate) fn join_position(left: Bounds<u64>, right: Bounds<u64>) -> Bounds<u64> {
    Bounds {
        lower: if left.lower <= right.lower {
            left.lower
        } else {
            right.lower
        },
        upper: if left.upper >= right.upper {
            left.upper
        } else {
            right.upper
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(result =>
    ensures covers(result, left), covers(result, right),
))]
pub fn join_summary(left: BoundsSummary, right: BoundsSummary) -> BoundsSummary {
    let positions = match (left.positions, right.positions) {
        (Some(left), Some(right)) => Some(join_position(left, right)),
        (None, _) | (_, None) => None,
    };
    let recency = match (left.recency, right.recency) {
        (Some(left), Some(right)) => Some(join_time(left, right)),
        _ => None,
    };
    BoundsSummary {
        iid: join_iid(left.iid, right.iid),
        valid_from: join_time(left.valid_from, right.valid_from),
        valid_to: join_time(left.valid_to, right.valid_to),
        system_from: join_time(left.system_from, right.system_from),
        positions,
        recency,
        may_hold_erase: left.may_hold_erase || right.may_hold_erase,
    }
}
