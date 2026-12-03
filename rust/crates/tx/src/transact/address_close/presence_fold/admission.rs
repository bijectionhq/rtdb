#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (members > 0 && offered == exact_deletes && all_deletes && actual as int == proposed as int),
))]
pub(super) fn exact_fold(members: usize, offered: usize, exact_deletes: usize, all_deletes: bool, actual: i128, proposed: i64) -> bool {
    members > 0 && offered == exact_deletes && all_deletes && actual == proposed as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (original && exact_membership && folded_through && exact_base
        && 0 < publication < folded && 0 < first <= folded <= base),
))]
pub(super) fn admits_folded_delta(original: bool, exact_membership: bool, folded_through: bool, exact_base: bool,
    publication: u64, first: u64, folded: u64, base: u64,
) -> bool {
    original && exact_membership && folded_through && exact_base
        && publication > 0 && publication < folded && first > 0 && first <= folded && folded <= base
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() <==> (i64::MIN as int <= count as int - removed <= i64::MAX as int),
    out matches Some(value) ==> value as int + removed == count,
))]
pub(super) fn corrected_count(count: i64, removed: i128) -> Option<i64> {
    let corrected = (count as i128).checked_sub(removed)?;
    if corrected < i64::MIN as i128 || corrected > i64::MAX as i128 { return None; }
    Some(corrected as i64)
}
