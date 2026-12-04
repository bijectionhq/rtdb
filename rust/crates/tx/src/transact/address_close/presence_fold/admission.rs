#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (members > 0 && offered == exact_deletes && all_deletes && actual as int == proposed as int),
))]
pub(super) fn exact_fold(members: usize, offered: usize, exact_deletes: usize, all_deletes: bool, actual: i128, proposed: i64) -> bool {
    members > 0 && offered == exact_deletes && all_deletes && actual == proposed as i128
}

pub(super) struct FoldedDeltaAdmission {
    pub(super) original: bool,
    pub(super) exact_membership: bool,
    pub(super) folded_through: bool,
    pub(super) exact_base: bool,
    pub(super) publication: u64,
    pub(super) first: u64,
    pub(super) folded: u64,
    pub(super) base: u64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (input.original && input.exact_membership && input.folded_through && input.exact_base
        && 0 < input.publication < input.folded && 0 < input.first <= input.folded <= input.base),
))]
pub(super) fn admits_folded_delta(input: FoldedDeltaAdmission) -> bool {
    let FoldedDeltaAdmission { original, exact_membership, folded_through, exact_base, publication, first, folded, base } = input;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folded_delta_requires_its_original_base() {
        let exact = FoldedDeltaAdmission {
            original: true, exact_membership: true, folded_through: true, exact_base: true,
            publication: 1, first: 2, folded: 3, base: 4,
        };
        assert!(!admits_folded_delta(FoldedDeltaAdmission { folded: 5, ..exact }));
        assert!(!admits_folded_delta(FoldedDeltaAdmission { exact_base: false, ..exact }));
        assert!(!admits_folded_delta(FoldedDeltaAdmission { original: false, ..exact }));
        assert!(admits_folded_delta(exact));
    }
}
