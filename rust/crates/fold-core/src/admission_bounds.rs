#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum SuffixVerdict {
    Exact,
    Trimmed,
    Inexact,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (floor > 0 && floor <= at && at <= head && through < at),
))]
pub(crate) fn published_in_evidence(floor: u64, head: u64, at: u64, through: u64) -> bool {
    floor > 0 && floor <= at && at <= head && through < at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (root_published@ == decoded@),
))]
pub(crate) fn fold_matches(root_published: &[u8; 32], decoded: &[u8; 32]) -> bool {
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= 32,
            forall|past: int| 0 <= past < index ==> #[trigger] root_published@[past] == decoded@[past],
        decreases 32 - index,
    ))]
    while index < 32 {
        if root_published[index] != decoded[index] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(root_published@[index as int] != decoded@[index as int]);
                assert(root_published@ != decoded@);
            }
            return false;
        }
        index += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(root_published@ =~= decoded@); }
    true
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn expected_suffix(
    through: u64, target: u64, floor: u64, range: Option<(u64, u64)>,
) -> SuffixVerdict {
    match range {
        None => if through == target { SuffixVerdict::Exact } else { SuffixVerdict::Inexact },
        Some((first, last)) => if target <= through {
            SuffixVerdict::Inexact
        } else if first < floor || through as int + 1 < floor as int {
            SuffixVerdict::Trimmed
        } else if first as int == through as int + 1 && last == target {
            SuffixVerdict::Exact
        } else {
            SuffixVerdict::Inexact
        },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expected_suffix(through, target, floor, range),
))]
pub(crate) fn suffix_verdict(
    through: u64,
    target: u64,
    floor: u64,
    range: Option<(u64, u64)>,
) -> SuffixVerdict {
    match range {
        None if target == through => SuffixVerdict::Exact,
        Some((first, last)) if target > through => {
            if first < floor || through + 1 < floor {
                SuffixVerdict::Trimmed
            } else if first == through + 1 && last == target {
                SuffixVerdict::Exact
            } else {
                SuffixVerdict::Inexact
            }
        }
        _ => SuffixVerdict::Inexact,
    }
}
