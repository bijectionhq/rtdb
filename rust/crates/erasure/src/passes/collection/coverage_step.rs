//! Disposal evidence precedence and ordering of inclusive coverage ranges.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Ending {
    Drop(u64),
    Other,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Lookup {
    Retirement,
    Resolved(Option<u64>),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn drop_position(ending: Option<Ending>) -> Option<u64> {
    match ending {
        Some(Ending::Drop(end)) => Some(end),
        None | Some(Ending::Other) => None,
    }
}

pub(crate) open spec fn recorded(end: u64, incident: Option<u64>) -> bool {
    incident == Some(end)
}

pub(crate) open spec fn in_order(a: (u64, u64), b: (u64, u64)) -> bool {
    a.0 < b.0 || (a.0 == b.0 && a.1 <= b.1)
}

pub(crate) open spec fn ordered_at(ranges: Seq<(u64, u64)>, i: int) -> bool {
    in_order(ranges[i - 1], ranges[i])
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !known,
))]
pub(super) fn needs_ending(known: bool) -> bool {
    !known
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == drop_position(ending),
))]
pub(super) fn drop_end(ending: Option<Ending>) -> Option<u64> {
    match ending {
        Some(Ending::Drop(end)) => Some(end),
        Some(Ending::Other) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match ending {
        None => Lookup::Retirement,
        Some(_) => Lookup::Resolved(drop_position(ending)),
    },
))]
pub(super) fn after_tombstone(ending: Option<Ending>) -> Lookup {
    match ending {
        None => Lookup::Retirement,
        Some(_) => Lookup::Resolved(drop_end(ending)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> recorded(end, incident),
))]
pub(super) fn incident_matches(end: u64, incident: Option<u64>) -> bool {
    match incident {
        Some(at) => at == end,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (inside && end > 0),
))]
pub(super) fn search_gaps(inside: bool, end: u64) -> bool {
    inside && end != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> in_order(left, right),
))]
pub(super) fn range_ordered(left: (u64, u64), right: (u64, u64)) -> bool {
    if left.0 == right.0 { left.1 <= right.1 } else { left.0 < right.0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exists|i: int| 1 <= i < ranges@.len() && !(#[trigger] ordered_at(ranges@, i))),
))]
pub(super) fn needs_sort(ranges: &[(u64, u64)]) -> bool {
    if ranges.len() < 2 { return false; }
    let mut i = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= i <= ranges@.len(),
            forall|j: int| 1 <= j < i ==> #[trigger] ordered_at(ranges@, j),
        decreases ranges@.len() - i,
    ))]
    while i < ranges.len() {
        if !range_ordered(ranges[i - 1], ranges[i]) {
            #[cfg(verus_keep_ghost)]
            proof! { if !ordered_at(ranges@, i as int) { assert(!ordered_at(ranges@, i as int)); } }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(super) fn has_gap(count: usize) -> bool {
    count != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_non_drop_tombstone_precludes_even_a_matching_retirement() {
        assert!(matches!(after_tombstone(Some(Ending::Other)), Lookup::Resolved(None)));
        assert!(matches!(after_tombstone(Some(Ending::Drop(0))), Lookup::Resolved(Some(0))));
        assert!(matches!(after_tombstone(None), Lookup::Retirement));
        assert_eq!(drop_end(None), None);
        assert_eq!(drop_end(Some(Ending::Other)), None);
        assert_eq!(drop_end(Some(Ending::Drop(u64::MAX))), Some(u64::MAX));
    }

    #[test]
    fn neither_an_absent_incident_nor_a_neighboring_drop_excuses_a_gap() {
        assert!(needs_ending(false));
        assert!(!needs_ending(true));
        assert!(!incident_matches(0, None));
        assert!(!incident_matches(7, Some(6)));
        assert!(!incident_matches(7, Some(8)));
        assert!(incident_matches(7, Some(7)));
    }
}
