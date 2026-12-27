//! Regional partner admission before exposure, writer wake and genesis confirmation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: loss_view
pub(crate) enum BirthCheck {
    Mismatch,
    Immutable,
    Admit,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: loss_view = RTDB.System.RegionLoss.wholeSource
pub open spec fn whole_source_spec(source: u128, image: u128, replacement: u128, point: u128, filtered: bool) -> bool {
    source == image && source == point && replacement != 0 && replacement != source && !filtered
}

// lean-link: loss_view = RTDB.System.RegionLoss.birthCheck
pub(crate) open spec fn birth_check_spec(
    whole: bool, bound: bool, cut: bool, family: bool, since: i64, cut_time: i64, immutable: bool,
) -> BirthCheck {
    if whole && bound && cut && family && since == cut_time {
        if immutable { BirthCheck::Immutable } else { BirthCheck::Admit }
    } else { BirthCheck::Mismatch }
}

// lean-link: loss_view = RTDB.System.RegionLoss.siblingEnd
pub open spec fn sibling_end_spec(founder: u128, candidate: u128, held: i64, expires: i64) -> i64 {
    if founder == candidate && held < expires { expires } else { held }
}

pub open spec fn permitted(spent: bool, release: bool) -> bool { spent == release }
pub open spec fn first(base: u64, empty: bool) -> bool { base == 1 && empty }
pub open spec fn initial(database: bool, base: u64, empty: bool) -> bool {
    database && first(base, empty)
}
pub open spec fn belongs(founder: u128, actual: u128) -> bool { actual == founder }

// lean-link: loss_view = RTDB.System.RegionLoss.destinationMatches
pub open spec fn destination_spec(cell: bool, region: bool) -> bool {
    region && cell
}

// lean-link: loss_view = RTDB.System.RegionLoss.freshReplacement
pub open spec fn replacement_spec(database: u128, named: bool) -> bool {
    database != 0 && !named
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (permitted(spent, release)),
))]
pub(crate) fn may_act(spent: bool, release: bool) -> bool {
    spent == release
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> destination_spec(cell, region), out <==> (cell && region),
))]
pub(crate) fn destination(cell: bool, region: bool) -> bool {
    cell && region
}

/// A lost database still occupies its identifier even when its cut was unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> replacement_spec(database, named),
))]
pub(crate) fn fresh_replacement(database: u128, named: bool) -> bool {
    !named && database != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> belongs(founder, lineage),
))]
pub(crate) fn lineage_matches(founder: u128, lineage: u128) -> bool {
    founder == lineage
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (root == Some(founder)),
))]
pub(crate) fn has_root(founder: u128, root: Option<u128>) -> bool {
    match root {
        Some(id) => lineage_matches(founder, id),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (root && empty),
))]
pub(crate) fn parked(root: bool, empty: bool) -> bool {
    root && empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first(base, empty),
))]
pub(crate) fn first_segment(base: u64, empty: bool) -> bool {
    base == 1 && empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> initial(database, base, empty),
))]
pub(crate) fn initial_head(database: bool, base: u64, empty: bool) -> bool {
    database && first_segment(base, empty)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database && empty && fork),
))]
pub(crate) fn genesis_matches(database: bool, empty: bool, fork: bool) -> bool {
    database && empty && fork
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matches && opened),
))]
pub(crate) fn opens_import(matches: bool, opened: bool) -> bool {
    matches && opened
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if admitted { None } else { Some(ended) },
))]
pub(crate) fn image_access(admitted: bool, ended: bool) -> Option<bool> {
    if admitted { None } else { Some(ended) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> whole_source_spec(source, image, replacement, point, filtered),
))]
pub(crate) fn whole_source(source: u128, image: u128, replacement: u128, point: u128, filtered: bool) -> bool {
    if filtered || replacement == 0 || replacement == source { return false; }
    image == source && point == source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == birth_check_spec(whole, bound, cut, family, since, cut_time, immutable),
        out is Admit <==> whole && bound && cut && family && since == cut_time && !immutable,
))]
pub(crate) fn birth_check(
    whole: bool, bound: bool, cut: bool, family: bool, since: i64, cut_time: i64, immutable: bool,
) -> BirthCheck {
    if !whole || !bound || !cut || !family || since != cut_time { return BirthCheck::Mismatch; }
    if immutable { return BirthCheck::Immutable; }
    BirthCheck::Admit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sibling_end_spec(founder, candidate, held, expires),
        held <= out,
        founder == candidate ==> expires <= out,
        founder != candidate ==> out == held,
))]
pub(crate) fn sibling_end(founder: u128, candidate: u128, held: i64, expires: i64) -> i64 {
    if founder != candidate || expires <= held { held } else { expires }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_whole_source_can_bear_a_distinct_replacement() {
        assert!(whole_source(1, 1, 2, 1, false));
        assert!(!whole_source(1, 1, 1, 1, false));
        assert!(!whole_source(1, 1, 0, 1, false));
        assert!(!whole_source(1, 1, 2, 1, true));
        assert!(!whole_source(1, 2, 2, 1, false));
        assert!(!whole_source(1, 1, 2, 2, false));
    }

    #[test]
    fn binding_faults_precede_the_immutable_lineage_refusal() {
        assert!(matches!(birth_check(true, true, true, true, 4, 4, false), BirthCheck::Admit));
        assert!(matches!(birth_check(true, true, true, true, 4, 4, true), BirthCheck::Immutable));
        assert!(matches!(birth_check(true, true, true, true, 4, 5, true), BirthCheck::Mismatch));
        assert!(matches!(birth_check(true, true, true, false, 4, 4, true), BirthCheck::Mismatch));
        assert!(matches!(birth_check(true, true, false, true, 4, 4, false), BirthCheck::Mismatch));
        assert!(matches!(birth_check(true, false, true, true, 4, 4, false), BirthCheck::Mismatch));
        assert!(matches!(birth_check(false, true, true, true, 4, 4, false), BirthCheck::Mismatch));
    }

    #[test]
    fn only_a_later_sibling_extends_the_family_window() {
        assert_eq!(sibling_end(1, 2, i64::MIN, i64::MAX), i64::MIN);
        assert_eq!(sibling_end(1, 1, i64::MIN, i64::MAX), i64::MAX);
        assert_eq!(sibling_end(1, 1, -3, -4), -3);
        assert_eq!(sibling_end(1, 1, -3, -3), -3);
    }
}
