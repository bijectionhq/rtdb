// What an erase may rest on when it leaves a version out of its search.
use crate::search_step::{is_below, ordered_below, out_of_sight, precedes, searched_below};
use vstd::prelude::*;

verus! {

/// ERASE-SEARCH-1: a version that the head does not show, so that no entry names it, is searched for and kept once it is found.
fn a_version_out_of_sight_is_found(undone: bool, first: u64, shown_from: u64, version: u64)
    requires first <= version, out_of_sight(undone, version, shown_from),
{
    let below = searched_below(undone, first, shown_from);
    assert(below is Some);
    if let Some(below) = below {
        let kept = is_below(version, below);
        assert(kept);
    }
}

/// ERASE-SEARCH-2: on a line that a reached database only inherits from, everything that it shares is older than the erase, and
/// nothing past it is.
fn what_is_inherited_is_older(position: u64, through: u64, version: u64)
    requires through < position, version < u64::MAX,
{
    let below = ordered_below(position, through, false, None);
    assert(precedes(version, position, through, false, None) <==> version <= through);
    assert(version < below <==> version <= through);
}

/// ERASE-SEARCH-3: where nobody recorded yet that a reached database reflects the erase, each version of its line is older.
fn an_erase_that_is_not_reflected_comes_last(position: u64, through: u64, version: u64)
    requires through < position, version < u64::MAX,
{
    let below = ordered_below(position, through, true, None);
    assert(precedes(version, position, through, true, None));
    assert(version < below);
}

}
