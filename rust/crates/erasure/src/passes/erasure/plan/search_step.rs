//! What an erase searches in a file beside the rows that its ledger entry names, and up to which version.
//!
//! A row that this passes over stays stored after the erase reported that it is done, so where a file is in doubt the answer is
//! to read it.
//!
//! Verus area `erase_search`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A version of a file that the head cannot show, so that the decision of the erase found no name for it: a restore undid it, or
/// it is of an earlier table of the name.
pub(super) open spec fn out_of_sight(undone: bool, version: u64, shown_from: u64) -> bool { undone || version < shown_from }

/// The search below `below` finds `version`. The last number stands for the whole file.
pub(super) open spec fn finds(below: Option<u64>, version: u64) -> bool {
    below matches Some(below) && (below == u64::MAX || version < below)
}

/// The versions of one line of history that the erase is ordered behind. `through` is the last version that the line shares with
/// the database of the erase, and `descends` says that the line is of a database that the erase reaches.
pub(super) open spec fn precedes(version: u64, position: u64, through: u64, descends: bool, reflected: Option<u64>) -> bool {
    if through >= position {
        version < position
    } else if !descends {
        version <= through
    } else {
        reflected matches Some(at) ==> version < at
    }
}

}

/// The version below which a file is searched by unit for versions that no entry names, `None` where it holds none. A file with
/// `undone` versions is searched whole. `first` is the earliest version in the file, and its table shows no row below
/// `shown_from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> undone || first < shown_from,
    forall|version: u64| first <= version && #[trigger] out_of_sight(undone, version, shown_from) ==> finds(out, version),
    !undone && shown_from < u64::MAX ==> forall|version: u64| #[trigger] finds(out, version) ==> version < shown_from,
))]
pub(super) fn searched_below(undone: bool, first: u64, shown_from: u64) -> Option<u64> {
    if undone { Some(u64::MAX) } else if first < shown_from { Some(shown_from) } else { None }
}

/// Whether the search below `below` keeps what it found at `version`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == finds(Some(below), version)))]
pub(super) fn is_below(version: u64, below: u64) -> bool { below == u64::MAX || version < below }

/// The version of a line below which every row is older than the erase at `position`.
///
/// A line that holds the erase's own version orders it there. One that the reached databases only inherit from gives them what
/// they share. One of a reached database orders it where that database reflected it, and where none is recorded, it will come
/// after every version that the line holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|version: u64| version < u64::MAX ==>
        (version < out <==> #[trigger] precedes(version, position, through, descends, reflected)),
))]
pub(super) fn ordered_below(position: u64, through: u64, descends: bool, reflected: Option<u64>) -> u64 {
    if through >= position { return position; }
    if !descends { return through + 1; }
    match reflected { Some(at) => at, None => u64::MAX }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum UnitSearch {
    Unconditional,
    CheckEvidence,
}

/// Posting files carry no evidence that could rule a unit out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Unconditional) == posting,
    (out is CheckEvidence) == !posting,
))]
pub(super) fn unit_search(posting: bool) -> UnitSearch {
    if posting { UnitSearch::Unconditional } else { UnitSearch::CheckEvidence }
}

/// A birth edge preserves exactly the versions present on both sides of the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= prefix, out <= cut, out == prefix || out == cut,
))]
pub(super) fn shared_prefix(prefix: u64, cut: u64) -> u64 {
    if cut < prefix { cut } else { prefix }
}

/// Absent protections impose no earlier read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= floor,
    pin matches Some(at) ==> out <= at,
    hold matches Some(at) ==> out <= at,
    out == floor || pin == Some(out) || hold == Some(out),
))]
pub(super) fn earliest_read(floor: i64, pin: Option<i64>, hold: Option<i64>) -> i64 {
    let first = match pin {
        Some(at) => if at < floor { at } else { floor },
        None => floor,
    };
    match hold {
        Some(at) => if at < first { at } else { first },
        None => first,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cuts_and_read_protections_only_shorten_the_bound() {
        assert_eq!(shared_prefix(u64::MAX, 7), 7);
        assert_eq!(shared_prefix(7, 9), 7);
        assert_eq!(earliest_read(3, None, None), 3);
        assert_eq!(earliest_read(3, Some(-2), Some(-1)), -2);
        assert_eq!(earliest_read(3, Some(4), Some(i64::MIN)), i64::MIN);
    }

    #[test]
    fn a_line_orders_the_erase_at_its_own_version_or_past_what_is_shared() {
        assert_eq!(ordered_below(9, 9, true, Some(4)), 9);
        assert_eq!(ordered_below(9, 6, false, None), 7);
        assert_eq!(ordered_below(9, 6, true, Some(12)), 12);
        assert_eq!(ordered_below(9, 6, true, None), u64::MAX);
    }

    #[test]
    fn a_search_finds_every_version_that_the_head_does_not_show() {
        assert_eq!(searched_below(false, 5, 5), None);
        assert_eq!(searched_below(false, 4, 5), Some(5));
        assert_eq!(searched_below(true, 9, 0), Some(u64::MAX));
        assert!(is_below(4, 5) && !is_below(5, 5) && is_below(u64::MAX, u64::MAX));
    }
}
