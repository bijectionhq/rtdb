//! A row whose time a read looks for keeps its page from being passed over.

use crate::page_instants::{enclosed, within, LeafTimes};
use crate::page_times::{Held, PageTimes};
use crate::reach_step::{a_shown_version_is_read, may_show};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// PAGE-INSTANTS-1: `valid_from`, `valid_to` and `system_from` are the times of the rows of one page, as the page stores them.
/// Where the writer admits the bounds, a page that holds a row valid somewhere in `[from, to)` is read for that window, and
/// one that holds a row of the system time `than` or a later one is read for that time. It holds for any bounds, however
/// their stored form rounds.
fn a_row_that_is_looked_for_keeps_its_page(
    valid_from: &[i64], valid_to: &[i64], system_from: &[i64],
    from_bound: Option<Timestamp>, to_bound: Option<Timestamp>, system_bound: Option<Timestamp>,
    from: i64, to: i64, than: Timestamp,
) -> (out: Option<(bool, bool)>)
    requires
        valid_from@.len() == valid_to@.len(),
        valid_from@.len() == system_from@.len(),
        from < to,
    ensures
        match out {
            None => true,
            Some((meets, reaches)) => forall|row: int| 0 <= row < valid_from@.len() ==> {
                &&& #[trigger] valid_from@[row] < to && from < valid_to@[row] ==> meets
                &&& than.0 <= system_from@[row] ==> reaches
            },
        },
{
    if !enclosed(from_bound, None, valid_from) || !enclosed(None, to_bound, valid_to) || !enclosed(None, system_bound, system_from) {
        return None;
    }
    let valid = match (from_bound, to_bound) { (Some(from), Some(to)) => Some((from, to)), _ => None };
    let page = PageTimes { min_system_from: None, max_system_from: system_bound, valid };
    let meets = page.may_meet(from, to);
    let reaches = page.may_reach(than);
    proof {
        assert forall|row: int| 0 <= row < valid_from@.len() implies {
            &&& #[trigger] valid_from@[row] < to && from < valid_to@[row] ==> meets
            &&& than.0 <= system_from@[row] ==> reaches
        } by {
            let held = Held { system_from: system_from@[row] as int, valid_from: valid_from@[row] as int, valid_to: valid_to@[row] as int };
            assert(within(from_bound, None, valid_from@[row]));
            assert(within(None, to_bound, valid_to@[row]));
            assert(within(None, system_bound, system_from@[row]));
            assert(page.encloses(held));
        }
    }
    Some((meets, reaches))
}

/// PAGE-INSTANTS-2: a row of which a rewrite tells nothing was passed over by no read. `leaf` is what the file records, whichever
/// build wrote it, and the reader takes the same bounds from it.
fn a_row_that_a_rewrite_admits_was_never_passed_over(
    leaf: LeafTimes, valid_from: Timestamp, valid_to: Timestamp, system_from: Timestamp, from: i64, to: i64, than: Timestamp,
) -> (out: (bool, bool, bool))
    requires from < to,
    ensures
        out.0 && valid_from.0 < to && from < valid_to.0 ==> out.1,
        out.0 && than.0 <= system_from.0 ==> out.2,
{
    let admitted = leaf.hold(valid_from, valid_to, system_from);
    let valid = match (leaf.least_valid_from, leaf.most_valid_to) { (Some(from), Some(to)) => Some((from, to)), _ => None };
    let page = PageTimes { min_system_from: None, max_system_from: leaf.most_system_from, valid };
    let meets = page.may_meet(from, to);
    let reaches = page.may_reach(than);
    proof {
        let held = Held { system_from: system_from.0 as int, valid_from: valid_from.0 as int, valid_to: valid_to.0 as int };
        if admitted { assert(page.encloses(held)); }
    }
    (admitted, meets, reaches)
}

/// A row that is valid from `first` until `last` and starts at `start` is current at one valid and one system time that the
/// read asks for, though another row closes it at `closed`.
pub open spec fn shown(
    first: i64, last: i64, start: i64, closed: int, valid: int, system: int, read_valid: (i64, i64), read_system: (i64, i64),
) -> bool {
    &&& first <= valid < last && start <= system < closed
    &&& read_valid.0 <= valid < read_valid.1 && read_system.0 <= system < read_system.1
}

/// PAGE-INSTANTS-3: a page of a file that a scan skips by its times holds no row that the scan would show. `until` is the
/// recency of the page: none of its rows is current from there on, in valid or in system time.
fn a_page_that_a_scan_skips_by_its_times_shows_no_row(leaf: LeafTimes, until: i64, read_valid: (i64, i64), read_system: (i64, i64))
    -> (skipped: bool)
    ensures
        skipped ==> forall|first: i64, last: i64, start: i64, closed: int, valid: int, system: int|
            #[trigger] leaf.encloses(first, last, start) && (if last < closed { last as int } else { closed }) <= until
                ==> !#[trigger] shown(first, last, start, closed, valid, system, read_valid, read_system),
{
    let Some(extent) = leaf.extent() else { return false };
    let shows = may_show(extent.valid, extent.system.0, until, read_valid, read_system);
    proof {
        assert forall|first: i64, last: i64, start: i64, closed: int, valid: int, system: int|
            #[trigger] leaf.encloses(first, last, start) && (if last < closed { last as int } else { closed }) <= until
                && #[trigger] shown(first, last, start, closed, valid, system, read_valid, read_system)
            implies shows by {
            a_shown_version_is_read(
                extent.valid.0 as int, extent.valid.1 as int, extent.system.0 as int, until as int,
                read_valid.0 as int, read_valid.1 as int, read_system.0 as int, read_system.1 as int,
                first as int, last as int, start as int, closed, valid, system,
            );
        }
    }
    !shows
}

}
