//! What a rewrite and an eviction may take from a table.

use super::line::*;
use vstd::prelude::*;

verus! {

/// A row written at `version` is in the answer of a read that resolves to definition `k`.
pub(crate) open spec fn shows(lines: Seq<Line>, k: int, version: u64) -> bool {
    !lines[k].dropped && lines[k].generation <= version
}

/// DEFINITION-LINE-1: a row that a rewrite leaves out below the bound is in the answer of no read at or after the horizon,
/// whether the read names a time or a version.
fn a_row_left_out_is_shown_to_no_read(lines: &[Line], horizon: i64, version: u64) -> (left_out: bool)
    requires rising(lines@),
    ensures
        left_out ==> forall|time: i64, k: int| horizon <= time && #[trigger] shown_at(lines@, time, k)
            ==> !shows(lines@, k, version),
        left_out ==> forall|position: u64, k: int|
            is_behind(lines@, horizon, position) && #[trigger] shown_to(lines@, position, k)
                ==> !shows(lines@, k, version),
{
    match dead_below(lines, horizon) {
        Some(bound) => version < bound,
        None => false,
    }
}

/// DEFINITION-LINE-3: a scan at or after the horizon shows no row that a rewrite leaves out, so its answer does not depend on
/// whether the rewrite ran.
fn a_scan_shows_no_row_that_a_rewrite_leaves_out(lines: &[Line], horizon: i64, time: i64, version: u64) -> (out: (bool, bool))
    requires rising(lines@), horizon <= time,
    ensures out.0 ==> !out.1,
{
    let left_out = match dead_below(lines, horizon) {
        Some(bound) => version < bound,
        None => false,
    };
    let shows = match shown(lines, time) {
        Some(line) => line.shows(version),
        None => false,
    };
    (left_out, shows)
}

/// DEFINITION-LINE-2: a read at or after the floor resolves to the same definition on the line that an eviction leaves.
proof fn an_eviction_changes_no_read(lines: Seq<Line>, floor: i64, gone: int, time: i64, position: u64, k: int)
    requires 0 <= gone <= lines.len(), resolves_from(lines, floor, gone),
    ensures
        floor <= time && shown_at(lines, time, k) ==> shown_at(lines.skip(gone), time, k - gone),
        is_behind(lines, floor, position) && shown_to(lines, position, k)
            ==> shown_to(lines.skip(gone), position, k - gone),
{
    let rest = lines.skip(gone);
    assert forall|j: int| 0 <= j < rest.len() implies #[trigger] rest[j] == lines[j + gone] by {}
}

}
