//! What a rewrite and an eviction may take from a table.

use super::{envelope, layout, line::*, visibility};
use vstd::prelude::*;

verus! {

/// A lookup in one schema cannot resolve a different table to the written key.
fn registry_key_binds_table(schema: &[u8], written: &[u8], lookup: &[u8]) -> (out: (Vec<u8>, Vec<u8>))
    ensures out.0@ == out.1@ <==> written@ == lookup@,
{
    let first = envelope::registry_key(schema, written);
    let second = envelope::registry_key(schema, lookup);
    proof {
        let offset = schema@.len() as int + 1;
        assert(first@.skip(offset) =~= written@);
        assert(second@.skip(offset) =~= lookup@);
    }
    (first, second)
}

/// Appending the encoded definition after the writer's prefix gives the reader exactly that definition.
fn registry_round_trip(body: &[u8]) -> (out: Option<Vec<u8>>)
    ensures out matches Some(read) && read@ == body@,
{
    let mut encoded = envelope::begin();
    encoded.extend_from_slice(body);
    proof {
        assert(encoded@.take(envelope::ENCODING@.len() as int) =~= envelope::ENCODING@);
    }
    match envelope::payload(Some(encoded.as_slice())) {
        Err(_) => None,
        Ok(rest) => {
            proof {
                assert(encoded@.skip(envelope::ENCODING@.len() as int) =~= rest@);
                assert(encoded@.skip(envelope::ENCODING@.len() as int) =~= body@);
            }
            let mut read = Vec::new();
            read.extend_from_slice(rest);
            Some(read)
        },
    }
}

/// Different scales cannot alias when the writer and the definition both choose decimal layouts.
fn decimal_layout_preserves_scale(written: u8, declared: u8) -> (out: ((i32, i32, u16), (i32, i32, u16)))
    ensures
        out.0 == out.1 <==> written == declared,
        out.0.0 == 38 && out.0.2 == 128,
{
    (layout::decimal_shape(written), layout::decimal_shape(declared))
}

/// A row written at `version` is in the answer of a read that resolves to definition `k`.
pub(crate) open spec fn shows(lines: Seq<Line>, k: int, version: u64) -> bool {
    !lines[k].dropped && lines[k].generation <= version
}

/// The typed registry intersects both bounds on the definition line.
/// If the last change bounds this entry, an accepted memo reaches it whenever it is visible.
fn a_memo_reaches_every_visible_definition(
    line: Line, through: u64, cap: Option<i64>, newest: Option<u64>, held: u64,
) -> (out: (bool, bool))
    requires newest matches Some(at) ==> line.position <= at,
    ensures
        out.0 <==> Asked::Position(through).has_reached(line)
            && (cap matches Some(time) ==> Asked::Time(time).has_reached(line)),
        out.0 && out.1 ==> line.position <= held,
{
    let visible = visibility::reached(line.position, line.set, through, cap);
    let needed = visibility::bounded(through, newest);
    (visible, visibility::covers(held, needed))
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

/// DEFINITION-LINE-4: a restore to `cap`, or a fork there, keeps the definitions through `cap`. A read at or below it resolves as
/// before, and a later read resolves to what was in force at `cap`, so a later drop or change of the table counts no more.
proof fn a_restore_changes_no_read_at_or_below_its_cap(lines: Seq<Line>, cap: u64, kept: int, position: u64, k: int)
    requires
        0 <= kept <= lines.len(),
        forall|i: int| 0 <= i < kept ==> (#[trigger] lines[i]).position <= cap,
        forall|i: int| kept <= i < lines.len() ==> cap < (#[trigger] lines[i]).position,
    ensures
        position <= cap && shown_to(lines, position, k) ==> shown_to(lines.take(kept), position, k),
        cap <= position && 0 < kept ==> shown_to(lines.take(kept), position, kept - 1),
        cap <= position && 0 < kept ==> shown_to(lines, cap, kept - 1),
{
    let rest = lines.take(kept);
    assert forall|j: int| 0 <= j < rest.len() implies #[trigger] rest[j] == lines[j] by {}
}

/// DEFINITION-LINE-5: once a name was dropped, a read from the drop on shows no row written before it, also when the same commit
/// defined the name again. The version of the drop is the generation of the drop and of each definition that follows.
fn a_read_after_a_drop_shows_no_row_before_it(lines: &[Line], dropped: usize, position: u64, version: u64) -> (shown: bool)
    requires
        rising(lines@), dropped < lines@.len(), lines@[dropped as int].dropped,
        lines@[dropped as int].generation == lines@[dropped as int].position,
        lines@[dropped as int].position <= position, version < lines@[dropped as int].position,
    ensures !shown,
{
    let place = |line: &Line| -> (out: Line) ensures out == *line { *line };
    let found = newest(lines, Asked::Position(position), place);
    proof { assert(crate::line::placed(lines@, place, lines@)); }
    match found {
        Some(line) => {
            let first = line.rows_from();
            assert(line.shows_row(version) <==> !line.dropped && line.generation <= version);
            first <= version
        },
        None => false,
    }
}

}
