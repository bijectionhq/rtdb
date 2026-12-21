#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/selection.rs"]
mod selection;

use vstd::prelude::*;
use selection::{Coordinate, clear, select, wins};

verus! {

fn selected(rows: &[Coordinate], valid: i64, system: Option<i64>) -> (out: Option<&Coordinate>)
    ensures
        out is Some <==> (exists|i: int| #[trigger] wins(rows@, valid, system, i)),
        forall|i: int| #[trigger] wins(rows@, valid, system, i) ==> out == Some(&rows@[i]),
{
    let read = |row: &Coordinate| -> (result: Coordinate)
        ensures result == *row,
    {
        *row
    };
    select(rows, valid, system, read, Ghost(rows@))
}

spec fn decisive(rows: Seq<Coordinate>, valid: i64, system: Option<i64>) -> bool {
    valid == i64::MAX || !clear(rows, valid, system, rows.len() as int)
}

/// A prefix with a covering row or a visible erase determines the exact
/// winner regardless of the older history. No interval covers the open
/// upper sentinel, even if the whole history is retained.
proof fn prefix_suffices(
    prefix: Seq<Coordinate>, tail: Seq<Coordinate>, valid: i64, system: Option<i64>, i: int,
)
    requires decisive(prefix, valid, system),
    ensures wins(prefix + tail, valid, system, i) == wins(prefix, valid, system, i),
{
    if 0 <= i < prefix.len() {
        assert((prefix + tail)[i] == prefix[i]);
        if clear(prefix, valid, system, i) {
            assert forall|j: int| 0 <= j < i implies
                !(#[trigger] (prefix + tail)[j]).active(valid, system) by {
                assert((prefix + tail)[j] == prefix[j]);
            }
        }
        if clear(prefix + tail, valid, system, i) {
            assert forall|j: int| 0 <= j < i implies
                !(#[trigger] prefix[j]).active(valid, system) by {
                assert((prefix + tail)[j] == prefix[j]);
            }
        }
    }
    if i >= prefix.len() && clear(prefix + tail, valid, system, i) {
        assert forall|j: int| 0 <= j < prefix.len() implies
            !(#[trigger] prefix[j]).active(valid, system) by {
            assert((prefix + tail)[j] == prefix[j]);
        }
    }
}

/// Necessity for the language of arbitrary older coordinate sequences.
/// A single older put distinguishes every prefix that fails to settle.
proof fn exact_stop(prefix: Seq<Coordinate>, valid: i64, system: Option<i64>)
    ensures
        decisive(prefix, valid, system) <==>
            (forall|tail: Seq<Coordinate>, i: int|
                #[trigger] wins(prefix + tail, valid, system, i) == wins(prefix, valid, system, i)),
{
    if decisive(prefix, valid, system) {
        assert forall|tail: Seq<Coordinate>, i: int| #[trigger] wins(prefix + tail, valid, system, i)
            == wins(prefix, valid, system, i) by {
            prefix_suffices(prefix, tail, valid, system, i);
        }
    } else {
        let old = Coordinate { system: i64::MIN, lower: i64::MIN, upper: i64::MAX, erase: false };
        let tail = seq![old];
        let i = prefix.len() as int;
        assert(clear(prefix + tail, valid, system, i));
        assert(wins(prefix + tail, valid, system, i));
        assert(!wins(prefix, valid, system, i));
    }
}

fn stop_after(rows: &[Coordinate], end: usize, valid: i64, system: Option<i64>)
    requires end <= rows@.len(), decisive(rows@.take(end as int), valid, system),
{
    let prefix = &rows[..end];
    let full = selected(rows, valid, system);
    let shortened = selected(prefix, valid, system);
    assert(prefix@ + rows@.skip(end as int) =~= rows@);
    assert forall|i: int| #[trigger] wins(rows@, valid, system, i)
        == wins(prefix@, valid, system, i) by {
        prefix_suffices(prefix@, rows@.skip(end as int), valid, system, i);
    }
    if let Some(_) = full {
        let ghost i = choose|i: int| wins(rows@, valid, system, i);
        assert(wins(prefix@, valid, system, i));
        assert(prefix@[i] == rows@[i]);
        assert(full == Some(&rows@[i]));
        assert(shortened == Some(&prefix@[i]));
    } else if let Some(_) = shortened {
        let ghost i = choose|i: int| wins(prefix@, valid, system, i);
        assert(wins(rows@, valid, system, i));
        assert(false);
    }
    assert(full == shortened);
}

fn erase_respects_both_cuts() {
    let newest = Coordinate { system: 7, lower: 2, upper: 4, erase: false };
    let barrier = Coordinate { system: 6, lower: 0, upper: 0, erase: true };
    let original = Coordinate { system: 5, lower: 0, upper: 9, erase: false };
    let rows = [newest, barrier, original];
    let before = selected(&rows, 3, Some(5));
    let erased = selected(&rows, 3, Some(6));
    let restored = selected(&rows, 2, Some(7));
    let upper = selected(&rows, 4, None);
    assert(wins(rows@, 3, Some(5), 2));
    assert(wins(rows@, 2, Some(7), 0));
    assert(before == Some(&original));
    assert(erased is None);
    assert(restored == Some(&newest));
    assert(upper is None);
}

}

fn main() {}
