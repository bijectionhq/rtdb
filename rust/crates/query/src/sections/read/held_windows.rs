//! Which windows of an index a read opens for the ranges that it seeks.
//!
//! A window may reach over keys that nobody asked for. A reader who sees every row pays for them and learns nothing. For any
//! other reader they can be entries of a hidden row, and what a read opens and charges tells of them. So their windows hold
//! only what the scope admits whole.
//!
//! The Verus area is `held_windows`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_storage_encoding::index_key::KeySpan;
use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::index_key::{ends_above, lies_in}, rtdb_scalar::lex::{before, order, transitive}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far a held window may reach beyond the read's sought ranges.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reach {
    /// The reader sees every row of the table: one window encloses every sought range.
    Enclosing,
    /// The reader sees each selected place whole: one window per place encloses that place's sought ranges.
    Places,
    /// Each sought range holds only rows the reader sees, and nothing between two of them need: one window per range.
    Ranges,
}

/// A sought range with the place that its start names.
pub(super) type Asked<'r> = (&'r (Vec<u8>, Vec<u8>), Option<&'r [u8]>);

#[cfg(verus_keep_ghost)]
verus! {
/// The window holds the whole range, also where the range holds no key.
pub open spec fn encloses(window: (Vec<u8>, Vec<u8>), range: (Vec<u8>, Vec<u8>)) -> bool {
    &&& !before(range.0@, window.0@)
    &&& window.1@.len() == 0 || range.1@.len() > 0 && !before(window.1@, range.1@)
}

pub open spec fn enclosed(windows: Seq<(Vec<u8>, Vec<u8>)>, range: (Vec<u8>, Vec<u8>)) -> bool {
    exists|j: int| 0 <= j < windows.len() && encloses(#[trigger] windows[j], range)
}

pub open spec fn same_place(left: Option<&[u8]>, right: Option<&[u8]>) -> bool {
    left is Some && right is Some && left->0@ == right->0@
}

pub open spec fn in_a_range(ranges: Seq<Asked<'_>>, key: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < ranges.len() && lies_in(*(#[trigger] ranges[i]).0, key)
}

/// The key lies between two sought keys of one place. So it is a key of that place.
pub open spec fn in_a_place(ranges: Seq<Asked<'_>>, key: Seq<u8>) -> bool {
    exists|i: int, j: int| 0 <= i < ranges.len() && 0 <= j < ranges.len()
        && same_place((#[trigger] ranges[i]).1, (#[trigger] ranges[j]).1)
        && !before(key, ranges[i].0.0@) && before(key, ranges[j].0.0@)
}

/// The read may open the entry at `key`.
pub(crate) open spec fn may_open(ranges: Seq<Asked<'_>>, reach: Reach, key: Seq<u8>) -> bool {
    match reach {
        Reach::Enclosing => true,
        Reach::Places => in_a_range(ranges, key) || in_a_place(ranges, key),
        Reach::Ranges => in_a_range(ranges, key),
    }
}

pub(crate) open spec fn joined(
    reach: Reach, window: (Vec<u8>, Vec<u8>), at: Option<&[u8]>, range: (Vec<u8>, Vec<u8>), place: Option<&[u8]>,
) -> bool {
    !before(range.0@, window.0@) && match reach {
        Reach::Enclosing => true,
        Reach::Places => ends_above(window.1@, range.0@) || same_place(at, place),
        Reach::Ranges => ends_above(window.1@, range.0@),
    }
}

pub open spec fn ascending(ranges: Seq<Asked<'_>>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < ranges.len() ==> !before((#[trigger] ranges[j]).0.0@, (#[trigger] ranges[i]).0.0@)
}

/// No key lies in two windows, so nothing that is read from them counts twice.
pub open spec fn disjoint(windows: Seq<(Vec<u8>, Vec<u8>)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < windows.len() ==> !ends_above((#[trigger] windows[i]).1@, (#[trigger] windows[j]).0@)
}

proof fn no_earlier(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires !before(b, a), !before(c, b),
    ensures !before(c, a),
{
    order(b, c);
    if before(c, a) && b != c { transitive(b, c, a); }
}

/// A window that takes a range up keeps to what the read may open.
proof fn a_joined_range_opens_no_more(ranges: Seq<Asked<'_>>, reach: Reach, first: int, next: int, window: (Vec<u8>, Vec<u8>), key: Seq<u8>)
    requires
        0 <= first < ranges.len(), 0 <= next < ranges.len(),
        window.0@ == ranges[first].0.0@,
        joined(reach, window, ranges[first].1, *ranges[next].0, ranges[next].1),
        !before(key, window.0@), !ends_above(window.1@, key), ends_above(ranges[next].0.1@, key),
    ensures may_open(ranges, reach, key),
{
    let range = *ranges[next].0;
    if before(key, range.0@) {
        if ends_above(window.1@, range.0@) { transitive(key, range.0@, window.1@); }
    } else {
        assert(lies_in(range, key));
    }
}
}

/// A scalar probe admits each selected place whole, including gaps between its seeks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if all_rows { Reach::Enclosing } else { Reach::Places },
    forall|ranges: Seq<Asked<'_>>, key: Seq<u8>| #[trigger] may_open(ranges, out, key)
        == (all_rows || in_a_range(ranges, key) || in_a_place(ranges, key)),
))]
pub(super) fn place_reach(all_rows: bool) -> Reach {
    if all_rows { Reach::Enclosing } else { Reach::Places }
}

/// Aggregate and total ranges can exclude entries even within one place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if all_rows { Reach::Enclosing } else { Reach::Ranges },
    forall|ranges: Seq<Asked<'_>>, key: Seq<u8>| #[trigger] may_open(ranges, out, key)
        == (all_rows || in_a_range(ranges, key)),
))]
pub(super) fn range_reach(all_rows: bool) -> Reach {
    if all_rows { Reach::Enclosing } else { Reach::Ranges }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
fn copied(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    copy.extend_from_slice(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { assert(copy@ =~= bytes@); }
    copy
}

/// Whether the window holds the whole range. A read that was opened for the one answers only then for the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == encloses(*window, *range)))]
pub(super) fn contains(window: &(Vec<u8>, Vec<u8>), range: &(Vec<u8>, Vec<u8>)) -> bool {
    let starts = !matches!(lex_native::compare(&range.0, &window.0), Ordering::Less);
    let ends = window.1.len() == 0
        || (range.1.len() != 0 && !matches!(lex_native::compare(&window.1, &range.1), Ordering::Less));
    starts && ends
}

/// Whether the last window takes the next range up. `at` is the place where the window starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined(reach, *window, at, *range, place)))]
fn joins(
    reach: Reach, window: &(Vec<u8>, Vec<u8>), at: Option<&[u8]>, range: &(Vec<u8>, Vec<u8>), place: Option<&[u8]>,
) -> bool {
    let one_place = match (at, place) {
        (Some(at), Some(place)) => matches!(lex_native::compare(at, place), Ordering::Equal),
        _ => false,
    };
    let starts_inside = KeySpan::of(window).reaches(&range.0);
    let takes = match reach {
        Reach::Enclosing => true,
        Reach::Places => starts_inside || one_place,
        Reach::Ranges => starts_inside,
    };
    takes && !matches!(lex_native::compare(&range.0, &window.0), Ordering::Less)
}

/// The window up to the later one of the two ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !before(range.0@, window.0@),
    ensures
        out.0@ == window.0@,
        encloses(out, *range),
        forall|held: (Vec<u8>, Vec<u8>)| encloses(window, held) ==> #[trigger] encloses(out, held),
        forall|key: Seq<u8>| #[trigger] lies_in(out, key) ==>
            lies_in(window, key) || !ends_above(window.1@, key) && ends_above(range.1@, key),
))]
fn widened(window: (Vec<u8>, Vec<u8>), range: &(Vec<u8>, Vec<u8>)) -> (Vec<u8>, Vec<u8>) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost old = window; }
    let (lo, hi) = window;
    let further = hi.len() != 0
        && (range.1.len() == 0 || matches!(lex_native::compare(&hi, &range.1), Ordering::Less));
    let out = (lo, if further { copied(&range.1) } else { hi });
    #[cfg(verus_keep_ghost)]
    proof! {
        order(old.1@, range.1@);
        order(range.1@, range.1@);
        assert forall|held: (Vec<u8>, Vec<u8>)| encloses(old, held) implies #[trigger] encloses(out, held) by {
            if further && range.1@.len() > 0 && before(range.1@, held.1@) { transitive(old.1@, range.1@, held.1@); }
        }
    }
    out
}

/// The windows that hold `ranges`, which come by their starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|i: int| 0 <= i < ranges@.len() ==> enclosed(out@, *(#[trigger] ranges@[i]).0),
        // No window reaches a key that the scope of the reader does not admit.
        forall|j: int, key: Seq<u8>| 0 <= j < out@.len() && #[trigger] lies_in(out@[j], key) ==> may_open(ranges@, reach, key),
        ascending(ranges@) ==> disjoint(out@),
))]
pub(super) fn windows_of(ranges: &[Asked<'_>], reach: Reach) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    // The range that the last window starts with.
    let mut first = 0;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= ranges@.len(),
            next > 0 ==> out@.len() > 0 && first < next && out@.last().0@ == ranges@[first as int].0.0@,
            next == 0 ==> out@.len() == 0,
            forall|i: int| 0 <= i < next ==> enclosed(out@, *(#[trigger] ranges@[i]).0),
            forall|j: int, key: Seq<u8>| 0 <= j < out@.len() && #[trigger] lies_in(out@[j], key) ==>
                may_open(ranges@, reach, key),
            ascending(ranges@) ==> disjoint(out@),
        decreases ranges@.len() - next,
    ))]
    while next < ranges.len() {
        let (range, place) = ranges[next];
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before_step = out@;
            let ghost begun = first as int;
        }
        let grown = match out.pop() {
            Some(window) => if joins(reach, &window, ranges[first].1, range, place) {
                Some(widened(window, range))
            } else {
                out.push(window);
                #[cfg(verus_keep_ghost)]
                proof! { assert(out@ =~= before_step); }
                None
            },
            None => None,
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost wider = grown; }
        match grown {
            Some(window) => out.push(window),
            None => {
                first = next;
                out.push((copied(&range.0), copied(&range.1)));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let last = out@.len() - 1;
            let closed = before_step.len() - 1;
            assert(ranges@[next as int].0 == range && ranges@[next as int].1 == place);
            order(range.0@, range.0@);
            order(range.1@, range.1@);
            assert(encloses(out@[last], *range));
            assert forall|i: int| 0 <= i < next + 1 implies enclosed(out@, *(#[trigger] ranges@[i]).0) by {
                if i < next {
                    let held = *ranges@[i].0;
                    let j = choose|j: int| 0 <= j < before_step.len() && encloses(#[trigger] before_step[j], held);
                    if wider is Some && j == closed { assert(encloses(out@[last], held)); } else { assert(out@[j] == before_step[j]); }
                }
            }
            assert forall|j: int, key: Seq<u8>| 0 <= j < out@.len() && #[trigger] lies_in(out@[j], key) implies
                may_open(ranges@, reach, key) by {
                if j < last {
                    assert(out@[j] == before_step[j]);
                } else if wider is Some {
                    if lies_in(before_step[closed], key) {
                    } else {
                        a_joined_range_opens_no_more(ranges@, reach, begun, next as int, before_step[closed], key);
                    }
                } else {
                    assert(lies_in(*range, key));
                }
            }
            if ascending(ranges@) {
                assert forall|i: int, j: int| 0 <= i < j < out@.len() implies
                    !ends_above((#[trigger] out@[i]).1@, (#[trigger] out@[j]).0@) by {
                    assert(out@[i] == before_step[i]);
                    if j < last {
                        assert(out@[j] == before_step[j]);
                    } else if wider is Some {
                        assert(out@[j].0@ == before_step[closed].0@);
                    } else {
                        assert(!before(ranges@[next as int].0.0@, ranges@[begun].0.0@));
                        if i < closed { no_earlier(before_step[i].1@, before_step[closed].0@, range.0@); }
                    }
                }
            }
        }
        next += 1;
    }
    out
}
