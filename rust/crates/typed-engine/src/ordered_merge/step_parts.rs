#![allow(unexpected_cfgs)]

//! What one step of a page answers of its ranges, and what it leaves for the next step.
//!
//! The front of each range stops at an entry. The step answers up to the nearest stop, because behind it a front does not hold
//! what counts. The Verus area is `page_steps`.

use rtdb_typed_model::ordered_merge::{ordered_position, page::{after, through}};
use std::cmp::Ordering;

use rtdb_value::lex;

use super::observed::{copied, OrderedRun};
#[cfg(verus_keep_ghost)]
use super::observed::{fixed, position};
#[cfg(verus_keep_ghost)]
use rtdb_typed_model::ordered_merge::{
    page::{apart, entry}, selection::{position_before, position_order, position_transitive, Position},
};
#[cfg(verus_keep_ghost)]
use rtdb_value::index_key::within;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first read asks for at least one small batch, even for a single row.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const FIRST_KEYS: usize = 64;

/// A step reads the front of each range at least so many keys deep.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const RANGE_KEYS: usize = 16;
/// And all of them together about so many at most.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const LAST_KEYS: usize = 4096;

#[cfg(verus_keep_ghost)]
verus! {
/// Whether the part of a range has the key. A part without a key is none.
pub open spec fn has(part: Option<(Vec<u8>, Vec<u8>)>, key: Seq<u8>) -> bool {
    match part { Some(range) => within(range, key), None => false }
}

/// The next step still reads the entries at `suffix` in the range of `place`, where the last one answered up to `last`.
pub open spec fn left_over(reverse: bool, last: Position, suffix: Seq<u8>, place: Seq<u8>) -> bool {
    position_before(reverse, last, (suffix, place))
}
}

/// The first stop in the order of the page, or none where each range was read to its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> forall|i: int| 0 <= i < stops@.len() ==> #[trigger] stops@[i] is None,
        out matches Some(at) ==> {
            // A range stopped there.
            &&& exists|i: int| 0 <= i < stops@.len() && position(#[trigger] stops@[i]) == position(Some(at))
            // No range stopped before it.
            &&& forall|i: int| 0 <= i < stops@.len() && #[trigger] stops@[i] is Some ==>
                !position_before(reverse, position(stops@[i])->0, position(Some(at))->0)
        },
))]
pub(super) fn nearest<'s>(stops: &[Option<(&'s [u8], &'s [u8])>], reverse: bool) -> Option<(&'s [u8], &'s [u8])> {
    let mut first_stop: Option<(&'s [u8], &'s [u8])> = None;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= stops@.len(),
            first_stop is None <==> forall|i: int| 0 <= i < next ==> #[trigger] stops@[i] is None,
            first_stop matches Some(at) ==> {
                &&& exists|i: int| 0 <= i < next && position(#[trigger] stops@[i]) == position(Some(at))
                &&& forall|i: int| 0 <= i < next && #[trigger] stops@[i] is Some ==>
                    !position_before(reverse, position(stops@[i])->0, position(Some(at))->0)
            },
        decreases stops@.len() - next,
    ))]
    while next < stops.len() {
        if let Some(stop) = stops[next] {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = first_stop; }
            let first = match first_stop {
                None => true,
                Some(at) => match ordered_position(reverse, stop.0, stop.1, at.0, at.1) {
                    Ordering::Less => true,
                    _ => false,
                },
            };
            #[cfg(verus_keep_ghost)]
            proof! {
                let new = position(Some(stop))->0;
                position_order(reverse, new, new);
                if let Some(at) = held {
                    let old = position(Some(at))->0;
                    position_order(reverse, new, old);
                    if first {
                        assert forall|i: int| 0 <= i < next && #[trigger] stops@[i] is Some implies
                            !position_before(reverse, position(stops@[i])->0, new) by {
                            let other = position(stops@[i])->0;
                            if position_before(reverse, other, new) { position_transitive(reverse, other, new, old); }
                        }
                    }
                }
                assert(position(stops@[next as int]) == position(Some(stop)));
            }
            if first { first_stop = Some(stop); }
        }
        next += 1;
    }
    first_stop
}

/// The range, or none where no key lies in it. An empty end stands below every key here and above every key where an index is
/// opened, so a range that is kept never has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|key: Seq<u8>| #[trigger] has(out, key) == within(range, key),
        out matches Some(kept) ==> kept.1@.len() > 0 && lex::before(kept.0@, kept.1@),
))]
pub(crate) fn unless_empty(range: (Vec<u8>, Vec<u8>)) -> Option<(Vec<u8>, Vec<u8>)> {
    let open = match lex::compare(&range.0, &range.1) {
        Ordering::Less => true,
        _ => false,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: Seq<u8>| !open implies !#[trigger] within(range, key) by {
            lex::order(key, range.0@);
            if lex::before(range.0@, key) && lex::before(key, range.1@) { lex::transitive(range.0@, key, range.1@); }
        }
    }
    if open { Some(range) } else { None }
}

/// The part of a run that a step answers which ends at `last`, and the part that it leaves. None where the run does not hold
/// its own prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> run.suffix_start > run.range.0@.len(),
        // Each entry of the run is in one of the two parts, and in no more. So no row is missed or doubled between two steps.
        out matches Some(parts) ==> forall|suffix: Seq<u8>, tail: Seq<u8>| suffix == last.0@ || apart(suffix, last.0@) ==> {
            let key = #[trigger] entry(fixed(*run), suffix, tail);
            let later = left_over(reverse, (last.0@, last.1@), suffix, run.place@);
            &&& has(parts.0, key) == (within(run.range, key) && !later)
            &&& has(parts.1, key) == (within(run.range, key) && later)
        },
))]
#[allow(clippy::type_complexity, reason = "Each part is a key range.")]
pub(super) fn parts(
    run: &OrderedRun<'_>, reverse: bool, last: (&[u8], &[u8]),
) -> Option<(Option<(Vec<u8>, Vec<u8>)>, Option<(Vec<u8>, Vec<u8>)>)> {
    if run.suffix_start > run.range.0.len() { return None; }
    let mut prefix = copied(&run.range.0);
    prefix.truncate(run.suffix_start);
    #[cfg(verus_keep_ghost)]
    proof! { assert(prefix@ =~= fixed(*run)); }
    let looked_at = through((copied(&run.range.0), copied(&run.range.1)), &prefix, run.place, reverse, last);
    let rest = after((copied(&run.range.0), copied(&run.range.1)), &prefix, run.place, reverse, (last.0, Some(last.1)), false);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost looked = looked_at;
        let ghost left = rest;
    }
    let out = (unless_empty(looked_at), unless_empty(rest));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|suffix: Seq<u8>, tail: Seq<u8>| suffix == last.0@ || apart(suffix, last.0@) implies {
            let key = #[trigger] entry(fixed(*run), suffix, tail);
            let later = left_over(reverse, (last.0@, last.1@), suffix, run.place@);
            &&& has(out.0, key) == (within(run.range, key) && !later)
            &&& has(out.1, key) == (within(run.range, key) && later)
        } by {
            let key = entry(prefix@, suffix, tail);
            assert(has(out.0, key) == within(looked, key));
            assert(has(out.1, key) == within(left, key));
        }
    }
    Some(out)
}

/// The initial budget is the requested size projected onto the allowed interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    FIRST_KEYS <= out <= LAST_KEYS,
    rows <= LAST_KEYS ==> rows <= out,
    FIRST_KEYS <= rows ==> out <= rows,
    rows < FIRST_KEYS ==> out == FIRST_KEYS,
    rows > LAST_KEYS ==> out == LAST_KEYS,
))]
pub(super) fn initial_keys(rows: usize) -> usize {
    if rows < FIRST_KEYS { FIRST_KEYS } else if rows > LAST_KEYS { LAST_KEYS } else { rows }
}

/// Zipping the opened fronts with their runs must consume both inputs completely.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (fronts == runs)))]
pub(super) fn paired(fronts: usize, runs: usize) -> bool { fronts == runs }

/// How many keys the front of each of `ranges` keeps, where the step keeps about `keys`. Never none, so each step gets on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= RANGE_KEYS,
        ({
            let each = if ranges == 0 { keys as int } else { keys as int / ranges as int };
            out == if each < RANGE_KEYS { RANGE_KEYS as int } else { each }
        }),
        // What the step holds is bounded by its keys, or by the least count of each range.
        out > RANGE_KEYS ==> out * ranges <= keys || ranges == 0 && out == keys,
))]
pub(super) fn share(keys: usize, ranges: usize) -> usize {
    let each = if ranges == 0 { keys } else { keys / ranges };
    #[cfg(verus_keep_ghost)]
    proof! { if ranges > 0 { assert(each * ranges <= keys) by (nonlinear_arith) requires each == keys / ranges, ranges > 0; } }
    if each < RANGE_KEYS { RANGE_KEYS } else { each }
}

/// The keys of the step after one of `keys`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= LAST_KEYS,
        out == if keys * 4 <= LAST_KEYS { keys * 4 } else { LAST_KEYS as int },
        keys <= LAST_KEYS ==> out >= keys,
        // A page over many keys that no longer count takes few steps.
        0 < keys < LAST_KEYS ==> out > keys,
))]
pub(super) fn grown(keys: usize) -> usize {
    if keys >= LAST_KEYS / 4 { LAST_KEYS } else { keys * 4 }
}
