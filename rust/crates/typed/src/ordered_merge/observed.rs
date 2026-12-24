//! Which keys an answer from ordered ranges depends on.
//!
//! A page that ends at a candidate depends on the keys up to it. Every other page depends on its whole ranges, also a page
//! that pauses, because its continuation says that candidates remain.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::lex;

use super::page::through;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::page::{apart, entry};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::selection::{Position, position_before};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::index_key::within;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// A planned key range at one place. Its keys share the first `suffix_start` bytes of its lower end.
pub struct OrderedRun<'a> {
    pub range: (Vec<u8>, Vec<u8>),
    pub suffix_start: usize,
    pub place: &'a [u8],
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub open spec fn fixed(run: OrderedRun<'_>) -> Seq<u8> { run.range.0@.take(run.suffix_start as int) }

pub open spec fn position(end: Option<(&[u8], &[u8])>) -> Option<Position> {
    match end { Some(at) => Some((at.0@, at.1@)), None => None }
}

/// The page looked for the key: its run holds it, and it does not come after the end of the page.
pub open spec fn looked_for(run: OrderedRun<'_>, reverse: bool, end: Option<Position>, suffix: Seq<u8>, tail: Seq<u8>) -> bool {
    &&& within(run.range, entry(fixed(run), suffix, tail))
    &&& match end {
        Some(at) => (suffix == at.0 || apart(suffix, at.0)) && !position_before(reverse, at, (suffix, run.place@)),
        None => true,
    }
}

pub open spec fn held(ranges: Seq<(Vec<u8>, Vec<u8>)>, key: Seq<u8>) -> bool {
    exists|j: int| 0 <= j < ranges.len() && within(#[trigger] ranges[j], key)
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == bytes@))]
fn copied(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    copy.extend_from_slice(bytes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(copy@ =~= bytes@); }
    copy
}

/// The part of one run that a page ending at `end` looked at.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        forall|suffix: Seq<u8>, tail: Seq<u8>| looked_for(*run, reverse, position(end), suffix, tail) ==>
            within(out, #[trigger] entry(fixed(*run), suffix, tail)),
))]
fn part(run: &OrderedRun<'_>, reverse: bool, end: Option<(&[u8], &[u8])>) -> (Vec<u8>, Vec<u8>) {
    let whole = (copied(&run.range.0), copied(&run.range.1));
    let Some(last) = end else { return whole };
    // A run that does not hold its own prefix is kept whole.
    if run.suffix_start > run.range.0.len() { return whole; }
    let mut prefix = copied(&run.range.0);
    prefix.truncate(run.suffix_start);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(prefix@ =~= fixed(*run)); }
    through(whole, &prefix, run.place, reverse, last)
}

/// The keys that a page over `runs` depends on. `end` is the first candidate that the page did not deliver, or `None` where
/// the page read its runs to their ends or paused.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        forall|i: int, suffix: Seq<u8>, tail: Seq<u8>| 0 <= i < runs@.len()
            && looked_for(runs@[i], reverse, position(end), suffix, tail) ==>
            held(out@, #[trigger] entry(fixed(runs@[i]), suffix, tail)),
))]
pub fn observed(runs: &[OrderedRun<'_>], reverse: bool, end: Option<(&[u8], &[u8])>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(runs.len());
    let mut next = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            next <= runs@.len(),
            forall|i: int, suffix: Seq<u8>, tail: Seq<u8>| 0 <= i < next
                && looked_for(runs@[i], reverse, position(end), suffix, tail) ==>
                held(out@, #[trigger] entry(fixed(runs@[i]), suffix, tail)),
        decreases runs@.len() - next,
    ))]
    while next < runs.len() {
        let range = part(&runs[next], reverse, end);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! {
            let ghost before = out@;
            let ghost kept = range;
        }
        // An end at or below its start leaves no key.
        let open = match lex::compare(&range.0, &range.1) {
            Ordering::Less => true,
            _ => false,
        };
        if open { out.push(range); }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int, suffix: Seq<u8>, tail: Seq<u8>| 0 <= i < next + 1
                && looked_for(runs@[i], reverse, position(end), suffix, tail) implies
                held(out@, #[trigger] entry(fixed(runs@[i]), suffix, tail)) by {
                let key = entry(fixed(runs@[i]), suffix, tail);
                if i < next {
                    assert(held(before, key));
                    let j = choose|j: int| 0 <= j < before.len() && within(#[trigger] before[j], key);
                    assert(out@[j] == before[j]);
                } else {
                    assert(within(kept, key));
                    lex::order(key, kept.0@);
                    if lex::before(kept.0@, key) { lex::transitive(kept.0@, key, kept.1@); }
                    assert(open);
                    assert(out@[before.len() as int] == kept);
                }
            }
        }
        next += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run<'a>(place: &'a [u8], lo: &[u8], hi: &[u8]) -> OrderedRun<'a> {
        OrderedRun { range: (lo.to_vec(), hi.to_vec()), suffix_start: 1, place }
    }

    #[test]
    fn a_page_that_ends_depends_on_nothing_after_its_end() {
        let runs = [run(b"a", b"ac", b"b"), run(b"b", b"bc", b"c"), run(b"c", b"cx", b"d")];
        let whole: Vec<_> = runs.iter().map(|run| run.range.clone()).collect();
        assert_eq!(observed(&runs, false, None), whole);
        // The place `b` ties with the end and keeps it, and nothing at `c` comes before it.
        assert_eq!(observed(&runs, false, Some((b"m", b"b"))), [
            (b"ac".to_vec(), b"an".to_vec()), (b"bc".to_vec(), b"bn".to_vec()),
        ]);
    }

    #[test]
    fn a_run_without_its_prefix_is_kept_whole() {
        let runs = [OrderedRun { range: (Vec::new(), b"z".to_vec()), suffix_start: 1, place: b"a" }];
        assert_eq!(observed(&runs, false, Some((b"m", b"a"))), [(Vec::new(), b"z".to_vec())]);
    }
}
