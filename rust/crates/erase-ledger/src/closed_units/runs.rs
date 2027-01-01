//! Which stored runs of closed units answer for a ledger, through which entry, and when the next run is written.
//!
//! A run holds each unit of the entries `from..=to` of one ledger. A marker names it, and is written only once the run is
//! complete. Two writers can overlap, and a joined run stands beside the ones it holds, so the markers are no list. The runs
//! are chosen from them, each time anew, so that no entry lies between two. More markers never answer for less.
//!
//! That a run holds what its marker says stays with the writer.
//!
//! Verus area `closed_units`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most units of a run that others were joined into: 32 MiB of them in memory, and a filter below 2 MiB.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MOST_UNITS: u64 = 1 << 20;

/// How many settled entries stand behind the runs before the next one is written, where nothing waits for it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DUE_ENTRIES: u64 = 1024;

/// The entries that a run holds, by their numbers, and the position of the last one.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub from: u64,
    pub to: u64,
    pub through: u64,
}

/// The chosen runs in the order of their entries, each by its place among the markers, and the last entry they hold.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub struct Cover {
    pub runs: Vec<usize>,
    pub entries: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The run goes on behind the entry `reached`, and no entry lies between.
pub open spec fn goes_on(span: Span, reached: u64) -> bool { span.from <= reached + 1 && reached < span.to }

pub open spec fn holds(span: Span, entry: int) -> bool { span.from <= entry <= span.to }

/// The last entry that the first `count` chosen runs hold.
pub open spec fn reached(spans: Seq<Span>, runs: Seq<usize>, count: int) -> int {
    if count <= 0 { 0 } else { spans[runs[count - 1] as int].to as int }
}

/// Each chosen run goes on where the ones before it end.
pub open spec fn chained(spans: Seq<Span>, runs: Seq<usize>, entries: int) -> bool {
    &&& forall|k: int| 0 <= k < runs.len() ==> (#[trigger] runs[k]) < spans.len()
    &&& forall|k: int| 0 <= k < runs.len() ==> spans[(#[trigger] runs[k]) as int].from <= reached(spans, runs, k) + 1
    &&& entries == reached(spans, runs, runs.len() as int)
}

/// Each marker keeps its original place, ordered by the first entry it holds.
pub(super) open spec fn starts_in_order(spans: Seq<Span>, order: Seq<(u64, usize)>) -> bool {
    &&& order.len() == spans.len()
    &&& forall|i: int| 0 <= i < order.len() ==> (#[trigger] order[i]).1 < spans.len()
        && order[i].0 == spans[order[i].1 as int].from
    &&& forall|i: int| 0 <= i < spans.len() ==> order.contains(((#[trigger] spans[i]).from, i as usize))
    &&& forall|i: int, j: int| #![trigger order[i], order[j]] 0 <= i < j < order.len() ==> order[i].0 <= order[j].0
}

/// Nothing already passed in start order can extend the chosen runs.
pub(super) open spec fn exhausted(spans: Seq<Span>, order: Seq<(u64, usize)>, first: usize, entries: u64) -> bool {
    &&& first <= order.len()
    &&& forall|i: int| 0 <= i < first ==> spans[(#[trigger] order[i]).1 as int].to <= entries
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures starts_in_order(spans@, out@)))]
fn marker_order(spans: &[Span]) -> Vec<(u64, usize)> {
    let mut order: Vec<(u64, usize)> = Vec::with_capacity(spans.len());
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            order@.len() <= spans@.len(),
            forall|i: int| 0 <= i < order@.len() ==> #[trigger] order@[i] == (spans@[i].from, i as usize),
        decreases spans@.len() - order@.len(),
    ))]
    while order.len() < spans.len() {
        let at = order.len();
        order.push((spans[at].from, at));
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = order@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::laws_cmp::group_laws_cmp;
        assert(vstd::laws_cmp::obeys_cmp::<(u64, usize)>());
    }
    order.as_mut_slice().sort_unstable();
    #[cfg(verus_keep_ghost)]
    proof! {
        use vstd::std_specs::cmp::OrdSpec;
        assert(order@.to_multiset() == before.to_multiset());
        assert forall|i: int| 0 <= i < order@.len() implies (#[trigger] order@[i]).1 < spans@.len()
            && order@[i].0 == spans@[order@[i].1 as int].from by {
            let pair = order@[i];
            assert(order@.contains(pair));
            vstd::seq_lib::to_multiset_contains(order@, pair);
            vstd::seq_lib::to_multiset_contains(before, pair);
            let j = choose|j: int| 0 <= j < before.len() && #[trigger] before[j] == pair;
            assert(before[j] == (spans@[j].from, j as usize));
        }
        assert forall|i: int| 0 <= i < spans@.len() implies order@.contains(((#[trigger] spans@[i]).from, i as usize)) by {
            assert(before[i] == (spans@[i].from, i as usize));
            assert(before.contains(before[i]));
            vstd::seq_lib::to_multiset_contains(before, before[i]);
            vstd::seq_lib::to_multiset_contains(order@, before[i]);
        }
        assert forall|i: int, j: int| #![trigger order@[i], order@[j]] 0 <= i < j < order@.len()
            implies order@[i].0 <= order@[j].0 by {
            assert(OrdSpec::cmp_spec(&order@[i], &order@[j]) != std::cmp::Ordering::Greater);
        }
    }
    order
}

/// The run that goes furthest behind the entry `reached`, or none where no run goes on there.
/// The first marker in listing order wins a tie, even when it starts later.
/// Every marker examined before the next gap ends at or before the winner and can be skipped from then on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires starts_in_order(spans@, order@), exhausted(spans@, order@, first, reached),
    ensures match out {
        Some((best, next)) => best < spans@.len() && goes_on(spans@[best as int], reached)
            && exhausted(spans@, order@, next, spans@[best as int].to),
        None => forall|i: int| 0 <= i < spans@.len() ==> !goes_on(#[trigger] spans@[i], reached),
    },
))]
fn next_run(spans: &[Span], order: &[(u64, usize)], first: usize, reached: u64) -> Option<(usize, usize)> {
    let mut best: Option<usize> = None;
    let mut at = first;
    let mut end = order.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            starts_in_order(spans@, order@),
            at <= end <= order@.len(),
            end == order@.len() || reached + 1 < order@[end as int].0,
            match best {
                Some(best) => best < spans@.len() && goes_on(spans@[best as int], reached)
                    && exhausted(spans@, order@, at, spans@[best as int].to),
                None => exhausted(spans@, order@, at, reached),
            },
        decreases end - at,
    ))]
    while at < end {
        let index = order[at].1;
        let span = spans[index];
        if reached < span.to && span.from <= reached + 1 {
            let further = match best {
                Some(best) => spans[best].to < span.to || (spans[best].to == span.to && index < best),
                None => true,
            };
            if further { best = Some(index); }
        } else if reached < span.to {
            end = at;
            continue;
        }
        at += 1;
    }
    if let Some(best) = best { return Some((best, at)); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < spans@.len() implies !goes_on(#[trigger] spans@[i], reached) by {
            let pair = (spans@[i].from, i as usize);
            assert(order@.contains(pair));
            let j = choose|j: int| 0 <= j < order@.len() && #[trigger] order@[j] == pair;
            if j < at { assert(spans@[order@[j].1 as int].to <= reached); }
            else { assert(order@[end as int].0 <= order@[j].0); }
        }
    }
    None
}

/// The runs that answer for a ledger whose markers name `spans`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        chained(spans@, out.runs@, out.entries as int),
        forall|i: int| 0 <= i < spans@.len() ==> !goes_on(#[trigger] spans@[i], out.entries),
))]
pub fn cover(spans: &[Span]) -> Cover {
    let order = marker_order(spans);
    let mut first = 0;
    let mut runs: Vec<usize> = Vec::new();
    let mut entries: u64 = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            chained(spans@, runs@, entries as int),
            starts_in_order(spans@, order@),
            exhausted(spans@, order@, first, entries),
        decreases u64::MAX - entries,
    ))]
    loop {
        let (at, next) = match next_run(spans, &order, first, entries) {
            Some(found) => found,
            None => return Cover { runs, entries },
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = runs@; }
        runs.push(at);
        first = next;
        entries = spans[at].to;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|k: int| 0 <= k < runs@.len() implies
                (#[trigger] runs@[k]) < spans@.len() && spans@[runs@[k] as int].from <= reached(spans@, runs@, k) + 1 by {
                assert(reached(spans@, runs@, k) == reached(spans@, before, k)) by {
                    if k > 0 { assert(runs@[k - 1] == before[k - 1]); }
                }
                if k < before.len() { assert(runs@[k] == before[k]); }
            }
        }
    }
}

/// From which of the runs on, whose units `sizes` counts, they are joined with `new` units more. A run is joined where it is
/// not larger than all behind it, so a unit is written about once for each doubling of the ledger, and few runs stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <= sizes@.len()))]
pub(crate) fn joined_from(sizes: &[u64], new: u64) -> usize {
    let mut first = sizes.len();
    let mut total = new;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant first <= sizes@.len(),
        decreases first,
    ))]
    while first > 0 {
        let size = sizes[first - 1];
        if size > total || total > MOST_UNITS || size > MOST_UNITS - total { return first; }
        total += size;
        first -= 1;
    }
    first
}

/// Whether the settled entries behind the runs are written now. `awaited` says that an entry waits to leave the ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> held < settled,
        awaited && held < settled ==> out,
))]
pub(crate) fn is_due(held: u64, settled: u64, awaited: bool) -> bool {
    held < settled && (awaited || settled - held >= DUE_ENTRIES)
}

/// A repeated run keeps the filter from its first appearance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match known { Some(first) => first, None => candidate },
))]
pub(super) fn first_filter<T>(known: Option<T>, candidate: T) -> T {
    match known {
        Some(first) => first,
        None => candidate,
    }
}

/// Each further marker for a selected run follows all earlier alternatives, even a duplicate.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(alternatives)@ == old(alternatives)@.push(marker),
))]
pub(super) fn append_marker<T>(alternatives: &mut Vec<T>, marker: T) {
    alternatives.push(marker);
}

/// Whether runs that hold the first `entries` entries hold all that a caller relies on: each of the first `relied`, whose units
/// nobody else knows, or will know once an entry left the ledger. Where they do not, a marker is lost, and no unit is answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (relied <= entries)))]
pub(crate) fn reaches(entries: u64, relied: u64) -> bool { relied <= entries }

/// Whether the entry at `position` is settled and no run holds it. The runs hold each entry through `reached`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (position <= settled && (reached is Some ==> reached->Some_0 < position)),
))]
pub(crate) fn is_unheld(position: u64, reached: Option<u64>, settled: u64) -> bool {
    match reached {
        Some(reached) => position > reached && position <= settled,
        None => position <= settled,
    }
}

/// Whether another pass advanced the runs past `prev_entries` while this pass was collecting units.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (new_entries > prev_entries)))]
pub(crate) fn retry_was_overtaken(new_entries: u64, prev_entries: u64) -> bool { new_entries > prev_entries }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn span(from: u64, to: u64) -> Span { Span { from, to, through: 10 * to } }

    /// Unrun.
    #[test]
    fn the_runs_are_chosen_without_a_gap_and_a_joined_run_stands_for_its_parts() {
        assert_eq!(cover(&[span(1, 4), span(6, 9)]), Cover { runs: vec![0], entries: 4 }, "entry 5 is in no run");
        assert_eq!(cover(&[span(1, 4), span(6, 9), span(3, 7)]), Cover { runs: vec![0, 2, 1], entries: 9 });
        assert_eq!(cover(&[span(1, 4), span(5, 9), span(1, 9)]), Cover { runs: vec![2], entries: 9 });
        assert_eq!(cover(&[span(2, 9)]).entries, 0, "the first entry is missing");
    }

    fn by_listing(spans: &[Span]) -> Cover {
        let mut runs = Vec::new();
        let mut entries = 0;
        loop {
            let mut furthest = entries;
            let mut selected = None;
            for (index, span) in spans.iter().enumerate() {
                if span.from.saturating_sub(1) <= entries && span.to > furthest {
                    furthest = span.to;
                    selected = Some(index);
                }
            }
            let Some(index) = selected else { return Cover { runs, entries }; };
            runs.push(index);
            entries = furthest;
        }
    }

    #[test]
    fn start_order_preserves_listing_ties_gaps_and_extreme_endpoints() {
        let mut spans = vec![span(5, 9), span(1, 4), span(2, 9), span(10, 12), span(10, 12), span(14, 15)];
        assert_eq!(cover(&spans), Cover { runs: vec![1, 0, 3], entries: 12 });
        spans.extend([span(0, 0), span(6, 3), span(0, 1), Span { from: 13, to: u64::MAX, through: u64::MAX }]);
        for _ in 0..2 {
            for _ in 0..spans.len() {
                for count in 0..=spans.len() {
                    let listed = &spans[..count];
                    assert_eq!(cover(listed), by_listing(listed), "{listed:?}");
                }
                spans.rotate_left(1);
            }
            spans.reverse();
        }
    }

    #[test]
    fn each_single_entry_marker_is_passed_once_in_a_reversed_chain() {
        let spans: Vec<_> = (1..=1024).rev().map(|entry| span(entry, entry)).collect();
        let order = marker_order(&spans);
        for first in 0..spans.len() {
            assert_eq!(next_run(&spans, &order, first, first as u64), Some((spans.len() - first - 1, first + 1)));
        }
        assert_eq!(next_run(&spans, &order, spans.len(), spans.len() as u64), None);
        assert_eq!(cover(&spans).runs, (0..spans.len()).rev().collect::<Vec<_>>());
    }

    /// Unrun.
    #[test]
    fn few_runs_stand_and_none_is_written_for_a_few_entries() {
        assert_eq!(joined_from(&[4_096, 1_024], 1_024), 1);
        assert_eq!(joined_from(&[2_048, 1_024], 1_024), 0);
        assert_eq!(joined_from(&[MOST_UNITS], MOST_UNITS), 1, "a full run is joined no more");
        assert!(!is_due(1, DUE_ENTRIES, false) && is_due(1, DUE_ENTRIES, true) && is_due(0, DUE_ENTRIES, false));
        assert!(!is_due(7, 7, true) && !is_due(8, 7, true));
        assert!(reaches(9, 9) && !reaches(9, 10) && reaches(0, 0));
    }
}
