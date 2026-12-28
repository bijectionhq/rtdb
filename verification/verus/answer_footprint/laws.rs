// What a held answer, its live matcher and its judge rely on: which ranges they share, at what instant the read judged
// expiry, and which live values the held answer drops.

use crate::{parts::*, section::SectionKey, timestamp::Timestamp};
use vstd::prelude::*;

verus! {

// LAW: a live answer that was held as a digest gets its matcher back on the very ranges, epochs and instant that it was read
// with, where no other part has ranges over its section.
fn a_held_summary_is_live_again<A>(
    live: DerivedFootprint<A>, at: Ghost<int>, section: SectionKey, summary: A, cut: Timestamp, section_time: Option<Timestamp>,
)
    requires
        0 <= at@ < live.parts().len(), *live.parts()[at@].sections == Sections::Summary(section, summary),
        forall|i: int| 0 <= i < live.parts().len() && i != at@ ==> match *(#[trigger] live.parts()[i]).sections {
            Sections::OrderedRanges(key) => key.names() != section.names(),
            Sections::Summary(key, _) => key.names() != section.names(),
            _ => true,
        },
{
    let mut held = live.into_answer_ranges();
    let ghost answer = held;
    proof {
        assert(answer.parts()[at@].answers(live.parts()[at@]));
        assert forall|i: int| 0 <= i < answer.parts().len() && i != at@
            implies !(#[trigger] answer.parts()[i]).ranges_over(section) by {
            assert(answer.parts()[i].answers(live.parts()[i]));
        }
        assert(only_ranges(answer.parts(), section, at@));
    }
    let restored = held.restore_live_summary(section, summary);
    assert(restored is Ok);
    proof {
        let to = choose|to: int| #[trigger] only_ranges(answer.parts(), section, to)
            && matched_at(answer.parts(), held.parts(), to, section, summary);
        assert(to == at@);
        assert(*held.parts()[at@].sections == *live.parts()[at@].sections);
        assert(held.parts()[at@].reads_as(live.parts()[at@]));
    }
    let restored_time = held.total_time();
    assert(restored_time == live.clock());
    let lookup = || -> (at: Option<Timestamp>) ensures at == section_time { section_time };
    let frame = held.evaluation_frame(cut, lookup);
    assert(live.clock() matches Some(time) ==> frame == time.frame);
    if restored_time.is_none() {
        assert(!frame.moving_valid_time);
        assert(section_time matches Some(at) ==> frame.live_at == at);
        assert(section_time is None ==> frame.live_at == cut);
    }
}

// LAW: a matcher is never restored by a guess. Two parts with ranges over one section refuse it, and nothing changes.
fn an_unclear_section_is_refused<A>(
    held: &mut DerivedFootprint<A>, one: Ghost<int>, other: Ghost<int>, section: SectionKey, summary: A,
)
    requires
        0 <= one@ < other@ < old(held).parts().len(),
        old(held).parts()[one@].ranges_over(section), old(held).parts()[other@].ranges_over(section),
{
    let restored = held.restore_live_summary(section, summary);
    proof {
        assert forall|at: int| !only_ranges(old(held).parts(), section, at) by {
            if only_ranges(old(held).parts(), section, at) { assert(at == one@ && at == other@); }
        }
    }
    assert(restored is Err && *held == *old(held));
}

// LAW: whoever opens an answer that took its rows from their histories sets the instant of the read, and the judge of an
// expiry reads that instant back. A row that had ended by then changes nothing.
fn a_judged_instant_is_read_back<A>(footprint: &mut DerivedFootprint<A>, instant: Timestamp)
    requires old(footprint).parts().len() == 0 || !none_rowed(old(footprint).parts()),
{
    footprint.set_live_at(instant);
    let judged = footprint.rows_live_at();
    proof {
        let (before, after) = (old(footprint).parts(), footprint.parts());
        if before.len() > 0 {
            let row = choose|i: int| 0 <= i < before.len() && *(#[trigger] before[i]).sections is Rows;
            assert(after[row].judged(before[row], instant));
            assert(!none_rowed(after));
            let first = choose|i: int| #[trigger] first_rowed(after, i) && judged == after[i].live_at;
            assert(after[first].judged(before[first], instant));
        }
    }
    assert(judged == Some(instant));
}

// LAW: a row that had ended by the instant of every part changes none of them. One part that was judged at the cut makes the
// whole section judged at the cut.
fn no_part_was_judged_earlier(instants: &[Option<Timestamp>], i: usize) {
    if i >= instants.len() { return; }
    let first = earliest(instants);
    assert(instants@[i as int] is None ==> first is None);
    assert(first matches Some(first) ==> (instants@[i as int] matches Some(at) && first.0 <= at.0));
}

// LAW: an answer that is held as a digest has no summary left to fold, so each of its parts judges its candidate keys, for a
// live reader too. So does every part of a guard.
fn a_held_answer_folds_nothing<A>(live: DerivedFootprint<A>, part: &Sections<A>, i: Ghost<int>)
    requires 0 <= i@ < live.parts().len(),
{
    let held = live.into_answer_ranges();
    let guarded = part.folded(false);
    assert(guarded is None);
    let folded = part.folded(true);
    assert(*part == *held.parts()[i@].sections ==> folded is None) by {
        assert(none_summed(held.parts()));
        assert(!(*held.parts()[i@].sections is Summary));
    }
}

// LAW: exact and ordered vector reads both watch their own data generation.
// Only the ordered read also watches the router for that generation.
fn vector_watches_follow_the_read_mode<A>(part: &Sections<A>) {
    let data = part.ranged();
    let router = part.router_section();
    assert(*part matches Sections::ExactVector(key) ==> (data matches Some(held) && *held == key) && router is None);
    assert(*part matches Sections::OrderedRanges(key) ==> (data matches Some(held) && *held == key) && router == data);
}

// LAW: the rows that a boundary keeps are counted by the parts over its own section, and by no part over another one.
fn kept_rows_reach_their_section_alone<A>(part: &Sections<A>, section: &SectionKey, rows: i128) {
    let counted = part.kept_rows(Some((section, rows)));
    assert(part.ranges_of() matches Some(key) && key.names() == section.names() ==> counted == rows);
    assert(!(part.ranges_of() matches Some(key) && key.names() == section.names()) ==> counted == 0);
    let nothing = part.kept_rows(None);
    assert(nothing == 0);
}

// LAW: a digest keeps the ranges of every projection but offers no live summary to a clock or a kept-count transfer.
fn a_held_answer_has_no_summary_projection<A>(live: DerivedFootprint<A>) {
    let held = live.into_answer_ranges();
    let projection = held.summary_projection();
    let section = held.summary_section();
    assert forall|i: int| !(#[trigger] first_summed(held.parts(), i)) by {
        if 0 <= i < held.parts().len() { assert(!(*held.parts()[i].sections is Summary)); }
    }
    assert(projection is None);
    assert(section is None);
    assert forall|i: int| 0 <= i < live.parts().len() implies
        (#[trigger] held.parts()[i]).keys == live.parts()[i].keys by {
        assert(held.parts()[i].answers(live.parts()[i]));
    }
}

}
