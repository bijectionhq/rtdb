use crate::closes_step;
use crate::pages::{self, Said, among};
use crate::coord::DatabaseId;
use crate::decision::{cuts, numbers};
use crate::kept::{self, Slot, Step};
use crate::record::Retirement;
use crate::relied::{Relied, relied_on};
use crate::runs::{self, Cover, Span, chained, goes_on, holds, reached};
use vstd::prelude::*;

verus! {

/// CLOSED-1: a closed unit is refused for ever. Whoever writes the units of a run into its pages and its filter, and asks for
/// one of them later, is told that it is closed, whatever the other runs say or leave unsaid.
fn a_unit_of_a_run_is_answered_closed(units: &[[u8; 32]], at: usize, others: Vec<Said>)
    requires at < units@.len(),
{
    let pages = pages::pages_for(units.len() as u64);
    let stored = pages::dealt(units, pages);
    let marks = pages::filter_of(units);
    let unit = units[at];
    let asked = pages::asks_for(&marks, &unit);
    assert(asked);
    let page = pages::page_with(&unit, pages) as usize;
    let found = pages::is_in(stored[page].as_slice(), &unit);
    assert(found);
    let mut said = others;
    let ghost last = said@.len() as int;
    said.push(Said::Read(found));
    let answer = pages::answer(said.as_slice());
    assert(said@[last] == Said::Read(true));
    assert(answer is Closed);
}

/// CLOSED-2: no write passes on a page that was not read.
fn an_unread_page_never_admits(said: &[Said], Ghost(which): Ghost<int>)
    requires 0 <= which < said@.len(), said@[which] == Said::Unread,
{
    let answer = pages::answer(said);
    assert(said@[which] != Said::Read(false) && said@[which] != Said::NotAdmitted);
    assert(!(answer is Open));
}

/// CLOSED-3: a page names no unit that the run was not given, so no unit is refused that no erase closed.
fn no_unit_is_refused_that_no_erase_closed(units: &[[u8; 32]], pages: u32, unit: &[u8; 32])
    requires pages > 0, !among(units@, unit@),
{
    let stored = pages::dealt(units, pages);
    let page = pages::page_with(unit, pages) as usize;
    let found = pages::is_in(stored[page].as_slice(), unit);
    proof {
        if found {
            let k = choose|k: int| 0 <= k < stored@[page as int]@.len() && (#[trigger] stored@[page as int]@[k])@ == unit@;
            assert(among(units@, stored@[page as int]@[k]@));
        }
    }
    assert(!found);
}

/// Behind the first `first` chosen runs, each entry through the last one lies in one of the others.
proof fn no_entry_lies_between(spans: Seq<Span>, runs: Seq<usize>, entries: int, first: int, entry: int) -> (run: int)
    requires
        chained(spans, runs, entries), 0 <= first < runs.len(),
        spans[runs[first] as int].from <= entry <= entries,
    ensures first <= run < runs.len(), holds(spans[runs[run] as int], entry),
    decreases runs.len() - first,
{
    if entry <= spans[runs[first] as int].to {
        first
    } else {
        assert(reached(spans, runs, first + 1) == spans[runs[first] as int].to);
        assert(first + 1 < runs.len());
        assert(spans[runs[first + 1] as int].from <= reached(spans, runs, first + 1) + 1);
        no_entry_lies_between(spans, runs, entries, first + 1, entry)
    }
}

/// CLOSED-4: every entry through the one that the runs reach lies in a chosen run, also after a crash that left a run without
/// its marker, and after two writers that overlapped.
fn every_entry_that_the_runs_reach_is_in_one(spans: &[Span], entry: u64)
    requires entry >= 1,
{
    let cover = runs::cover(spans);
    if entry <= cover.entries {
        proof {
            assert(cover.runs@.len() > 0);
            assert(reached(spans@, cover.runs@, 0) == 0);
            assert(spans@[cover.runs@[0] as int].from <= 1);
            let run = no_entry_lies_between(spans@, cover.runs@, cover.entries as int, 0, entry as int);
            assert(holds(spans@[cover.runs@[run] as int], entry as int));
        }
        assert(exists|run: int| 0 <= run < cover.runs@.len() && holds(spans@[(#[trigger] cover.runs@[run]) as int], entry as int));
    }
}

/// CLOSED-5: more markers never answer for less, so a run that is joined or repeated takes nothing back.
fn more_markers_never_answer_for_less(before: &[Span], after: &[Span])
    requires forall|i: int| 0 <= i < before@.len() ==> after@.contains(#[trigger] before@[i]),
{
    let old = runs::cover(before);
    let new = runs::cover(after);
    proof {
        if new.entries < old.entries {
            assert(old.runs@.len() > 0);
            assert(reached(before@, old.runs@, 0) == 0);
            assert(before@[old.runs@[0] as int].from <= 1);
            let run = no_entry_lies_between(before@, old.runs@, old.entries as int, 0, new.entries + 1);
            let span = before@[old.runs@[run] as int];
            assert(goes_on(span, new.entries));
            let same = choose|i: int| 0 <= i < after@.len() && after@[i] == span;
            assert(!goes_on(after@[same], new.entries));
        }
    }
    assert(new.entries >= old.entries);
}

/// CLOSED-6: a run that joins the last ones leaves out no entry between its first one and the last that they reach.
fn a_joined_run_leaves_out_no_entry(spans: &[Span], sizes: &[u64], new: u64, entry: u64)
{
    let Cover { runs: chosen, entries } = runs::cover(spans);
    if sizes.len() != chosen.len() { return; }
    let first = runs::joined_from(sizes, new);
    if first < chosen.len() && spans[chosen[first]].from <= entry && entry <= entries {
        proof {
            let run = no_entry_lies_between(spans@, chosen@, entries as int, first as int, entry as int);
            assert(run >= first && holds(spans@[chosen@[run] as int], entry as int));
        }
        assert(exists|run: int| first <= run < chosen@.len() && holds(spans@[(#[trigger] chosen@[run]) as int], entry as int));
    }
}

/// CLOSED-7: a join keeps each unit of both sides.
fn a_join_drops_no_unit(all: Vec<[u8; 32]>, more: &[[u8; 32]], Ghost(unit): Ghost<Seq<u8>>)
    requires among(all@, unit) || among(more@, unit),
{
    let mut joined = all;
    let ghost before = joined@;
    pages::gather(&mut joined, more);
    proof {
        if among(before, unit) {
            let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k])@ == unit;
            assert(joined@[k]@ == unit);
        } else {
            let k = choose|k: int| 0 <= k < more@.len() && (#[trigger] more@[k])@ == unit;
            assert(joined@[before.len() + k]@ == unit);
        }
    }
    assert(among(joined@, unit));
}

/// Where no run holds the entry `gone`, the runs that are chosen end before it.
proof fn a_gap_ends_the_runs(spans: Seq<Span>, runs: Seq<usize>, entries: int, gone: int)
    requires
        chained(spans, runs, entries), 1 <= gone,
        forall|i: int| 0 <= i < spans.len() ==> !holds(#[trigger] spans[i], gone),
    ensures entries < gone,
{
    if gone <= entries {
        assert(runs.len() > 0);
        assert(reached(spans, runs, 0) == 0);
        assert(spans[runs[0] as int].from <= 1);
        let run = no_entry_lies_between(spans, runs, entries, 0, gone);
        assert(!holds(spans[runs[run] as int], gone));
    }
}

/// CLOSED-8: where the marker of an entry is lost, nobody who relies on that entry or a later one gets an answer from the runs,
/// so a unit behind the gap is never answered as open. And no entry leaves the ledger before a run holds it.
fn a_lost_marker_is_never_a_no(spans: &[Span], relied: u64, Ghost(gone): Ghost<int>)
    requires
        1 <= gone <= relied,
        forall|i: int| 0 <= i < spans@.len() ==> !holds(#[trigger] spans@[i], gone),
{
    let cover = runs::cover(spans);
    let answers = runs::reaches(cover.entries, relied);
    proof { a_gap_ends_the_runs(spans@, cover.runs@, cover.entries as int, gone); }
    assert(!answers);
}

/// CLOSED-9: the runs never pass the settled entries, so an erase that is not settled stays in memory whole.
fn the_runs_stop_at_the_settled_entries(held: u64, settled: u64, awaited: bool)
    requires settled <= held,
{
    let due = runs::is_due(held, settled, awaited);
    assert(!due);
}

/// CLOSED-10: a lost head of the retirement never says that nothing was retired. The mark counts `entries`, the ledger still
/// lists `standing` of them, and `gone` is one of the others. Where the marker of its run is lost too, a reader gets either no
/// count at all or one that the runs do not hold, whatever the head says and also where it is lost.
fn a_lost_head_and_a_lost_marker_give_no_answer(
    spans: &[Span], issuer: DatabaseId, positions: &[u64], through: u64, entries: u64, retired: Option<Retirement>,
    Ghost(standing): Ghost<int>, Ghost(gone): Ghost<int>,
)
    requires
        cuts(positions@, through, standing),
        1 <= gone <= entries - standing,
        forall|i: int| 0 <= i < spans@.len() ==> !holds(#[trigger] spans@[i], gone),
{
    let cover = runs::cover(spans);
    if let Ok(relied) = relied_on(issuer, positions, Some(through), entries, retired) {
        let answers = relied.is_held(issuer, cover.entries);
        proof {
            let listed = choose|n: int| #[trigger] cuts(positions@, through, n) && numbers(entries as nat, relied.last() as nat, n as nat);
            if listed < standing { assert(positions@[listed] <= through); }
            if standing < listed { assert(positions@[standing] <= through); }
            assert(listed == standing);
            a_gap_ends_the_runs(spans@, cover.runs@, cover.entries as int, gone);
        }
        assert(!answers);
    }
}

/// CLOSED-11: runs that were opened before an entry was retired, and that do not hold it, answer nobody who relies on it. So a
/// register that is kept open never says that a unit of that entry is open.
fn runs_kept_open_over_a_retirement_give_no_answer(opened: &[Span], issuer: DatabaseId, relied: Relied, Ghost(retired): Ghost<int>)
    requires
        1 <= retired <= relied.last(),
        forall|i: int| 0 <= i < opened@.len() ==> !holds(#[trigger] opened@[i], retired),
{
    let cover = runs::cover(opened);
    let answers = relied.is_held(issuer, cover.entries);
    proof { a_gap_ends_the_runs(opened@, cover.runs@, cover.entries as int, retired); }
    assert(!answers);
}

/// CLOSED-12: masks never call a unit open that a retired erase closed. `units` are those of a run, and `through` is the last entry
/// that the open runs hold. Where no run is open, or the runs end before the retired entry, nobody is told "open" either.
fn a_unit_of_a_retired_entry_is_never_called_open(
    units: &[[u8; 32]], at: usize, retired: u64, open: bool, through: u64, held: bool,
)
    requires at < units@.len(),
{
    let marks = pages::filter_of(units);
    let unit = units[at];
    let admits = pages::asks_for(&marks, &unit);
    assert(admits);
    let runs = if open { Some((through, admits)) } else { None };
    let asks = closes_step::asks(retired, runs);
    let said = closes_step::closes(held, asks);
    assert(!(said is Open));
}

/// CLOSED-13: nobody is told before the page was read, and nobody starts a second fetch beside one that runs. So a decision
/// that lacks the page refuses, however full the place is.
fn no_question_guesses(slot: Option<Slot>, room: bool, now: u64)
    requires !(slot matches Some(Slot::Known { .. })),
{
    let step = kept::step(slot, room, now);
    assert(!(step is Say));
    if let Some(Slot::Fetching { since }) = slot {
        if now <= since || now - since <= kept::KEPT_MILLIS { assert(step is Wait); }
    }
}

/// CLOSED-14: a question ends after one repeat. The first one has the page fetched, where there is room. The fetch keeps what it
/// read, and whoever repeats within the time finds that, however full the place became. A failed fetch leaves no slot, so the
/// next question is a first one again.
fn a_repeat_finds_the_answer(closed: bool, first: u64, read: u64, again: u64, room: bool)
    requires first <= read <= again, again - read <= kept::KEPT_MILLIS,
{
    let started = kept::step(None, true, first);
    assert(started is Fetch);
    let slot = Slot::Known { closed, asked: read };
    let leaves = kept::may_leave(slot, again);
    assert(!leaves);
    let told = kept::step(Some(slot), room, again);
    assert(told == Step::Say(closed));
}

}
