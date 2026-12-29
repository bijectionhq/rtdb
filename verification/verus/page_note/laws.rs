//! The judge's side of a footprint: a commit that meets no judged range leaves the page as it was.

use vstd::prelude::*;

use crate::{
    cover::{covers, separated},
    observed::held,
    written::{Written, meets, met},
    page_note::{Item, Reading, answers, commits_beside_the_note_change_no_page, noted},
};

verus! {

pub(crate) proof fn a_held_key_is_covered(ranges: Seq<(Vec<u8>, Vec<u8>)>, key: Seq<u8>)
    requires held(ranges, key),
    ensures covers(ranges, key),
{
    let j = choose|j: int| 0 <= j < ranges.len() && crate::bound::within(#[trigger] ranges[j], key);
    assert(crate::span::lies_in(ranges[j], key));
}

/// `cover::merged` gives the judged ranges, and `cover::contains` is asked for each written key.
pub(crate) proof fn a_commit_that_meets_no_judged_range_changes_no_page<N, P, V, A, R: Reading<N, P>>(
    read: R, first: Option<P>, note: N, judged: Seq<(Vec<u8>, Vec<u8>)>, written: spec_fn(Seq<u8>) -> bool,
    page: spec_fn(spec_fn(Item) -> V) -> A, recorded: spec_fn(Item) -> V, now: spec_fn(Item) -> V,
)
    requires
        noted(read, first, note),
        answers(read, first, page),
        forall|item: Item| #[trigger] read.holds(note, item) ==> item is Key && covers(judged, item->Key_0),
        forall|key: Seq<u8>| #[trigger] written(key) ==> !covers(judged, key),
        forall|key: Seq<u8>| #[trigger] recorded(Item::Key(key)) != now(Item::Key(key)) ==> written(key),
    ensures page(recorded) == page(now),
{
    assert forall|item: Item| #[trigger] read.holds(note, item) implies recorded(item) == now(item) by {
        let key = item->Key_0;
        assert(item == Item::Key(key));
        assert(!written(key));
        assert(recorded(Item::Key(key)) == now(Item::Key(key)));
    }
    commits_beside_the_note_change_no_page(read, first, note, page, recorded, now);
}

/// The same over the entries of a commit: `written::meets` says no only if none of them lies in a judged range.
pub(crate) proof fn a_commit_that_the_judge_passes_changes_no_page<N, P, V, A, R: Reading<N, P>>(
    read: R, first: Option<P>, note: N, judged: Seq<(Vec<u8>, Vec<u8>)>, commit: Seq<Written<'_>>,
    page: spec_fn(spec_fn(Item) -> V) -> A, recorded: spec_fn(Item) -> V, now: spec_fn(Item) -> V,
)
    requires
        noted(read, first, note),
        answers(read, first, page),
        forall|item: Item| #[trigger] read.holds(note, item) ==> item is Key && covers(judged, item->Key_0),
        !met(judged, commit),
        forall|key: Seq<u8>| #[trigger] recorded(Item::Key(key)) != now(Item::Key(key))
            ==> exists|i: int| 0 <= i < commit.len() && (#[trigger] commit[i]).key@ == key,
    ensures page(recorded) == page(now),
{
    let written = |key: Seq<u8>| exists|i: int| 0 <= i < commit.len() && (#[trigger] commit[i]).key@ == key;
    assert forall|key: Seq<u8>| #[trigger] written(key) implies !covers(judged, key) by {
        let i = choose|i: int| 0 <= i < commit.len() && (#[trigger] commit[i]).key@ == key;
        assert(commit[i].key@ == key);
    }
    a_commit_that_meets_no_judged_range_changes_no_page(read, first, note, judged, written, page, recorded, now);
}

/// A negative result from the production judge preserves the recorded page.
fn a_page_survives_the_commit_walk<N, P, V, A, R: Reading<N, P>>(
    judged: &[(Vec<u8>, Vec<u8>)], commit: &[Written<'_>],
    Ghost(read): Ghost<R>, Ghost(first): Ghost<Option<P>>, Ghost(note): Ghost<N>,
    Ghost(page): Ghost<spec_fn(spec_fn(Item) -> V) -> A>,
    Ghost(recorded): Ghost<spec_fn(Item) -> V>, Ghost(now): Ghost<spec_fn(Item) -> V>,
) -> (conflict: bool)
    requires
        separated(judged@),
        noted(read, first, note),
        answers(read, first, page),
        forall|item: Item| #[trigger] read.holds(note, item) ==> item is Key && covers(judged@, item->Key_0),
        forall|key: Seq<u8>| #[trigger] recorded(Item::Key(key)) != now(Item::Key(key))
            ==> exists|i: int| 0 <= i < commit@.len() && (#[trigger] commit@[i]).key@ == key,
    ensures
        conflict == met(judged@, commit@),
        !conflict ==> page(recorded) == page(now),
{
    let conflict = meets(judged, commit);
    if !conflict {
        proof {
            a_commit_that_the_judge_passes_changes_no_page(read, first, note, judged@, commit@, page, recorded, now);
        }
    }
    conflict
}

}
