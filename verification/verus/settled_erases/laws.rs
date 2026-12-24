use crate::family::{Joined, NamedDeadlines, answered, deadline_passes, second_reading};
use crate::opening::{is_left, leaves_rows, left_through};
use crate::order::{Review, Settled, Step, is_next, raised};
use crate::page::{KeylessPage, LeftRows, judged};
use vstd::prelude::*;

verus! {

/// The positions of a ledger's entries, ascending. The entry of number `n` is the one at `n - 1`.
spec fn ledger(positions: Seq<u64>) -> bool {
    forall|i: int, j: int| 0 <= i < j < positions.len() ==> positions[i] < positions[j]
}

/// `settled` names an entry of the ledger, and `done` holds of every entry up to it.
spec fn honest(positions: Seq<u64>, done: spec_fn(u64) -> bool, settled: Option<Settled>) -> bool {
    match settled {
        None => true,
        Some(last) => 1 <= last.entries <= positions.len() && positions[last.entries - 1] == last.through
            && forall|i: int| 0 <= i < last.entries ==> done(#[trigger] positions[i]),
    }
}

/// A word that is honest passes no erase that is not settled: each such entry lies above it.
proof fn no_unsettled_erase_lies_below(positions: Seq<u64>, done: spec_fn(u64) -> bool, settled: Settled, i: int)
    requires ledger(positions), honest(positions, done, Some(settled)), 0 <= i < positions.len(), !done(positions[i]),
    ensures positions[i] > settled.through,
{
    if i < settled.entries {
        assert(done(positions[i]));
    }
}

/// Raising keeps the word honest, whoever raised it before, if each finished review is of a settled erase.
fn raising_never_passes_an_unsettled_erase(
    settled: Option<Settled>, review: Review, Ghost(positions): Ghost<Seq<u64>>, Ghost(done): Ghost<spec_fn(u64) -> bool>,
) -> (out: Option<Settled>)
    requires
        ledger(positions), honest(positions, done, settled),
        1 <= review.entry() <= positions.len(), positions[review.entry() - 1] == review.at(),
        review.done() == 5 ==> done(review.at()),
    ensures
        out is Some ==> honest(positions, done, out),
        out matches Some(next) ==> (settled matches Some(last) ==> last.through < next.through),
{
    let out = raised(settled, review);
    proof {
        if let Some(next) = out {
            assert forall|i: int| 0 <= i < next.entries implies done(#[trigger] positions[i]) by {
                if i < next.entries - 1 {
                    assert(settled is Some);
                }
            }
        }
    }
    out
}

/// The five readings in their order finish a review. A failed one ends it.
fn five_readings_in_their_order_finish_a_review(
    position: u64, number: u64, receipts: bool, sources: bool, deadlines: bool, images: bool, family: bool,
) {
    let begun = Review::of(position, number);
    let Some(after) = begun.passed(Step::Receipt, receipts) else { assert(!receipts); return; };
    let Some(after) = after.passed(Step::Sources, sources) else { assert(!sources); return; };
    let Some(after) = after.passed(Step::Deadlines, deadlines) else { assert(!deadlines); return; };
    let Some(after) = after.passed(Step::Images, images) else { assert(!images); return; };
    let Some(after) = after.passed(Step::Family, family) else { assert(!family); return; };
    assert(after.done() == 5);
    let first = raised(None, after);
    assert(first is Some <==> number == 1 && position < u64::MAX);
}

/// The family is never read before the images: such a review is over.
fn the_family_is_read_after_the_images(review: Review)
    requires review.done() == 3,
{
    let early = review.passed(Step::Family, true);
    assert(early is None);
}

/// No fork holds the record for ever. Once each one that joined ended or is known to be born clean, and its images were read, the
/// record rises by the next entry, whatever the receipt says of the fork.
fn the_record_rises_once_each_fork_that_joined_was_read_or_ended(
    settled: Option<Settled>, position: u64, number: u64, late: &[Joined], later: &[Joined],
) -> (out: Option<Settled>)
    requires
        is_next(settled, position, number),
        forall|i: int| 0 <= i < late@.len() ==> answered(#[trigger] late@[i]),
        forall|i: int| 0 <= i < later@.len() ==> answered(#[trigger] later@[i]),
    ensures out matches Some(next) && next.through == position && next.entries == number,
{
    let review = Review::of(position, number).passed(Step::Receipt, true);
    let Some(review) = review else { return None; };
    let Some(review) = review.passed(Step::Sources, crate::family::all_answered(late)) else { return None; };
    let Some(review) = review.passed(Step::Deadlines, true) else { return None; };
    let Some(review) = review.passed(Step::Images, true) else { return None; };
    let Some(review) = review.passed(Step::Family, second_reading(later, false)) else { return None; };
    raised(settled, review)
}

/// An entry that names versions never leaves while a fork joined that nobody asked for its deadlines, clean or not.
fn a_fork_that_was_not_asked_keeps_the_times_of_the_entry(review: Review, later: &[Joined])
    requires later@.len() > 0,
{
    let over = review.passed(Step::Family, second_reading(later, true));
    assert(over is None);
}

/// A database of the family that has no head yet. With its entry the times of the versions would go, so the entry waits. The
/// record alone goes on.
fn an_entry_waits_for_a_database_without_a_head(review: Review)
    requires review.done() == 2,
{
    let leaves = deadline_passes(Some(NamedDeadlines::NotKnown), true);
    assert(!leaves);
    let stays = deadline_passes(Some(NamedDeadlines::NotKnown), false);
    let next = review.passed(Step::Deadlines, stays);
    assert(next is Some);
}

/// A birth that failed never gets a head. Once its disposal is settled it holds no entry, so none waits for it for ever.
fn a_member_that_never_gets_a_head_ends(review: Review, forgets_times: bool)
    requires review.done() == 2,
{
    let next = review.passed(Step::Deadlines, deadline_passes(None, forgets_times));
    assert(next is Some);
}

/// Some erase from entry `from` up to entry `to` hides all that a page may hold. `hides[i]` says it of entry `i`.
spec fn explained(hides: Seq<bool>, from: int, to: int) -> bool {
    exists|i: int| from <= i < to && #[trigger] hides[i]
}

/// A reader before X sees the same as today. Today every row of the ledger is in memory. Here the first `cut` entries stay in
/// the bucket. A page without a key, which the audit counted as clean, is then answered as with the whole ledger. Where the
/// bucket was not read the answer is "not known", and never "lost" or "erased" without an erase.
fn a_reader_before_x_sees_the_same_as_today(
    held: bool, left: LeftRows, Ghost(hides): Ghost<Seq<bool>>, Ghost(cut): Ghost<int>,
) -> (out: KeylessPage)
    requires
        0 <= cut <= hides.len(),
        held == explained(hides, cut, hides.len() as int),
        left is Nothing ==> !explained(hides, 0, cut),
        left matches LeftRows::Read(says) ==> says == explained(hides, 0, cut),
    ensures
        out is Erased ==> explained(hides, 0, hides.len() as int),
        out is Lost ==> !explained(hides, 0, hides.len() as int),
        out is NotKnown ==> left is NotKnown,
{
    let out = judged(held, left);
    proof {
        let end = hides.len() as int;
        if explained(hides, cut, end) {
            let i = choose|i: int| cut <= i < end && #[trigger] hides[i];
            assert(0 <= i < end && hides[i]);
        }
        if explained(hides, 0, cut) {
            let i = choose|i: int| 0 <= i < cut && #[trigger] hides[i];
            assert(0 <= i < end && hides[i]);
        }
        if explained(hides, 0, end) {
            let i = choose|i: int| 0 <= i < end && #[trigger] hides[i];
            if i < cut { assert(0 <= i < cut && hides[i]); } else { assert(cut <= i < end && hides[i]); }
        }
    }
    out
}

/// An opening hides the same as today. `names[i]` says whether entry `i` names one version that the root of the opening holds.
/// A root that is published after an entry settled holds nothing that the entry names. So the entries whose rows are read name
/// the version if any entry does.
fn an_opening_hides_the_same_as_today(
    settled: Option<Settled>, root_published: bool,
    Ghost(positions): Ghost<Seq<u64>>, Ghost(done): Ghost<spec_fn(u64) -> bool>, Ghost(names): Ghost<Seq<bool>>,
) -> (through: Option<u64>)
    requires
        ledger(positions), honest(positions, done, settled), names.len() == positions.len(),
        root_published ==> forall|i: int| 0 <= i < names.len() && done(positions[i]) ==> !#[trigger] names[i],
    ensures
        explained(names, 0, names.len() as int)
            <==> exists|i: int| 0 <= i < names.len() && !is_left(through, positions[i]) && #[trigger] names[i],
{
    let through = left_through(settled, root_published);
    proof {
        assert forall|i: int| 0 <= i < names.len() && is_left(through, positions[i]) implies !#[trigger] names[i] by {
            let last = settled.unwrap();
            if i >= last.entries {
                assert(positions[last.entries - 1] < positions[i]);
            }
            assert(done(positions[i]));
        }
        if explained(names, 0, names.len() as int) {
            let i = choose|i: int| 0 <= i < names.len() && #[trigger] names[i];
            assert(!is_left(through, positions[i]) && names[i]);
        }
    }
    through
}

/// An entry above the settled ones is always read, whatever the opening found.
fn an_opening_reads_every_entry_that_is_not_settled(
    settled: Option<Settled>, root_published: bool, position: u64,
    Ghost(positions): Ghost<Seq<u64>>, Ghost(done): Ghost<spec_fn(u64) -> bool>, Ghost(i): Ghost<int>,
)
    requires
        ledger(positions), honest(positions, done, settled),
        0 <= i < positions.len(), positions[i] == position, !done(position),
{
    let left = leaves_rows(left_through(settled, root_published), position);
    proof {
        if let Some(last) = settled {
            no_unsettled_erase_lies_below(positions, done, last, i);
        }
    }
    assert(!left);
}

/// An answer about named rows is the same as today, or it says which entry it lacks. `names[i]` says whether entry `i` names the
/// row, `out[i]` whether its rows stayed in the ledger, and `asked[i]` whether the question is about it.
fn an_answer_about_named_rows_lacks_no_entry_that_was_asked(
    left: Option<usize>, held: bool, Ghost(names): Ghost<Seq<bool>>, Ghost(out): Ghost<Seq<bool>>, Ghost(asked): Ghost<Seq<bool>>,
) -> (answer: Result<bool, usize>)
    requires
        names.len() == out.len(), names.len() == asked.len(),
        held <==> exists|i: int| 0 <= i < names.len() && !out[i] && #[trigger] names[i],
        left is None ==> forall|i: int| 0 <= i < names.len() && #[trigger] out[i] ==> !asked[i],
        left matches Some(entry) ==> entry < names.len() && out[entry as int] && asked[entry as int],
    ensures
        answer matches Ok(named) ==> (named ==> explained(names, 0, names.len() as int))
            && forall|i: int| 0 <= i < names.len() && asked[i] && #[trigger] names[i] ==> named,
        answer matches Err(entry) ==> entry < names.len() && out[entry as int] && asked[entry as int],
{
    let answer = crate::left_step::answered(left, held);
    proof {
        if left is None {
            assert forall|i: int| 0 <= i < names.len() && asked[i] && #[trigger] names[i] implies held by {
                assert(!out[i]);
            }
        }
    }
    answer
}

}
