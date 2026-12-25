//! What an answer about an object proves: its content, its removal, and the absence of a name.

use super::{delete_outcome::*, read_back::*, walked::*};
use vstd::prelude::*;

verus! {

/// READ-BACK-1: a publication that found an object takes it as its own only if the object holds the expected bytes, and calls it a
/// rival's only if it does not. Premise: a provider that states a digest states the one of the bytes that it holds.
fn metadata_judges_the_content(
    wanted: &[u8; 32], length: u64, stated: Option<&[u8; 32]>, size: u64, Ghost(held): Ghost<Seq<u8>>,
) -> (said: ByHead)
    requires
        stated matches Some(digest) ==> digest@ == held,
    ensures
        said is Same ==> held == wanted@ && size == length,
        said is Other ==> held != wanted@ || size != length,
        said is Unsaid ==> stated is None,
{
    by_head(wanted, Some(length), stated, size)
}

/// READ-BACK-2: metadata that states a digest and the bytes themselves never disagree.
fn metadata_and_bytes_agree(wanted: &[u8; 32], length: Option<u64>, digest: &[u8; 32], size: u64) {
    let said = by_head(wanted, length, Some(digest), size);
    let read = holds(wanted, length, digest, size);
    assert(read == (said is Same));
    assert(!read == (said is Other));
}

/// DELETE-1: a deletion that is told as done, or as unneeded, left nothing at the key, and one that is told as done removed the
/// version that the caller named. Premise: the outcome tells what the provider did.
fn a_told_deletion_left_nothing<V>(
    outcome: DeleteOutcome, Ghost(held): Ghost<Option<V>>, Ghost(named): Ghost<V>, Ghost(after): Ghost<Option<V>>,
)
    requires
        outcome.tells(held, named, after),
{
    let (deleted, absent) = (outcome.is_deleted(), outcome.is_absent());
    assert(absent ==> after is None);
    assert(deleted ==> absent && held == Some(named));
    assert(after is Some ==> !absent && after == held && held != Some(named));
}

/// WALK-1: a walk that could not follow a link never yields names whose absence counts, whatever is derived from it.
fn a_gap_never_proves_an_absence<T, G>(seen: T, gap: Option<G>)
{
    let walked = Walked::new(seen, gap);
    let bare = walked.without_cause();
    assert(bare.is_whole() == (gap is None));
    if let Ok(_) = bare.whole() {
        assert(gap is None);
    }
}

/// WALK-2: a "no" is given only by a walk that followed every link.
fn a_no_is_whole<G>(found: bool, gap: Option<G>)
{
    let walked = Walked::new(found, gap);
    if !walked.may_hold() {
        assert(gap is None && !found);
    }
}

/// The byte `at` is among those from `from` to before `until`.
spec fn among(at: u64, from: int, until: int) -> bool { from <= at < until }

/// RANGE-1: every byte that was asked for is in the part that an accepted response holds, no other byte is, and the object
/// reaches that far where the response says how long it is.
fn an_accepted_range_is_the_asked_one(start: u64, end: u64, first: u64, last: u64, total: Option<u64>)
{
    if answers_range(start, end, first, last, total) {
        assert(forall|at: u64| #[trigger] among(at, start as int, end as int) == among(at, first as int, last + 1));
        assert(total matches Some(total) ==> last < total);
    }
}

}
