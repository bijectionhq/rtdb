// What a follower may conclude from its own head reads (`cell/src/pool_feed/head_read.rs`).
//
// Two consecutive reads are enough: the first saw `head`, the follower held `before` then and holds `after` when the second
// is due. Between them the owners answered whatever they liked, so nothing here is assumed of them.
//
// Premise, named where the head is read (`HeadAccess::read_feed_head`): the head register and a keeper quorum answer with
// a head and a committed position at least as far as every append acknowledged before the read. Premise of the caller:
// what it says the follower holds was delivered to it.
use crate::head_read::{claimed, reaches, FeedPoint, HeadReads, HeadSweeps};
use vstd::prelude::*;

verus! {

pub proof fn reaches_is_transitive(a: FeedPoint, b: FeedPoint, c: FeedPoint)
    requires reaches(a, b), reaches(b, c),
    ensures reaches(a, c),
{
}

/// The freshness law. Unless the follower is told, it holds everything committed up to the first read.
pub fn an_advance_is_delivered_or_the_follower_is_told(
    reads: &mut HeadReads, before: FeedPoint, head: FeedPoint, after: FeedPoint, committed: Ghost<FeedPoint>,
) -> (told: bool)
    requires
        reaches(head, committed@),
        reaches(after, before),
    ensures !told ==> reaches(after, committed@),
{
    let _ahead = reads.read(before, head);
    let told = reads.overdue(after);
    proof {
        if !told {
            assert(reaches(after, head)) by {
                if reaches(before, head) {
                    reaches_is_transitive(after, before, head);
                }
            }
            reaches_is_transitive(after, head, committed@);
        }
    }
    told
}

/// A follower whose head could not be read is told at the second read in a row, and an advance seen before stays owed.
pub fn a_head_that_stays_unread_is_told(reads: &mut HeadReads) -> (told: bool)
    ensures told, final(reads).seen() == old(reads).seen(),
{
    let _first = reads.unread();
    reads.unread()
}

/// One read that succeeds between two that do not is no silence.
pub fn a_head_read_in_between_is_not_told(reads: &mut HeadReads, held: FeedPoint, head: FeedPoint) -> (told: bool)
    ensures !told,
{
    let _ahead = reads.read(held, head);
    reads.unread()
}

/// A follower that was given everything is never told that it missed something.
pub fn a_current_follower_is_not_told(reads: &mut HeadReads, before: FeedPoint, head: FeedPoint, after: FeedPoint) -> (told: bool)
    requires reaches(after, head),
    ensures !told,
{
    let _ahead = reads.read(before, head);
    reads.overdue(after)
}

/// A sweep reads every followed head once: `before` is what the follower held when it was read, `after` what it holds once
/// the read is settled. The sweep proves its start only if the follower then holds every head it read.
///
/// With the premise above, the follower holds every advance of a followed database that was acknowledged before the sweep
/// began. `pages` names those databases. Any other database has no head here, and the claim does not speak for it.
pub fn a_sweep_proves_only_what_was_delivered(
    sweeps: &mut HeadSweeps, at_us: i64, pages: u64, before: &[FeedPoint], heads: &[FeedPoint], after: &[FeedPoint],
)
    requires
        old(sweeps).proved() is None,
        before@.len() == heads@.len(),
        after@.len() == heads@.len(),
        forall|i: int| 0 <= i < heads@.len() ==> reaches(#[trigger] after@[i], before@[i]),
    ensures
        final(sweeps).proved() is Some ==> final(sweeps).proved() == Some((at_us, pages))
            && forall|i: int| 0 <= i < heads@.len() ==> reaches(#[trigger] after@[i], heads@[i]),
{
    sweeps.begin(at_us, pages, heads.len());
    let mut next = 0;
    while next < heads.len()
        invariant
            next <= heads@.len(),
            before@.len() == heads@.len(),
            after@.len() == heads@.len(),
            forall|i: int| 0 <= i < heads@.len() ==> reaches(#[trigger] after@[i], before@[i]),
            sweeps.proved() is None,
            sweeps.running() is Some ==> sweeps.running() == Some((at_us, pages, (heads@.len() - next) as usize))
                && forall|i: int| 0 <= i < next ==> reaches(#[trigger] after@[i], heads@[i]),
        decreases heads@.len() - next,
    {
        let (held, head, holds) = (before[next], heads[next], after[next]);
        let mut reads = HeadReads::new();
        let _ahead = reads.read(held, head);
        proof {
            assert(reaches(after@[next as int], before@[next as int]));
            if reaches(held, head) { reaches_is_transitive(holds, held, head); }
        }
        sweeps.settled(&reads, holds);
        next += 1;
    }
    sweeps.finish();
}

/// A sweep that left a head unread proves nothing new, whatever else it read.
pub fn an_unread_head_proves_nothing(sweeps: &mut HeadSweeps, at_us: i64, pages: u64, followed: usize)
    requires followed > 0,
    ensures final(sweeps).proved() == old(sweeps).proved(),
{
    sweeps.begin(at_us, pages, followed);
    sweeps.finish();
}

/// No page claims more than its owner said or than the sweeps proved, nor for a database that the sweep did not read.
pub proof fn a_claim_needs_both(proved: Option<(i64, u64)>, owner: Option<i64>)
    requires claimed(proved, owner) is Some,
    ensures
        proved is Some && claimed(proved, owner)->Some_0.0 <= proved->Some_0.0,
        proved is Some && claimed(proved, owner)->Some_0.1 == proved->Some_0.1,
        owner is Some && claimed(proved, owner)->Some_0.0 <= owner->0,
{
}

}
