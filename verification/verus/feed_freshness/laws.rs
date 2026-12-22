// What a follower may conclude from its own head reads (`pool-feed/src/head_read.rs`).
//
// Two consecutive reads are enough: the first saw `head`, the follower held `before` then and holds `after` when the second
// is due. Between them the owners answered whatever they liked, so nothing here is assumed of them.
//
// Premise, named where the head is read (`HeadAccess::read_feed_head`): the head register and a keeper quorum answer with
// a head and a committed position at least as far as every append acknowledged before the read. Premise of the caller:
// what it says the follower holds was delivered to it.
use crate::head_read::{reaches, FeedPoint, HeadReads};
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

/// A follower that was given everything is never told that it missed something.
pub fn a_current_follower_is_not_told(reads: &mut HeadReads, before: FeedPoint, head: FeedPoint, after: FeedPoint) -> (told: bool)
    requires reaches(after, head),
    ensures !told,
{
    let _ahead = reads.read(before, head);
    reads.overdue(after)
}

}
