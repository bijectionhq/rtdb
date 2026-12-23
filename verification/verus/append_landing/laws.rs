//! What the replies of one batch let its writer do.

use crate::landing::*;
use vstd::prelude::*;

verus! {

/// Positions are claimed again only for a batch that every member refused whole.
proof fn only_a_wholly_refused_batch_is_claimed_again(replies: Seq<Reply>, group: int)
    requires
        stands(replies) == Stage::Refused,
        0 <= group < replies.len(),
    ensures
        replies[group] == Reply::Refused,
{
}

/// A batch is acknowledged whole only if a quorum holds every group.
proof fn only_a_wholly_held_batch_is_acknowledged(replies: Seq<Reply>, group: int)
    requires
        stands(replies) is Open,
        0 <= group < replies.len(),
    ensures
        replies[group] == Reply::Held,
{
}

/// No later reply reopens a stopped batch.
proof fn a_stopped_batch_stays_stopped(replies: Seq<Reply>, later: Reply)
    requires
        stands(replies) == Stage::Stopped,
    ensures
        stands(replies.push(later)) == Stage::Stopped,
{
    one_more(replies, later);
}

}
