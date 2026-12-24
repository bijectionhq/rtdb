//! What the replies of one batch let its writer do.

use crate::authority::{seated, ObservedAuthority, Seated, Sending, Standing};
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

/// A seat that may be used now has the authority of every group that it sent on its opening, and of every group that a
/// recorded roll covers. A settled packet is then refused only for its own stand.
pub(crate) fn a_current_seat_speaks_for_its_groups(standing: Standing, same_opening: bool, rolled_past: bool) -> (out: Option<ObservedAuthority>)
    ensures
        out matches Some(authority) ==> (authority is HistoricalOnly <==> !same_opening && !rolled_past),
        out is None ==> standing.withdrawn || standing.fenced || standing.unknown || !standing.same_database
            || !standing.accepts_epoch,
{
    match seated(standing) {
        Seated::Current => Some(ObservedAuthority::judged(Sending {
            withdrawn: standing.withdrawn,
            seated: !standing.fenced && !standing.unknown,
            sent: true,
            same_database: standing.same_database,
            same_opening,
            rolled_past,
        })),
        Seated::Open | Seated::Gone => None,
    }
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

/// The prefix that a batch is told with has no hole: each group begins right behind the one before it.
pub fn the_joined_groups_leave_no_hole(first: u64, groups: &[(u64, u64)]) -> (out: (usize, u64))
    ensures
        out.0 <= groups@.len(),
        forall|i: int| 0 <= i < out.0 ==> (#[trigger] groups@[i]).0 == if i == 0 { first as int } else { groups@[i - 1].1 + 1 },
        out.1 == if out.0 == 0 { first as int } else { groups@[out.0 - 1].1 + 1 },
{
    let mut next = first;
    let mut at = 0usize;
    while at < groups.len()
        invariant
            at <= groups@.len(),
            forall|i: int| 0 <= i < at
                ==> (#[trigger] groups@[i]).0 == if i == 0 { first as int } else { groups@[i - 1].1 + 1 },
            next == if at == 0 { first as int } else { groups@[at - 1].1 + 1 },
        decreases groups@.len() - at,
    {
        let (begins, ends) = groups[at];
        match joins(next, begins, ends) {
            Joins::Before(following) => next = following,
            Joins::Elsewhere | Joins::Last => return (at, next),
        }
        at = at + 1;
    }
    (at, next)
}

}
