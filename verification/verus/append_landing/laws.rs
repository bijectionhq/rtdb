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

}
