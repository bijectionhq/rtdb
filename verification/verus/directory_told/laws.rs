use vstd::prelude::*;

use crate::told_step::{archive_told, feed_told, FeedFault, Unopened};

verus! {

/// Neither a database that nothing sealed nor one that could not be read is told as ended.
pub(crate) fn what_nobody_knows_is_no_end(unopened: Unopened)
    requires unopened is NotSealed || unopened is Unread,
{
    let archive = archive_told(unopened);
    assert(!(archive is HoldExpired) && !(archive is Disposed) && !(archive is Gone));
}

/// Only bytes that are not what was written are told as lost history.
pub(crate) fn only_corruption_is_lost_history(fault: FeedFault)
    requires !(fault is Corrupted),
{
    let out = feed_told(fault);
    assert(!(out is IncompleteHistory));
}

}
