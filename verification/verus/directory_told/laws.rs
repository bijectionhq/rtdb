use vstd::prelude::*;

use crate::told_step::{archive_told, dues_told, feed_told, FeedFault, Unopened};

verus! {

/// Neither a database that nothing sealed nor one that could not be read is told as ended.
pub(crate) fn what_nobody_knows_is_no_end(unopened: Unopened, every_row: bool)
    requires unopened is NotSealed || unopened is Unread,
{
    let archive = archive_told(unopened);
    let dues = dues_told(unopened, every_row);
    assert(!(archive is HoldExpired) && !(archive is Disposed) && !(archive is Gone));
    assert(!(dues is Ended) && !(dues is Gone));
}

/// A reader of some rows learns no error of the read itself.
pub(crate) fn a_reader_of_some_rows_gets_no_error(unopened: Unopened) {
    let out = dues_told(unopened, false);
    assert(!(out is Error));
}

/// Only bytes that are not what was written are told as lost history.
pub(crate) fn only_corruption_is_lost_history(fault: FeedFault)
    requires !(fault is Corrupted),
{
    let out = feed_told(fault);
    assert(!(out is IncompleteHistory));
}

}
