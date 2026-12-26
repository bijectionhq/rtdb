use vstd::prelude::*;

use crate::left_step::is_left;
use crate::slot_users::{entered, is_kept, left};
use crate::started_step::{after_reply, goes_on, left_open, sent};

verus! {

/// What has begun is not stopped by a caller that leaves, and what has not begun is.
pub fn a_caller_stops_only_what_has_not_begun(begun: bool) {
    let goes = goes_on(begun, false);
    assert(goes == begun);
}

/// An act that sent a write and learned that it wrote nothing stands where it stood. An earlier write that can stand stays
/// one, whatever is learned of a later write, and also where the count is full.
pub fn a_refused_write_takes_only_its_own_doubt_away(standing: u32) {
    let after = after_reply(sent(standing), true);
    let open = left_open(after);
    assert(standing + 1 < u32::MAX ==> after == standing);
    assert(standing > 0 ==> open);
}

pub fn a_late_refusal_cannot_retract_an_intervening_write(standing: u32) {
    let both = sent(sent(standing));
    let after = after_reply(both, true);
    let open = left_open(after);
    assert(open);
    let unknown = after_reply(after, false);
    assert(unknown == after);
    let full = after_reply(u32::MAX, true);
    assert(full == u32::MAX);
}

/// Nothing but a write leaves an act open, and a write whose answer is not known does.
pub fn a_sent_write_leaves_the_act_open(standing: u32) {
    let quiet = left_open(0);
    let open = left_open(sent(standing));
    assert(!quiet && open);
}

/// A wake that seated its writer and has not served it yet has a handle of its own.
pub fn a_writer_that_somebody_uses_is_not_left(judges: usize, others: usize)
    requires judges + others <= usize::MAX, others > 0,
{
    let taken = is_left(true, false, judges + others, judges);
    assert(!taken);
}

/// A slot that comes and goes leaves the count as it was, and the last one takes an entry without a lease with it.
pub fn a_slot_that_leaves_is_not_counted(users: usize)
    requires users < usize::MAX,
{
    let after = left(entered(users));
    assert(after == users);
    let kept = is_kept(after, false);
    assert(kept == (users > 0));
}

}
