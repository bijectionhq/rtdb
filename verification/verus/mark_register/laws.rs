// What one register holds while its owners change it in any order.
use crate::{join::mark_covers, register::Ruling, register_step::{MarkRegister, advancing, closing, follows, opening, shown}};
use vstd::prelude::*;

verus! {

/// MARK-1: a closed mark is never written again, whoever asks.
fn a_closed_mark_is_never_written(held: MarkRegister, to: u64, after: Option<u64>, number: u64)
    requires held.closed,
{
    let raise = advancing(Some(&held), to, after, number);
    let open = opening(Some(&held));
    let close = closing(Some(&held));
    assert(!(raise is Write) && !(open is Write) && !(close is Write));
}

/// MARK-2: a write leaves a mark that covers the one before, and counts one entry at most.
fn a_mark_never_falls(held: Option<&MarkRegister>, to: u64, after: Option<u64>, number: u64) {
    if let Ruling::Write(next) = advancing(held, to, after, number) { assert(follows(shown(held), next)); }
    if let Ruling::Write(next) = opening(held) { assert(follows(shown(held), next)); }
    if let Ruling::Write(next) = closing(held) { assert(follows(shown(held), next)); }
}

/// MARK-3: once an erase is marked, the close answers a mark that covers it, and a delayed raise past the close is refused.
fn a_delayed_raise_stays_behind_the_close(held: &MarkRegister, to: u64, after: Option<u64>, number: u64, late: u64) {
    if let Ruling::Write(raised) = advancing(Some(held), to, after, number) {
        let retry = advancing(Some(&raised), to, after, number);
        assert(retry is Keep);
        if let Ruling::Write(closed) = closing(Some(&raised)) {
            assert(mark_covers(closed.erase, Some(to)));
            let delayed = advancing(Some(&closed), late, None, number);
            assert(late > to ==> delayed is Refuse);
            assert(late <= to ==> delayed is Keep);
        }
    }
}

}
