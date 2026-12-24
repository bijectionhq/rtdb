// Two raises of one time, in either order.
use crate::{raise_step::raising, register::Ruling};
use vstd::prelude::*;

verus! {

/// RAISED-TIME-1: a second raise never takes the time below the first one, and a repeat writes nothing.
fn a_raised_time_never_falls(held: Option<&i64>, first: i64, second: i64) {
    if let Ruling::Write(raised) = raising::<()>(held, first) {
        assert(held matches Some(held) ==> *held < raised);
        let again = raising::<()>(Some(&raised), first);
        assert(again is Keep);
        let later = raising::<()>(Some(&raised), second);
        assert(later matches Ruling::Write(next) ==> next > first && next == second);
        assert(!(later is Write) ==> second <= first);
    }
}

}
